// Copyright (c) Microsoft Corporation. All rights reserved.

#ifndef _SPTAG_SPANN_SPLITTOPOLOGYMANIFEST_H_
#define _SPTAG_SPANN_SPLITTOPOLOGYMANIFEST_H_

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <iterator>

#include <fcntl.h>
#include <unistd.h>

#include "BKTQueryState.h"
#include "inc/Core/Common.h"

namespace SPTAG::SPANN
{
    // Standalone persistence contract for a future block-delta split. It deliberately
    // owns no FILEIO child posting state, so it can prove the topology and BKT candidate
    // commit boundary before the real Split path is connected to it.
    class SplitTopologyManifest
    {
    public:
        struct RouteGeneration
        {
            SizeType routeID = -1;
            SizeType generation = -1;
            std::uint32_t shard = 0;

            bool operator==(const RouteGeneration& other) const
            {
                return routeID == other.routeID && generation == other.generation && shard == other.shard;
            }
        };

        struct Topology
        {
            std::uint64_t manifestVersion = 0;
            std::uint64_t rootVersion = 0;
            std::vector<RouteGeneration> routeToShard;
        };

        struct BKTGeneration
        {
            std::uint64_t generation = 0;
            std::uint64_t artifactHash = 0;
        };

        struct Transaction
        {
            std::uint64_t transactionID = 0;
            std::uint64_t parentManifestVersion = 0;
            std::uint64_t parentRootVersion = 0;
            RouteGeneration source;
            RouteGeneration leftChild;
            RouteGeneration rightChild;
            Topology target;
            std::uint32_t leftChildHash = 0;
            std::uint32_t rightChildHash = 0;
            std::uint32_t routingMetadataHash = 0;
            BKTGeneration candidateBKT;
        };

        enum class State : std::uint8_t
        {
            Bootstrap = 1,
            Prepare = 2,
            Put = 3,
            ManifestPrepare = 4,
            ManifestCommit = 5,
            Publish = 6
        };

        explicit SplitTopologyManifest(std::string directory)
            : m_directory(std::move(directory)),
              m_journalPath(m_directory + "/split_topology.journal"),
              m_artifactDirectory(m_directory + "/split_topology_artifacts"),
              m_bktArtifactDirectory(m_directory + "/split_topology_bkt")
        {
        }

        static std::uint32_t Hash(const std::string& bytes)
        {
            std::uint32_t hash = 2166136261u;
            for (const auto byte : bytes) hash = (hash ^ static_cast<unsigned char>(byte)) * 16777619u;
            return hash;
        }

        bool Initialize(const Topology& initial)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!ValidateTopology(initial) || std::filesystem::exists(m_journalPath)) return false;
            std::error_code error;
            std::filesystem::create_directories(m_directory, error);
            if (error) return false;
            if (!AppendRecord(State::Bootstrap, SerializeTopology(initial))) return false;
            if (!SyncDirectory(m_directory)) return false;
            std::atomic_store(&m_current, std::make_shared<const Topology>(initial));
            std::atomic_store(&m_currentBKT, std::make_shared<const BKTGeneration>());
            return true;
        }

        bool Recover()
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            std::ifstream input(m_journalPath, std::ios::binary);
            if (!input.good()) return false;

            Topology recovered;
            BKTGeneration recoveredBKT;
            bool hasBootstrap = false;
            std::unordered_map<std::uint64_t, std::pair<State, Transaction>> transactions;
            while (true)
            {
                std::array<char, kHeaderBytes> header{};
                input.read(header.data(), header.size());
                const auto headerBytes = static_cast<size_t>(input.gcount());
                if (headerBytes == 0) break;
                if (headerBytes != header.size()) break; // A torn EOF record is never committed.
                if (LoadLE32(header.data()) != kMagic || static_cast<std::uint8_t>(header[4]) != kVersion) return false;
                const auto state = static_cast<State>(static_cast<std::uint8_t>(header[5]));
                const auto payloadBytes = LoadLE64(header.data() + 8);
                if (payloadBytes > kMaxRecordBytes) return false;
                std::string payload(static_cast<size_t>(payloadBytes), '\0');
                input.read(payload.data(), static_cast<std::streamsize>(payload.size()));
                if (static_cast<size_t>(input.gcount()) != payload.size()) break;
                std::string checksumInput(header.data(), 16);
                checksumInput += payload;
                if (LoadLE32(header.data() + 16) != Hash(checksumInput)) return false;

                if (state == State::Bootstrap)
                {
                    if (hasBootstrap || !DeserializeTopology(payload, recovered) || !ValidateTopology(recovered)) return false;
                    hasBootstrap = true;
                    continue;
                }
                if (!hasBootstrap) return false;

                Transaction transaction;
                if (!DeserializeTransaction(payload, transaction)) return false;
                const auto existing = transactions.find(transaction.transactionID);
                if (state == State::Prepare)
                {
                    if (existing != transactions.end() || !ValidatePreparedTransaction(recovered, transaction)) return false;
                    transactions.emplace(transaction.transactionID, std::make_pair(state, std::move(transaction)));
                    continue;
                }
                if (existing == transactions.end()) return false;
                const auto previous = existing->second.first;
                if (state == State::Put && previous == State::Prepare)
                {
                    if (!SameTransactionExceptBKTArtifact(existing->second.second, transaction) ||
                        !ValidatePutTransaction(recovered, transaction))
                        return false;
                    existing->second.second = std::move(transaction);
                    existing->second.first = state;
                }
                else if (state == State::ManifestPrepare && previous == State::Put &&
                         SerializeTransaction(existing->second.second) == payload)
                {
                    existing->second.first = state;
                }
                else if (state == State::ManifestCommit && previous == State::ManifestPrepare &&
                         SerializeTransaction(existing->second.second) == payload)
                {
                    if (!ValidatePutTransaction(recovered, transaction) || !ValidateArtifacts(transaction)) return false;
                    recovered = transaction.target;
                    recoveredBKT = transaction.candidateBKT;
                    existing->second.first = state;
                }
                else if (state == State::Publish && previous == State::ManifestCommit &&
                         SerializeTransaction(existing->second.second) == payload)
                {
                    existing->second.first = state;
                }
                else
                {
                    return false;
                }
            }
            if (!hasBootstrap) return false;
            std::atomic_store(&m_current, std::make_shared<const Topology>(std::move(recovered)));
            std::atomic_store(&m_currentBKT, std::make_shared<const BKTGeneration>(std::move(recoveredBKT)));
            m_pending.reset();
            return true;
        }

        bool Prepare(const Transaction& transaction)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            const auto current = std::atomic_load(&m_current);
            if (current == nullptr || m_pending.has_value() || !ValidatePreparedTransaction(*current, transaction)) return false;
            if (!AppendRecord(State::Prepare, SerializeTransaction(transaction))) return false;
            m_pending = transaction;
            m_state = State::Prepare;
            return true;
        }

        // Put creates a transaction-scoped, persisted BKT evaluator in addition to
        // standalone child descriptors and route metadata. Real FILEIO child blocks
        // will be attached after this manifest contract is accepted.
        bool Put(const std::string& leftChild, const std::string& rightChild, const std::string& routingMetadata,
                 const std::shared_ptr<VectorIndex>& bktSource)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!PendingAt(State::Prepare) || Hash(leftChild) != m_pending->leftChildHash ||
                Hash(rightChild) != m_pending->rightChildHash || Hash(routingMetadata) != m_pending->routingMetadataHash ||
                bktSource == nullptr)
                return false;
            std::error_code error;
            BKTQueryState bktCandidate;
            if (!bktCandidate.Create(bktSource, BKTArtifactPath(*m_pending))) return false;
            m_pending->candidateBKT.artifactHash = bktCandidate.ArtifactHash();
            std::filesystem::create_directories(m_artifactDirectory, error);
            if (error || !WriteArtifact(ArtifactPath(*m_pending, "left"), leftChild) ||
                !WriteArtifact(ArtifactPath(*m_pending, "right"), rightChild) ||
                !WriteArtifact(ArtifactPath(*m_pending, "routing"), routingMetadata) || !ValidateArtifacts(*m_pending) ||
                !SyncDirectory(m_artifactDirectory) || !SyncDirectory(m_bktArtifactDirectory) || !SyncDirectory(m_directory))
                return false;
            if (!AppendRecord(State::Put, SerializeTransaction(*m_pending))) return false;
            m_state = State::Put;
            return true;
        }

        bool ManifestPrepare()
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!PendingAt(State::Put) || !AppendRecord(State::ManifestPrepare, SerializeTransaction(*m_pending))) return false;
            m_state = State::ManifestPrepare;
            return true;
        }

        // This fsync is the durable topology linearization point. Recovery chooses the
        // target root from this record even if Publish never ran in memory.
        bool ManifestCommit()
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!PendingAt(State::ManifestPrepare) || !ValidateArtifacts(*m_pending) ||
                !AppendRecord(State::ManifestCommit, SerializeTransaction(*m_pending)))
                return false;
            m_state = State::ManifestCommit;
            return true;
        }

        bool Publish()
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!PendingAt(State::ManifestCommit)) return false;
            std::atomic_store(&m_current, std::make_shared<const Topology>(m_pending->target));
            std::atomic_store(&m_currentBKT, std::make_shared<const BKTGeneration>(m_pending->candidateBKT));
            if (!AppendRecord(State::Publish, SerializeTransaction(*m_pending))) return false;
            m_state = State::Publish;
            m_pending.reset();
            return true;
        }

        Topology CurrentTopology() const
        {
            const auto current = std::atomic_load(&m_current);
            return current == nullptr ? Topology{} : *current;
        }

        BKTGeneration CurrentBKTGeneration() const
        {
            const auto current = std::atomic_load(&m_currentBKT);
            return current == nullptr ? BKTGeneration{} : *current;
        }

        static bool Equivalent(const Topology& lhs, const Topology& rhs)
        {
            if (lhs.manifestVersion != rhs.manifestVersion || lhs.rootVersion != rhs.rootVersion ||
                lhs.routeToShard.size() != rhs.routeToShard.size())
                return false;
            for (size_t i = 0; i < lhs.routeToShard.size(); ++i)
                if (!(lhs.routeToShard[i] == rhs.routeToShard[i])) return false;
            return true;
        }

    private:
        static constexpr std::uint32_t kMagic = 0x53544d31; // STM1
        static constexpr std::uint8_t kVersion = 2;
        static constexpr size_t kHeaderBytes = 24;
        static constexpr std::uint64_t kMaxRecordBytes = 16 * 1024 * 1024;

        static void StoreLE32(char* output, std::uint32_t value)
        {
            for (int i = 0; i < 4; ++i) output[i] = static_cast<char>(value >> (i * 8));
        }

        static void StoreLE64(char* output, std::uint64_t value)
        {
            for (int i = 0; i < 8; ++i) output[i] = static_cast<char>(value >> (i * 8));
        }

        static std::uint32_t LoadLE32(const char* input)
        {
            std::uint32_t value = 0;
            for (int i = 0; i < 4; ++i) value |= static_cast<std::uint32_t>(static_cast<unsigned char>(input[i])) << (i * 8);
            return value;
        }

        static std::uint64_t LoadLE64(const char* input)
        {
            std::uint64_t value = 0;
            for (int i = 0; i < 8; ++i) value |= static_cast<std::uint64_t>(static_cast<unsigned char>(input[i])) << (i * 8);
            return value;
        }

        static void AppendRouteGeneration(std::string& bytes, const RouteGeneration& entry)
        {
            const size_t offset = bytes.size();
            bytes.resize(offset + 20);
            StoreLE64(bytes.data() + offset, static_cast<std::uint64_t>(static_cast<std::int64_t>(entry.routeID)));
            StoreLE64(bytes.data() + offset + 8, static_cast<std::uint64_t>(static_cast<std::int64_t>(entry.generation)));
            StoreLE32(bytes.data() + offset + 16, entry.shard);
        }

        static bool ReadRouteGeneration(const std::string& bytes, size_t& offset, RouteGeneration& entry)
        {
            if (offset + 20 > bytes.size()) return false;
            entry.routeID = static_cast<SizeType>(static_cast<std::int64_t>(LoadLE64(bytes.data() + offset)));
            entry.generation = static_cast<SizeType>(static_cast<std::int64_t>(LoadLE64(bytes.data() + offset + 8)));
            entry.shard = LoadLE32(bytes.data() + offset + 16);
            offset += 20;
            return true;
        }

        static std::string SerializeTopology(const Topology& topology)
        {
            std::string bytes(20, '\0');
            StoreLE64(bytes.data(), topology.manifestVersion);
            StoreLE64(bytes.data() + 8, topology.rootVersion);
            StoreLE32(bytes.data() + 16, static_cast<std::uint32_t>(topology.routeToShard.size()));
            for (const auto& entry : topology.routeToShard) AppendRouteGeneration(bytes, entry);
            return bytes;
        }

        static bool DeserializeTopology(const std::string& bytes, Topology& topology)
        {
            if (bytes.size() < 20) return false;
            topology.manifestVersion = LoadLE64(bytes.data());
            topology.rootVersion = LoadLE64(bytes.data() + 8);
            const auto count = LoadLE32(bytes.data() + 16);
            if (count > bytes.size() / 20) return false;
            size_t offset = 20;
            topology.routeToShard.clear();
            topology.routeToShard.reserve(count);
            for (std::uint32_t i = 0; i < count; ++i)
            {
                RouteGeneration entry;
                if (!ReadRouteGeneration(bytes, offset, entry)) return false;
                topology.routeToShard.emplace_back(entry);
            }
            return offset == bytes.size();
        }

        static std::string SerializeTransaction(const Transaction& transaction)
        {
            std::string bytes(52, '\0');
            StoreLE64(bytes.data(), transaction.transactionID);
            StoreLE64(bytes.data() + 8, transaction.parentManifestVersion);
            StoreLE64(bytes.data() + 16, transaction.parentRootVersion);
            StoreLE32(bytes.data() + 24, transaction.leftChildHash);
            StoreLE32(bytes.data() + 28, transaction.rightChildHash);
            StoreLE32(bytes.data() + 32, transaction.routingMetadataHash);
            StoreLE64(bytes.data() + 36, transaction.candidateBKT.generation);
            StoreLE64(bytes.data() + 44, transaction.candidateBKT.artifactHash);
            AppendRouteGeneration(bytes, transaction.source);
            AppendRouteGeneration(bytes, transaction.leftChild);
            AppendRouteGeneration(bytes, transaction.rightChild);
            bytes += SerializeTopology(transaction.target);
            return bytes;
        }

        static bool DeserializeTransaction(const std::string& bytes, Transaction& transaction)
        {
            if (bytes.size() < 132) return false;
            transaction.transactionID = LoadLE64(bytes.data());
            transaction.parentManifestVersion = LoadLE64(bytes.data() + 8);
            transaction.parentRootVersion = LoadLE64(bytes.data() + 16);
            transaction.leftChildHash = LoadLE32(bytes.data() + 24);
            transaction.rightChildHash = LoadLE32(bytes.data() + 28);
            transaction.routingMetadataHash = LoadLE32(bytes.data() + 32);
            transaction.candidateBKT.generation = LoadLE64(bytes.data() + 36);
            transaction.candidateBKT.artifactHash = LoadLE64(bytes.data() + 44);
            size_t offset = 52;
            if (!ReadRouteGeneration(bytes, offset, transaction.source) || !ReadRouteGeneration(bytes, offset, transaction.leftChild) ||
                !ReadRouteGeneration(bytes, offset, transaction.rightChild))
                return false;
            return DeserializeTopology(bytes.substr(offset), transaction.target);
        }

        static const RouteGeneration* FindRoute(const Topology& topology, SizeType routeID)
        {
            for (const auto& entry : topology.routeToShard)
                if (entry.routeID == routeID) return &entry;
            return nullptr;
        }

        static bool ValidateTopology(const Topology& topology)
        {
            if (topology.manifestVersion == 0 || topology.rootVersion == 0) return false;
            std::unordered_map<SizeType, bool> routes;
            for (const auto& entry : topology.routeToShard)
            {
                if (entry.routeID < 0 || entry.generation < 0 || !routes.emplace(entry.routeID, true).second) return false;
            }
            return true;
        }

        static bool ValidateTransactionShape(const Topology& parent, const Transaction& transaction)
        {
            if (transaction.transactionID == 0 || transaction.parentManifestVersion != parent.manifestVersion ||
                transaction.parentRootVersion != parent.rootVersion ||
                transaction.target.manifestVersion != parent.manifestVersion + 1 ||
                transaction.target.rootVersion != parent.rootVersion + 1 ||
                !ValidateTopology(transaction.target) ||
                transaction.source.routeID == transaction.leftChild.routeID || transaction.source.routeID == transaction.rightChild.routeID ||
                transaction.leftChild.routeID == transaction.rightChild.routeID)
                return false;
            const auto source = FindRoute(parent, transaction.source.routeID);
            if (source == nullptr || !(*source == transaction.source) || FindRoute(transaction.target, transaction.source.routeID) != nullptr)
                return false;
            if (transaction.target.routeToShard.size() != parent.routeToShard.size() + 1 ||
                FindRoute(transaction.target, transaction.leftChild.routeID) == nullptr ||
                FindRoute(transaction.target, transaction.rightChild.routeID) == nullptr ||
                !(*FindRoute(transaction.target, transaction.leftChild.routeID) == transaction.leftChild) ||
                !(*FindRoute(transaction.target, transaction.rightChild.routeID) == transaction.rightChild))
                return false;
            for (const auto& entry : parent.routeToShard)
            {
                if (entry.routeID == transaction.source.routeID) continue;
                const auto target = FindRoute(transaction.target, entry.routeID);
                if (target == nullptr || !(*target == entry)) return false;
            }
            return transaction.leftChildHash != 0 && transaction.rightChildHash != 0 && transaction.routingMetadataHash != 0 &&
                   transaction.candidateBKT.generation != 0;
        }

        static bool ValidatePreparedTransaction(const Topology& parent, const Transaction& transaction)
        {
            return ValidateTransactionShape(parent, transaction) && transaction.candidateBKT.artifactHash == 0;
        }

        static bool ValidatePutTransaction(const Topology& parent, const Transaction& transaction)
        {
            return ValidateTransactionShape(parent, transaction) && transaction.candidateBKT.artifactHash != 0;
        }

        static bool SameTransactionExceptBKTArtifact(const Transaction& previous, const Transaction& next)
        {
            auto normalized = previous;
            normalized.candidateBKT.artifactHash = next.candidateBKT.artifactHash;
            return SerializeTransaction(normalized) == SerializeTransaction(next);
        }

        bool AppendRecord(State state, const std::string& payload) const
        {
            std::ofstream output(m_journalPath, std::ios::binary | std::ios::app);
            if (!output.good()) return false;
            std::array<char, kHeaderBytes> header{};
            StoreLE32(header.data(), kMagic);
            header[4] = static_cast<char>(kVersion);
            header[5] = static_cast<char>(state);
            StoreLE64(header.data() + 8, static_cast<std::uint64_t>(payload.size()));
            std::string checksumInput(header.data(), 16);
            checksumInput += payload;
            StoreLE32(header.data() + 16, Hash(checksumInput));
            output.write(header.data(), static_cast<std::streamsize>(header.size()));
            output.write(payload.data(), static_cast<std::streamsize>(payload.size()));
            output.flush();
            if (!output.good()) return false;
            const int fd = open(m_journalPath.c_str(), O_RDONLY);
            if (fd < 0) return false;
            const bool synced = fsync(fd) == 0;
            close(fd);
            return synced;
        }

        std::string ArtifactPath(const Transaction& transaction, const char* name) const
        {
            return m_artifactDirectory + "/" + std::to_string(transaction.transactionID) + "." + name;
        }

        std::string BKTArtifactPath(const Transaction& transaction) const
        {
            return m_bktArtifactDirectory + "/" + std::to_string(transaction.transactionID) + "." +
                   std::to_string(transaction.candidateBKT.generation);
        }

        static bool WriteArtifact(const std::string& path, const std::string& bytes)
        {
            const int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd < 0) return false;
            size_t offset = 0;
            while (offset < bytes.size())
            {
                const auto written = write(fd, bytes.data() + offset, bytes.size() - offset);
                if (written <= 0)
                {
                    close(fd);
                    return false;
                }
                offset += static_cast<size_t>(written);
            }
            const bool synced = fsync(fd) == 0;
            close(fd);
            return synced && SyncDirectory(std::filesystem::path(path).parent_path().string());
        }

        static bool SyncDirectory(const std::string& path)
        {
            const int fd = open(path.c_str(), O_RDONLY | O_DIRECTORY);
            if (fd < 0) return false;
            const bool synced = fsync(fd) == 0;
            close(fd);
            return synced;
        }

        static bool ReadArtifactHash(const std::string& path, std::uint32_t expected)
        {
            std::ifstream input(path, std::ios::binary);
            if (!input.good()) return false;
            std::string bytes((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
            return input.good() || input.eof() ? Hash(bytes) == expected : false;
        }

        bool ValidateArtifacts(const Transaction& transaction) const
        {
            BKTQueryState bktCandidate;
            return ReadArtifactHash(ArtifactPath(transaction, "left"), transaction.leftChildHash) &&
                   ReadArtifactHash(ArtifactPath(transaction, "right"), transaction.rightChildHash) &&
                   ReadArtifactHash(ArtifactPath(transaction, "routing"), transaction.routingMetadataHash) &&
                   bktCandidate.Recover(BKTArtifactPath(transaction)) &&
                   bktCandidate.ArtifactHash() == transaction.candidateBKT.artifactHash;
        }

        bool PendingAt(State state) const { return m_pending.has_value() && m_state == state; }

        std::string m_directory;
        std::string m_journalPath;
        std::string m_artifactDirectory;
        std::string m_bktArtifactDirectory;
        mutable std::mutex m_writeLock;
        std::shared_ptr<const Topology> m_current;
        std::shared_ptr<const BKTGeneration> m_currentBKT;
        std::optional<Transaction> m_pending;
        State m_state = State::Bootstrap;
    };
}

#endif
