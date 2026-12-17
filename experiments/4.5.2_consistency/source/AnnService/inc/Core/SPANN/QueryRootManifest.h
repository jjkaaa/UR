#include "Evidence984.h"
extern "C" int u1_tail_close_fault(const char*) __attribute__((weak));
extern "C" int u1_manifest_commit_report_error() __attribute__((weak));
// Copyright (c) Microsoft Corporation. All rights reserved.

#ifndef _SPTAG_SPANN_QUERYROOTMANIFEST_H_
#define _SPTAG_SPANN_QUERYROOTMANIFEST_H_

#include "ControlPlaneTelemetry.h"
#include "UpdateCommitCoordinator.h"

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <unordered_set>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

extern "C" void u1_cp_memory_phase(const char*,std::uint64_t,std::uint64_t) __attribute__((weak));
extern "C" void u1_cp_read_phase(const char*,const char*,std::uint64_t,std::uint64_t) __attribute__((weak));
extern "C" void smallcp_observe_read(const char*, std::uint64_t, std::uint64_t, const std::uint64_t*, const std::uint64_t*);

namespace SPTAG::SPANN
{
    struct ResumeConsistencyResult
    {
        enum class Status : std::uint8_t
        {
            Consistent,
            RepairNeeded,
            AuthorityUnavailable,
        };

        Status status = Status::AuthorityUnavailable;
        bool consistent = false;
        std::uint64_t authoritative = 0;
        std::int64_t segmentDelta = 0;
        std::int64_t mappingDelta = 0;
        bool repairNeeded = false;
    };

    inline std::int64_t ResumeConsistencyDelta(std::uint64_t value, std::uint64_t authoritative)
    {
        constexpr auto maximum = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
        if (value >= authoritative)
        {
            const auto difference = value - authoritative;
            return difference > maximum ? std::numeric_limits<std::int64_t>::max()
                                        : static_cast<std::int64_t>(difference);
        }
        const auto difference = authoritative - value;
        return difference > maximum ? std::numeric_limits<std::int64_t>::min()
                                    : -static_cast<std::int64_t>(difference);
    }

    inline ResumeConsistencyResult EvaluateResumeConsistency(
        std::uint64_t queryRootSampleCount,
        std::uint64_t segmentStateCompleted,
        std::uint64_t mappingValidRecords)
    {
        if (queryRootSampleCount == 0)
            return ResumeConsistencyResult{
                ResumeConsistencyResult::Status::AuthorityUnavailable,
                false,
                0,
                ResumeConsistencyDelta(segmentStateCompleted, 0),
                ResumeConsistencyDelta(mappingValidRecords, 0),
                false};
        const bool consistent = queryRootSampleCount == segmentStateCompleted &&
                                queryRootSampleCount == mappingValidRecords;
        return ResumeConsistencyResult{
            consistent ? ResumeConsistencyResult::Status::Consistent
                       : ResumeConsistencyResult::Status::RepairNeeded,
            consistent,
            queryRootSampleCount,
            ResumeConsistencyDelta(segmentStateCompleted, queryRootSampleCount),
            ResumeConsistencyDelta(mappingValidRecords, queryRootSampleCount),
            !consistent};
    }

    // The durable publication boundary for a complete query root. The actual BKT,
    // routing, translation, posting, block-delta, and visibility serializers are
    // supplied by the caller; this class makes their generation identity atomic.
    class QueryRootManifest
    {
    public:
        struct Descriptor
        {
            struct RequestDecision
            {
                // Until the real append coordinator is integrated, requestID,
                // batchID, and transactionID are QueryRoot-scoped durable
                // identities derived from rootVersion. They are deliberately not
                // presented as client request identities.
                std::uint64_t requestID = 0, batchID = 0, transactionID = 0;
                std::uint64_t updateCount = 0, firstVID = 0, lastVID = 0;
                // Logical recovery cursors: main is committed next VID/sample
                // count; posting is the last durable block-delta batch included
                // by this root. Neither is a FILEIO physical truncation position.
                std::uint64_t mainStorageHighWater = 0, postingStorageHighWater = 0;
                std::uint64_t sampleCount = 0, mappingVersion = 0, visibilityVersion = 0;
                std::uint64_t storageTransactionID = 0, storageArtifactHash = 0;
                std::uint64_t artifactHash = 0;
                std::uint64_t parentRootVersion = 0, candidateRootVersion = 0;
                // v4 durable compaction identity.  These fields bind a manifest
                // root to a DecisionLog record across restart; zero means an
                // older manifest with no compaction decision binding.
                std::uint64_t compactionDecisionID = 0, compactionTransactionID = 0;
                std::uint64_t compactionRouteID = 0, compactionFirstSequence = 0;
                std::uint64_t compactionLastSequence = 0, compactionRecordCount = 0;
                // Coordinator v3 binds every accepted request to this single
                // ManifestCommit without adding a second decision journal.
                std::uint64_t firstRequestID = 0, lastRequestID = 0;
                std::uint64_t requestCount = 0, requestTableHash = 0;
                std::vector<UpdateRequestDecisionEntry> requests;

                bool operator==(const RequestDecision& other) const
                {
                    return requestID == other.requestID && batchID == other.batchID &&
                           transactionID == other.transactionID && updateCount == other.updateCount &&
                           firstVID == other.firstVID && lastVID == other.lastVID &&
                           mainStorageHighWater == other.mainStorageHighWater &&
                           postingStorageHighWater == other.postingStorageHighWater &&
                           sampleCount == other.sampleCount && mappingVersion == other.mappingVersion &&
                           visibilityVersion == other.visibilityVersion &&
                           storageTransactionID == other.storageTransactionID &&
                           storageArtifactHash == other.storageArtifactHash && artifactHash == other.artifactHash &&
                           parentRootVersion == other.parentRootVersion && candidateRootVersion == other.candidateRootVersion &&
                           compactionDecisionID == other.compactionDecisionID &&
                           compactionTransactionID == other.compactionTransactionID &&
                           compactionRouteID == other.compactionRouteID &&
                           compactionFirstSequence == other.compactionFirstSequence &&
                           compactionLastSequence == other.compactionLastSequence &&
                           compactionRecordCount == other.compactionRecordCount &&
                           firstRequestID == other.firstRequestID && lastRequestID == other.lastRequestID &&
                           requestCount == other.requestCount && requestTableHash == other.requestTableHash &&
                           requests == other.requests;
                }

                bool Present() const { return transactionID != 0; }

                // Stable segment identity derived exclusively from fields already
                // covered by the durable decision.  Keeping this derived avoids a
                // second on-disk format while binding the segment boundary to the
                // append decision.
                std::uint64_t SegmentIdentity() const
                {
                    std::array<std::uint64_t, 5> values = {
                        batchID, firstVID, lastVID, updateCount, mainStorageHighWater};
                    std::uint64_t hash = 1469598103934665603ULL;
                    for (const auto value : values)
                        for (size_t byte = 0; byte < sizeof(value); ++byte)
                        {
                            hash ^= static_cast<unsigned char>((value >> (byte * 8)) & 0xff);
                            hash *= 1099511628211ULL;
                        }
                    return hash;
                }
            };

            std::uint64_t rootVersion = 0;
            std::uint64_t parentRootVersion = 0;
            std::uint64_t bktGeneration = 0, bktHash = 0;
            std::uint64_t routingHash = 0, translationHash = 0, postingHash = 0;
            std::uint64_t blockDeltaHash = 0, visibilityHash = 0;
            RequestDecision requestDecision;

            bool operator==(const Descriptor& other) const
            {
                return rootVersion == other.rootVersion && parentRootVersion == other.parentRootVersion &&
                       bktGeneration == other.bktGeneration && bktHash == other.bktHash &&
                       routingHash == other.routingHash && translationHash == other.translationHash && postingHash == other.postingHash &&
                       blockDeltaHash == other.blockDeltaHash && visibilityHash == other.visibilityHash &&
                       requestDecision == other.requestDecision;
            }
        };

        struct Artifacts
        {
            std::string bkt;
            std::string routing;
            std::string translation;
            std::string posting;
            std::string blockDelta;
            std::string visibility;

            bool operator==(const Artifacts& other) const
            {
                return bkt == other.bkt && routing == other.routing && translation == other.translation &&
                       posting == other.posting && blockDelta == other.blockDelta && visibility == other.visibility;
            }
        };

        enum class State : std::uint8_t
        {
            Bootstrap = 1,
            Prepare = 2,
            Put = 3,
            ManifestPrepare = 4,
            ManifestCommit = 5,
            Publish = 6,
            ReplayAnchor = 7,
        };
        using CommitValidator = std::function<bool(const Descriptor&, const Artifacts&)>;

        explicit QueryRootManifest(std::string directory,
                                   std::function<bool(std::uint64_t)> reserve = {},
                                   std::function<void(std::uint64_t)> release = {})
            : m_directory(std::move(directory)), m_journalPath(m_directory + "/query_root.journal"),
              m_reserve(std::move(reserve)), m_release(std::move(release))
        {
        }

        static std::uint64_t Hash(const std::string& bytes)
        {
            std::uint64_t value = 1469598103934665603ULL;
            for (const auto byte : bytes)
            {
                value ^= static_cast<unsigned char>(byte);
                value *= 1099511628211ULL;
            }
            return value;
        }

        static Descriptor Describe(std::uint64_t rootVersion, std::uint64_t bktGeneration, const Artifacts& artifacts,
                                   std::uint64_t parentRootVersion,
                                   const Descriptor::RequestDecision& requestDecision)
        {
            Descriptor descriptor;
            descriptor.rootVersion = rootVersion;
            descriptor.parentRootVersion = parentRootVersion;
            descriptor.bktGeneration = bktGeneration;
            descriptor.bktHash = Hash(artifacts.bkt);
            descriptor.routingHash = Hash(artifacts.routing);
            descriptor.translationHash = Hash(artifacts.translation);
            descriptor.postingHash = Hash(artifacts.posting);
            descriptor.blockDeltaHash = Hash(artifacts.blockDelta);
            descriptor.visibilityHash = Hash(artifacts.visibility);
            descriptor.requestDecision = requestDecision;
            return descriptor;
        }

        static Descriptor Describe(std::uint64_t rootVersion, std::uint64_t bktGeneration,
                                   const Artifacts& artifacts, std::uint64_t parentRootVersion = 0)
        {
            return Describe(rootVersion, bktGeneration, artifacts, parentRootVersion,
                            Descriptor::RequestDecision{});
        }

        static std::uint64_t ArtifactSetHash(const Descriptor& descriptor)
        {
            std::string bytes(6 * sizeof(std::uint64_t), '\0');
            const std::array<std::uint64_t, 6> values = {
                descriptor.bktHash, descriptor.routingHash, descriptor.translationHash,
                descriptor.postingHash, descriptor.blockDeltaHash, descriptor.visibilityHash};
            for (size_t i = 0; i < values.size(); ++i) StoreLE64(bytes.data() + i * 8, values[i]);
            return Hash(bytes);
        }

        bool Initialize(const Descriptor& root, const Artifacts& artifacts)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!Complete(root) || root.parentRootVersion != 0 || !Matches(root, artifacts) || std::filesystem::exists(m_journalPath)) return false;
            std::error_code error;
            std::filesystem::create_directories(m_directory, error);
            if (error || !WriteArtifacts(root, artifacts) || !AppendRecord(State::Bootstrap, root)) return false;
            std::atomic_store(&m_current, std::make_shared<const Descriptor>(root));
            return true;
        }

        // Componentwise ablation helper. Artifacts are written with the same
        // durability routine but no journal decision is recorded; recovery must
        // therefore not treat this as a committed QueryRoot transaction.
        bool WriteArtifactsForComponentwiseTesting(const Descriptor& root, const Artifacts& artifacts)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            return Complete(root) && Matches(root, artifacts) && WriteArtifacts(root, artifacts);
        }

        bool Prepare(const Descriptor& candidate)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            const auto current = std::atomic_load(&m_current);
            if (current == nullptr || m_pending.has_value() || m_committed.has_value() ||
                candidate.rootVersion != current->rootVersion + 1 || candidate.parentRootVersion != current->rootVersion || !Complete(candidate) ||
                !AppendRecord(State::Prepare, candidate))
                return false;
            m_pending = candidate;
            m_state = State::Prepare;
            return true;
        }

        bool Put(const Artifacts& artifacts)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!PendingAt(State::Prepare) || !Matches(*m_pending, artifacts) ||
                !WriteArtifacts(*m_pending, artifacts) || !AppendRecord(State::Put, *m_pending))
                return false;
            m_state = State::Put;
            return true;
        }

        bool ManifestPrepare()
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!PendingAt(State::Put) || !AppendRecord(State::ManifestPrepare, *m_pending)) return false;
            m_state = State::ManifestPrepare;
            return true;
        }

        // A successful fsync of this record is the durable root linearization point.
        bool ManifestCommit(const CommitValidator& validator = {})
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            Artifacts artifacts;
            if (m_commitOutcomeUncertain || !PendingAt(State::ManifestPrepare) ||
                !ReadArtifacts(*m_pending, artifacts) || (validator && !validator(*m_pending, artifacts)))
                return false;
            // Once commit writing begins, a reported error does not prove absence on disk.
            m_commitOutcomeUncertain = true;
            if (!AppendRecord(State::ManifestCommit, *m_pending)) return false;
            m_commitOutcomeUncertain = false;
            m_committed = m_pending;
            m_pending.reset();
            m_state = State::ManifestCommit;
            return true;
        }

        bool CommitOutcomeUncertain() const
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            return m_commitOutcomeUncertain;
        }

        bool Publish()
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (!m_committed.has_value() || !AppendRecord(State::Publish, *m_committed)) return false;
            std::atomic_store(&m_current, std::make_shared<const Descriptor>(*m_committed));
            m_committed.reset();
            m_state = State::Publish;
            return true;
        }

        // Recovery never publishes a partially prepared candidate. A torn EOF record
        // is ignored, while a complete record with a bad checksum is corruption.
        bool Recover(Descriptor& root)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            std::ifstream input(m_journalPath, std::ios::binary);
            if (!input.good()) return false;

            Descriptor current{}, pending{}, committed{};
            bool bootstrapped = false, hasPending = false, hasCommitted = false;
            bool tornTail = false;
            std::uint64_t validBytes = 0;
            State pendingState = State::Bootstrap;
            while (true)
            {
                std::array<char, kHeaderBytes> header{};
                input.read(header.data(), static_cast<std::streamsize>(header.size()));
                const auto bytes = static_cast<size_t>(input.gcount());
                if (bytes == 0) break;
                if (bytes != header.size()) { tornTail = true; break; }
                if (LoadLE32(header.data()) != kMagic) return false;
                const auto version = static_cast<std::uint8_t>(header[4]);
                const auto state = static_cast<State>(static_cast<std::uint8_t>(header[5]));
                const auto payloadBytes = LoadLE64(header.data() + 8);
                if (!((version == kLegacyVersion && payloadBytes == kLegacyDescriptorBytes) ||
                      ((version == 2 || version == kDecisionVersion) &&
                       (payloadBytes == kLegacyDecisionDescriptorBytes || payloadBytes == kDecisionDescriptorBytes)) ||
                      ((version == kCoordinatorDecisionVersion || version == 2) &&
                       ((payloadBytes >= kCoordinatorDecisionBaseBytes &&
                         (payloadBytes - kCoordinatorDecisionBaseBytes) % kCoordinatorRequestEntryBytes == 0) ||
                        (payloadBytes >= kLegacyCoordinatorDecisionBaseBytes &&
                        (payloadBytes - kLegacyCoordinatorDecisionBaseBytes) % kCoordinatorRequestEntryBytes == 0))) ||
                      (version == kCompactionDecisionVersion &&
                       (payloadBytes == kDecisionDescriptorBytes + kCompactionDecisionBytes ||
                        (payloadBytes >= kCompactionCoordinatorDecisionBaseBytes &&
                         (payloadBytes - kCompactionCoordinatorDecisionBaseBytes) % kCoordinatorRequestEntryBytes == 0)))) )
                    return false;
                std::string payload(static_cast<size_t>(payloadBytes), '\0');
                input.read(payload.data(), static_cast<std::streamsize>(payload.size()));
                if (static_cast<size_t>(input.gcount()) != payload.size()) { tornTail = true; break; }
                std::string checksumInput(header.data(), 16);
                checksumInput.append(payload.data(), payload.size());
                if (LoadLE64(header.data() + 16) != Hash(checksumInput)) return false;
                Descriptor descriptor{};
                if (!DeserializeDescriptor(payload, descriptor)) return false;

                if (state == State::Bootstrap)
                {
                    if (bootstrapped || !Complete(descriptor) || descriptor.parentRootVersion != 0 ||
                        !ReadAndValidateArtifacts(descriptor)) return false;
                    current = descriptor;
                    bootstrapped = true;
                }
                else if (state == State::ReplayAnchor)
                {
                    if (bootstrapped || !Complete(descriptor) || !ReadAndValidateArtifacts(descriptor)) return false;
                    current = descriptor;
                    bootstrapped = true;
                }
                else if (state == State::Prepare)
                {
                    // A crash after ManifestCommit but before the advisory Publish
                    // record has already made current durable. The next transaction
                    // therefore starts from that recovered current root.
                    if (hasCommitted) hasCommitted = false;
                    if (!bootstrapped || hasPending || descriptor.rootVersion != current.rootVersion + 1 ||
                        descriptor.parentRootVersion != current.rootVersion || !Complete(descriptor))
                        return false;
                    pending = descriptor;
                    hasPending = true;
                    pendingState = state;
                }
                else if (state == State::Put)
                {
                    // Put artifacts are intentionally unreachable until commit. A
                    // damaged abandoned candidate must not prevent recovery of the
                    // last committed root.
                    if (!hasPending || pendingState != State::Prepare || !(pending == descriptor))
                        return false;
                    pendingState = state;
                }
                else if (state == State::ManifestPrepare)
                {
                    if (!hasPending || pendingState != State::Put || !(pending == descriptor)) return false;
                    pendingState = state;
                }
                else if (state == State::ManifestCommit)
                {
                    if (!hasPending || pendingState != State::ManifestPrepare || !(pending == descriptor) ||
                        !ReadAndValidateArtifacts(descriptor))
                        return false;
                    current = descriptor;
                    committed = descriptor;
                    hasPending = false;
                    hasCommitted = true;
                }
                else if (state == State::Publish)
                {
                    if (!hasCommitted || !(committed == descriptor)) return false;
                    hasCommitted = false;
                }
                else return false;
                validBytes += kHeaderBytes + payloadBytes;
            }
            if (!bootstrapped) return false;
            if (tornTail && !TruncateJournal(validBytes)) return false;
            std::atomic_store(&m_current, std::make_shared<const Descriptor>(current));
            m_pending.reset();
            m_committed.reset();
            m_state = State::Bootstrap;
            m_commitOutcomeUncertain = false;
            root = current;
            return true;
        }

        Descriptor Current() const
        {
            const auto current = std::atomic_load(&m_current);
            return current == nullptr ? Descriptor{} : *current;
        }

        bool ReadArtifacts(const Descriptor& descriptor, Artifacts& artifacts) const
        {
            if (!ReadArtifactsFromPath(ArtifactDirectory(descriptor), artifacts) || !Matches(descriptor, artifacts)) return false;
            return true;
        }

        const std::string& JournalPath() const { return m_journalPath; }

        // Replace transaction history with one durable replay anchor. The
        // descriptor keeps its authenticated parent-version lineage.
        bool CompactCurrent()
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            const auto current = std::atomic_load(&m_current);
            if (current == nullptr || m_pending.has_value() || m_committed.has_value()) return false;

            const auto temporary = m_journalPath + ".compact.tmp";
            if (!WriteRecord(temporary, State::ReplayAnchor, *current, false)) return false;
            if (std::rename(temporary.c_str(), m_journalPath.c_str()) != 0)
            {
                std::remove(temporary.c_str());
                return false;
            }
            return SyncDirectory(m_directory);
        }

    private:
        static constexpr std::uint32_t kMagic = 0x32524d51; // QMR2
        static constexpr std::uint8_t kLegacyVersion = 1;
        static constexpr std::uint8_t kDecisionVersion = 3;
        static constexpr std::uint8_t kCoordinatorDecisionVersion = 3;
        static constexpr std::uint8_t kCompactionDecisionVersion = 4;
        static constexpr size_t kHeaderBytes = 24;
        static constexpr size_t kLegacyDescriptorBytes = 72;
        static constexpr size_t kDecisionDescriptorBytes = 200;
        static constexpr size_t kCoordinatorDecisionBaseBytes = 232;
        static constexpr size_t kCompactionDecisionBytes = 48;
        static constexpr size_t kCompactionCoordinatorDecisionBaseBytes =
            kCoordinatorDecisionBaseBytes + kCompactionDecisionBytes;
        static constexpr size_t kLegacyDecisionDescriptorBytes = 184;
        static constexpr size_t kLegacyCoordinatorDecisionBaseBytes = 216;
        static constexpr size_t kCoordinatorRequestEntryBytes = 40;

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

        static std::string SerializeDescriptor(const Descriptor& descriptor)
        {
            const bool hasDecision = descriptor.requestDecision.Present();
            const bool coordinatorDecision = !descriptor.requestDecision.requests.empty();
            const bool compactionDecision = descriptor.requestDecision.compactionDecisionID != 0;
            std::string bytes(coordinatorDecision
                ? (compactionDecision ? kCompactionCoordinatorDecisionBaseBytes : kCoordinatorDecisionBaseBytes) +
                    descriptor.requestDecision.requests.size() * kCoordinatorRequestEntryBytes
                : compactionDecision ? kDecisionDescriptorBytes + kCompactionDecisionBytes
                : hasDecision ? kDecisionDescriptorBytes : kLegacyDescriptorBytes, '\0');
            const std::array<std::uint64_t, 9> values = {
                descriptor.rootVersion, descriptor.parentRootVersion, descriptor.bktGeneration, descriptor.bktHash,
                descriptor.routingHash, descriptor.translationHash, descriptor.postingHash, descriptor.blockDeltaHash,
                descriptor.visibilityHash};
            for (size_t i = 0; i < values.size(); ++i) StoreLE64(bytes.data() + i * 8, values[i]);
            if (hasDecision)
            {
                const auto& decision = descriptor.requestDecision;
                const std::array<std::uint64_t, 16> decisionValues = {
                    decision.requestID, decision.batchID, decision.transactionID, decision.updateCount,
                    decision.firstVID, decision.lastVID, decision.mainStorageHighWater,
                    decision.postingStorageHighWater, decision.sampleCount, decision.mappingVersion,
                    decision.visibilityVersion, decision.storageTransactionID,
                    decision.storageArtifactHash, decision.artifactHash,
                    decision.parentRootVersion, decision.candidateRootVersion};
                for (size_t i = 0; i < decisionValues.size(); ++i)
                    StoreLE64(bytes.data() + kLegacyDescriptorBytes + i * 8, decisionValues[i]);
                if (compactionDecision)
                {
                    const std::array<std::uint64_t, 6> compactionValues = {
                        decision.compactionDecisionID, decision.compactionTransactionID,
                        decision.compactionRouteID, decision.compactionFirstSequence,
                        decision.compactionLastSequence, decision.compactionRecordCount};
                    for (size_t i = 0; i < compactionValues.size(); ++i)
                        StoreLE64(bytes.data() + kDecisionDescriptorBytes + i * 8, compactionValues[i]);
                }
                if (coordinatorDecision)
                {
                    const std::array<std::uint64_t, 4> coordinatorValues = {
                        decision.firstRequestID, decision.lastRequestID,
                        decision.requestCount, decision.requestTableHash};
                    const size_t coordinatorOffset = compactionDecision
                        ? kDecisionDescriptorBytes + kCompactionDecisionBytes : kDecisionDescriptorBytes;
                    for (size_t i = 0; i < coordinatorValues.size(); ++i)
                        StoreLE64(bytes.data() + coordinatorOffset + i * 8, coordinatorValues[i]);
                    size_t at = compactionDecision ? kCompactionCoordinatorDecisionBaseBytes : kCoordinatorDecisionBaseBytes;
                    for (const auto& request : decision.requests)
                    {
                        const std::array<std::uint64_t, 5> requestValues = {
                            request.requestID, request.inputHash, request.updateCount,
                            request.firstVID, request.lastVID};
                        for (const auto value : requestValues)
                        {
                            StoreLE64(bytes.data() + at, value);
                            at += sizeof(std::uint64_t);
                        }
                    }
                }
            }
            return bytes;
        }

        static bool DeserializeDescriptor(const std::string& bytes, Descriptor& descriptor)
        {
            const bool compactionCoordinatorDecision = bytes.size() >= kCompactionCoordinatorDecisionBaseBytes &&
                (bytes.size() - kCompactionCoordinatorDecisionBaseBytes) % kCoordinatorRequestEntryBytes == 0;
            const bool coordinatorDecision = bytes.size() >= kCoordinatorDecisionBaseBytes &&
                (bytes.size() - kCoordinatorDecisionBaseBytes) % kCoordinatorRequestEntryBytes == 0;
            if (bytes.size() != kLegacyDescriptorBytes && bytes.size() != kDecisionDescriptorBytes &&
                bytes.size() != kDecisionDescriptorBytes + kCompactionDecisionBytes &&
                !coordinatorDecision && !compactionCoordinatorDecision) return false;
            descriptor.rootVersion = LoadLE64(bytes.data());
            descriptor.parentRootVersion = LoadLE64(bytes.data() + 8);
            descriptor.bktGeneration = LoadLE64(bytes.data() + 16);
            descriptor.bktHash = LoadLE64(bytes.data() + 24);
            descriptor.routingHash = LoadLE64(bytes.data() + 32);
            descriptor.translationHash = LoadLE64(bytes.data() + 40);
            descriptor.postingHash = LoadLE64(bytes.data() + 48);
            descriptor.blockDeltaHash = LoadLE64(bytes.data() + 56);
            descriptor.visibilityHash = LoadLE64(bytes.data() + 64);
            if (bytes.size() >= kLegacyDecisionDescriptorBytes)
            {
                auto* values = &descriptor.requestDecision;
                values->requestID = LoadLE64(bytes.data() + 72);
                values->batchID = LoadLE64(bytes.data() + 80);
                values->transactionID = LoadLE64(bytes.data() + 88);
                values->updateCount = LoadLE64(bytes.data() + 96);
                values->firstVID = LoadLE64(bytes.data() + 104);
                values->lastVID = LoadLE64(bytes.data() + 112);
                values->mainStorageHighWater = LoadLE64(bytes.data() + 120);
                values->postingStorageHighWater = LoadLE64(bytes.data() + 128);
                values->sampleCount = LoadLE64(bytes.data() + 136);
                values->mappingVersion = LoadLE64(bytes.data() + 144);
                values->visibilityVersion = LoadLE64(bytes.data() + 152);
                values->storageTransactionID = LoadLE64(bytes.data() + 160);
                values->storageArtifactHash = LoadLE64(bytes.data() + 168);
                values->artifactHash = LoadLE64(bytes.data() + 176);
                if (bytes.size() >= kDecisionDescriptorBytes)
                {
                    values->parentRootVersion = LoadLE64(bytes.data() + 184);
                    values->candidateRootVersion = LoadLE64(bytes.data() + 192);
                }
                const bool compactionDecision = bytes.size() == kDecisionDescriptorBytes + kCompactionDecisionBytes ||
                    compactionCoordinatorDecision;
                if (compactionDecision)
                {
                    values->compactionDecisionID = LoadLE64(bytes.data() + kDecisionDescriptorBytes);
                    values->compactionTransactionID = LoadLE64(bytes.data() + kDecisionDescriptorBytes + 8);
                    values->compactionRouteID = LoadLE64(bytes.data() + kDecisionDescriptorBytes + 16);
                    values->compactionFirstSequence = LoadLE64(bytes.data() + kDecisionDescriptorBytes + 24);
                    values->compactionLastSequence = LoadLE64(bytes.data() + kDecisionDescriptorBytes + 32);
                    values->compactionRecordCount = LoadLE64(bytes.data() + kDecisionDescriptorBytes + 40);
                }
                if (coordinatorDecision || compactionCoordinatorDecision)
                {
                    const size_t coordinatorOffset = compactionDecision
                        ? kDecisionDescriptorBytes + kCompactionDecisionBytes : kDecisionDescriptorBytes;
                    const size_t base = compactionDecision ? kCompactionCoordinatorDecisionBaseBytes : kCoordinatorDecisionBaseBytes;
                    values->firstRequestID = LoadLE64(bytes.data() + coordinatorOffset);
                    values->lastRequestID = LoadLE64(bytes.data() + coordinatorOffset + 8);
                    values->requestCount = LoadLE64(bytes.data() + coordinatorOffset + 16);
                    values->requestTableHash = LoadLE64(bytes.data() + coordinatorOffset + 24);
                    const auto entries = (bytes.size() - base) /
                                         kCoordinatorRequestEntryBytes;
                    values->requests.reserve(entries);
                    size_t at = base;
                    for (size_t index = 0; index < entries; ++index)
                    {
                        UpdateRequestDecisionEntry request;
                        request.requestID = LoadLE64(bytes.data() + at); at += 8;
                        request.inputHash = LoadLE64(bytes.data() + at); at += 8;
                        request.updateCount = LoadLE64(bytes.data() + at); at += 8;
                        request.firstVID = LoadLE64(bytes.data() + at); at += 8;
                        request.lastVID = LoadLE64(bytes.data() + at); at += 8;
                        values->requests.emplace_back(std::move(request));
                    }
                }
            }
            return true;
        }

        static bool ValidDecision(const Descriptor& descriptor)
        {
            const auto& decision = descriptor.requestDecision;
            if (!decision.Present()) return true;
            if (decision.requestID == 0 || decision.batchID == 0 ||
                decision.transactionID == 0 || decision.sampleCount == 0 ||
                (decision.mainStorageHighWater != 0 &&
                 decision.mainStorageHighWater != decision.sampleCount) ||
                decision.visibilityVersion != descriptor.rootVersion ||
                (decision.storageTransactionID == 0) != (decision.storageArtifactHash == 0) ||
                decision.artifactHash != ArtifactSetHash(descriptor))
                return false;
            const bool compactionPresent = decision.compactionDecisionID != 0;
            if (compactionPresent &&
                (decision.compactionTransactionID == 0 || decision.compactionRouteID == 0 ||
                 decision.compactionRecordCount == 0 ||
                 decision.compactionLastSequence < decision.compactionFirstSequence))
                return false;
            if (!compactionPresent &&
                (decision.compactionTransactionID != 0 || decision.compactionRouteID != 0 ||
                 decision.compactionFirstSequence != 0 || decision.compactionLastSequence != 0 ||
                 decision.compactionRecordCount != 0))
                return false;
            const bool rangeValid = decision.updateCount == 0
                ? decision.firstVID == 0 && decision.lastVID == 0
                : decision.lastVID >= decision.firstVID &&
                  decision.lastVID - decision.firstVID + 1 == decision.updateCount;
            if (!rangeValid) return false;
            if (decision.requests.empty())
                return decision.firstRequestID == 0 && decision.lastRequestID == 0 &&
                       decision.requestCount == 0 && decision.requestTableHash == 0;
            if (decision.requestCount != decision.requests.size() ||
                decision.firstRequestID != decision.requests.front().requestID ||
                decision.lastRequestID != decision.requests.back().requestID ||
                decision.requestID != decision.firstRequestID ||
                decision.requestTableHash != HashUpdateRequestDecisionTable(decision.requests))
                return false;
            std::uint64_t updates = 0;
            std::unordered_set<std::uint64_t> ids;
            std::uint64_t nextVID = decision.firstVID;
            for (const auto& request : decision.requests)
            {
                if (request.requestID == 0 || request.inputHash == 0 || request.updateCount == 0 ||
                    !ids.emplace(request.requestID).second || request.firstVID != nextVID ||
                    request.lastVID < request.firstVID ||
                    request.lastVID - request.firstVID + 1 != request.updateCount)
                    return false;
                updates += request.updateCount;
                nextVID = request.lastVID + 1;
            }
            return updates == decision.updateCount && nextVID - 1 == decision.lastVID;
        }

        static bool Complete(const Descriptor& descriptor)
        {
            return descriptor.rootVersion != 0 && descriptor.bktGeneration != 0 && descriptor.bktHash != 0 &&
                   descriptor.routingHash != 0 && descriptor.translationHash != 0 && descriptor.postingHash != 0 &&
                   descriptor.blockDeltaHash != 0 && descriptor.visibilityHash != 0 && ValidDecision(descriptor);
        }

        static bool Matches(const Descriptor& descriptor, const Artifacts& artifacts)
        {
            return descriptor == Describe(descriptor.rootVersion, descriptor.bktGeneration, artifacts,
                                          descriptor.parentRootVersion, descriptor.requestDecision);
        }

        bool PendingAt(State state) const { return m_pending.has_value() && m_state == state; }

        std::string ArtifactDirectory(const Descriptor& descriptor) const
        {
            return m_directory + "/roots/" + std::to_string(descriptor.rootVersion);
        }

        static const std::array<const char*, 6>& ArtifactNames()
        {
            static const std::array<const char*, 6> names = {"bkt", "routing", "translation", "posting", "block_delta", "visibility"};
            return names;
        }

        static std::array<const std::string*, 6> ArtifactValues(const Artifacts& artifacts)
        {
            return {&artifacts.bkt, &artifacts.routing, &artifacts.translation, &artifacts.posting, &artifacts.blockDelta, &artifacts.visibility};
        }

        bool WriteArtifacts(const Descriptor& descriptor, const Artifacts& artifacts) const
        {
            const auto telemetryStart = ControlPlaneTelemetry::Start();
            const auto directory = ArtifactDirectory(descriptor);
            std::error_code error;
            std::filesystem::create_directories(directory, error);
            if (error) return false;
            const auto names = ArtifactNames();
            const auto values = ArtifactValues(artifacts);
            for (size_t i = 0; i < names.size(); ++i)
            {
                const auto path = std::filesystem::path(directory) / names[i];
                std::ofstream output(path, std::ios::binary | std::ios::trunc);
                if (!output.good()) return false;
                if (::u1_evidence_partial_write && ::u1_evidence_partial_write(descriptor.rootVersion,names[i],values[i]->size()) && values[i]->size()>1) {
                    const auto half=values[i]->size()/2;
                    output.write(values[i]->data(),static_cast<std::streamsize>(half));output.flush();
                    if (::u1_evidence_artifact_half) ::u1_evidence_artifact_half(descriptor.rootVersion,names[i],half,values[i]->size());
                    output.write(values[i]->data()+half,static_cast<std::streamsize>(values[i]->size()-half));
                } else output.write(values[i]->data(), static_cast<std::streamsize>(values[i]->size()));
                output.flush();
                output.close();
                if (!output.good() || !SyncFile(path.string())) return false;
            }
            const bool success = SyncDirectory(directory) &&
                SyncDirectory((std::filesystem::path(m_directory) / "roots").string()) && SyncDirectory(m_directory) &&
                SyncDirectory(std::filesystem::path(m_directory).parent_path().empty() ? "." :
                              std::filesystem::path(m_directory).parent_path().string());
            if (success)
            {
                if (auto* record = ControlPlaneTelemetry::Active())
                {
                    const auto values = ArtifactValues(artifacts);
                    for (const auto* value : values) record->artifactBytes += value->size();
                    record->artifactFiles += values.size();
                    record->artifactWriteUs += ControlPlaneTelemetry::ElapsedUs(telemetryStart);
                }
            }
            return success;
        }

        static bool ReadArtifactsFromPath(const std::string& directory, Artifacts& artifacts)
        {
            const auto obs_begin = std::chrono::steady_clock::now();
            const auto names = ArtifactNames();
            for (size_t i = 0; i < names.size(); ++i)
            {
                std::ifstream input(std::filesystem::path(directory) / names[i], std::ios::binary | std::ios::ate);
                if (!input.good()) return false;
                if (::u1_cp_read_phase) ::u1_cp_read_phase("begin", names[i], 0, 0);
                const auto end = input.tellg();
                if (end < std::streampos(0) ||
                    static_cast<std::uintmax_t>(end) > static_cast<std::uintmax_t>(std::numeric_limits<std::streamsize>::max())) return false;
                std::string value;
                const auto bytes = static_cast<std::uintmax_t>(end);
                if (bytes > value.max_size()) return false;
                value.resize(static_cast<std::size_t>(bytes));
                input.seekg(0, std::ios::beg);
                if (!input.good()) return false;
                if (::u1_cp_read_phase) ::u1_cp_read_phase("allocated", names[i], value.size(), value.capacity());
                if (!value.empty())
                {
                    input.read(value.data(), static_cast<std::streamsize>(value.size()));
                    if (input.gcount() != static_cast<std::streamsize>(value.size()) || !input.good()) return false;
                }
                // Reject short reads and growth after sizing; retain Matches(),
                // the caller's full validation, commit order and retry gates.
                if (input.peek() != std::char_traits<char>::eof() || input.bad()) return false;
                if (::u1_cp_read_phase) ::u1_cp_read_phase("read_return", names[i], value.size(), value.capacity());
                switch (i)
                {
                case 0: artifacts.bkt = std::move(value); break;
                case 1: artifacts.routing = std::move(value); break;
                case 2: artifacts.translation = std::move(value); break;
                case 3: artifacts.posting = std::move(value); break;
                case 4: artifacts.blockDelta = std::move(value); break;
                case 5: artifacts.visibility = std::move(value); break;
                default: return false;
                }
            }
            const auto obs_end = std::chrono::steady_clock::now();
            std::uint64_t obs_sizes[6], obs_caps[6]; const auto obs_values = ArtifactValues(artifacts);
            for (std::size_t k=0;k<6;++k) { obs_sizes[k]=obs_values[k]->size(); obs_caps[k]=obs_values[k]->capacity(); }
            ::smallcp_observe_read(directory.c_str(),
                std::chrono::duration_cast<std::chrono::nanoseconds>(obs_begin.time_since_epoch()).count(),
                std::chrono::duration_cast<std::chrono::nanoseconds>(obs_end.time_since_epoch()).count(),obs_sizes,obs_caps);
            return true;
        }

        bool ReadAndValidateArtifacts(const Descriptor& descriptor) const
        {
            Artifacts artifacts;
            return ReadArtifacts(descriptor, artifacts);
        }

        bool AppendRecord(State state, const Descriptor& descriptor) const
        {
            return WriteRecord(m_journalPath, state, descriptor, true);
        }

        bool WriteRecord(const std::string& path, State state, const Descriptor& descriptor, bool append) const
        {
            const auto telemetryStart = ControlPlaneTelemetry::Start();
            const auto payload = SerializeDescriptor(descriptor);
            std::array<char, kHeaderBytes> header{};
            header[0] = static_cast<char>(kMagic);
            header[1] = static_cast<char>(kMagic >> 8);
            header[2] = static_cast<char>(kMagic >> 16);
            header[3] = static_cast<char>(kMagic >> 24);
            header[4] = static_cast<char>(descriptor.requestDecision.compactionDecisionID != 0
                ? kCompactionDecisionVersion
                : !descriptor.requestDecision.requests.empty() ? kCoordinatorDecisionVersion
                : descriptor.requestDecision.Present() ? kDecisionVersion : kLegacyVersion);
            header[5] = static_cast<char>(state);
            StoreLE64(header.data() + 8, payload.size());
            std::string checksumInput(header.data(), 16);
            checksumInput += payload;
            StoreLE64(header.data() + 16, Hash(checksumInput));
            const auto mode = std::ios::binary | (append ? std::ios::app : std::ios::trunc);
            const auto bytes = static_cast<std::uint64_t>(header.size() + payload.size());
            if (m_reserve && !m_reserve(bytes)) return false;
            std::ofstream output(path, mode);
            if (!output.good()) { if (m_release) m_release(bytes); return false; }
            output.write(header.data(), static_cast<std::streamsize>(header.size()));
            output.write(payload.data(), static_cast<std::streamsize>(payload.size()));
            output.flush();
            output.close();
            const bool synced = output.good() && SyncFile(path) && SyncDirectory(m_directory);
            const bool injected = state == State::ManifestCommit && ::u1_manifest_commit_report_error &&
                ::u1_manifest_commit_report_error() != 0;
            const bool success = synced && !injected;
            if (success)
            {
                if (auto* record = ControlPlaneTelemetry::Active())
                {
                    record->journalBytes += header.size() + payload.size();
                    ++record->journalRecords;
                    record->journalWriteUs += ControlPlaneTelemetry::ElapsedUs(telemetryStart);
                }
            }
            if (!success && m_release) {
                // Do not refund after a possibly partial write or failed sync.
            }
            return success;
        }

        bool TruncateJournal(std::uint64_t bytes) const
        {
            const int fd = open(m_journalPath.c_str(), O_WRONLY);
            if (fd < 0) return false;
            const bool truncated = ftruncate(fd, static_cast<off_t>(bytes)) == 0 && fsync(fd) == 0;
            const bool closed = close(fd) == 0;
            if (::u1_tail_close_fault && ::u1_tail_close_fault("manifest")) return false;
            return truncated && closed && SyncDirectory(m_directory);
        }

        static bool SyncFile(const std::string& path)
        {
            const auto telemetryStart = ControlPlaneTelemetry::Start();
            const int fd = open(path.c_str(), O_RDONLY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            if (auto* record = ControlPlaneTelemetry::Active())
            {
                ++record->fileFsyncCalls;
                record->fileFsyncUs += ControlPlaneTelemetry::ElapsedUs(telemetryStart);
            }
            return synced;
        }

        static bool SyncDirectory(const std::string& directory)
        {
            const auto telemetryStart = ControlPlaneTelemetry::Start();
            const int fd = open(directory.c_str(), O_RDONLY | O_DIRECTORY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            if (auto* record = ControlPlaneTelemetry::Active())
            {
                ++record->directoryFsyncCalls;
                record->directoryFsyncUs += ControlPlaneTelemetry::ElapsedUs(telemetryStart);
            }
            return synced;
        }

        std::string m_directory;
        std::string m_journalPath;
        std::function<bool(std::uint64_t)> m_reserve;
        std::function<void(std::uint64_t)> m_release;
        mutable std::mutex m_writeLock;
        std::shared_ptr<const Descriptor> m_current;
        std::optional<Descriptor> m_pending;
        std::optional<Descriptor> m_committed;
        State m_state = State::Bootstrap;
        bool m_commitOutcomeUncertain = false;
    };
}

#endif
