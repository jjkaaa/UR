// Copyright (c) Microsoft Corporation. All rights reserved.

#ifndef _SPTAG_SPANN_METADATASTATE_H_
#define _SPTAG_SPANN_METADATASTATE_H_

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

#include "inc/Core/MetadataSet.h"

namespace SPTAG::SPANN
{
    class MetadataState
    {
    public:
        bool Create(MetadataSet* source, std::string directory, SizeType blockSize,
                    SizeType capacity, std::uint64_t recordSize)
        {
            if (source == nullptr || !source->Available()) return false;
            std::error_code error;
            std::filesystem::create_directories(directory, error);
            if (error) return false;

            const auto metadata = (std::filesystem::path(directory) / kMetadataFile).string();
            const auto offsets = (std::filesystem::path(directory) / kOffsetsFile).string();
            if (source->SaveMetadata(metadata, offsets) != ErrorCode::Success || !SyncFile(metadata) ||
                !SyncFile(offsets) || !SyncDirectory(directory))
                return false;

            Manifest manifest{kVersion, 0, source->Count(), blockSize, capacity, recordSize};
            const auto hash = HashArtifacts(directory, manifest);
            if (hash == 0) return false;
            manifest.artifactHash = hash;
            if (!ValidateLocalArtifacts(directory, manifest.count) || !WriteManifest(directory, manifest))
                return false;

            m_directory = std::move(directory);
            m_manifest = manifest;
            m_artifactStamp = ArtifactStamp(m_directory);
            if (m_artifactStamp == 0) return false;
            return true;
        }

        bool CreateIncremental(MetadataSet* source, const MetadataState& base, std::string directory,
                               SizeType blockSize, SizeType capacity, std::uint64_t recordSize)
        {
            if (source == nullptr || !source->Available() || !base.Valid() ||
                source->Count() <= base.Count()) return false;
            std::error_code error;
            std::filesystem::create_directories(directory, error);
            if (error) return false;

            MemMetadataSet delta(blockSize, capacity, recordSize);
            for (SizeType id = base.Count(); id < source->Count(); ++id)
                delta.Add(source->GetMetadata(id));
            if (delta.Count() != source->Count() - base.Count()) return false;
            const auto metadata = (std::filesystem::path(directory) / kMetadataFile).string();
            const auto offsets = (std::filesystem::path(directory) / kOffsetsFile).string();
            if (delta.SaveMetadata(metadata, offsets) != ErrorCode::Success || !SyncFile(metadata) ||
                !SyncFile(offsets) || !SyncDirectory(directory))
                return false;

            Manifest manifest{kVersion, 0, source->Count(), blockSize, capacity, recordSize,
                              base.Directory(), base.ArtifactHash(), base.Count()};
            manifest.artifactHash = HashArtifacts(directory, manifest);
            if (manifest.artifactHash == 0) return false;
            if (!ValidateLocalArtifacts(directory, manifest.count - manifest.baseCount) ||
                !WriteManifest(directory, manifest))
                return false;
            m_directory = std::move(directory);
            m_manifest = std::move(manifest);
            m_artifactStamp = ArtifactStamp(m_directory);
            if (m_artifactStamp == 0) return false;
            return true;
        }

        bool Recover(std::string directory)
        {
            Manifest manifest;
            if (!ReadManifest(directory, manifest) || (manifest.version != 1 && manifest.version != kVersion) ||
                HashArtifacts(directory, manifest) != manifest.artifactHash)
                return false;
            if (!ValidateChain(directory, manifest)) return false;
            m_directory = std::move(directory);
            m_manifest = manifest;
            m_artifactStamp = ArtifactStamp(m_directory);
            if (m_artifactStamp == 0) return false;
            return true;
        }

        bool Valid() const { return !m_directory.empty() && m_manifest.artifactHash != 0; }
        SizeType Count() const { return m_manifest.count; }
        std::uint64_t ArtifactHash() const { return m_manifest.artifactHash; }
        const std::string& Directory() const { return m_directory; }
        bool Incremental() const { return !m_manifest.baseDirectory.empty(); }
        bool ArtifactIdentityUnchanged() const
        {
            return Valid() && m_artifactStamp != 0 && ArtifactStamp(m_directory) == m_artifactStamp &&
                   ValidateChain(m_directory, m_manifest);
        }

        std::unique_ptr<MetadataSet> LoadMutable() const
        {
            return Valid() ? Load(m_directory, m_manifest, 0) : nullptr;
        }

    private:
        struct Manifest
        {
            std::uint32_t version = 0;
            std::uint64_t artifactHash = 0;
            SizeType count = 0;
            SizeType blockSize = 0;
            SizeType capacity = 0;
            std::uint64_t recordSize = 0;
            std::string baseDirectory;
            std::uint64_t baseHash = 0;
            SizeType baseCount = 0;
        };

        static constexpr std::uint32_t kVersion = 2;
        static constexpr size_t kMaxIncrementalDepth = 1024;
        static constexpr const char* kManifestFile = "metadata_state.manifest";
        static constexpr const char* kMetadataFile = "metadata.bin";
        static constexpr const char* kOffsetsFile = "metadataIndex.bin";

        static bool ValidateLocalArtifacts(const std::string& directory, SizeType expectedCount)
        {
            if (expectedCount < 0) return false;
            const auto metadataPath = std::filesystem::path(directory) / kMetadataFile;
            const auto offsetsPath = std::filesystem::path(directory) / kOffsetsFile;
            std::error_code error;
            const auto metadataBytes = std::filesystem::file_size(metadataPath, error);
            if (error) return false;
            const auto offsetsBytes = std::filesystem::file_size(offsetsPath, error);
            if (error) return false;
            const auto expectedOffsetsBytes = sizeof(SizeType) +
                (static_cast<std::uint64_t>(expectedCount) + 1) * sizeof(std::uint64_t);
            if (offsetsBytes != expectedOffsetsBytes) return false;

            std::ifstream input(offsetsPath, std::ios::binary);
            SizeType storedCount = -1;
            input.read(reinterpret_cast<char*>(&storedCount), sizeof(storedCount));
            if (!input.good() || storedCount != expectedCount) return false;
            std::uint64_t previous = 0;
            for (SizeType index = 0; index <= expectedCount; ++index)
            {
                std::uint64_t offset = 0;
                input.read(reinterpret_cast<char*>(&offset), sizeof(offset));
                if (!input.good() || (index == 0 && offset != 0) || offset < previous ||
                    offset > metadataBytes)
                    return false;
                previous = offset;
            }
            return input.peek() == std::ifstream::traits_type::eof() && previous == metadataBytes;
        }

        static std::uint64_t ArtifactStamp(const std::string& directory)
        {
            std::uint64_t stamp = 1469598103934665603ULL;
            std::error_code error;
            for (const char* name : {kManifestFile, kMetadataFile, kOffsetsFile})
            {
                const auto path = std::filesystem::path(directory) / name;
                const auto bytes = std::filesystem::file_size(path, error);
                if (error) return 0;
                const auto modified = std::filesystem::last_write_time(path, error);
                if (error) return 0;
                HashBytes(stamp, name);
                HashBytes(stamp, std::to_string(bytes));
                HashBytes(stamp, std::to_string(modified.time_since_epoch().count()));
            }
            return stamp;
        }

        static bool ValidateChain(std::string directory, Manifest manifest)
        {
            for (size_t depth = 0; depth <= kMaxIncrementalDepth; ++depth)
            {
                if ((manifest.version != 1 && manifest.version != kVersion) ||
                    manifest.artifactHash == 0 || manifest.count < 0 || manifest.blockSize <= 0 ||
                    manifest.capacity < manifest.count || manifest.recordSize == 0 ||
                    HashArtifacts(directory, manifest) != manifest.artifactHash)
                    return false;
                const auto localCount = manifest.baseDirectory.empty()
                    ? manifest.count : manifest.count - manifest.baseCount;
                if (!ValidateLocalArtifacts(directory, localCount)) return false;
                if (manifest.baseDirectory.empty())
                    return manifest.baseHash == 0 && manifest.baseCount == 0;
                if (manifest.baseHash == 0 || manifest.baseCount < 0 ||
                    manifest.baseCount >= manifest.count || depth == kMaxIncrementalDepth)
                    return false;
                Manifest base;
                if (!ReadManifest(manifest.baseDirectory, base) ||
                    base.artifactHash != manifest.baseHash || base.count != manifest.baseCount)
                    return false;
                directory = manifest.baseDirectory;
                manifest = std::move(base);
            }
            return false;
        }

        static std::unique_ptr<MetadataSet> Load(const std::string& directory, const Manifest& manifest, size_t depth)
        {
            try
            {
                auto local = std::make_unique<MemMetadataSet>(
                    (std::filesystem::path(directory) / kMetadataFile).string(),
                    (std::filesystem::path(directory) / kOffsetsFile).string(),
                    manifest.blockSize, manifest.capacity, manifest.recordSize);
                if (!local->Available()) return nullptr;
                if (manifest.baseDirectory.empty()) return local;
                if (depth >= kMaxIncrementalDepth || manifest.baseHash == 0 || manifest.baseCount < 0 ||
                    manifest.baseCount >= manifest.count)
                    return nullptr;
                Manifest baseManifest;
                if (!ReadManifest(manifest.baseDirectory, baseManifest) ||
                    HashArtifacts(manifest.baseDirectory, baseManifest) != baseManifest.artifactHash ||
                    baseManifest.artifactHash != manifest.baseHash || baseManifest.count != manifest.baseCount)
                    return nullptr;
                auto restored = Load(manifest.baseDirectory, baseManifest, depth + 1);
                if (restored == nullptr || restored->Count() != manifest.baseCount) return nullptr;
                restored->AddBatch(*local);
                return restored->Count() == manifest.count ? std::move(restored) : nullptr;
            }
            catch (const std::exception&)
            {
                return nullptr;
            }
        }

        static bool SyncFile(const std::string& path)
        {
            const int fd = open(path.c_str(), O_RDONLY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced;
        }

        static bool SyncDirectory(const std::string& directory)
        {
            const int fd = open(directory.c_str(), O_RDONLY | O_DIRECTORY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced;
        }

        static void HashBytes(std::uint64_t& hash, const std::string& bytes)
        {
            for (const char byte : bytes)
            {
                hash ^= static_cast<unsigned char>(byte);
                hash *= 1099511628211ULL;
            }
        }

        static std::uint64_t HashArtifacts(const std::string& directory, const Manifest& manifest)
        {
            std::uint64_t hash = 1469598103934665603ULL;
            auto identity = std::to_string(manifest.version) + ":" + std::to_string(manifest.count) + ":" +
                            std::to_string(manifest.blockSize) + ":" + std::to_string(manifest.capacity) + ":" +
                            std::to_string(manifest.recordSize);
            if (manifest.version >= 2)
                identity += ":" + manifest.baseDirectory + ":" + std::to_string(manifest.baseHash) + ":" +
                            std::to_string(manifest.baseCount);
            HashBytes(hash, identity);
            for (const char* name : {kMetadataFile, kOffsetsFile})
            {
                HashBytes(hash, name);
                std::ifstream input(std::filesystem::path(directory) / name, std::ios::binary);
                if (!input.good()) return 0;
                std::vector<char> buffer(4096);
                while (input.good())
                {
                    input.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
                    for (std::streamsize i = 0; i < input.gcount(); ++i)
                    {
                        hash ^= static_cast<unsigned char>(buffer[static_cast<size_t>(i)]);
                        hash *= 1099511628211ULL;
                    }
                }
                if (!input.eof()) return 0;
            }
            return hash;
        }

        static bool WriteManifest(const std::string& directory, const Manifest& manifest)
        {
            const auto path = (std::filesystem::path(directory) / kManifestFile).string();
            std::ofstream output(path, std::ios::binary | std::ios::trunc);
            if (!output.good()) return false;
            output << "version=" << manifest.version << '\n'
                   << "artifact_hash=" << manifest.artifactHash << '\n'
                   << "count=" << manifest.count << '\n'
                   << "block_size=" << manifest.blockSize << '\n'
                   << "capacity=" << manifest.capacity << '\n'
                   << "record_size=" << manifest.recordSize << '\n'
                   << "base_directory=" << manifest.baseDirectory << '\n'
                   << "base_hash=" << manifest.baseHash << '\n'
                   << "base_count=" << manifest.baseCount << '\n';
            output.flush();
            output.close();
            if (!output.good() || !SyncFile(path) || !SyncDirectory(directory)) return false;
            const auto parent = std::filesystem::path(directory).parent_path();
            return parent.empty() || SyncDirectory(parent.string());
        }

        static bool ReadManifest(const std::string& directory, Manifest& manifest)
        {
            std::ifstream input(std::filesystem::path(directory) / kManifestFile, std::ios::binary);
            if (!input.good()) return false;
            std::string line;
            std::vector<std::string> values;
            while (std::getline(input, line))
            {
                const auto equals = line.find('=');
                if (equals == std::string::npos) return false;
                values.emplace_back(line.substr(equals + 1));
            }
            if (!input.eof() || (values.size() != 6 && values.size() != 9)) return false;
            try
            {
                manifest.version = static_cast<std::uint32_t>(std::stoul(values[0]));
                manifest.artifactHash = std::stoull(values[1]);
                manifest.count = static_cast<SizeType>(std::stoll(values[2]));
                manifest.blockSize = static_cast<SizeType>(std::stoll(values[3]));
                manifest.capacity = static_cast<SizeType>(std::stoll(values[4]));
                manifest.recordSize = std::stoull(values[5]);
                if (values.size() == 9)
                {
                    manifest.baseDirectory = values[6];
                    manifest.baseHash = std::stoull(values[7]);
                    manifest.baseCount = static_cast<SizeType>(std::stoll(values[8]));
                }
            }
            catch (const std::exception&)
            {
                return false;
            }
            return manifest.artifactHash != 0 && manifest.count >= 0 && manifest.blockSize > 0 &&
                   manifest.capacity >= manifest.count && manifest.recordSize > 0 &&
                   ((manifest.baseDirectory.empty() && manifest.baseHash == 0 && manifest.baseCount == 0) ||
                    (!manifest.baseDirectory.empty() && manifest.baseHash != 0 && manifest.baseCount >= 0 &&
                     manifest.baseCount < manifest.count));
        }

        std::string m_directory;
        Manifest m_manifest;
        std::uint64_t m_artifactStamp = 0;
    };
}

#endif
