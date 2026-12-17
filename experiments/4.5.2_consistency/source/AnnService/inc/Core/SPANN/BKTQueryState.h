// Copyright (c) Microsoft Corporation. All rights reserved.

#ifndef _SPTAG_SPANN_BKTQUERYSTATE_H_
#define _SPTAG_SPANN_BKTQUERYSTATE_H_

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

#include "inc/Core/VectorIndex.h"

namespace SPTAG::SPANN
{
    // An immutable, persisted BKT evaluator used by QueryRoot. Candidate split
    // generations still need manifest-bound construction and recovery before
    // they can participate in a topology transaction.
    class BKTQueryState
    {
    public:
        bool Create(const std::shared_ptr<VectorIndex>& source, std::string directory)
        {
            if (source == nullptr || source->GetIndexAlgoType() != IndexAlgoType::BKT || source->NeedRefine()) return false;

            std::error_code error;
            std::filesystem::create_directories(directory, error);
            if (error) return false;

            // SaveIndex may refine a source with excess deletes. Rejecting that case
            // above keeps snapshot construction observationally read-only.
            if (source->SaveIndex(directory) != ErrorCode::Success) return false;
            if (!SyncArtifacts(directory)) return false;

            std::shared_ptr<VectorIndex> evaluator;
            if (VectorIndex::LoadIndex(directory, evaluator) != ErrorCode::Success ||
                !Matches(source, evaluator))
                return false;

            const auto hash = HashArtifacts(directory);
            if (hash == 0 || !WriteManifest(directory, *evaluator, hash)) return false;

            m_directory = std::move(directory);
            m_artifactHash = hash;
            m_artifactStamp = ArtifactStamp(m_directory);
            if (m_artifactStamp == 0) return false;
            m_evaluator = std::move(evaluator);
            return true;
        }

        bool Recover(std::string directory)
        {
            Manifest manifest;
            if (!ReadManifest(directory, manifest) || manifest.version != kVersion) return false;
            if (HashArtifacts(directory) != manifest.artifactHash) return false;

            std::shared_ptr<VectorIndex> evaluator;
            if (VectorIndex::LoadIndex(directory, evaluator) != ErrorCode::Success ||
                !Matches(manifest, evaluator))
                return false;

            m_directory = std::move(directory);
            m_artifactHash = manifest.artifactHash;
            m_artifactStamp = ArtifactStamp(m_directory);
            if (m_artifactStamp == 0) return false;
            m_evaluator = std::move(evaluator);
            return true;
        }

        bool Valid() const { return m_evaluator != nullptr; }
        std::shared_ptr<const VectorIndex> Evaluator() const { return m_evaluator; }
        std::uint64_t ArtifactHash() const { return m_artifactHash; }
        const std::string& Directory() const { return m_directory; }
        bool ArtifactIdentityUnchanged() const
        {
            return Valid() && m_artifactStamp != 0 && ArtifactStamp(m_directory) == m_artifactStamp;
        }

    private:
        struct Manifest
        {
            std::uint32_t version = 0;
            std::uint64_t artifactHash = 0;
            IndexAlgoType algo = IndexAlgoType::Undefined;
            VectorValueType valueType = VectorValueType::Undefined;
            DimensionType dimension = 0;
            SizeType samples = 0;
            SizeType deleted = 0;
            DistCalcMethod distance = DistCalcMethod::Undefined;
        };

        static constexpr std::uint32_t kVersion = 1;
        static constexpr const char* kManifestFile = "bkt_query_state.manifest";

        static bool Matches(const std::shared_ptr<VectorIndex>& source, const std::shared_ptr<VectorIndex>& candidate)
        {
            return source != nullptr && candidate != nullptr &&
                   source->GetIndexAlgoType() == IndexAlgoType::BKT &&
                   source->GetIndexAlgoType() == candidate->GetIndexAlgoType() &&
                   source->GetVectorValueType() == candidate->GetVectorValueType() &&
                   source->GetFeatureDim() == candidate->GetFeatureDim() &&
                   source->GetNumSamples() == candidate->GetNumSamples() &&
                   source->GetNumDeleted() == candidate->GetNumDeleted() &&
                   source->GetDistCalcMethod() == candidate->GetDistCalcMethod();
        }

        static bool Matches(const Manifest& manifest, const std::shared_ptr<VectorIndex>& candidate)
        {
            return candidate != nullptr && manifest.algo == IndexAlgoType::BKT &&
                   candidate->GetIndexAlgoType() == manifest.algo &&
                   candidate->GetVectorValueType() == manifest.valueType &&
                   candidate->GetFeatureDim() == manifest.dimension &&
                   candidate->GetNumSamples() == manifest.samples &&
                   candidate->GetNumDeleted() == manifest.deleted &&
                   candidate->GetDistCalcMethod() == manifest.distance;
        }

        static std::uint64_t HashArtifacts(const std::string& directory)
        {
            std::error_code error;
            if (!std::filesystem::is_directory(directory, error) || error) return 0;

            std::vector<std::filesystem::path> files;
            for (const auto& entry : std::filesystem::recursive_directory_iterator(directory, error))
            {
                if (error || !entry.is_regular_file() || entry.path().filename() == kManifestFile) continue;
                files.emplace_back(std::filesystem::relative(entry.path(), directory, error));
                if (error) return 0;
            }
            std::sort(files.begin(), files.end());

            std::uint64_t hash = 1469598103934665603ULL;
            for (const auto& relative : files)
            {
                HashBytes(hash, relative.generic_string());
                std::ifstream input(std::filesystem::path(directory) / relative, std::ios::binary);
                if (!input.good()) return 0;
                std::vector<char> buffer(4096);
                while (input.good())
                {
                    input.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
                    HashBytes(hash, std::string(buffer.data(), static_cast<size_t>(input.gcount())));
                }
                if (!input.eof()) return 0;
            }
            return files.empty() ? 0 : hash;
        }

        static std::uint64_t ArtifactStamp(const std::string& directory)
        {
            std::error_code error;
            if (!std::filesystem::is_directory(directory, error) || error) return 0;
            std::vector<std::filesystem::path> files;
            for (const auto& entry : std::filesystem::recursive_directory_iterator(directory, error))
            {
                if (error || !entry.is_regular_file()) continue;
                files.emplace_back(std::filesystem::relative(entry.path(), directory, error));
                if (error) return 0;
            }
            std::sort(files.begin(), files.end());
            std::uint64_t stamp = 1469598103934665603ULL;
            for (const auto& relative : files)
            {
                const auto path = std::filesystem::path(directory) / relative;
                const auto bytes = std::filesystem::file_size(path, error);
                if (error) return 0;
                const auto modified = std::filesystem::last_write_time(path, error);
                if (error) return 0;
                HashBytes(stamp, relative.generic_string());
                HashBytes(stamp, std::to_string(bytes));
                HashBytes(stamp, std::to_string(modified.time_since_epoch().count()));
            }
            return files.empty() ? 0 : stamp;
        }

        static void HashBytes(std::uint64_t& hash, const std::string& bytes)
        {
            for (const auto byte : bytes)
            {
                hash ^= static_cast<unsigned char>(byte);
                hash *= 1099511628211ULL;
            }
        }

        static bool WriteManifest(const std::string& directory, const VectorIndex& evaluator, std::uint64_t hash)
        {
            const auto path = std::filesystem::path(directory) / kManifestFile;
            std::ofstream output(path, std::ios::binary | std::ios::trunc);
            if (!output.good()) return false;
            output << "version=" << kVersion << '\n'
                   << "artifact_hash=" << hash << '\n'
                   << "algo=" << static_cast<int>(evaluator.GetIndexAlgoType()) << '\n'
                   << "value_type=" << static_cast<int>(evaluator.GetVectorValueType()) << '\n'
                   << "dimension=" << evaluator.GetFeatureDim() << '\n'
                   << "samples=" << evaluator.GetNumSamples() << '\n'
                   << "deleted=" << evaluator.GetNumDeleted() << '\n'
                   << "distance=" << static_cast<int>(evaluator.GetDistCalcMethod()) << '\n';
            output.flush();
            output.close();
            if (!output.good()) return false;

            const int fd = open(path.c_str(), O_RDONLY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced && SyncDirectory(directory);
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
            if (!input.eof() || values.size() != 8) return false;
            try
            {
                manifest.version = static_cast<std::uint32_t>(std::stoul(values[0]));
                manifest.artifactHash = std::stoull(values[1]);
                manifest.algo = static_cast<IndexAlgoType>(std::stoi(values[2]));
                manifest.valueType = static_cast<VectorValueType>(std::stoi(values[3]));
                manifest.dimension = static_cast<DimensionType>(std::stoi(values[4]));
                manifest.samples = static_cast<SizeType>(std::stoi(values[5]));
                manifest.deleted = static_cast<SizeType>(std::stoi(values[6]));
                manifest.distance = static_cast<DistCalcMethod>(std::stoi(values[7]));
            }
            catch (const std::exception&)
            {
                return false;
            }
            return true;
        }

        static bool SyncDirectory(const std::string& directory)
        {
            const int fd = open(directory.c_str(), O_RDONLY | O_DIRECTORY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced;
        }

        static bool SyncArtifacts(const std::string& directory)
        {
            std::error_code error;
            std::vector<std::filesystem::path> directories;
            directories.emplace_back(directory);
            for (const auto& entry : std::filesystem::recursive_directory_iterator(directory, error))
            {
                if (error) return false;
                if (entry.is_directory())
                {
                    directories.emplace_back(entry.path());
                    continue;
                }
                if (!entry.is_regular_file()) continue;
                const int fd = open(entry.path().c_str(), O_RDONLY);
                if (fd < 0) return false;
                const bool fsynced = fsync(fd) == 0;
                const bool synced = (close(fd) == 0) && fsynced;
                if (!synced) return false;
            }
            std::sort(directories.begin(), directories.end(),
                      [](const auto& left, const auto& right) { return left.native().size() > right.native().size(); });
            for (const auto& path : directories)
                if (!SyncDirectory(path.string())) return false;
            const auto parent = std::filesystem::path(directory).parent_path();
            if (!parent.empty() && !SyncDirectory(parent.string())) return false;
            return true;
        }

        std::string m_directory;
        std::uint64_t m_artifactHash = 0;
        std::uint64_t m_artifactStamp = 0;
        std::shared_ptr<const VectorIndex> m_evaluator;
    };
}

#endif
