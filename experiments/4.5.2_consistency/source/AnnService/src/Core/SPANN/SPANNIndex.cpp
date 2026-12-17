extern "C" void u1_perf_codec_choice(unsigned long long,int) __attribute__((weak));
extern "C" void u1_protocol_audit_hook(const char*,unsigned long long,unsigned long long,unsigned long long) __attribute__((weak));
// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#include "inc/Core/SPANN/Index.h"
#include "inc/Helper/VectorSetReaders/MemoryReader.h"
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
#include "inc/Core/SPANN/ExtraStaticSearcher.h"
#include "inc/Core/SPANN/QueryRootCandidateCodec.h"
#include "inc/Core/SPANN/ControlPlaneTelemetry.h"
#include "inc/Core/SPANN/DecisionSchema.h"
#include <chrono>
#include <filesystem>
#include <fcntl.h>
#include <random>
#include <shared_mutex>
#include <unistd.h>

static inline void gate34dLog(const char* branch, int raw, const char* path)
{
    const char* v = std::getenv("SPTAG_GATE34D_LOAD_DIAGNOSTICS");
    if (v == nullptr || std::strcmp(v, "1") != 0) return;
    std::fprintf(stderr, "GATE34D_LOAD branch_id=%s raw=%d path=%s\n", branch, raw, path ? path : "unavailable");
    std::fflush(stderr);
}

#include "inc/Core/ResultIterator.h"
#include "inc/Core/SPANN/SPANNResultIterator.h"

#pragma warning(disable : 4242) // '=' : conversion from 'int' to 'short', possible loss of data
#pragma warning(disable : 4244) // '=' : conversion from 'int' to 'short', possible loss of data
#pragma warning(disable : 4127) // conditional expression is constant

namespace SPTAG
{
template <typename T> thread_local std::unique_ptr<T> COMMON::ThreadLocalWorkSpaceFactory<T>::m_workspace;
namespace SPANN
{
EdgeCompare Selection::g_edgeComparer;

namespace
{
bool QueryRootDiagnosticsEnabled()
{
    const char* value = std::getenv("SPTAG_QUERY_ROOT_DIAGNOSTICS");
    return value != nullptr && std::strcmp(value, "0") != 0 && std::strcmp(value, "false") != 0;
}

// Gate-53's test-only selection preserves the detached codec input by
// default.  It changes only the append codec representation; commit, manifest,
// validation, and acknowledgement paths remain identical.
bool QueryRootCodecReadViewEnabled()
{
    const char* value = std::getenv("SPTAG_QUERY_ROOT_CODEC_READ_VIEW");
    return value != nullptr && std::strcmp(value, "1") == 0;
}

std::pair<std::uint64_t, std::uint64_t> DirectoryUsage(const std::filesystem::path& directory)
{
    std::uint64_t files = 0;
    std::uint64_t bytes = 0;
    std::error_code error;
    if (!std::filesystem::exists(directory, error) || error) return {0, 0};
    std::filesystem::recursive_directory_iterator iterator(
        directory, std::filesystem::directory_options::skip_permission_denied, error);
    const std::filesystem::recursive_directory_iterator end;
    while (!error && iterator != end)
    {
        if (iterator->is_regular_file(error) && !error)
        {
            ++files;
            bytes += iterator->file_size(error);
        }
        if (error) break;
        iterator.increment(error);
    }
    return {files, bytes};
}

std::uint64_t FileSizeOrZero(const std::filesystem::path& path)
{
    std::error_code error;
    const auto bytes = std::filesystem::file_size(path, error);
    return error ? 0 : bytes;
}

bool SyncDirectory(const std::filesystem::path& directory)
{
    const int fd = open(directory.c_str(), O_RDONLY | O_DIRECTORY);
    if (fd < 0) return false;
    const bool synced = fsync(fd) == 0;
    close(fd);
    return synced;
}

struct ReclamationStats
{
    std::uint64_t generations = 0;
    std::uint64_t bytes = 0;
    std::uint64_t failures = 0;
};

bool HitQueryRootReclaimFailpoint(const char* stage)
{
    const char* failpoint = std::getenv("SPTAG_QUERY_ROOT_RECLAIM_FAILPOINT");
    if (failpoint == nullptr || std::strcmp(failpoint, stage) != 0) return false;
    SPTAGLIB_LOG(Helper::LogLevel::LL_Warning,
                 "QueryRoot generation reclamation stopped at %s failpoint.\n", stage);
    const char* crash = std::getenv("SPTAG_QUERY_ROOT_RECLAIM_CRASH");
    if (crash != nullptr && std::strcmp(crash, "0") != 0 && std::strcmp(crash, "false") != 0)
        _exit(86);
    return true;
}

bool ReclaimGenerationDirectory(const std::filesystem::path& base, const std::filesystem::path& keep,
                                ReclamationStats& stats, const char* afterDeleteStage,
                                const char* afterParentSyncStage)
{
    std::error_code error;
    if (!std::filesystem::is_directory(base, error) || error) return false;
    const auto normalizedBase = std::filesystem::absolute(base, error).lexically_normal();
    if (error) { ++stats.failures; return false; }
    const auto normalizedKeep = keep.empty() ? std::filesystem::path{} :
        std::filesystem::absolute(keep, error).lexically_normal();
    if (error || (!keep.empty() && normalizedKeep.parent_path() != normalizedBase))
    {
        ++stats.failures;
        return false;
    }

    for (std::filesystem::directory_iterator iterator(base, error), end; !error && iterator != end;
         iterator.increment(error))
    {
        const auto entry = std::filesystem::absolute(iterator->path(), error).lexically_normal();
        if (error) break;
        if (entry == normalizedKeep) continue;
        if (!iterator->is_directory(error) || error) { if (error) break; continue; }
        const auto usage = DirectoryUsage(entry);
        std::filesystem::remove_all(entry, error);
        if (error) { ++stats.failures; error.clear(); continue; }
        ++stats.generations;
        stats.bytes += usage.second;
    }
    if (error) ++stats.failures;
    if (HitQueryRootReclaimFailpoint(afterDeleteStage)) return true;
    if (!SyncDirectory(base)) ++stats.failures;
    return HitQueryRootReclaimFailpoint(afterParentSyncStage);
}
}

std::function<std::shared_ptr<Helper::DiskIO>(void)> f_createAsyncIO = []() -> std::shared_ptr<Helper::DiskIO> {
    return std::shared_ptr<Helper::DiskIO>(new Helper::AsyncFileIO());
};

template <typename T> bool Index<T>::CheckHeadIndexType()
{
    SPTAG::VectorValueType v1 = m_index->GetVectorValueType(), v2 = GetEnumValueType<T>();
    if (v1 != v2)
    {
        SPTAGLIB_LOG(
            Helper::LogLevel::LL_Error, "Head index and vectors don't have the same value types, which are %s %s\n",
            SPTAG::Helper::Convert::ConvertToString(v1).c_str(), SPTAG::Helper::Convert::ConvertToString(v2).c_str());
        if (!m_pQuantizer)
            return false;
    }
    return true;
}

template <typename T> void Index<T>::SetQuantizer(std::shared_ptr<SPTAG::COMMON::IQuantizer> quantizer)
{
    m_pQuantizer = quantizer;
    if (m_pQuantizer)
    {
        m_fComputeDistance = m_pQuantizer->DistanceCalcSelector<T>(m_options.m_distCalcMethod);
        m_iBaseSquare = (m_options.m_distCalcMethod == DistCalcMethod::Cosine)
                            ? m_pQuantizer->GetBase() * m_pQuantizer->GetBase()
                            : 1;
    }
    else
    {
        m_fComputeDistance = COMMON::DistanceCalcSelector<T>(m_options.m_distCalcMethod);
        m_iBaseSquare = (m_options.m_distCalcMethod == DistCalcMethod::Cosine)
                            ? COMMON::Utils::GetBase<std::uint8_t>() * COMMON::Utils::GetBase<std::uint8_t>()
                            : 1;
    }
    if (m_index)
    {
        m_index->SetQuantizer(quantizer);
    }
}

template <typename T> void Index<T>::SetMetadata(MetadataSet* p_new)
{
    if (m_recoveredQueryRootMetadata != nullptr)
    {
        std::unique_ptr<MetadataSet> legacy(p_new);
        VectorIndex::SetMetadata(m_recoveredQueryRootMetadata.release());
        return;
    }
    VectorIndex::SetMetadata(p_new);
}

template <typename T> ErrorCode Index<T>::LoadConfig(Helper::IniReader &p_reader)
{
    IndexAlgoType algoType = p_reader.GetParameter("Base", "IndexAlgoType", IndexAlgoType::Undefined);
    VectorValueType valueType = p_reader.GetParameter("Base", "ValueType", VectorValueType::Undefined);
    if ((m_index = CreateInstance(algoType, valueType)) == nullptr)
        return ErrorCode::FailedParseValue;
    const auto distanceMethod =
        p_reader.GetParameter("Base", "DistCalcMethod", DistCalcMethod::Undefined);
    if (distanceMethod != DistCalcMethod::Undefined &&
        m_index->SetParameter("DistCalcMethod",
                              Helper::Convert::ConvertToString(distanceMethod).c_str()) != ErrorCode::Success)
        return ErrorCode::FailedParseValue;

    std::string sections[] = {"Base", "SelectHead", "BuildHead", "BuildSSDIndex"};
    for (int i = 0; i < 4; i++)
    {
        auto parameters = p_reader.GetParameters(sections[i].c_str());
        for (auto iter = parameters.begin(); iter != parameters.end(); iter++)
        {
            SetParameter(iter->first.c_str(), iter->second.c_str(), sections[i].c_str());
        }
    }

    if (m_pQuantizer)
    {
        m_pQuantizer->SetEnableADC(m_options.m_enableADC);
    }

    return ErrorCode::Success;
}

template <typename T> ErrorCode Index<T>::LoadIndexDataFromMemory(const std::vector<ByteArray> &p_indexBlobs)
{
    /** Need to modify **/
    m_index->SetQuantizer(m_pQuantizer);
    if (!m_options.m_persistentBufferPath.empty() && !direxists(m_options.m_persistentBufferPath.c_str()))
        mkdir(m_options.m_persistentBufferPath.c_str());

    if (m_index->LoadIndexDataFromMemory(p_indexBlobs) != ErrorCode::Success)
        return ErrorCode::Fail;

    m_index->SetParameter("NumberOfThreads", std::to_string(m_options.m_iSSDNumberOfThreads));
    // m_index->SetParameter("MaxCheck", std::to_string(m_options.m_maxCheck));
    // m_index->SetParameter("HashTableExponent", std::to_string(m_options.m_hashExp));
    m_index->UpdateIndex();
    m_index->SetReady(true);

    if (m_options.m_storage == Storage::STATIC)
    {
        if (m_pQuantizer)
            m_extraSearcher.reset(new ExtraStaticSearcher<std::uint8_t>());
        else
            m_extraSearcher.reset(new ExtraStaticSearcher<T>());
    }
    else
    {
        if (m_pQuantizer)
            m_extraSearcher.reset(new ExtraDynamicSearcher<std::uint8_t>(m_options));
        else
            m_extraSearcher.reset(new ExtraDynamicSearcher<T>(m_options));
    }

    if (!m_extraSearcher->LoadIndex(m_options, m_versionMap, m_vectorTranslateMap, m_index))
        return ErrorCode::Fail;

    m_vectorTranslateMap.Initialize(m_index->GetNumSamples(), 1, m_index->m_iDataBlockSize, m_index->m_iDataCapacity,
                                    p_indexBlobs.back().Data(), false);

    if (!InitializeQueryRoot()) return ErrorCode::Fail;

    return ErrorCode::Success;
}

template <typename T>
ErrorCode Index<T>::LoadIndexData(const std::vector<std::shared_ptr<Helper::DiskIO>> &p_indexStreams)
{
    const bool gate34dDiag = [] { const char* v = std::getenv("SPTAG_GATE34D_LOAD_DIAGNOSTICS"); return v && std::strcmp(v, "1") == 0; }();
    auto gate34dLog = [&](const char* branch, int raw, const char* path) {
        if (!gate34dDiag) return;
        std::fprintf(stderr, "GATE34D_LOAD branch_id=%s raw=%d path=%s\n", branch, raw, path ? path : "unavailable");
        std::fflush(stderr);
    };
    gate34dLog("spann_loadindexdata_enter", 0, m_options.m_indexDirectory.c_str());
    m_index->SetQuantizer(m_pQuantizer);
    if (!m_options.m_persistentBufferPath.empty() && !direxists(m_options.m_persistentBufferPath.c_str()))
        mkdir(m_options.m_persistentBufferPath.c_str());

    auto headfiles = m_index->GetIndexFiles();
    if (m_options.m_recovery)
    {
        std::shared_ptr<std::vector<std::string>> files(new std::vector<std::string>);
        auto headfiles = m_index->GetIndexFiles();
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery: Loading another in-memory index\n");
        std::string filename = m_options.m_persistentBufferPath + FolderSep + m_options.m_headIndexFolder;
        for (auto file : *headfiles)
        {
            files->push_back(filename + FolderSep + file);
        }
        std::vector<std::shared_ptr<Helper::DiskIO>> handles;
        for (std::string &f : *files)
        {
            auto ptr = SPTAG::f_createIO();
            if (ptr == nullptr || !ptr->Initialize(f.c_str(), std::ios::binary | std::ios::in))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot open file %s!\n", f.c_str());
                ptr = nullptr;
            }
            handles.push_back(std::move(ptr));
        }
        if (m_index->LoadIndexData(handles) != ErrorCode::Success)
        {
            gate34dLog("head_index_load_fail", static_cast<int>(ErrorCode::Fail), filename.c_str());
            return ErrorCode::Fail;
        }
    }
    else if (m_index->LoadIndexData(p_indexStreams) != ErrorCode::Success)
    {
        gate34dLog("head_index_load_fail", static_cast<int>(ErrorCode::Fail), m_options.m_indexDirectory.c_str());
        return ErrorCode::Fail;
    }

    m_index->SetParameter("NumberOfThreads", std::to_string(m_options.m_iSSDNumberOfThreads));
    m_index->SetParameter("MaxCheck", std::to_string(m_options.m_maxCheck));
    m_index->SetParameter("HashTableExponent", std::to_string(m_options.m_hashExp));
    m_index->UpdateIndex();
    m_index->SetReady(true);

    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading headID map\n");
    m_vectorTranslateMap.Load(p_indexStreams[m_index->GetIndexFiles()->size()], m_index->m_iDataBlockSize,
                              m_index->m_iDataCapacity);

    std::string kvpath = m_options.m_indexDirectory + FolderSep + m_options.m_KVFile;
    std::string ssdmappingpath = m_options.m_indexDirectory + FolderSep + m_options.m_ssdMappingFile;
    if (m_options.m_recovery)
    {
        kvpath = m_options.m_persistentBufferPath + FolderSep + m_options.m_KVFile;
        ssdmappingpath = m_options.m_persistentBufferPath + FolderSep + m_options.m_ssdMappingFile;
    }

    if (m_options.m_storage == Storage::STATIC)
    {
        if (m_pQuantizer)
            m_extraSearcher.reset(new ExtraStaticSearcher<std::uint8_t>());
        else
            m_extraSearcher.reset(new ExtraStaticSearcher<T>());
    }
    else
    {
        if (m_pQuantizer)
            m_extraSearcher.reset(new ExtraDynamicSearcher<std::uint8_t>(m_options));
        else
            m_extraSearcher.reset(new ExtraDynamicSearcher<T>(m_options));
    }

    if (m_options.m_storage != Storage::STATIC && !m_extraSearcher->Available())
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Extrasearcher is not available and failed to initialize.\n");
        return ErrorCode::Fail;
    }

    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading storage\n");
    const bool extraLoadOk = m_extraSearcher->LoadIndex(m_options, m_versionMap, m_vectorTranslateMap, m_index);
    gate34dLog(extraLoadOk ? "extra_load_success" : "extra_load_fail", extraLoadOk ? 0 : static_cast<int>(ErrorCode::Fail), m_options.m_persistentBufferPath.c_str());
    if (!extraLoadOk) return ErrorCode::Fail;

    if ((m_options.m_storage != Storage::STATIC) && m_options.m_preReassign)
    {
        if (m_extraSearcher->RefineIndex(m_index) != ErrorCode::Success)
            return ErrorCode::Fail;
    }

    if (!InitializeQueryRoot()) return ErrorCode::Fail;

    return ErrorCode::Success;
}

template <typename T> bool Index<T>::InitializeQueryRoot()
{
    m_queryRoots.reset();
    if (!m_options.m_enableBlockDelta || m_extraSearcher == nullptr || m_index == nullptr) return true;

    const auto manifestPath = m_options.m_indexDirectory + FolderSep + "query_root.manifest";
    if (std::filesystem::exists(manifestPath))
    {
        auto manifest = std::make_unique<QueryRootManifest>(manifestPath,
            m_acceptanceBudget ? [b=m_acceptanceBudget](std::uint64_t n){ return b->reserve(n); } : std::function<bool(std::uint64_t)>{},
            m_acceptanceBudget ? [b=m_acceptanceBudget](std::uint64_t n){ b->release(n); } : std::function<void(std::uint64_t)>{});
        QueryRootManifest::Descriptor descriptor;
        QueryRootManifest::Artifacts artifacts;
        BlockDeltaDirectory verificationStorage;
        QueryRootDirectory::Candidate recovered;
        if (!manifest->Recover(descriptor)) { gate34dLog("manifest_recover_fail", 1, manifestPath.c_str()); SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot manifest recovery failed.\n"); return false; }
        if (!manifest->ReadArtifacts(descriptor, artifacts)) { gate34dLog("manifest_artifacts_fail", 1, manifestPath.c_str()); SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot manifest artifacts failed validation.\n"); return false; }
        if (!QueryRootCandidateCodec::Decode(descriptor, artifacts, verificationStorage, recovered,
                                             m_options.m_indexDirectory)) { gate34dLog("candidate_decode_fail", 1, m_options.m_indexDirectory.c_str()); SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot candidate decode failed.\n"); return false; }
        if (recovered.bktWriterState == nullptr || !recovered.bktWriterState->Valid() ||
            recovered.translation.size() != static_cast<size_t>(recovered.bktWriterState->Writer()->GetNumSamples()) ||
            recovered.versionVisibility.empty())
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot writer candidate is incomplete.\n");
            gate34dLog("writer_candidate_incomplete", 1, manifestPath.c_str());
            return false;
        }
        std::unique_ptr<MetadataSet> recoveredMetadata;
        if (recovered.metadataState != nullptr)
        {
            recoveredMetadata = recovered.metadataState->LoadMutable();
            if (recoveredMetadata == nullptr ||
                recoveredMetadata->Count() != static_cast<SizeType>(recovered.versionVisibility.size()))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot metadata recovery failed.\n");
                return false;
            }
        }
        else if (m_pMetadata != nullptr &&
                 m_pMetadata->Count() != static_cast<SizeType>(recovered.versionVisibility.size()))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Legacy metadata is not aligned with committed QueryRoot.\n");
            return false;
        }
        auto routes = verificationStorage.ExportCheckpoint(verificationStorage.AcquireSnapshot());
        std::unordered_set<SizeType> restoredRoutes;
        for (const auto& route : routes) restoredRoutes.emplace(route.routeID);
        for (const auto& routing : recovered.headRouting)
        {
            const auto metadata = recovered.postingMetadata.find(routing.second);
            if (metadata == recovered.postingMetadata.end()) return false;
            if (restoredRoutes.emplace(routing.second).second)
                routes.push_back({routing.second, metadata->second.physicalBaseKey, {}});
        }
        if (!m_extraSearcher->RestoreQueryRootStorageCandidate(routes)) { SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot storage restore failed.\n"); return false; }
        if (!m_extraSearcher->ExportQueryRootStorageCandidate(recovered.blockDelta)) return false;

        if (descriptor.requestDecision.Present())
        {
            const auto& decision = descriptor.requestDecision;
            if ((decision.mainStorageHighWater != 0 &&
                 decision.mainStorageHighWater != recovered.versionVisibility.size()) ||
                !m_extraSearcher->RestoreCommittedBlockDeltaBatchID(decision.postingStorageHighWater))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot storage high-water recovery failed.\n");
                return false;
            }
        }
        // A v4 manifest carries the immutable compaction identity which links
        // its committed candidate to the durable SPDI intent.  The manifest is
        // still the only visibility authority: SPDI merely authenticates the
        // storage that this already-committed descriptor is allowed to use.
        if (descriptor.requestDecision.compactionDecisionID != 0)
        {
            const auto& decision = descriptor.requestDecision;
            const std::string decisionID = "compaction-" + std::to_string(decision.compactionDecisionID);
            const std::string compactionTx = std::to_string(decision.compactionTransactionID);
            gate44::DecisionLog decisionLog(m_options.m_indexDirectory, m_acceptanceBudget.get());
            gate44::Record prepared{};
            gate44::Record committed{};
            gate44::Error decisionError = gate44::Error::None;
            if (!decisionLog.find(decisionID, compactionTx, &prepared, &committed, &decisionError) ||
                prepared.kind != gate44::Kind::Intent ||
                prepared.intent.route != decision.compactionRouteID ||
                prepared.intent.first != decision.compactionFirstSequence ||
                prepared.intent.last != decision.compactionLastSequence ||
                prepared.intent.count != decision.compactionRecordCount ||
                prepared.intent.artifact != std::to_string(recovered.storageArtifactHash))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot decision identity recovery failed.\n");
                return false;
            }
            const gate44::Binding expectedBinding{
                decisionID, compactionTx, std::to_string(recovered.storageTransactionID),
                std::to_string(recovered.storageArtifactHash),
                std::to_string(QueryRootManifest::ArtifactSetHash(descriptor)),
                static_cast<std::uint64_t>(descriptor.rootVersion)};
            if (committed.kind == gate44::Kind::Binding)
            {
                if (committed.binding.id != expectedBinding.id ||
                    committed.binding.compactionTx != expectedBinding.compactionTx ||
                    committed.binding.storageTx != expectedBinding.storageTx ||
                    committed.binding.storageHash != expectedBinding.storageHash ||
                    committed.binding.candidateArtifact != expectedBinding.candidateArtifact ||
                    committed.binding.root != expectedBinding.root)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot committed decision binding mismatch.\n");
                    return false;
                }
            }
            if (!decisionLog.appendBinding(expectedBinding, &decisionError))
            {
                // The manifest was already authenticated above.  This is the
                // only permitted prepared->committed reconciliation: exact
                // identity from an already committed manifest, never from a
                // prepared record alone.
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot decision binding reconciliation failed.\n");
                return false;
            }
        }
        if (!m_extraSearcher->ActivateQueryRootStorageTransaction(recovered.storageTransactionID, recovered.storageArtifactHash))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot staged storage activation failed.\n");
            return false;
        }
        BlockDeltaDirectory::Snapshot storageSnapshot;
        if (!m_extraSearcher->ExportQueryRootStorageCandidate(storageSnapshot) || !storageSnapshot.Valid()) { SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot storage snapshot export failed.\n"); return false; }
        recovered.blockDelta = storageSnapshot;
        m_index = recovered.bktWriterState->Writer();
        m_vectorTranslateMap.Initialize(static_cast<SizeType>(recovered.translation.size()), 1,
                                        m_options.m_datasetRowsInBlock, m_options.m_datasetCapacity);
        for (SizeType headID = 0; headID < static_cast<SizeType>(recovered.translation.size()); ++headID)
            *m_vectorTranslateMap[headID] = recovered.translation[static_cast<size_t>(headID)];
        m_versionMap.Initialize(static_cast<SizeType>(recovered.versionVisibility.size()),
                                m_options.m_datasetRowsInBlock, m_options.m_datasetCapacity);
        for (SizeType id = 0; id < static_cast<SizeType>(recovered.versionVisibility.size()); ++id)
        {
            const auto version = recovered.versionVisibility[static_cast<size_t>(id)];
            if (version == 0xfe) m_versionMap.Delete(id);
            else m_versionMap.SetVersion(id, version);
        }
        if (!m_extraSearcher->RestoreQueryRootWriterMetadata(recovered.postingMetadata))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot posting metadata recovery failed.\n");
            return false;
        }
        const auto storagePrefix = m_options.m_persistentBufferPath.empty()
                                       ? m_options.m_indexDirectory
                                       : m_options.m_persistentBufferPath;
        if (!m_extraSearcher->ReclaimUnreferencedQueryRootStorage(recovered.postingMetadata, storagePrefix))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                         "QueryRoot unreachable physical storage recovery failed.\n");
            return false;
        }
        if (!m_extraSearcher->ReclaimOrphanedQueryRootStorageReceipts(recovered.storageTransactionID,
                                                                      storagePrefix))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                         "QueryRoot orphaned storage receipt recovery failed.\n");
            return false;
        }
        m_recoveredQueryRootMetadata = std::move(recoveredMetadata);
        auto roots = std::make_shared<QueryRootDirectory>();
        if (!roots->InitializeRecovered(std::move(recovered))) { SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "QueryRoot recovered root validation failed.\n"); return false; }
        m_queryRootManifest = std::move(manifest);
        m_queryRoots = std::move(roots);
        m_pendingQueryRootCheckpoint.reset();
        m_pendingQueryRootCheckpointUnchanged = false;
        m_extraSearcher->SetQueryRoot(m_queryRoots);
        m_extraSearcher->SetQueryRootCommitRequester([this](
            const std::vector<SizeType>& changedRoutes,
            const std::shared_ptr<UpdateCommitBatchContext>& coordinatorBatch) {
            return changedRoutes.empty()
                ? CommitAndPublishQueryRoot(false, false, nullptr, coordinatorBatch)
                : CommitAndPublishQueryRoot(false, false, &changedRoutes, coordinatorBatch);
        });
        m_queryRootCommitState.store(QueryRootCommitState::Healthy, std::memory_order_release);
        m_queryRootCommitStage = QueryRootCommitStage::None;
        m_pendingQueryRootCandidate.reset();
        m_extraSearcher->SetQueryRootWriteAdmission([this] { return QueryRootWriteAdmissionOpen(); });
        return true;
    }

    QueryRootDirectory::Candidate candidate;
    candidate.topologyVersion = 1;
    candidate.headGeneration = 1;
    candidate.headIndex = m_index;
    auto bktQueryState = std::make_shared<BKTQueryState>();
    const auto stateDirectory = m_options.m_indexDirectory + FolderSep + "query_root_bkt" + FolderSep + "1";
    if (!bktQueryState->Create(m_index, stateDirectory)) return false;
    candidate.bktQueryState = std::move(bktQueryState);
    auto bktWriterState = std::make_shared<BKTWriterState>();
    if (!bktWriterState->Recover(stateDirectory)) return false;
    candidate.bktWriterState = std::move(bktWriterState);
    if (m_pMetadata != nullptr)
    {
        auto metadataState = std::make_shared<MetadataState>();
        const auto metadataDirectory = m_options.m_indexDirectory + FolderSep + "query_root_metadata" + FolderSep + "1";
        if (!metadataState->Create(m_pMetadata.get(), metadataDirectory, m_options.m_datasetRowsInBlock,
                                   m_options.m_datasetCapacity, m_iMetaRecordSize))
            return false;
        candidate.metadataState = std::move(metadataState);
    }
    candidate.translation.reserve(m_vectorTranslateMap.R());
    for (SizeType headID = 0; headID < m_vectorTranslateMap.R(); ++headID)
        candidate.translation.emplace_back(*m_vectorTranslateMap[headID]);
    for (SizeType headID = 0; headID < m_index->GetNumSamples(); ++headID)
        if (m_extraSearcher->CheckValidPosting(headID)) candidate.headRouting.emplace(headID, headID);
    candidate.versionVisibility.reserve(m_versionMap.Count());
    for (SizeType vectorID = 0; vectorID < static_cast<SizeType>(m_versionMap.Count()); ++vectorID)
        candidate.versionVisibility.emplace_back(m_versionMap.GetVersion(vectorID));

    auto roots = std::make_shared<QueryRootDirectory>();
    if (!m_extraSearcher->PopulateQueryRoot(candidate)) return false;
    std::vector<BlockDeltaDirectory::CheckpointRoute> checkpoint;
    if (!m_extraSearcher->ExportQueryRootStorageCheckpoint(checkpoint)) return false;
    std::unordered_set<SizeType> checkpointRoutes;
    for (const auto& route : checkpoint) checkpointRoutes.emplace(route.routeID);
    for (const auto& routing : candidate.headRouting)
    {
        const auto metadata = candidate.postingMetadata.find(routing.second);
        if (metadata == candidate.postingMetadata.end()) return false;
        if (checkpointRoutes.emplace(routing.second).second)
            checkpoint.push_back({routing.second, metadata->second.physicalBaseKey, {}});
    }
    if (!m_extraSearcher->RestoreQueryRootStorageCandidate(checkpoint) ||
        !m_extraSearcher->PopulateQueryRoot(candidate) || !roots->Initialize(std::move(candidate)))
        return false;
    checkpoint.clear();
    if (!m_extraSearcher->ExportQueryRootStorageCheckpoint(checkpoint)) return false;
    QueryRootManifest::Descriptor descriptor;
    QueryRootManifest::Artifacts artifacts;
    if (!QueryRootCandidateCodec::Encode(roots->AcquireSnapshot(), checkpoint,
                                         roots->AcquireSnapshot().BlockDelta().Epoch(), 0, descriptor, artifacts))
        return false;
    m_queryRootManifest = std::make_unique<QueryRootManifest>(manifestPath,
        m_acceptanceBudget ? [b=m_acceptanceBudget](std::uint64_t n){ return b->reserve(n); } : std::function<bool(std::uint64_t)>{},
        m_acceptanceBudget ? [b=m_acceptanceBudget](std::uint64_t n){ b->release(n); } : std::function<void(std::uint64_t)>{});
    if (!m_queryRootManifest->Initialize(descriptor, artifacts)) return false;
    m_queryRoots = std::move(roots);
    m_pendingQueryRootCheckpoint.reset();
    m_pendingQueryRootCheckpointUnchanged = false;
    m_extraSearcher->SetQueryRoot(m_queryRoots);
    m_extraSearcher->SetQueryRootCommitRequester([this](
        const std::vector<SizeType>& changedRoutes,
        const std::shared_ptr<UpdateCommitBatchContext>& coordinatorBatch) {
        return changedRoutes.empty()
            ? CommitAndPublishQueryRoot(false, false, nullptr, coordinatorBatch)
            : CommitAndPublishQueryRoot(false, false, &changedRoutes, coordinatorBatch);
    });
    m_queryRootCommitState.store(QueryRootCommitState::Healthy, std::memory_order_release);
    m_queryRootCommitStage = QueryRootCommitStage::None;
    m_pendingQueryRootCandidate.reset();
    m_extraSearcher->SetQueryRootWriteAdmission([this] { return QueryRootWriteAdmissionOpen(); });
    return true;
}

template <typename T> bool Index<T>::CommitAndPublishQueryRoot(
    bool consolidateMetadata, bool clearStorageReference, const std::vector<SizeType>* changedRoutes,
    const std::shared_ptr<UpdateCommitBatchContext>& coordinatorBatch)
{
    ApiStageTrace::Span observationRoot(10);
    ControlPlaneTelemetry::PhaseScope rootCommitTelemetry(&ControlPlaneTelemetry::Record::rootCommitUs);
    const auto rootCommitLockStart = ControlPlaneTelemetry::Start();
    RootCommitGuard lock(*this);
    if (auto* telemetry = ControlPlaneTelemetry::Active())
    {
        telemetry->rootCommitStartMonotonicUs = ControlPlaneTelemetry::MonotonicUs();
        telemetry->rootCommitLockWaitUs = ControlPlaneTelemetry::ElapsedUs(rootCommitLockStart);
    }
    const auto commitStart = std::chrono::steady_clock::now();
    std::uint64_t metadataCreateUs = 0;
    const auto fail = [](const char* stage, std::uint64_t version) {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                     "QueryRoot commit failed at %s for root %llu.\n", stage,
                     static_cast<unsigned long long>(version));
        return false;
    };
    if (!QueryRootWriteAdmissionOpen()) return fail("write-fenced", 0);
    if (m_queryRoots == nullptr || m_extraSearcher == nullptr) return fail("owner", 0);
    const auto admissionSnapshotStart = ControlPlaneTelemetry::Start();
    auto current = m_queryRoots->AcquireSnapshot();
    if (!current.Valid()) return fail("current", 0);
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::rootCommitAdmissionSnapshotUs,
                               admissionSnapshotStart);
    // Keep the diagnostics representative of the source root without first
    // copying its visibility into a candidate that this path immediately
    // rebuilds from m_versionMap below.
    const auto sourceVisibilityItems = current.VisibilityCount();
    const auto candidateConstructionStart = ControlPlaneTelemetry::Start();
    const auto candidateExportStart = ControlPlaneTelemetry::StartGrowthDiagnostics();
    auto candidate = current.ExportCandidateForCommitVisibilityRebuild();
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::candidateConstructionUs, candidateConstructionStart);
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::candidateExportUs, candidateExportStart);
    if (auto* telemetry = ControlPlaneTelemetry::Active();
        telemetry != nullptr && ControlPlaneTelemetry::GrowthDiagnosticsEnabled())
    {
        telemetry->candidateHeadRoutingItems = candidate.headRouting.size();
        telemetry->candidateTranslationItems = candidate.translation.size();
        telemetry->candidatePostingMetadataItems = candidate.postingMetadata.size();
        telemetry->candidateVisibilityItems = sourceVisibilityItems;
    }
    ApiStageTrace::Value(201,candidate.headRouting.size());ApiStageTrace::Value(202,candidate.translation.size());ApiStageTrace::Value(203,candidate.postingMetadata.size());
    candidate.topologyVersion = current.TopologyVersion() + 1;
    // Component tokens are assigned while constructing the candidate, alongside
    // the new immutable artifacts; MakeRoot only carries them to RootState.
    candidate.bktGeneration = candidate.routingGeneration = candidate.translationGeneration = candidate.topologyVersion;
    candidate.postingMetaGeneration = candidate.blockDeltaGeneration = candidate.visibilityGeneration = candidate.topologyVersion;
    if (auto* telemetry = ControlPlaneTelemetry::Active())
        telemetry->rootVersion = candidate.topologyVersion;
    {
        // Version IDs and user metadata grow together in AddIndex. Freeze both
        // under the same lock so a candidate cannot observe one side of an append.
        const auto dataLockWaitStart = ControlPlaneTelemetry::Start();
        std::lock_guard<std::mutex> dataLock(m_dataAddLock);
        ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::dataLockWaitUs, dataLockWaitStart);
        const auto visibilityStart = ControlPlaneTelemetry::Start();
        candidate.versionVisibility.clear();
        candidate.versionVisibility.reserve(m_versionMap.Count());
        for (SizeType id = 0; id < static_cast<SizeType>(m_versionMap.Count()); ++id)
            candidate.versionVisibility.emplace_back(m_versionMap.GetVersion(id));
        ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::visibilityCopyUs, visibilityStart);
        if (m_pMetadata != nullptr &&
            (consolidateMetadata || candidate.metadataState == nullptr ||
             candidate.metadataState->Count() != static_cast<SizeType>(m_pMetadata->Count())))
        {
            const auto metadataStart = std::chrono::steady_clock::now();
            const auto metadataTelemetryStart = ControlPlaneTelemetry::Start();
            auto metadataState = std::make_shared<MetadataState>();
            const auto metadataDirectory = m_options.m_indexDirectory + FolderSep + "query_root_metadata" + FolderSep +
                                           std::to_string(candidate.topologyVersion);
            const bool canIncrement = !consolidateMetadata && candidate.metadataState != nullptr &&
                                      candidate.metadataState->Count() < static_cast<SizeType>(m_pMetadata->Count());
            const bool created = canIncrement
                ? metadataState->CreateIncremental(m_pMetadata.get(), *candidate.metadataState, metadataDirectory,
                                                   m_options.m_datasetRowsInBlock, m_options.m_datasetCapacity,
                                                   m_iMetaRecordSize)
                : metadataState->Create(m_pMetadata.get(), metadataDirectory, m_options.m_datasetRowsInBlock,
                                        m_options.m_datasetCapacity, m_iMetaRecordSize);
            if (!created)
                return fail("metadata", candidate.topologyVersion);
            candidate.metadataState = std::move(metadataState);
            ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::metadataCopyUs,
                                       metadataTelemetryStart);
            metadataCreateUs = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - metadataStart).count());
        }
    }
    ApiStageTrace::Value(204,candidate.versionVisibility.size());
    const auto populateStart = ControlPlaneTelemetry::Start();
    if (!m_extraSearcher->PopulateQueryRoot(candidate)) return fail("populate", candidate.topologyVersion);
    if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
        capture != nullptr && std::strcmp(capture, "1") == 0 && candidate.compactionTransactionID != 0)
    {
        std::cerr << "GATE44_REAL_CANDIDATE_BINDING root_version=" << candidate.topologyVersion
                  << " compaction_transaction=" << candidate.compactionTransactionID
                  << " route=" << candidate.compactionRouteID
                  << " first_sequence=" << candidate.compactionFirstSequence
                  << " last_sequence=" << candidate.compactionLastSequence
                  << " record_count=" << candidate.compactionRecordCount
                  << " storage_transaction=" << candidate.storageTransactionID
                  << " storage_artifact_hash=" << candidate.storageArtifactHash << std::endl;
    }
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::populateUs, populateStart);
    if (auto* telemetry = ControlPlaneTelemetry::Active();
        telemetry != nullptr && ControlPlaneTelemetry::GrowthDiagnosticsEnabled())
    {
        telemetry->populateHeadRoutingItems = candidate.headRouting.size();
        telemetry->populatePostingMetadataItems = candidate.postingMetadata.size();
    }
    if (clearStorageReference)
    {
        candidate.storageTransactionID = 0;
        candidate.storageArtifactHash = 0;
    }
    const bool appendFastPath = changedRoutes != nullptr && !changedRoutes->empty() &&
                                !consolidateMetadata && !clearStorageReference;
    std::vector<BlockDeltaDirectory::CheckpointRoute> checkpoint;
    std::vector<BlockDeltaDirectory::CheckpointRoute> parentCheckpoint;
    std::vector<BlockDeltaDirectory::CheckpointRouteView> checkpointView;
    std::vector<BlockDeltaDirectory::CheckpointRouteView> parentCheckpointView;
    const auto routeExportStart = ControlPlaneTelemetry::Start();
    if (appendFastPath)
    {
        if (!m_extraSearcher->ExportQueryRootStorageCheckpointView(
                candidate.blockDelta, *changedRoutes, checkpointView) ||
            !m_extraSearcher->ExportQueryRootStorageCheckpointView(
                current.BlockDelta(), *changedRoutes, parentCheckpointView))
            return fail("storage-export-routes", candidate.topologyVersion);
    }
    else if (!m_extraSearcher->ExportQueryRootStorageCheckpoint(checkpoint) ||
             !m_extraSearcher->ExportQueryRootStorageCheckpoint(current.BlockDelta(), parentCheckpoint))
    {
        return fail("storage-export", candidate.topologyVersion);
    }
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::routeExportUs, routeExportStart);
    if (::u1_cp_memory_phase) ::u1_cp_memory_phase("exports_ready",checkpoint.size(),parentCheckpoint.size());
    if (auto* telemetry = ControlPlaneTelemetry::Active();telemetry && ControlPlaneTelemetry::GrowthDiagnosticsEnabled())
    {
        const auto countExport = [](const std::vector<BlockDeltaDirectory::CheckpointRoute>& routes,
                                    std::uint64_t& routeCount, std::uint64_t& recordCount,
                                    std::uint64_t& payloadBytes) {
            routeCount = routes.size();
            for (const auto& route : routes)
                for (const auto& record : route.deltaRecords)
                {
                    ++recordCount;
                    payloadBytes += record.payload.size();
                }
        };
        if (appendFastPath)
        {
            const auto countView = [](const std::vector<BlockDeltaDirectory::CheckpointRouteView>& routes,
                                      std::uint64_t& routeCount, std::uint64_t& recordCount,
                                      std::uint64_t& payloadBytes) {
                routeCount = routes.size();
                for (const auto& route : routes)
                    for (const auto& record : route.DeltaRecords())
                    {
                        ++recordCount;
                        payloadBytes += record.payload.size();
                    }
            };
            countView(checkpointView, telemetry->routeExportCandidateRoutes,
                      telemetry->routeExportCandidateRecords, telemetry->routeExportCandidatePayloadBytes);
            countView(parentCheckpointView, telemetry->routeExportParentRoutes,
                      telemetry->routeExportParentRecords, telemetry->routeExportParentPayloadBytes);
        }
        else
        {
            countExport(checkpoint, telemetry->routeExportCandidateRoutes,
                        telemetry->routeExportCandidateRecords, telemetry->routeExportCandidatePayloadBytes);
            countExport(parentCheckpoint, telemetry->routeExportParentRoutes,
                        telemetry->routeExportParentRecords, telemetry->routeExportParentPayloadBytes);
        }
    }
    ApiStageTrace::Value(205,changedRoutes?changedRoutes->size():0);
    const auto stagingDecisionStart = ControlPlaneTelemetry::Start();
    const auto stagingInitializeStart = ControlPlaneTelemetry::Start();
    QueryRootDirectory staging;
    if (!staging.InitializeRecovered(candidate)) return fail("staging", candidate.topologyVersion);
    QueryRootManifest::Descriptor descriptor;
    QueryRootManifest::Artifacts artifacts;
    const auto parentRootDirectory =
        (std::filesystem::path(m_options.m_indexDirectory) / "query_root.manifest" / "roots" /
         std::to_string(current.TopologyVersion())).string();
    const auto parentDescriptor = m_queryRootManifest == nullptr
        ? QueryRootManifest::Descriptor{} : m_queryRootManifest->Current();
    const bool forceFullBlockDelta = consolidateMetadata || clearStorageReference;
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::stagingInitializeRecoveredUs,
                               stagingInitializeStart);
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::rootCommitStagingDecisionUs,
                               stagingDecisionStart);
    const auto codecStart = ControlPlaneTelemetry::Start();
    QueryRootCandidateCodec::IncrementalEncodeMetrics codecMetrics;
    auto* codecMetricsOutput = appendFastPath && ControlPlaneTelemetry::CodecBreakdownEnabled()
        ? &codecMetrics : nullptr;
    const auto stagingSnapshot = staging.AcquireSnapshot();
    const bool useCodecReadView = appendFastPath && QueryRootCodecReadViewEnabled();
    if (::u1_perf_codec_choice) ::u1_perf_codec_choice(descriptor.rootVersion,appendFastPath?(useCodecReadView?1:0):-1);
    const bool encoded = appendFastPath
        ? (useCodecReadView
            ? QueryRootCandidateCodec::EncodeIncrementalReadOnly(
                  stagingSnapshot.CodecView(), checkpointView, current.BlockDelta().Epoch(),
                  current.TopologyVersion(), current.CodecView(), parentCheckpointView, parentRootDirectory,
                  parentDescriptor, forceFullBlockDelta, descriptor, artifacts, codecMetricsOutput)
            : QueryRootCandidateCodec::EncodeIncremental(
                  stagingSnapshot, checkpointView, current.BlockDelta().Epoch(),
                  current.TopologyVersion(), current, parentCheckpointView, parentRootDirectory,
                  parentDescriptor, forceFullBlockDelta, descriptor, artifacts, codecMetricsOutput))
        : QueryRootCandidateCodec::EncodeIncremental(
              stagingSnapshot, checkpoint, current.BlockDelta().Epoch(),
              current.TopologyVersion(), current, parentCheckpoint, parentRootDirectory,
              parentDescriptor, forceFullBlockDelta, descriptor, artifacts);
    if (parentDescriptor.rootVersion != current.TopologyVersion() || !encoded)
        return fail("encode", candidate.topologyVersion);
    // Bind the currently available production identities and logical storage
    // cursors into the same journal payload as the QueryRoot ManifestCommit
    // decision. Client request identity remains deferred to the coordinator.
    const auto requestDecisionStart = ControlPlaneTelemetry::Start();
    QueryRootManifest::Descriptor::RequestDecision requestDecision;
    requestDecision.requestID = coordinatorBatch == nullptr
        ? descriptor.rootVersion : coordinatorBatch->requests.front().requestID;
    requestDecision.batchID = coordinatorBatch == nullptr
        ? descriptor.rootVersion : coordinatorBatch->batchID;
    requestDecision.transactionID = coordinatorBatch == nullptr
        ? descriptor.rootVersion : coordinatorBatch->transactionID;
    requestDecision.parentRootVersion = parentDescriptor.rootVersion;
    requestDecision.candidateRootVersion = descriptor.rootVersion;
    const auto parentSamples = static_cast<std::uint64_t>(current.VisibilityCount());
    requestDecision.sampleCount = static_cast<std::uint64_t>(candidate.versionVisibility.size());
    requestDecision.mainStorageHighWater = requestDecision.sampleCount;
    requestDecision.postingStorageHighWater = m_extraSearcher->GetCommittedBlockDeltaBatchID();
    if (requestDecision.sampleCount > parentSamples)
    {
        requestDecision.updateCount = requestDecision.sampleCount - parentSamples;
        requestDecision.firstVID = parentSamples;
        requestDecision.lastVID = requestDecision.sampleCount - 1;
    }
    requestDecision.visibilityVersion = descriptor.rootVersion;
    requestDecision.storageTransactionID = candidate.storageTransactionID;
    requestDecision.storageArtifactHash = candidate.storageArtifactHash;
    requestDecision.artifactHash = QueryRootManifest::ArtifactSetHash(descriptor);
    if (candidate.compactionTransactionID != 0)
    {
        requestDecision.compactionDecisionID = candidate.compactionTransactionID;
        requestDecision.compactionTransactionID = candidate.compactionTransactionID;
        requestDecision.compactionRouteID = candidate.compactionRouteID;
        requestDecision.compactionFirstSequence = candidate.compactionFirstSequence;
        requestDecision.compactionLastSequence = candidate.compactionLastSequence;
        requestDecision.compactionRecordCount = candidate.compactionRecordCount;
    }
    if (coordinatorBatch != nullptr)
    {
        requestDecision.requests = coordinatorBatch->requests;
        requestDecision.requestCount = requestDecision.requests.size();
        requestDecision.firstRequestID = requestDecision.requests.front().requestID;
        requestDecision.lastRequestID = requestDecision.requests.back().requestID;
        requestDecision.requestTableHash = HashUpdateRequestDecisionTable(requestDecision.requests);
        if (requestDecision.updateCount != coordinatorBatch->updateCount ||
            requestDecision.requestTableHash != coordinatorBatch->requestTableHash)
            return fail("coordinator-decision", candidate.topologyVersion);
    }
    descriptor.requestDecision = requestDecision;
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::stagingRequestDecisionUs,
                               requestDecisionStart);
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::rootCommitStagingDecisionUs,
                               requestDecisionStart);
    // Request-decision construction is a separate residual interval after codec.
    // The timer begins after codec and ends before validation, so it cannot
    // overlap the codec or validation direct children.
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::codecHashUs, codecStart);
    if (codecMetricsOutput != nullptr)
    {
        if (auto* telemetry = ControlPlaneTelemetry::Active())
        {
            telemetry->codecBreakdownMeasured = 1;
            telemetry->codecPreparationUs = codecMetrics.preparationUs;
            telemetry->codecBktUs = codecMetrics.bktUs;
            telemetry->codecOtherComponentsUs = codecMetrics.otherComponentsUs;
            telemetry->codecBlockDeltaUs = codecMetrics.blockDeltaUs;
            telemetry->codecVisibilityUs = codecMetrics.visibilityUs;
            telemetry->codecDescriptorHashUs = codecMetrics.descriptorHashUs;
            telemetry->codecPreparationCalls = codecMetrics.preparationCalls;
            telemetry->codecBktCalls = codecMetrics.bktCalls;
            telemetry->codecOtherComponentsCalls = codecMetrics.otherComponentsCalls;
            telemetry->codecBlockDeltaCalls = codecMetrics.blockDeltaCalls;
            telemetry->codecVisibilityCalls = codecMetrics.visibilityCalls;
            telemetry->codecDescriptorHashCalls = codecMetrics.descriptorHashCalls;
            telemetry->codecBktInputBytes = codecMetrics.bktInputBytes;
            telemetry->codecBktOutputBytes = codecMetrics.bktOutputBytes;
            telemetry->codecOtherInputElements = codecMetrics.otherInputElements;
            telemetry->codecOtherOutputBytes = codecMetrics.otherOutputBytes;
            telemetry->codecBlockDeltaInputRoutes = codecMetrics.blockDeltaInputRoutes;
            telemetry->codecBlockDeltaParentRoutes = codecMetrics.blockDeltaParentRoutes;
            telemetry->codecBlockDeltaOutputBytes = codecMetrics.blockDeltaOutputBytes;
            telemetry->codecVisibilityInputElements = codecMetrics.visibilityInputElements;
            telemetry->codecVisibilityParentElements = codecMetrics.visibilityParentElements;
            telemetry->codecVisibilityOutputBytes = codecMetrics.visibilityOutputBytes;
            telemetry->codecDescriptorInputBytes = codecMetrics.descriptorInputBytes;
            telemetry->codecRoutingReused = codecMetrics.routingReused ? 1 : 0;
            telemetry->codecTranslationReused = codecMetrics.translationReused ? 1 : 0;
            telemetry->codecPostingReused = codecMetrics.postingReused ? 1 : 0;
            telemetry->codecBlockDeltaIncremental = codecMetrics.blockDeltaIncremental ? 1 : 0;
            telemetry->codecVisibilityIncremental = codecMetrics.visibilityIncremental ? 1 : 0;
            telemetry->codecStagingExportUs = codecMetrics.stagingExport.totalUs;
            telemetry->codecStagingExportRoutingUs = codecMetrics.stagingExport.routingUs;
            telemetry->codecStagingExportTranslationUs = codecMetrics.stagingExport.translationUs;
            telemetry->codecStagingExportPostingUs = codecMetrics.stagingExport.postingUs;
            telemetry->codecStagingExportVisibilityUs = codecMetrics.stagingExport.visibilityUs;
            telemetry->codecStagingExportRoutingElements = codecMetrics.stagingExport.routingElements;
            telemetry->codecStagingExportTranslationElements = codecMetrics.stagingExport.translationElements;
            telemetry->codecStagingExportPostingElements = codecMetrics.stagingExport.postingElements;
            telemetry->codecStagingExportVisibilityElements = codecMetrics.stagingExport.visibilityElements;
            telemetry->codecParentExportUs = codecMetrics.parentExport.totalUs;
            telemetry->codecParentExportRoutingUs = codecMetrics.parentExport.routingUs;
            telemetry->codecParentExportTranslationUs = codecMetrics.parentExport.translationUs;
            telemetry->codecParentExportPostingUs = codecMetrics.parentExport.postingUs;
            telemetry->codecParentExportVisibilityUs = codecMetrics.parentExport.visibilityUs;
            telemetry->codecParentExportRoutingElements = codecMetrics.parentExport.routingElements;
            telemetry->codecParentExportTranslationElements = codecMetrics.parentExport.translationElements;
            telemetry->codecParentExportPostingElements = codecMetrics.parentExport.postingElements;
            telemetry->codecParentExportVisibilityElements = codecMetrics.parentExport.visibilityElements;
        }
    }
    // Encoding and route-export telemetry have completed. No later path,
    // including retry, consumes this owning parent export. Release before validation.
    if (::u1_cp_memory_phase) ::u1_cp_memory_phase("encoded_before_parent_release",artifacts.blockDelta.size(),artifacts.blockDelta.capacity());
    decltype(parentCheckpoint)().swap(parentCheckpoint);
    if (::u1_cp_memory_phase) ::u1_cp_memory_phase("parent_export_released",checkpoint.size(),parentCheckpoint.size());
    const auto validateCandidate = [&candidate, &descriptor, &artifacts](
        const QueryRootManifest::Descriptor& candidateDescriptor,
        const QueryRootManifest::Artifacts& candidateArtifacts) {
        return QueryRootCandidateCodec::ValidatePreparedCandidate(
            candidateDescriptor, candidateArtifacts, descriptor, artifacts, candidate);
    };
    const auto validationStart = ControlPlaneTelemetry::Start();
    if (!validateCandidate(descriptor, artifacts)) return fail("validate", candidate.topologyVersion);
    if (!m_extraSearcher->ValidateQueryRootStorageTransaction(candidate.storageTransactionID, candidate.storageArtifactHash))
        return fail("storage-validate", candidate.topologyVersion);
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::validationUs, validationStart);
    const char* commitMode = std::getenv("SPTAG_QUERY_ROOT_COMMIT_MODE");
    const bool componentwise = commitMode != nullptr && std::string(commitMode) == "componentwise";
    if (componentwise)
    {
        if (m_queryRootManifest == nullptr ||
            !m_queryRootManifest->WriteArtifactsForComponentwiseTesting(descriptor, artifacts) ||
            !m_extraSearcher->CommitPreparedQueryRootStorageCandidate(candidate) ||
            !m_queryRoots->PublishComponentwiseForTesting(candidate))
            return fail("componentwise-publish", candidate.topologyVersion);
        if (candidate.headGeneration != current.HeadGeneration() && candidate.bktWriterState != nullptr)
            StoreMemoryIndex(candidate.bktWriterState->Writer());
        std::cout << "U1_QUERY_ROOT_COMMIT_MODE,mode=componentwise,wal="
                  << (m_options.m_enableWAL ? "true" : "false")
                  << ",file_io=" << (m_options.m_storage == Storage::FILEIO ? "true" : "false")
                  << ",root=" << descriptor.rootVersion << std::endl;
        return true;
    }
    if (m_queryRootManifest == nullptr) return fail("manifest-owner", candidate.topologyVersion);
    const auto hitFailpoint = [](const char* stage) {
        const char* configured = std::getenv("SPTAG_QUERY_ROOT_FAILPOINT");
        return configured != nullptr && std::strcmp(configured, stage) == 0;
    };
    if (hitFailpoint("after_candidate") || hitFailpoint("after_codec_validation")) return false;
    const auto manifestPrepareStart = ControlPlaneTelemetry::Start();
    if (!m_queryRootManifest->Prepare(descriptor)) return fail("manifest-prepare-record", candidate.topologyVersion);
    if (!m_queryRootManifest->Put(artifacts)) return fail("manifest-put", candidate.topologyVersion);
    if (hitFailpoint("after_prepare")) return false;
    if (!m_queryRootManifest->ManifestPrepare()) return fail("manifest-prepare", candidate.topologyVersion);
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::manifestPrepareUs, manifestPrepareStart);
    if (::u1_protocol_audit_hook) ::u1_protocol_audit_hook("C1",descriptor.rootVersion,candidate.headGeneration,candidate.storageTransactionID);
    if (hitFailpoint("after_manifest_prepare") || hitFailpoint("before_manifest_commit")) return false;
    const auto manifestCommitStart = ControlPlaneTelemetry::Start();
    if (::u1_cp_memory_phase) ::u1_cp_memory_phase("manifest_commit_begin",artifacts.blockDelta.size(),artifacts.blockDelta.capacity());
    if (!m_queryRootManifest->ManifestCommit(validateCandidate))
    {
        if (m_queryRootManifest->CommitOutcomeUncertain())
            m_queryRootCommitState.store(QueryRootCommitState::CommitUnknown, std::memory_order_release);
        return fail("manifest-commit", candidate.topologyVersion);
    }
    // From the durable linearization point onward this process may only finish
    // publishing this candidate. Any failure leaves write admission fenced until recovery.
    m_queryRootCommitState.store(QueryRootCommitState::CommittedNotPublished, std::memory_order_release);
    m_queryRootCommitStage = QueryRootCommitStage::BindingRecoveryRequired;
    m_lastDurableCoordinatorBatch.store(descriptor.requestDecision.batchID,std::memory_order_release);
    m_pendingQueryRootCandidate = candidate;
    if (appendFastPath)
    {
        m_pendingQueryRootCheckpoint.reset();
        m_pendingQueryRootCheckpointUnchanged = true;
    }
    else
    {
        m_pendingQueryRootCheckpoint = std::move(checkpoint);
        m_pendingQueryRootCheckpointUnchanged = false;
    }
    m_queryRootCommitStage = QueryRootCommitStage::ManifestCommitted;
    if (::u1_cp_memory_phase) ::u1_cp_memory_phase("manifest_commit_return",artifacts.blockDelta.size(),artifacts.blockDelta.capacity());
    if (::u1_protocol_audit_hook) ::u1_protocol_audit_hook("C2",descriptor.rootVersion,candidate.headGeneration,candidate.storageTransactionID);
    // Gate-47 captures the exact durable-manifest / not-yet-bound interval.
    // The durable manifest is already the visibility authority; no binding is
    // written and no publish/activation is attempted before termination.
    if (candidate.compactionTransactionID != 0)
    {
        const char* capture = std::getenv("SPTAG_GATE47_ABORT_AFTER_MANIFEST_COMMIT");
        if (capture != nullptr && std::strcmp(capture, "1") == 0)
        {
            std::cerr << "GATE47_BOUNDARY_C manifest=durable binding=not_started root="
                      << descriptor.rootVersion << " transaction_id="
                      << candidate.compactionTransactionID << std::endl;
            std::cerr.flush();
            std::_Exit(88);
        }
    }
    if (candidate.compactionTransactionID != 0)
    {
        gate44::DecisionLog decisionLog(m_options.m_indexDirectory, m_acceptanceBudget.get());
        gate44::Error decisionError = gate44::Error::None;
        gate44::Binding binding{
            "compaction-" + std::to_string(candidate.compactionTransactionID),
            std::to_string(candidate.compactionTransactionID),
            std::to_string(candidate.storageTransactionID),
            std::to_string(candidate.storageArtifactHash),
            std::to_string(QueryRootManifest::ArtifactSetHash(descriptor)),
            static_cast<std::uint64_t>(descriptor.rootVersion)};
        if (!decisionLog.appendBinding(binding, &decisionError))
        {
            m_queryRootCommitStage = QueryRootCommitStage::BindingRecoveryRequired;
            return fail("decision-committed", candidate.topologyVersion);
        }
        gate44::Record readback{};
        if (!decisionLog.read(&readback, &decisionError) ||
            readback.kind != gate44::Kind::Binding || readback.binding.id != binding.id ||
            readback.binding.compactionTx != binding.compactionTx || readback.binding.root != binding.root ||
            readback.binding.storageTx != binding.storageTx || readback.binding.storageHash != binding.storageHash ||
            readback.binding.candidateArtifact != binding.candidateArtifact)
        {
            m_queryRootCommitStage = QueryRootCommitStage::BindingRecoveryRequired;
            return fail("decision-committed-readback", candidate.topologyVersion);
        }
        if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
            capture != nullptr && std::strcmp(capture, "1") == 0)
            std::cerr << "GATE46_SPDI_COMMITTED_OK path=" << decisionLog.path()
                      << " decision_id=" << binding.id << " root=" << binding.root << std::endl;
    }
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::manifestCommitUs, manifestCommitStart);
    if (auto* telemetry = ControlPlaneTelemetry::Active())
        telemetry->manifestBarrierUs += telemetry->manifestPrepareUs + telemetry->manifestCommitUs;
    if (hitFailpoint("after_manifest_commit")) return false;
    const auto publishStart = ControlPlaneTelemetry::Start();
    const auto manifestPublishStart = ControlPlaneTelemetry::Start();
    if (!m_queryRootManifest->Publish()) return fail("manifest-publish", candidate.topologyVersion);
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::manifestPublishUs, manifestPublishStart);
    m_queryRootCommitStage = QueryRootCommitStage::ManifestPublished;
    if (hitFailpoint("after_publish")) return false;
    const auto storageCommitStart = ControlPlaneTelemetry::Start();
    if (!m_extraSearcher->CommitPreparedQueryRootStorageCandidate(candidate))
    {
        if (const char* configured = std::getenv("SPTAG_QUERY_ROOT_COMMIT_STAGE_TELEMETRY");
            configured != nullptr && std::strcmp(configured, "1") == 0)
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                         "query_root_commit_stage,stage=query_root_directory_publish,state=not_executed,reason=storage_commit_failure,candidate_root=%llu,parent_root=%llu,transaction=%llu\n",
                         static_cast<unsigned long long>(candidate.topologyVersion),
                         static_cast<unsigned long long>(current.TopologyVersion()),
                         static_cast<unsigned long long>(candidate.storageTransactionID));
        return fail("storage-commit", candidate.topologyVersion);
    }
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::storageCommitUs, storageCommitStart);
    m_queryRootCommitStage = QueryRootCommitStage::StorageActivated;
    if (hitFailpoint("after_storage_commit") || hitFailpoint("before_query_root_publish")) return false;
    const auto visibilityCount = candidate.versionVisibility.size();
    const auto metadataCount = candidate.metadataState == nullptr ? 0 : candidate.metadataState->Count();
    const bool installsWriter = candidate.headGeneration != current.HeadGeneration();
    const auto committedWriter = installsWriter && candidate.bktWriterState != nullptr
        ? candidate.bktWriterState->Writer()
        : std::shared_ptr<VectorIndex>{};
    if (installsWriter && committedWriter == nullptr) return fail("writer-install", candidate.topologyVersion);
    if (const char* gap = std::getenv("SPTAG_QUERY_ROOT_TEST_PUBLISH_GAP_US"))
    {
        const auto us = std::strtol(gap, nullptr, 10);
        if (us > 0) std::this_thread::sleep_for(std::chrono::microseconds(us));
    }
    const auto directoryPublishStart = ControlPlaneTelemetry::Start();
    if (const char* configured = std::getenv("SPTAG_QUERY_ROOT_COMMIT_STAGE_TELEMETRY");
        configured != nullptr && std::strcmp(configured, "1") == 0)
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                     "query_root_commit_stage,stage=query_root_directory_publish,state=enter,candidate_root=%llu,parent_root=%llu,transaction=%llu\n",
                     static_cast<unsigned long long>(candidate.topologyVersion),
                     static_cast<unsigned long long>(current.TopologyVersion()),
                     static_cast<unsigned long long>(candidate.storageTransactionID));
    bool evidencePublished;
    if (::u1_evidence_componentwise && ::u1_evidence_componentwise()) {
        int step=0;
        evidencePublished=m_queryRoots->PublishComponentwiseForTesting(candidate,[&](const QueryRootDirectory::Snapshot&){if (::u1_evidence_component_step) ::u1_evidence_component_step(++step);});
    } else evidencePublished=m_queryRoots->Publish(std::move(candidate));
    if (!evidencePublished)
    {
        if (const char* configured = std::getenv("SPTAG_QUERY_ROOT_COMMIT_STAGE_TELEMETRY");
            configured != nullptr && std::strcmp(configured, "1") == 0)
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                         "query_root_commit_stage,stage=query_root_directory_publish,state=failure,candidate_root=%llu,parent_root=%llu\n",
                         static_cast<unsigned long long>(descriptor.rootVersion),
                         static_cast<unsigned long long>(current.TopologyVersion()));
        return fail("directory-publish", descriptor.rootVersion);
    }
    if (const char* configured = std::getenv("SPTAG_QUERY_ROOT_COMMIT_STAGE_TELEMETRY");
        configured != nullptr && std::strcmp(configured, "1") == 0)
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                     "query_root_commit_stage,stage=query_root_directory_publish,state=success,candidate_root=%llu,parent_root=%llu\n",
                     static_cast<unsigned long long>(descriptor.rootVersion),
                     static_cast<unsigned long long>(current.TopologyVersion()));
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::directoryPublishUs, directoryPublishStart);
    const auto postPublishStart = ControlPlaneTelemetry::Start();
    m_queryRootCommitStage = QueryRootCommitStage::DirectoryPublished;
    m_queryRootCommitState.store(QueryRootCommitState::Published, std::memory_order_release);
    if (::u1_protocol_audit_hook) ::u1_protocol_audit_hook("C3",descriptor.rootVersion,m_queryRoots->AcquireSnapshot().HeadGeneration(),m_queryRoots->AcquireSnapshot().StorageTransactionID());
    if (hitFailpoint("after_query_root_publish")) return false;
    if (installsWriter) StoreMemoryIndex(committedWriter);
    m_pendingQueryRootCheckpoint.reset();
    m_pendingQueryRootCheckpointUnchanged = false;
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::rootCommitPostPublishUs, postPublishStart);
    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::publishAckUs, publishStart);
    if (auto* telemetry = ControlPlaneTelemetry::Active())
        telemetry->rootCommitEndMonotonicUs = ControlPlaneTelemetry::MonotonicUs();
    if (QueryRootDiagnosticsEnabled())
    {
        const auto maintenance = m_extraSearcher->GetBlockDeltaMaintenanceStats();
        const auto metadataUsage = DirectoryUsage(std::filesystem::path(m_options.m_indexDirectory) / "query_root_metadata");
        const auto rootUsage = DirectoryUsage(std::filesystem::path(m_options.m_indexDirectory) /
                                              "query_root.manifest" / "roots" /
                                              std::to_string(descriptor.rootVersion));
        const auto journalBytes = FileSizeOrZero(std::filesystem::path(m_options.m_indexDirectory) /
                                                 "query_root.manifest" / "query_root.journal");
        const auto artifactTotal = artifacts.bkt.size() + artifacts.routing.size() + artifacts.translation.size() +
                                   artifacts.posting.size() + artifacts.blockDelta.size() + artifacts.visibility.size();
        const auto commitUs = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - commitStart).count());
        SPTAGLIB_LOG(Helper::LogLevel::LL_Warning,
                     "U1_MULTIWRITER_ROOT,root=%llu,visibility=%llu,metadata=%d,delta_routes=%llu,delta_records=%llu,delta_bytes=%llu,block_delta_mode=%s,artifact_bkt=%llu,artifact_routing=%llu,artifact_translation=%llu,artifact_posting=%llu,artifact_block_delta=%llu,artifact_visibility=%llu,artifact_total=%llu,root_files=%llu,root_file_bytes=%llu,metadata_files=%llu,metadata_total_bytes=%llu,journal_bytes=%llu,metadata_create_us=%llu,commit_us=%llu\n",
                     static_cast<unsigned long long>(descriptor.rootVersion),
                     static_cast<unsigned long long>(visibilityCount), static_cast<int>(metadataCount),
                     static_cast<unsigned long long>(maintenance.currentDeltaRoutes),
                     static_cast<unsigned long long>(maintenance.currentDeltaRecords),
                     static_cast<unsigned long long>(maintenance.currentDeltaBytes),
                     forceFullBlockDelta ? "full" : "incremental",
                     static_cast<unsigned long long>(artifacts.bkt.size()),
                     static_cast<unsigned long long>(artifacts.routing.size()),
                     static_cast<unsigned long long>(artifacts.translation.size()),
                     static_cast<unsigned long long>(artifacts.posting.size()),
                     static_cast<unsigned long long>(artifacts.blockDelta.size()),
                     static_cast<unsigned long long>(artifacts.visibility.size()),
                     static_cast<unsigned long long>(artifactTotal),
                     static_cast<unsigned long long>(rootUsage.first),
                     static_cast<unsigned long long>(rootUsage.second),
                     static_cast<unsigned long long>(metadataUsage.first),
                     static_cast<unsigned long long>(metadataUsage.second),
                     static_cast<unsigned long long>(journalBytes),
                     static_cast<unsigned long long>(metadataCreateUs),
                     static_cast<unsigned long long>(commitUs));
    }
    m_queryRootCommitState.store(QueryRootCommitState::Healthy, std::memory_order_release);
    m_queryRootCommitStage = QueryRootCommitStage::None;
    m_pendingQueryRootCandidate.reset();
    return true;
}

template <typename T> bool Index<T>::RetryQueryRootCommit()
{
    std::lock_guard<std::mutex> lock(m_queryRootCommitLock);
    if (m_queryRootCommitStage == QueryRootCommitStage::UncommittedAppendRecoveryRequired ||
        m_queryRootCommitStage == QueryRootCommitStage::BindingRecoveryRequired ||
        m_queryRootCommitState.load(std::memory_order_acquire) == QueryRootCommitState::CommitUnknown ||
        m_queryRootCommitState.load(std::memory_order_acquire) == QueryRootCommitState::Healthy ||
        !m_pendingQueryRootCandidate.has_value() || m_queryRootManifest == nullptr)
        return false;
    auto candidate = *m_pendingQueryRootCandidate;
    const auto fail = [](const char* stage) {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                     "QueryRoot recovery failed at %s; controlled restart required.\n", stage);
        return false;
    };
    const auto hitRetryFailpoint = [](const char* stage) {
        const char* configured = std::getenv("SPTAG_QUERY_ROOT_RETRY_FAILPOINT");
        return configured != nullptr && std::strcmp(configured, stage) == 0;
    };
    if (m_queryRootCommitStage == QueryRootCommitStage::ManifestCommitted)
    {
        if (hitRetryFailpoint("before_manifest_publish")) return fail("before-manifest-publish");
        if (!m_queryRootManifest->Publish()) return fail("manifest-publish");
        m_queryRootCommitStage = QueryRootCommitStage::ManifestPublished;
    }
    if (m_queryRootCommitStage == QueryRootCommitStage::ManifestPublished)
    {
        if (hitRetryFailpoint("before_storage_commit")) return fail("before-storage-commit");
        if (!m_extraSearcher->CommitPreparedQueryRootStorageCandidate(candidate)) return fail("storage-commit");
        m_queryRootCommitStage = QueryRootCommitStage::StorageActivated;
    }
    if (m_queryRootCommitStage == QueryRootCommitStage::StorageActivated)
    {
        if (hitRetryFailpoint("before_query_root_publish")) return fail("before-query-root-publish");
        const bool installsWriter = candidate.headGeneration != m_queryRoots->AcquireSnapshot().HeadGeneration();
        const auto committedWriter = installsWriter && candidate.bktWriterState != nullptr
            ? candidate.bktWriterState->Writer() : std::shared_ptr<VectorIndex>{};
        if (installsWriter && committedWriter == nullptr) return fail("writer-install");
        if (!m_queryRoots->Publish(candidate)) return fail("directory-publish");
        if (installsWriter) StoreMemoryIndex(committedWriter);
        m_queryRootCommitStage = QueryRootCommitStage::DirectoryPublished;
        m_queryRootCommitState.store(QueryRootCommitState::Published, std::memory_order_release);
    }
    if (hitRetryFailpoint("after_query_root_publish")) return fail("after-query-root-publish");
    if (!m_pendingQueryRootCheckpoint.has_value() && !m_pendingQueryRootCheckpointUnchanged)
        return fail("checkpoint-install");
    m_pendingQueryRootCheckpoint.reset();
    m_pendingQueryRootCheckpointUnchanged = false;
    m_queryRootCommitStage = QueryRootCommitStage::None;
    m_pendingQueryRootCandidate.reset();
    m_queryRootCommitState.store(QueryRootCommitState::Healthy, std::memory_order_release);
    return true;
}

template <typename T> void Index<T>::ReclaimCommittedQueryRootGenerations()
{
    std::lock_guard<std::mutex> lock(m_queryRootCommitLock);
    if (m_queryRootManifest == nullptr) return;
    const auto descriptor = m_queryRootManifest->Current();
    QueryRootManifest::Artifacts artifacts;
    QueryRootCandidateCodec::ArtifactReferences references;
    if (descriptor.rootVersion == 0 || !m_queryRootManifest->ReadArtifacts(descriptor, artifacts) ||
        !QueryRootCandidateCodec::DecodeArtifactReferences(artifacts, references))
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                     "QueryRoot generation reclamation skipped: current artifact references are invalid.\n");
        return;
    }
    MetadataState metadata;
    if ((!references.metadataDirectory.empty() &&
         (!metadata.Recover(references.metadataDirectory) || metadata.Incremental())) ||
        !m_queryRootManifest->CompactCurrent())
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                     "QueryRoot generation reclamation skipped: metadata is not consolidated or the recovery anchor could not be compacted.\n");
        return;
    }
    if (HitQueryRootReclaimFailpoint("after_compact")) return;

    ReclamationStats stats;
    const auto indexDirectory = std::filesystem::path(m_options.m_indexDirectory);
    if (ReclaimGenerationDirectory(indexDirectory / "query_root.manifest" / "roots",
                                   indexDirectory / "query_root.manifest" / "roots" /
                                       std::to_string(descriptor.rootVersion), stats,
                                   "after_root_delete", "after_root_parent_fsync")) return;
    if (ReclaimGenerationDirectory(indexDirectory / "query_root_bkt", references.bktDirectory, stats,
                                   "after_bkt_delete", "after_bkt_parent_fsync")) return;
    if (ReclaimGenerationDirectory(indexDirectory / "query_root_bkt_writer",
                                   references.bktWriterDirectory == references.bktDirectory
                                       ? std::filesystem::path{}
                                       : std::filesystem::path(references.bktWriterDirectory), stats,
                                   "after_bkt_writer_delete", "after_bkt_writer_parent_fsync")) return;
    if (ReclaimGenerationDirectory(indexDirectory / "query_root_metadata", references.metadataDirectory, stats,
                                   "after_metadata_delete", "after_metadata_parent_fsync")) return;
    SPTAGLIB_LOG(stats.failures == 0 ? Helper::LogLevel::LL_Info : Helper::LogLevel::LL_Error,
                 "U1_QUERY_ROOT_RECLAIM,root=%llu,generations=%llu,bytes=%llu,failures=%llu\n",
                 static_cast<unsigned long long>(descriptor.rootVersion),
                 static_cast<unsigned long long>(stats.generations),
                 static_cast<unsigned long long>(stats.bytes),
                 static_cast<unsigned long long>(stats.failures));
}

template <typename T> ErrorCode Index<T>::SaveConfig(std::shared_ptr<Helper::DiskIO> p_configOut)
{
    IOSTRING(p_configOut, WriteString, "[Base]\n");
#define DefineBasicParameter(VarName, VarType, DefaultValue, RepresentStr)                                             \
    IOSTRING(p_configOut, WriteString,                                                                                 \
             (RepresentStr + std::string("=") + SPTAG::Helper::Convert::ConvertToString(m_options.VarName) +           \
              std::string("\n"))                                                                                       \
                 .c_str());

#include "inc/Core/SPANN/ParameterDefinitionList.h"
#undef DefineBasicParameter

    IOSTRING(p_configOut, WriteString, "[SelectHead]\n");
#define DefineSelectHeadParameter(VarName, VarType, DefaultValue, RepresentStr)                                        \
    IOSTRING(p_configOut, WriteString,                                                                                 \
             (RepresentStr + std::string("=") + SPTAG::Helper::Convert::ConvertToString(m_options.VarName) +           \
              std::string("\n"))                                                                                       \
                 .c_str());

#include "inc/Core/SPANN/ParameterDefinitionList.h"
#undef DefineSelectHeadParameter

    IOSTRING(p_configOut, WriteString, "[BuildHead]\n");
#define DefineBuildHeadParameter(VarName, VarType, DefaultValue, RepresentStr)                                         \
    IOSTRING(p_configOut, WriteString,                                                                                 \
             (RepresentStr + std::string("=") + SPTAG::Helper::Convert::ConvertToString(m_options.VarName) +           \
              std::string("\n"))                                                                                       \
                 .c_str());

#include "inc/Core/SPANN/ParameterDefinitionList.h"
#undef DefineBuildHeadParameter

    const auto memoryIndex = AcquireWriterIndex();
    memoryIndex->SaveConfig(p_configOut);

    Helper::Convert::ConvertStringTo<int>(memoryIndex->GetParameter("HashTableExponent").c_str(), m_options.m_hashExp);
    IOSTRING(p_configOut, WriteString, "[BuildSSDIndex]\n");
#define DefineSSDParameter(VarName, VarType, DefaultValue, RepresentStr)                                               \
    IOSTRING(p_configOut, WriteString,                                                                                 \
             (RepresentStr + std::string("=") + SPTAG::Helper::Convert::ConvertToString(m_options.VarName) +           \
              std::string("\n"))                                                                                       \
                 .c_str());

#include "inc/Core/SPANN/ParameterDefinitionList.h"
#undef DefineSSDParameter

    IOSTRING(p_configOut, WriteString, "\n");
    return ErrorCode::Success;
}

template <typename T>
ErrorCode Index<T>::SaveIndexData(const std::vector<std::shared_ptr<Helper::DiskIO>> &p_indexStreams)
{
    std::unique_lock<std::shared_timed_mutex> checkpointLock(m_checkPointLock);
    const auto memoryIndex = AcquireWriterIndex();
    if (memoryIndex == nullptr || m_versionMap.Count() == 0)
        return ErrorCode::EmptyIndex;

    while (!AllFinished())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    ErrorCode ret;
    if ((ret = memoryIndex->SaveIndexData(p_indexStreams)) != ErrorCode::Success)
        return ret;

    if ((ret = m_vectorTranslateMap.Save(p_indexStreams[memoryIndex->GetIndexFiles()->size()])) != ErrorCode::Success)
        return ret;

    if ((ret = m_extraSearcher->Checkpoint(m_options.m_indexDirectory)) != ErrorCode::Success)
        return ret;
    return ErrorCode::Success;
}

#pragma region K - NN search

template <typename T> ErrorCode Index<T>::SearchIndex(QueryResult &p_query, bool p_searchDeleted) const
{
    return SearchIndexWithStats(p_query, nullptr);
}

template <typename T> ErrorCode Index<T>::SearchIndexWithStats(QueryResult &p_query, SearchStats* p_stats) const
{
    return SearchIndexWithStatsAndEvaluator(p_query, p_stats, LoadMemoryIndex(), true);
}

template <typename T>
ErrorCode Index<T>::SearchIndexWithMixedTopologyForTesting(QueryResult& p_query, SearchStats* p_stats) const
{
    return SearchIndexWithStatsAndEvaluator(p_query, p_stats, LoadMemoryIndex(), true, true);
}

template <typename T>
ErrorCode Index<T>::SearchIndexWithFrozenEvaluatorForTesting(
    QueryResult& p_query, std::shared_ptr<const VectorIndex> p_evaluator) const
{
    if (!m_options.m_enableBlockDelta || m_options.m_asyncMergeInSearch || p_evaluator == nullptr)
        return ErrorCode::Undefined;
    return SearchIndexWithStatsAndEvaluator(p_query, nullptr, std::const_pointer_cast<VectorIndex>(p_evaluator), false);
}

template <typename T>
ErrorCode Index<T>::SearchIndexWithStatsAndEvaluator(QueryResult &p_query, SearchStats* p_stats,
                                                      std::shared_ptr<VectorIndex> p_evaluator,
                                                      bool p_useRootEvaluator,
                                                      bool p_forceMixedTopology) const
{
    if (!m_bReady)
        return ErrorCode::EmptyIndex;
    if (p_evaluator == nullptr)
        return ErrorCode::EmptyIndex;

    // Optional correctness-only reader protection hook. It is disabled unless a
    // directory is explicitly supplied, and never holds the QueryRoot publish
    // mutex: the snapshot itself is the reader's protected reference.
    struct ReaderHookLease
    {
        std::filesystem::path directory;
        std::uint64_t root = 0;
        std::uint64_t generation = 0;
        bool active = false;

        ~ReaderHookLease()
        {
            // This destructor runs only after the local QueryRoot snapshot has
            // been released by the function's normal return/unwind sequence.
            // It is deliberately distinct from the coordinator's permission
            // signal: permission lets the query continue; this is the receipt
            // for the end of the protected read lifetime.
            if (::u1_evidence_query_release && root) ::u1_evidence_query_release(root);
            if (!active) return;
            std::error_code error;
            std::ofstream released(directory / "reader_protection_released", std::ios::trunc);
            released << "root=" << root << "\n"
                     << "generation=" << generation << "\n"
                     << "snapshot_released=1\n";
            released.flush();
        }
    } readerHookLease;
    // Deliberately construct the lease before the snapshot: C++ destroys local
    // variables in reverse order, so the receipt below is emitted only after
    // queryRoot has released the protected root reference.
    auto queryRoot = m_queryRoots == nullptr ? QueryRootDirectory::Snapshot{} : m_queryRoots->AcquireSnapshot();
    readerHookLease.root=queryRoot.TopologyVersion();
    if (::u1_evidence_query_begin && queryRoot.Valid()) ::u1_evidence_query_begin(queryRoot.TopologyVersion(),queryRoot.EvidenceObject(0));
    if (const char* hookDir = std::getenv("SPTAG_READER_HOOK_DIR"); hookDir != nullptr && *hookDir != '\0')
    {
        const std::filesystem::path dir(hookDir);
        std::error_code hookError;
        std::filesystem::create_directories(dir, hookError);
        std::ofstream entered(dir / "reader_entered", std::ios::trunc);
        entered << "pid=" << static_cast<long long>(::getpid())
                << "root=" << (queryRoot.Valid() ? queryRoot.TopologyVersion() : 0)
                << "generation=" << (queryRoot.Valid() ? queryRoot.HeadGeneration() : 0) << '\n';
        entered.flush();
        const int timeoutMs = std::max(1, std::atoi(std::getenv("SPTAG_READER_HOOK_TIMEOUT_MS") ?: "5000"));
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
        while (!std::filesystem::exists(dir / "allow_release", hookError) &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        const bool permitted = std::filesystem::exists(dir / "allow_release", hookError);
        std::ofstream permittedReceipt(dir / "reader_release_permitted", std::ios::trunc);
        permittedReceipt << "permitted=" << (permitted ? 1 : 0) << '\n'
                         << "root=" << (queryRoot.Valid() ? queryRoot.TopologyVersion() : 0) << '\n'
                         << "generation=" << (queryRoot.Valid() ? queryRoot.HeadGeneration() : 0) << '\n';
        permittedReceipt.flush();
        if (!permitted)
        {
            std::ofstream failure(dir / "reader_hook_failure", std::ios::trunc);
            failure << "reason=release_permission_timeout\n";
            failure.flush();
            return ErrorCode::Fail;
        }
        readerHookLease.directory = dir;
        readerHookLease.root = queryRoot.Valid() ? queryRoot.TopologyVersion() : 0;
        readerHookLease.generation = queryRoot.Valid() ? queryRoot.HeadGeneration() : 0;
        readerHookLease.active = true;
    }
    const char* mixedInjection = std::getenv("SPTAG_QUERY_ROOT_TEST_INJECT_MIXED_TOPOLOGY");
    if (m_queryRoots != nullptr && (p_forceMixedTopology ||
        (mixedInjection != nullptr && std::string(mixedInjection) == "1")))
        queryRoot = m_queryRoots->AcquireMixedTopologySnapshotForTesting();
    if (p_stats != nullptr && queryRoot.Valid())
    {
        p_stats->m_resolvedGen = SearchStats::ResolvedGenerations{};
        p_stats->m_mixedTopology = 0;
        p_stats->m_mixedChecksumOK = true;
        p_stats->m_mixedTopologyDetected = false;
        p_stats->m_mixedRoute = -1;
        p_stats->m_mixedMetadataBaseKey = -1;
        p_stats->m_mixedBlockDeltaBaseKey = -1;
        p_stats->m_queryRootTopologyVersion = queryRoot.TopologyVersion();
        p_stats->m_queryRootHeadGeneration = queryRoot.HeadGeneration();
        p_stats->m_queryRootStorageEpoch = queryRoot.BlockDelta().Epoch();
        p_stats->m_queryRootVisibilityHash = queryRoot.VisibilityHash();
    }
    if (const char* hold = std::getenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS"))
    {
        const auto milliseconds = std::strtol(hold, nullptr, 10);
        if (milliseconds > 0) std::this_thread::sleep_for(std::chrono::milliseconds(milliseconds));
    }
    const auto bktState = queryRoot.Valid() ? queryRoot.BKTState() : nullptr;
    const auto headIndex = bktState != nullptr && bktState->Valid() ? bktState->Evaluator() :
                           (queryRoot.Valid() && queryRoot.HeadIndex() != nullptr ? queryRoot.HeadIndex() :
                                                                                    std::shared_ptr<const VectorIndex>(p_evaluator));
    if (p_useRootEvaluator && bktState != nullptr && bktState->Valid())
        p_evaluator = std::const_pointer_cast<VectorIndex>(bktState->Evaluator());
    if (p_stats != nullptr && bktState != nullptr && bktState->Valid())
    {
        // Record the token carried by the evaluator-owning component itself.
        p_stats->m_resolvedGen.bkt = queryRoot.BKTGeneration();
        p_stats->UpdateMixedTopology();
    }

    const bool accountUniqueCenters = m_options.m_enableBlockDelta && queryRoot.Valid();
    const int headCandidateCount = m_options.m_searchInternalResultNum +
        (accountUniqueCenters ? BlockDeltaDuplicateCenterExpansionLimit : 0);
    const bool ownsQueryResults = p_query.GetResultNum() < headCandidateCount;
    COMMON::QueryResultSet<T>* p_queryResults = ownsQueryResults
        ? new COMMON::QueryResultSet<T>((const T*)p_query.GetTarget(), headCandidateCount)
        : (COMMON::QueryResultSet<T>*)&p_query;

    ErrorCode ret;
    if (::u1_evidence_binding && queryRoot.Valid()) ::u1_evidence_binding("navigation",queryRoot.TopologyVersion(),queryRoot.EvidenceObject(0),headIndex.get(),-1,-1);
    if ((ret = headIndex->SearchIndex(*p_queryResults)) != ErrorCode::Success)
        return ret;

    std::vector<bool> admittedHeads(static_cast<size_t>(p_queryResults->GetResultNum()), false);
    std::vector<bool> duplicateCenters(static_cast<size_t>(p_queryResults->GetResultNum()), false);
    std::vector<int> uniqueCenterRanks(static_cast<size_t>(p_queryResults->GetResultNum()), -1);
    const float limitDist = p_queryResults->GetResult(0)->Dist * m_options.m_maxDistRatio;
    if (accountUniqueCenters)
    {
        struct CenterAdmission
        {
            SizeType representativeHead = -1;
            int routeCount = 0;
        };
        std::vector<CenterAdmission> centers;
        centers.reserve(static_cast<size_t>(m_options.m_searchInternalResultNum));
        int duplicateRoutes = 0;
        const size_t centerBytes = static_cast<size_t>(m_options.m_dim) * sizeof(T);
        for (int rank = 0; rank < p_queryResults->GetResultNum(); ++rank)
        {
            const auto* result = p_queryResults->GetResult(rank);
            if (result->VID == -1 || (limitDist > 0.1 && result->Dist > limitDist)) break;
            const auto routeID = queryRoot.RouteForHead(result->VID);
            if (p_stats != nullptr && queryRoot.Valid()) p_stats->m_resolvedGen.routing = queryRoot.RoutingGeneration();
            if (routeID < 0 || !queryRoot.HasRoute(routeID) || !headIndex->ContainSample(result->VID)) continue;

            int centerRank = -1;
            for (size_t center = 0; center < centers.size(); ++center)
            {
                if (std::memcmp(headIndex->GetSample(centers[center].representativeHead),
                                headIndex->GetSample(result->VID), centerBytes) == 0)
                {
                    centerRank = static_cast<int>(center);
                    break;
                }
            }
            if (centerRank < 0)
            {
                if (centers.size() >= static_cast<size_t>(m_options.m_searchInternalResultNum)) continue;
                centerRank = static_cast<int>(centers.size());
                centers.push_back({result->VID, 1});
                admittedHeads[rank] = true;
            }
            else
            {
                duplicateCenters[rank] = true;
                if (duplicateRoutes >= BlockDeltaDuplicateCenterExpansionLimit) continue;
                ++centers[centerRank].routeCount;
                ++duplicateRoutes;
                admittedHeads[rank] = true;
            }
            uniqueCenterRanks[rank] = centerRank;
        }
    }
    else
    {
        const int admittedCount = std::min(m_options.m_searchInternalResultNum,
                                           p_queryResults->GetResultNum());
        for (int rank = 0; rank < admittedCount; ++rank)
        {
            const auto* result = p_queryResults->GetResult(rank);
            if (result->VID == -1 || (limitDist > 0.1 && result->Dist > limitDist)) break;
            admittedHeads[rank] = true;
            uniqueCenterRanks[rank] = rank;
        }
    }

    if (p_stats != nullptr && p_stats->m_collectHeadCandidates)
    {
        p_stats->m_headCandidates.clear();
        p_stats->m_headCandidates.reserve(p_queryResults->GetResultNum());
        const float diagnosticLimitDist =
            p_queryResults->GetResult(0)->Dist * m_options.m_maxDistRatio;
        for (int rank = 0; rank < p_queryResults->GetResultNum(); ++rank)
        {
            const auto result = p_queryResults->GetResult(rank);
            SearchStats::HeadCandidate candidate;
            candidate.rank = rank;
            candidate.headID = result->VID;
            candidate.distance = result->Dist;
            candidate.uniqueCenterRank = uniqueCenterRanks[rank];
            candidate.duplicateCenter = duplicateCenters[rank];
            candidate.withinDistanceLimit =
                result->VID != -1 && !(diagnosticLimitDist > 0.1 && result->Dist > diagnosticLimitDist);
            if (result->VID != -1)
            {
                candidate.routeID = queryRoot.Valid() ? queryRoot.RouteForHead(result->VID) : result->VID;
            const auto translated = queryRoot.Valid()
                ? queryRoot.Translate(result->VID)
                    : (m_vectorTranslateMap.R() != 0 ? *(m_vectorTranslateMap[result->VID]) : MaxSize);
                candidate.translatedVID = translated == MaxSize ? -1 : static_cast<SizeType>(translated);
                if (p_stats != nullptr && queryRoot.Valid()) p_stats->m_resolvedGen.translation = queryRoot.TranslationGeneration();
                candidate.routeValid = candidate.routeID >= 0 &&
                    (queryRoot.Valid() ? queryRoot.HasRoute(candidate.routeID)
                                       : (m_extraSearcher != nullptr &&
                                          m_extraSearcher->CheckValidPosting(candidate.routeID)));
            }
            candidate.admitted = admittedHeads[rank] && candidate.withinDistanceLimit && candidate.routeValid;
            p_stats->m_headCandidates.emplace_back(std::move(candidate));
        }
    }

    if (m_extraSearcher != nullptr)
    {
        auto workSpace = m_workSpaceFactory->GetWorkSpace();
        if (!workSpace)
        {
            workSpace.reset(new ExtraWorkSpace());
            m_extraSearcher->InitWorkSpace(workSpace.get(), false);
        }
        else
        {
            m_extraSearcher->InitWorkSpace(workSpace.get(), true);
        }
        workSpace->m_deduper.clear();
        workSpace->m_postingIDs.clear();
        workSpace->m_queryRoot = queryRoot;

        if (accountUniqueCenters)
        {
            for (int rank = 0; rank < p_queryResults->GetResultNum(); ++rank)
            {
                auto* result = p_queryResults->GetResult(rank);
                const auto headID = result->VID;
                if (admittedHeads[rank])
                {
                    workSpace->m_postingIDs.emplace_back(queryRoot.RouteForHead(headID));
                    result->VID = static_cast<SizeType>(queryRoot.Translate(headID));
                    if (p_stats != nullptr && queryRoot.Valid()) p_stats->m_resolvedGen.translation = queryRoot.TranslationGeneration();
                    if (result->VID != MaxSize) continue;
                }
                result->VID = -1;
                result->Dist = MaxDist;
            }
        }
        else
        {
            int i = 0;
            for (; i < m_options.m_searchInternalResultNum; ++i)
            {
                auto res = p_queryResults->GetResult(i);
                if (res->VID == -1 || (limitDist > 0.1 && res->Dist > limitDist))
                    break;
                const auto headID = res->VID;
                const auto routeID = queryRoot.Valid() ? queryRoot.RouteForHead(headID) : headID;
                if (routeID >= 0 && (queryRoot.Valid() ? queryRoot.HasRoute(routeID) : m_extraSearcher->CheckValidPosting(routeID)))
                {
                    workSpace->m_postingIDs.emplace_back(routeID);
                }
                if (queryRoot.Valid())
                    res->VID = static_cast<SizeType>(queryRoot.Translate(headID));
                    if (p_stats != nullptr && queryRoot.Valid()) p_stats->m_resolvedGen.translation = queryRoot.TranslationGeneration();
                else if (m_vectorTranslateMap.R() != 0)
                    res->VID = static_cast<SizeType>(*(m_vectorTranslateMap[headID]));
                else
                {
                    res->VID = -1;
                    res->Dist = MaxDist;
                }
                if (res->VID == MaxSize)
                {
                    res->VID = -1;
                    res->Dist = MaxDist;
                }
            }

            for (; i < p_queryResults->GetResultNum(); ++i)
            {
                auto res = p_queryResults->GetResult(i);
                if (res->VID == -1)
                    break;

                const auto headID = res->VID;
                if (queryRoot.Valid())
                    res->VID = static_cast<SizeType>(queryRoot.Translate(headID));
                else if (m_vectorTranslateMap.R() != 0)
                    res->VID = static_cast<SizeType>(*(m_vectorTranslateMap[headID]));
                else
                {
                    res->VID = -1;
                    res->Dist = MaxDist;
                }
                if (res->VID == MaxSize)
                {
                    res->VID = -1;
                    res->Dist = MaxDist;
                }
            }
        }
        p_queryResults->Reverse();
        if (p_stats != nullptr && queryRoot.Valid())
        {
            for (const auto routeID : workSpace->m_postingIDs)
            {
                const auto* metadata = queryRoot.Metadata(routeID);
                const auto blockBase = queryRoot.BlockDelta().BaseKey(routeID);
                if (metadata == nullptr || metadata->physicalBaseKey != blockBase)
                {
                    p_stats->m_mixedChecksumOK = false;
                    p_stats->m_mixedTopologyDetected = true;
                    p_stats->m_mixedRoute = routeID;
                    p_stats->m_mixedMetadataBaseKey = metadata == nullptr ? -1 : metadata->physicalBaseKey;
                    p_stats->m_mixedBlockDeltaBaseKey = blockBase;
                    return ErrorCode::DiskIOFail;
                }
            }
        }
        if ((ret = m_extraSearcher->SearchIndex(workSpace.get(), *p_queryResults, p_evaluator, p_stats)) !=
            ErrorCode::Success)
            return ret;
        workSpace->m_queryRoot = {}; // completed I/O must not pin an old version in the workspace cache
        m_workSpaceFactory->ReturnWorkSpace(std::move(workSpace));
        p_queryResults->SortResult();
    }

    if (ownsQueryResults)
    {
        std::copy(p_queryResults->GetResults(), p_queryResults->GetResults() + p_query.GetResultNum(),
                  p_query.GetResults());
        p_query.SetScanned(p_queryResults->GetScanned());
        delete p_queryResults;
    }

    if (p_query.WithMeta() && nullptr != m_pMetadata)
    {
        for (int i = 0; i < p_query.GetResultNum(); ++i)
        {
            SizeType result = p_query.GetResult(i)->VID;
            if (result >= m_pMetadata->Count())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "Query result VID exceeds committed metadata: %d >= %d (visibility %d).\n",
                             result, m_pMetadata->Count(), GetNumSamples());
                return ErrorCode::FailedParseValue;
            }
            p_query.SetMetadata(i, (result < 0) ? ByteArray::c_empty : m_pMetadata->GetMetadataCopy(result));
        }
    }
    return ErrorCode::Success;
}

template <typename T>
ErrorCode Index<T>::SearchIndexIterative(QueryResult &p_headQuery, QueryResult &p_query,
                                         COMMON::WorkSpace *p_indexWorkspace, ExtraWorkSpace *p_extraWorkspace,
                                         int p_batch, int &resultCount, bool first) const
{
    if (!m_bReady)
        return ErrorCode::EmptyIndex;

    // The dynamic iterative reader has no block-delta implementation. Reject it
    // before it can observe mutable head state outside a QueryRoot snapshot.
    if (m_options.m_enableBlockDelta)
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                     "Iterative search is not supported while block-delta mode is enabled.\n");
        return ErrorCode::Undefined;
    }

    COMMON::QueryResultSet<T> *p_headQueryResults = (COMMON::QueryResultSet<T> *)&p_headQuery;
    COMMON::QueryResultSet<T> *p_queryResults = (COMMON::QueryResultSet<T> *)&p_query;

    if (first)
    {
        p_headQueryResults->SetResultNum(m_options.m_searchInternalResultNum);
        p_headQueryResults->Reset();
        m_index->SearchIndexIterativeFromNeareast(*p_headQueryResults, p_indexWorkspace, true);
        p_extraWorkspace->m_loadPosting = true;
    }

    bool continueSearch = true;
    resultCount = 0;
    while (continueSearch && resultCount < p_batch)
    {
        bool oldRelaxedMono = p_extraWorkspace->m_relaxedMono;
        ErrorCode ret = SearchDiskIndexIterative(p_headQuery, p_query, p_extraWorkspace);
        bool found = (ret == ErrorCode::Success);
        if (!found && ret != ErrorCode::VectorNotFound) return ret;
        p_extraWorkspace->m_loadPosting = false;
        if (!found)
        {
            p_headQueryResults->SetResultNum(m_options.m_headBatch);
            p_headQueryResults->Reset();
            continueSearch = m_index->SearchIndexIterativeFromNeareast(*p_headQueryResults, p_indexWorkspace, false);
            p_extraWorkspace->m_loadPosting = true;

            if (!oldRelaxedMono && p_extraWorkspace->m_relaxedMono)
                continueSearch = false;
        }
        else
            resultCount++;
    }
    p_queryResults->SortResult();

    if (p_query.WithMeta() && nullptr != m_pMetadata)
    {
        for (int i = 0; i < resultCount; ++i)
        {
            SizeType result = p_query.GetResult(i)->VID;
            p_query.SetMetadata(i, (result < 0) ? ByteArray::c_empty : m_pMetadata->GetMetadataCopy(result));
        }
    }
    return ErrorCode::Success;
}

template <typename T>
std::shared_ptr<ResultIterator> Index<T>::GetIterator(const void *p_target, bool p_searchDeleted, std::function<bool(const ByteArray&)> p_filterFunc, int p_maxCheck) const
{
    if (!m_bReady)
        return nullptr;
    if (m_options.m_enableBlockDelta)
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                     "Result iterators are not supported while block-delta mode is enabled.\n");
        return nullptr;
    }
    auto extraWorkspace = m_workSpaceFactory->GetWorkSpace();
    if (!extraWorkspace)
    {
        extraWorkspace.reset(new ExtraWorkSpace());
        m_extraSearcher->InitWorkSpace(extraWorkspace.get(), false);
    }
    else
    {
        m_extraSearcher->InitWorkSpace(extraWorkspace.get(), true);
    }
    extraWorkspace->m_filterFunc = p_filterFunc;
    extraWorkspace->m_relaxedMono = false;
    extraWorkspace->m_loadedPostingNum = 0;
    extraWorkspace->m_deduper.clear();
    extraWorkspace->m_postingIDs.clear();
    std::shared_ptr<ResultIterator> resultIterator = std::make_shared<SPANNResultIterator<T>>(
        this, m_index.get(), p_target, std::move(extraWorkspace),
        max(m_options.m_headBatch, m_options.m_searchInternalResultNum), p_maxCheck);
    return resultIterator;
}

template <typename T>
ErrorCode Index<T>::SearchIndexIterativeNext(QueryResult &p_query, COMMON::WorkSpace *workSpace, int p_batch,
                                             int &resultCount, bool p_isFirst, bool p_searchDeleted) const
{
    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "ITERATIVE NOT SUPPORT FOR SPANN");
    return ErrorCode::Undefined;
}

template <typename T> ErrorCode Index<T>::SearchIndexIterativeEnd(std::unique_ptr<COMMON::WorkSpace> space) const
{
    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "SearchIndexIterativeEnd NOT SUPPORT FOR SPANN");
    return ErrorCode::Fail;
}

template <typename T>
ErrorCode Index<T>::SearchIndexIterativeEnd(std::unique_ptr<SPANN::ExtraWorkSpace> extraWorkspace) const
{
    if (!m_bReady)
        return ErrorCode::EmptyIndex;

    if (extraWorkspace != nullptr)
        m_workSpaceFactory->ReturnWorkSpace(std::move(extraWorkspace));

    return ErrorCode::Success;
}

template <typename T>
bool Index<T>::SearchIndexIterativeFromNeareast(QueryResult &p_query, COMMON::WorkSpace *p_space, bool p_isFirst,
                                                bool p_searchDeleted) const
{
    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "SearchIndexIterativeFromNeareast NOT SUPPORT FOR SPANN");
    return false;
}

template <typename T>
ErrorCode Index<T>::SearchIndexWithFilter(QueryResult &p_query, std::function<bool(const ByteArray &)> filterFunc,
                                          int maxCheck, bool p_searchDeleted) const
{
    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Not Support Filter on SPANN Index!\n");
    return ErrorCode::Fail;
}

template <typename T> ErrorCode Index<T>::SearchDiskIndex(QueryResult &p_query, SearchStats *p_stats) const
{
    if (nullptr == m_extraSearcher)
        return ErrorCode::EmptyIndex;

    COMMON::QueryResultSet<T> *p_queryResults = (COMMON::QueryResultSet<T> *)&p_query;
    const auto queryRoot = m_queryRoots == nullptr ? QueryRootDirectory::Snapshot{} : m_queryRoots->AcquireSnapshot();

    if (p_stats != nullptr && p_stats->m_collectHeadCandidates)
    {
        p_stats->m_headCandidates.clear();
        p_stats->m_queryRootTopologyVersion = queryRoot.Valid() ? queryRoot.TopologyVersion() : 0;
        p_stats->m_queryRootHeadGeneration = queryRoot.Valid() ? queryRoot.HeadGeneration() : 0;
        p_stats->m_queryRootStorageEpoch = queryRoot.Valid() ? queryRoot.BlockDelta().Epoch() : 0;
        p_stats->m_queryRootVisibilityHash = queryRoot.Valid() ? queryRoot.VisibilityHash() : 0;
    }
    if (p_stats != nullptr && p_stats->m_collectPostingAccesses)
        p_stats->m_postingAccesses.clear();

    const auto gate73NowUs = []() -> std::uint64_t {
        return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count());
    };
    if (p_stats != nullptr && p_stats->m_collectGate73Phases)
        p_stats->m_gate73WorkspaceAcquireBeginUs = gate73NowUs();
    auto workSpace = m_workSpaceFactory->GetWorkSpace();
    const bool gate73WorkspaceReused = static_cast<bool>(workSpace);
    if (!workSpace)
    {
        workSpace.reset(new ExtraWorkSpace());
        m_extraSearcher->InitWorkSpace(workSpace.get(), false);
    }
    else
    {
        m_extraSearcher->InitWorkSpace(workSpace.get(), true);
    }
    if (p_stats != nullptr && p_stats->m_collectGate73Phases)
    {
        p_stats->m_gate73WorkspaceAcquiredUs = gate73NowUs();
        p_stats->m_gate73WorkspaceReused = gate73WorkspaceReused;
    }
    if (p_stats != nullptr && p_stats->m_collectGate74PostingPhases)
        p_stats->m_gate74PostWorkspaceBeginUs = gate73NowUs();

    workSpace->m_deduper.clear();
    workSpace->m_postingIDs.clear();
    workSpace->m_queryRoot = queryRoot;

    float limitDist = p_queryResults->GetResult(0)->Dist * m_options.m_maxDistRatio;
    int i = 0;
    for (; i < m_options.m_searchInternalResultNum; ++i)
    {
        auto res = p_queryResults->GetResult(i);
        if (res->VID == -1 || (limitDist > 0.1 && res->Dist > limitDist))
            break;
        const auto headID = res->VID;
        const auto routeID = queryRoot.Valid() ? queryRoot.RouteForHead(headID) : headID;
        const bool routeValid = routeID >= 0 &&
            (queryRoot.Valid() ? queryRoot.HasRoute(routeID) : m_extraSearcher->CheckValidPosting(routeID));
        if (p_stats != nullptr && p_stats->m_collectHeadCandidates)
        {
            SearchStats::HeadCandidate candidate;
            candidate.rank = i;
            candidate.headID = headID;
            candidate.routeID = routeID;
            candidate.distance = res->Dist;
            candidate.uniqueCenterRank = i;
            candidate.withinDistanceLimit = true;
            candidate.routeValid = routeValid;
            candidate.admitted = routeValid;
            const auto translated = queryRoot.Valid()
                ? queryRoot.Translate(headID)
                : (m_vectorTranslateMap.R() != 0 ? *(m_vectorTranslateMap[headID]) : MaxSize);
            candidate.translatedVID = translated == MaxSize ? -1 : static_cast<SizeType>(translated);
            p_stats->m_headCandidates.emplace_back(std::move(candidate));
        }
        if (routeValid)
        {
            workSpace->m_postingIDs.emplace_back(routeID);
        }

        if (queryRoot.Valid())
            res->VID = static_cast<SizeType>(queryRoot.Translate(headID));
        else if (m_vectorTranslateMap.R() != 0)
            res->VID = static_cast<SizeType>(*(m_vectorTranslateMap[headID]));
        else
        {
            res->VID = -1;
            res->Dist = MaxDist;
        }
        if (res->VID == MaxSize)
        {
            res->VID = -1;
            res->Dist = MaxDist;
        }
    }

    for (; i < p_queryResults->GetResultNum(); ++i)
    {
        auto res = p_queryResults->GetResult(i);
        if (res->VID == -1)
            break;
        const auto headID = res->VID;
        if (queryRoot.Valid())
            res->VID = static_cast<SizeType>(queryRoot.Translate(headID));
        else if (m_vectorTranslateMap.R() != 0)
            res->VID = static_cast<SizeType>(*(m_vectorTranslateMap[headID]));
        else
        {
            res->VID = -1;
            res->Dist = MaxDist;
        }
        if (res->VID == MaxSize)
        {
            res->VID = -1;
            res->Dist = MaxDist;
        }
    }

    p_queryResults->Reverse();
    const auto ret = m_extraSearcher->SearchIndex(workSpace.get(), *p_queryResults, AcquireWriterIndex(), p_stats);
    workSpace->m_queryRoot = {}; // no retained query snapshot after last access
    m_workSpaceFactory->ReturnWorkSpace(std::move(workSpace));
    if (ret != ErrorCode::Success)
    {
        if (p_stats != nullptr && p_stats->m_collectGate74PostingPhases)
            p_stats->m_gate74PostWorkspaceEndUs = gate73NowUs();
        return ret;
    }
    p_queryResults->SortResult();
    if (p_stats != nullptr && p_stats->m_collectGate74PostingPhases)
        p_stats->m_gate74PostWorkspaceEndUs = gate73NowUs();
    return ErrorCode::Success;
}

template <typename T>
ErrorCode Index<T>::SearchDiskIndexIterative(QueryResult &p_headQuery, QueryResult &p_query,
                                        ExtraWorkSpace *extraWorkspace) const
{
    if (extraWorkspace->m_loadPosting)
    {
        COMMON::QueryResultSet<T> *p__headQueryResults = (COMMON::QueryResultSet<T> *)&p_headQuery;
        // std::shared_ptr<ExtraWorkSpace> workSpace = m_workSpacePool->Rent();
        // workSpace->m_deduper.clear();
        extraWorkspace->m_postingIDs.clear();

        // float limitDist = p_queryResults->GetResult(0)->Dist * m_options.m_maxDistRatio;

        for (int i = 0; i < p__headQueryResults->GetResultNum(); ++i)
        {
            auto res = p__headQueryResults->GetResult(i);
            // break or continue
            if (res->VID == -1)
                break;
            if (m_extraSearcher->CheckValidPosting(res->VID))
            {
                extraWorkspace->m_postingIDs.emplace_back(res->VID);
            }

            if (m_vectorTranslateMap.R() != 0)
                res->VID = static_cast<SizeType>(*(m_vectorTranslateMap[res->VID]));
            else
            {
                res->VID = -1;
                res->Dist = MaxDist;
            }
            if (res->VID == MaxSize)
            {
                res->VID = -1;
                res->Dist = MaxDist;
            }
        }
        extraWorkspace->m_loadedPostingNum += (int)(extraWorkspace->m_postingIDs.size());
    }

    ErrorCode ret = m_extraSearcher->SearchIterativeNext(extraWorkspace, p_headQuery, p_query,
                                                          AcquireWriterIndex(), this);
    if (ret == ErrorCode::VectorNotFound && extraWorkspace->m_loadedPostingNum >= m_options.m_searchInternalResultNum)
        extraWorkspace->m_relaxedMono = true;
    return ret;
}

template <typename T> std::unique_ptr<COMMON::WorkSpace> Index<T>::RentWorkSpace(int batch, std::function<bool(const ByteArray&)> p_filterFunc, int p_maxCheck) const
{
    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "RentWorkSpace NOT SUPPORT FOR SPANN");
    return nullptr;
}

template <typename T>
ErrorCode Index<T>::DebugSearchDiskIndex(QueryResult &p_query, int p_subInternalResultNum, int p_internalResultNum,
                                         SearchStats *p_stats, std::set<int> *truth,
                                         std::map<int, std::set<int>> *found) const
{
    if (nullptr == m_extraSearcher)
        return ErrorCode::EmptyIndex;

    const auto queryRoot = m_queryRoots == nullptr ? QueryRootDirectory::Snapshot{} : m_queryRoots->AcquireSnapshot();

    COMMON::QueryResultSet<T> newResults(*((COMMON::QueryResultSet<T> *)&p_query));
    for (int i = 0; i < newResults.GetResultNum(); ++i)
    {
        auto res = newResults.GetResult(i);
        if (res->VID == -1)
            break;

        auto global_VID = -1;
        const auto headID = res->VID;
        if (queryRoot.Valid())
            global_VID = static_cast<SizeType>(queryRoot.Translate(headID));
        else if (m_vectorTranslateMap.R() != 0)
            global_VID = static_cast<SizeType>(*(m_vectorTranslateMap[headID]));
        if (truth && truth->count(global_VID))
            (*found)[res->VID].insert(global_VID);
        res->VID = global_VID;
    }
    newResults.Reverse();

    auto workSpace = m_workSpaceFactory->GetWorkSpace();
    if (!workSpace)
    {
        workSpace.reset(new ExtraWorkSpace());
        m_extraSearcher->InitWorkSpace(workSpace.get(), false);
    }
    else
    {
        m_extraSearcher->InitWorkSpace(workSpace.get(), true);
    }
    workSpace->m_deduper.clear();
    workSpace->m_queryRoot = queryRoot;

    int partitions = (p_internalResultNum + p_subInternalResultNum - 1) / p_subInternalResultNum;
    float limitDist = p_query.GetResult(0)->Dist * m_options.m_maxDistRatio;
    for (SizeType p = 0; p < partitions; p++)
    {
        int subInternalResultNum = min(p_subInternalResultNum, p_internalResultNum - p_subInternalResultNum * p);

        workSpace->m_postingIDs.clear();

        for (int i = p * p_subInternalResultNum; i < p * p_subInternalResultNum + subInternalResultNum; i++)
        {
            auto res = p_query.GetResult(i);
            if (res->VID == -1 || (limitDist > 0.1 && res->Dist > limitDist))
                break;
            const auto headID = res->VID;
            const auto routeID = queryRoot.Valid() ? queryRoot.RouteForHead(headID) : headID;
            if (routeID < 0 || (queryRoot.Valid() ? !queryRoot.HasRoute(routeID) : !m_extraSearcher->CheckValidPosting(routeID)))
                continue;
            workSpace->m_postingIDs.emplace_back(routeID);
        }

        const auto ret = m_extraSearcher->SearchIndex(workSpace.get(), newResults, AcquireWriterIndex(),
                                                       p_stats, truth, found);
        if (ret != ErrorCode::Success)
        {
            workSpace->m_queryRoot = {}; // completed I/O must not pin an old version in the workspace cache
        m_workSpaceFactory->ReturnWorkSpace(std::move(workSpace));
            return ret;
        }
    }
    workSpace->m_queryRoot = {}; // no retained query snapshot after last access
    m_workSpaceFactory->ReturnWorkSpace(std::move(workSpace));
    newResults.SortResult();
    std::copy(newResults.GetResults(), newResults.GetResults() + newResults.GetResultNum(), p_query.GetResults());
    return ErrorCode::Success;
}

template <typename T>
ErrorCode Index<T>::ResolveTargetMembership(const std::set<SizeType>& targets,
                                            std::vector<TargetMembershipRecord>& records,
                                            TargetMembershipCoverage& coverage) const
{
    records.clear();
    coverage = TargetMembershipCoverage{};
    if (m_extraSearcher == nullptr || m_queryRoots == nullptr) {
        coverage.reason = "missing_extra_searcher_or_query_root";
        return ErrorCode::Undefined;
    }
    const auto snapshot = m_queryRoots->AcquireSnapshot();
    if (!snapshot.Valid()) {
        coverage.reason = "invalid_query_root_snapshot";
        return ErrorCode::Undefined;
    }
    return m_extraSearcher->ResolveTargetMembership(snapshot, targets, records, coverage);
}
#pragma endregion

template <typename T>
ErrorCode Index<T>::GetPostingDebug(SizeType vid, std::vector<SizeType> &VIDs, std::shared_ptr<VectorSet> &vecs)
{
    VIDs.clear();
    if (!m_extraSearcher)
        return ErrorCode::EmptyIndex;
    if (!m_extraSearcher->CheckValidPosting(vid))
        return ErrorCode::Fail;

    auto workSpace = m_workSpaceFactory->GetWorkSpace();
    if (!workSpace)
    {
        workSpace.reset(new ExtraWorkSpace());
        m_extraSearcher->InitWorkSpace(workSpace.get(), false);
    }
    else
    {
        m_extraSearcher->InitWorkSpace(workSpace.get(), true);
    }
    workSpace->m_deduper.clear();

    auto out = m_extraSearcher->GetPostingDebug(workSpace.get(), AcquireWriterIndex(), vid, VIDs, vecs);
    workSpace->m_queryRoot = {}; // no retained query snapshot after last access
    m_workSpaceFactory->ReturnWorkSpace(std::move(workSpace));
    return out;
}

template <typename T> void Index<T>::SelectHeadAdjustOptions(int p_vectorCount)
{
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Begin Adjust Parameters...\n");

    if (m_options.m_headVectorCount != 0)
        m_options.m_ratio = m_options.m_headVectorCount * 1.0 / p_vectorCount;
    int headCnt = static_cast<int>(std::round(m_options.m_ratio * p_vectorCount));
    if (headCnt == 0)
    {
        for (double minCnt = 1; headCnt == 0; minCnt += 0.2)
        {
            m_options.m_ratio = minCnt / p_vectorCount;
            headCnt = static_cast<int>(std::round(m_options.m_ratio * p_vectorCount));
        }

        SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                     "Setting requires to select none vectors as head, adjusted it to %d vectors\n", headCnt);
    }

    if (m_options.m_iBKTKmeansK > headCnt)
    {
        m_options.m_iBKTKmeansK = headCnt;
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Setting of cluster number is less than head count, adjust it to %d\n",
                     headCnt);
    }

    if (m_options.m_selectThreshold == 0)
    {
        m_options.m_selectThreshold = min(p_vectorCount - 1, static_cast<int>(1 / m_options.m_ratio));
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Set SelectThreshold to %d\n", m_options.m_selectThreshold);
    }

    if (m_options.m_splitThreshold == 0)
    {
        m_options.m_splitThreshold = min(p_vectorCount - 1, static_cast<int>(m_options.m_selectThreshold * 2));
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Set SplitThreshold to %d\n", m_options.m_splitThreshold);
    }

    if (m_options.m_splitFactor == 0)
    {
        m_options.m_splitFactor = min(p_vectorCount - 1, static_cast<int>(std::round(1 / m_options.m_ratio) + 0.5));
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Set SplitFactor to %d\n", m_options.m_splitFactor);
    }
}

template <typename T>
int Index<T>::SelectHeadDynamicallyInternal(const std::shared_ptr<COMMON::BKTree> p_tree, int p_nodeID,
                                            const Options &p_opts, std::vector<int> &p_selected)
{
    typedef std::pair<int, int> CSPair;
    std::vector<CSPair> children;
    int childrenSize = 1;
    const auto &node = (*p_tree)[p_nodeID];
    if (node.childStart >= 0)
    {
        children.reserve(node.childEnd - node.childStart);
        for (int i = node.childStart; i < node.childEnd; ++i)
        {
            int cs = SelectHeadDynamicallyInternal(p_tree, i, p_opts, p_selected);
            if (cs > 0)
            {
                children.emplace_back(i, cs);
                childrenSize += cs;
            }
        }
    }

    if (childrenSize >= p_opts.m_selectThreshold)
    {
        if (node.centerid < (*p_tree)[0].centerid)
        {
            p_selected.push_back(node.centerid);
        }

        if (childrenSize > p_opts.m_splitThreshold)
        {
            std::sort(children.begin(), children.end(),
                      [](const CSPair &a, const CSPair &b) { return a.second > b.second; });

            size_t selectCnt = static_cast<size_t>(std::ceil(childrenSize * 1.0 / p_opts.m_splitFactor) + 0.5);
            // if (selectCnt > 1) selectCnt -= 1;
            for (size_t i = 0; i < selectCnt && i < children.size(); ++i)
            {
                p_selected.push_back((*p_tree)[children[i].first].centerid);
            }
        }

        return 0;
    }

    return childrenSize;
}

template <typename T>
void Index<T>::SelectHeadDynamically(const std::shared_ptr<COMMON::BKTree> p_tree, int p_vectorCount,
                                     std::vector<int> &p_selected)
{
    p_selected.clear();
    p_selected.reserve(p_vectorCount);

    if (static_cast<int>(std::round(m_options.m_ratio * p_vectorCount)) >= p_vectorCount)
    {
        for (int i = 0; i < p_vectorCount; ++i)
        {
            p_selected.push_back(i);
        }

        return;
    }
    Options opts = m_options;

    int selectThreshold = m_options.m_selectThreshold;
    int splitThreshold = m_options.m_splitThreshold;

    double minDiff = 100;
    for (int select = 2; select <= m_options.m_selectThreshold; ++select)
    {
        opts.m_selectThreshold = select;
        opts.m_splitThreshold = m_options.m_splitThreshold;

        int l = m_options.m_splitFactor;
        int r = m_options.m_splitThreshold;

        while (l < r - 1)
        {
            opts.m_splitThreshold = (l + r) / 2;
            p_selected.clear();

            SelectHeadDynamicallyInternal(p_tree, 0, opts, p_selected);
            std::sort(p_selected.begin(), p_selected.end());
            p_selected.erase(std::unique(p_selected.begin(), p_selected.end()), p_selected.end());

            double diff = static_cast<double>(p_selected.size()) / p_vectorCount - m_options.m_ratio;

            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Select Threshold: %d, Split Threshold: %d, diff: %.2lf%%.\n",
                         opts.m_selectThreshold, opts.m_splitThreshold, diff * 100.0);

            if (minDiff > fabs(diff))
            {
                minDiff = fabs(diff);

                selectThreshold = opts.m_selectThreshold;
                splitThreshold = opts.m_splitThreshold;
            }

            if (diff > 0)
            {
                l = (l + r) / 2;
            }
            else
            {
                r = (l + r) / 2;
            }
        }
    }

    opts.m_selectThreshold = selectThreshold;
    opts.m_splitThreshold = splitThreshold;

    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Final Select Threshold: %d, Split Threshold: %d.\n",
                 opts.m_selectThreshold, opts.m_splitThreshold);

    p_selected.clear();
    SelectHeadDynamicallyInternal(p_tree, 0, opts, p_selected);
    std::sort(p_selected.begin(), p_selected.end());
    p_selected.erase(std::unique(p_selected.begin(), p_selected.end()), p_selected.end());
}

template <typename T>
template <typename InternalDataType>
bool Index<T>::SelectHeadInternal(std::shared_ptr<Helper::VectorSetReader> &p_reader)
{
    std::shared_ptr<VectorSet> vectorset = p_reader->GetVectorSet();
    if (m_options.m_distCalcMethod == DistCalcMethod::Cosine && !p_reader->IsNormalized())
        vectorset->Normalize(m_options.m_iSelectHeadNumberOfThreads);
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Begin initial data (%d,%d)...\n", vectorset->Count(),
                 vectorset->Dimension());

    COMMON::Dataset<InternalDataType> data(vectorset->Count(), vectorset->Dimension(), vectorset->Count(),
                                           vectorset->Count() + 1, (InternalDataType *)vectorset->GetData());

    auto t1 = std::chrono::high_resolution_clock::now();
    SelectHeadAdjustOptions(data.R());
    std::vector<int> selected;
    if (data.R() == 1)
    {
        selected.push_back(0);
    }
    else if (Helper::StrUtils::StrEqualIgnoreCase(m_options.m_selectType.c_str(), "Random"))
    {
        std::mt19937 rg;
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start generating Random head.\n");
        selected.resize(data.R());
        for (int i = 0; i < data.R(); i++)
            selected[i] = i;
        std::shuffle(selected.begin(), selected.end(), rg);
        int headCnt = static_cast<int>(std::round(m_options.m_ratio * data.R()));
        selected.resize(headCnt);
    }
    else if (Helper::StrUtils::StrEqualIgnoreCase(m_options.m_selectType.c_str(), "BKT"))
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start generating BKT.\n");
        std::shared_ptr<COMMON::BKTree> bkt = std::make_shared<COMMON::BKTree>();
        bkt->m_iBKTKmeansK = m_options.m_iBKTKmeansK;
        bkt->m_iBKTLeafSize = m_options.m_iBKTLeafSize;
        bkt->m_iSamples = m_options.m_iSamples;
        bkt->m_iTreeNumber = m_options.m_iTreeNumber;
        bkt->m_fBalanceFactor = m_options.m_fBalanceFactor;
        bkt->m_pQuantizer = m_pQuantizer;
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start invoking BuildTrees.\n");
        SPTAGLIB_LOG(
            Helper::LogLevel::LL_Info,
            "BKTKmeansK: %d, BKTLeafSize: %d, Samples: %d, BKTLambdaFactor:%f TreeNumber: %d, ThreadNum: %d.\n",
            bkt->m_iBKTKmeansK, bkt->m_iBKTLeafSize, bkt->m_iSamples, bkt->m_fBalanceFactor, bkt->m_iTreeNumber,
            m_options.m_iSelectHeadNumberOfThreads);

        bkt->BuildTrees<InternalDataType>(data, m_options.m_distCalcMethod, m_options.m_iSelectHeadNumberOfThreads,
                                          nullptr, nullptr, true);
        auto t2 = std::chrono::high_resolution_clock::now();
        double elapsedSeconds = std::chrono::duration_cast<std::chrono::seconds>(t2 - t1).count();
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "End invoking BuildTrees.\n");
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Invoking BuildTrees used time: %.2lf minutes (about %.2lf hours).\n",
                     elapsedSeconds / 60.0, elapsedSeconds / 3600.0);

        if (m_options.m_saveBKT)
        {
            std::stringstream bktFileNameBuilder;
            bktFileNameBuilder << m_options.m_vectorPath << ".bkt." << m_options.m_iBKTKmeansK << "_"
                               << m_options.m_iBKTLeafSize << "_" << m_options.m_iTreeNumber << "_"
                               << m_options.m_iSamples << "_" << static_cast<int>(m_options.m_distCalcMethod) << ".bin";
            bkt->SaveTrees(bktFileNameBuilder.str());
        }
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Finish generating BKT.\n");

        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start selecting nodes...Select Head Dynamically...\n");
        SelectHeadDynamically(bkt, data.R(), selected);

        if (selected.empty())
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Can't select any vector as head with current settings\n");
            return false;
        }
    }

    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Seleted Nodes: %u, about %.2lf%% of total.\n",
                 static_cast<unsigned int>(selected.size()), selected.size() * 100.0 / data.R());

    if (!m_options.m_noOutput)
    {
        std::sort(selected.begin(), selected.end());

        std::shared_ptr<Helper::DiskIO> output = SPTAG::f_createIO(), outputIDs = SPTAG::f_createIO();
        if (output == nullptr || outputIDs == nullptr ||
            !output->Initialize((m_options.m_indexDirectory + FolderSep + m_options.m_headVectorFile).c_str(),
                                std::ios::binary | std::ios::out) ||
            !outputIDs->Initialize((m_options.m_indexDirectory + FolderSep + m_options.m_headIDFile).c_str(),
                                   std::ios::binary | std::ios::out))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to create output file:%s %s\n",
                         (m_options.m_indexDirectory + FolderSep + m_options.m_headVectorFile).c_str(),
                         (m_options.m_indexDirectory + FolderSep + m_options.m_headIDFile).c_str());
            return false;
        }

        SizeType val = static_cast<SizeType>(selected.size());
        if (output->WriteBinary(sizeof(val), reinterpret_cast<char *>(&val)) != sizeof(val))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to write output file!\n");
            return false;
        }
        if (outputIDs->WriteBinary(sizeof(val), reinterpret_cast<char *>(&val)) != sizeof(val))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to write outputID file!\n");
            return false;
        }
        DimensionType dt = data.C();
        if (output->WriteBinary(sizeof(dt), reinterpret_cast<char *>(&dt)) != sizeof(dt))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to write output file!\n");
            return false;
        }
        dt = 1;
        if (outputIDs->WriteBinary(sizeof(dt), reinterpret_cast<char *>(&dt)) != sizeof(dt))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to write outputID file!\n");
            return false;
        }
        for (int i = 0; i < selected.size(); i++)
        {
            uint64_t vid = static_cast<uint64_t>(selected[i]);
            if (outputIDs->WriteBinary(sizeof(vid), reinterpret_cast<char *>(&vid)) != sizeof(vid))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to write output file!\n");
                return false;
            }

            if (output->WriteBinary(sizeof(InternalDataType) * data.C(), (char *)(data[vid])) !=
                sizeof(InternalDataType) * data.C())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to write output file!\n");
                return false;
            }
        }
    }
    auto t3 = std::chrono::high_resolution_clock::now();
    double elapsedSeconds = std::chrono::duration_cast<std::chrono::seconds>(t3 - t1).count();
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Total used time: %.2lf minutes (about %.2lf hours).\n",
                 elapsedSeconds / 60.0, elapsedSeconds / 3600.0);
    return true;
}

template <typename T> ErrorCode Index<T>::BuildIndexInternal(std::shared_ptr<Helper::VectorSetReader> &p_reader)
{
    if (!(m_options.m_indexDirectory.empty()) && !(direxists(m_options.m_indexDirectory.c_str())))
    {
        mkdir(m_options.m_indexDirectory.c_str());
    }
    if (!(m_options.m_persistentBufferPath.empty()) && !(direxists(m_options.m_persistentBufferPath.c_str())))
    {
        mkdir(m_options.m_persistentBufferPath.c_str());
    }
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Begin Select Head...\n");
    auto t1 = std::chrono::high_resolution_clock::now();
    if (m_options.m_selectHead)
    {
        bool success = false;
        if (m_pQuantizer)
        {
            success = SelectHeadInternal<std::uint8_t>(p_reader);
        }
        else
        {
            success = SelectHeadInternal<T>(p_reader);
        }
        if (!success)
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "SelectHead Failed!\n");
            return ErrorCode::Fail;
        }
    }
    auto t2 = std::chrono::high_resolution_clock::now();
    double selectHeadTime = std::chrono::duration_cast<std::chrono::seconds>(t2 - t1).count();
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "select head time: %.2lfs\n", selectHeadTime);

    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Begin Build Head...\n");
    if (m_options.m_buildHead)
    {
        auto valueType = m_pQuantizer ? SPTAG::VectorValueType::UInt8 : m_options.m_valueType;
        auto dims = m_pQuantizer ? m_pQuantizer->GetNumSubvectors() : m_options.m_dim;

        m_index = SPTAG::VectorIndex::CreateInstance(m_options.m_indexAlgoType, valueType);
        m_index->SetParameter("DistCalcMethod", SPTAG::Helper::Convert::ConvertToString(m_options.m_distCalcMethod));
        m_index->SetQuantizer(m_pQuantizer);
        for (const auto &iter : m_headParameters)
        {
            m_index->SetParameter(iter.first.c_str(), iter.second.c_str());
        }

        std::shared_ptr<Helper::ReaderOptions> vectorOptions(
            new Helper::ReaderOptions(valueType, dims, VectorFileType::DEFAULT));
        auto vectorReader = Helper::VectorSetReader::CreateInstance(vectorOptions);
        if (ErrorCode::Success !=
            vectorReader->LoadFile(m_options.m_indexDirectory + FolderSep + m_options.m_headVectorFile))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to read head vector file.\n");
            return ErrorCode::Fail;
        }
        {
            auto headvectorset = vectorReader->GetVectorSet();
            if (m_index->BuildIndex(headvectorset, nullptr, false, true, true) != ErrorCode::Success)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to build head index.\n");
                gate34dLog("extra_unavailable", static_cast<int>(ErrorCode::Fail), m_options.m_persistentBufferPath.c_str());
                return ErrorCode::Fail;
            }
            if (!m_options.m_quantizerFilePath.empty())
                m_index->SetQuantizerFileName(
                    m_options.m_quantizerFilePath.substr(m_options.m_quantizerFilePath.find_last_of("/\\") + 1));
            if (m_index->SaveIndex(m_options.m_indexDirectory + FolderSep + m_options.m_headIndexFolder) !=
                ErrorCode::Success)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to save head index.\n");
                gate34dLog("build_ssd_fail", static_cast<int>(ErrorCode::Fail), m_options.m_persistentBufferPath.c_str());
                return ErrorCode::Fail;
            }
        }
        m_index.reset();
        if (LoadIndex(m_options.m_indexDirectory + FolderSep + m_options.m_headIndexFolder, m_index) !=
            ErrorCode::Success)
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot load head index from %s!\n",
                         (m_options.m_indexDirectory + FolderSep + m_options.m_headIndexFolder).c_str());
        }
    }
    auto t3 = std::chrono::high_resolution_clock::now();
    double buildHeadTime = std::chrono::duration_cast<std::chrono::seconds>(t3 - t2).count();
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "select head time: %.2lfs build head time: %.2lfs\n", selectHeadTime,
                 buildHeadTime);

    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Begin Build SSDIndex...\n");
    if (m_options.m_enableSSD)
    {
        if (m_index == nullptr && LoadIndex(m_options.m_indexDirectory + FolderSep + m_options.m_headIndexFolder,
                                            m_index) != ErrorCode::Success)
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot load head index from %s!\n",
                         (m_options.m_indexDirectory + FolderSep + m_options.m_headIndexFolder).c_str());
            return ErrorCode::Fail;
        }
        m_index->SetQuantizer(m_pQuantizer);
        if (!CheckHeadIndexType())
            return ErrorCode::Fail;

        m_index->SetParameter("NumberOfThreads", std::to_string(m_options.m_iSSDNumberOfThreads));
        m_index->SetParameter("MaxCheck", std::to_string(m_options.m_maxCheck));
        m_index->SetParameter("HashTableExponent", std::to_string(m_options.m_hashExp));

        m_index->UpdateIndex();

        if (m_options.m_storage == Storage::STATIC)
        {
            if (m_pQuantizer)
                m_extraSearcher.reset(new ExtraStaticSearcher<std::uint8_t>());
            else
                m_extraSearcher.reset(new ExtraStaticSearcher<T>());
        }
        else
        {
            if (m_pQuantizer)
                m_extraSearcher.reset(new ExtraDynamicSearcher<std::uint8_t>(m_options));
            else
                m_extraSearcher.reset(new ExtraDynamicSearcher<T>(m_options));
        }

       {
            std::shared_ptr<Helper::DiskIO> ptr = SPTAG::f_createIO();
            if (ptr == nullptr ||
                !ptr->Initialize((m_options.m_indexDirectory + FolderSep + m_options.m_headIDFile).c_str(),
                                 std::ios::binary | std::ios::in))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to open headIDFile file:%s\n",
                             (m_options.m_indexDirectory + FolderSep + m_options.m_headIDFile).c_str());
                return ErrorCode::Fail;
            }
            m_vectorTranslateMap.Load(ptr, m_index->m_iDataBlockSize, m_index->m_iDataCapacity);
        }

        if (m_options.m_buildSsdIndex)
        {
            if (m_options.m_storage != Storage::STATIC && !m_extraSearcher->Available())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Extrasearcher is not available and failed to initialize.\n");
                return ErrorCode::Fail;
            }
            if (!m_extraSearcher->BuildIndex(p_reader, m_index, m_options, m_versionMap, m_vectorTranslateMap))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "BuildSSDIndex Failed!\n");
                return ErrorCode::Fail;
            }

            if (!m_options.m_excludehead)
            {
                std::uint64_t vid = (std::uint64_t)MaxSize;
                for (int i = 0; i < m_vectorTranslateMap.R(); i++) {
                    *(m_vectorTranslateMap[i]) = vid;
                }
                m_vectorTranslateMap.Save(m_options.m_indexDirectory + FolderSep + m_options.m_headIDFile);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Include all vectors into SSD index...\n");
            }
        }

        const bool extraLoadOk = m_extraSearcher->LoadIndex(m_options, m_versionMap, m_vectorTranslateMap, m_index);
        gate34dLog(extraLoadOk ? "extra_load_success" : "extra_load_fail", extraLoadOk ? 0 : static_cast<int>(ErrorCode::Fail), m_options.m_persistentBufferPath.c_str());
        if (!extraLoadOk)
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot Load SSDIndex!\n");
            if (m_options.m_buildSsdIndex)
            {
                gate34dLog("cannot_load_ssdindex_fatal", static_cast<int>(ErrorCode::Fail), m_options.m_persistentBufferPath.c_str());
                return ErrorCode::Fail;
            }
            else
            {
                m_extraSearcher.reset();
            }
        }

        if (m_extraSearcher != nullptr)
        {
            if ((m_options.m_storage != Storage::STATIC) && m_options.m_preReassign)
            {
                if (m_extraSearcher->RefineIndex(m_index) != ErrorCode::Success)
                    return ErrorCode::Fail;
            }
        }
    }

    auto t4 = std::chrono::high_resolution_clock::now();
    double buildSSDTime = std::chrono::duration_cast<std::chrono::seconds>(t4 - t3).count();
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "select head time: %.2lfs build head time: %.2lfs build ssd time: %.2lfs\n",
                 selectHeadTime, buildHeadTime, buildSSDTime);

    if (m_options.m_deleteHeadVectors)
    {
        if (fileexists((m_options.m_indexDirectory + FolderSep + m_options.m_headVectorFile).c_str()) &&
            remove((m_options.m_indexDirectory + FolderSep + m_options.m_headVectorFile).c_str()) != 0)
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Warning, "Head vector file can't be removed.\n");
        }
    }

    m_bReady = true;
    return ErrorCode::Success;
}
template <typename T> ErrorCode Index<T>::BuildIndex(bool p_normalized)
{
    SPTAG::VectorValueType valueType = m_pQuantizer ? SPTAG::VectorValueType::UInt8 : m_options.m_valueType;
    SizeType dim = m_pQuantizer ? m_pQuantizer->GetNumSubvectors() : m_options.m_dim;
    std::shared_ptr<Helper::ReaderOptions> vectorOptions(
        new Helper::ReaderOptions(valueType, dim, m_options.m_vectorType, m_options.m_vectorDelimiter,
                                  m_options.m_iSSDNumberOfThreads, p_normalized));
    auto vectorReader = Helper::VectorSetReader::CreateInstance(vectorOptions);
    if (m_options.m_vectorPath.empty())
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Vector file is empty. Skipping loading.\n");
    }
    else
    {
        if (ErrorCode::Success != vectorReader->LoadFile(m_options.m_vectorPath))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to read vector file.\n");
            return ErrorCode::Fail;
        }
        m_options.m_vectorSize = vectorReader->GetVectorSet()->Count();
    }
    return BuildIndexInternal(vectorReader);
}

template <typename T>
ErrorCode Index<T>::BuildIndex(const void *p_data, SizeType p_vectorNum, DimensionType p_dimension, bool p_normalized,
                               bool p_shareOwnership)
{
    if (p_data == nullptr || p_vectorNum == 0 || p_dimension == 0)
        return ErrorCode::EmptyData;

    std::shared_ptr<VectorSet> vectorSet;
    if (p_shareOwnership)
    {
        vectorSet.reset(
            new BasicVectorSet(ByteArray((std::uint8_t *)p_data, sizeof(T) * p_vectorNum * p_dimension, false),
                               GetEnumValueType<T>(), p_dimension, p_vectorNum));
    }
    else
    {
        ByteArray arr = ByteArray::Alloc(sizeof(T) * p_vectorNum * p_dimension);
        memcpy(arr.Data(), p_data, sizeof(T) * p_vectorNum * p_dimension);
        vectorSet.reset(new BasicVectorSet(arr, GetEnumValueType<T>(), p_dimension, p_vectorNum));
    }

    if (m_options.m_distCalcMethod == DistCalcMethod::Cosine && !p_normalized)
    {
        vectorSet->Normalize(m_options.m_iSSDNumberOfThreads);
    }
    SPTAG::VectorValueType valueType = m_pQuantizer ? SPTAG::VectorValueType::UInt8 : m_options.m_valueType;
    std::shared_ptr<Helper::VectorSetReader> vectorReader(new Helper::MemoryVectorReader(
        std::make_shared<Helper::ReaderOptions>(valueType, p_dimension, VectorFileType::DEFAULT,
                                                m_options.m_vectorDelimiter, m_options.m_iSSDNumberOfThreads, true),
        vectorSet));

    m_options.m_valueType = GetEnumValueType<T>();
    m_options.m_dim = p_dimension;
    m_options.m_vectorSize = p_vectorNum;
    return BuildIndexInternal(vectorReader);
}

template <typename T> ErrorCode Index<T>::UpdateIndex()
{
    m_index->SetParameter("NumberOfThreads", std::to_string(m_options.m_iSSDNumberOfThreads));
    // m_index->SetParameter("MaxCheck", std::to_string(m_options.m_maxCheck));
    // m_index->SetParameter("HashTableExponent", std::to_string(m_options.m_hashExp));
    m_index->UpdateIndex();
    return ErrorCode::Success;
}

template <typename T>
ErrorCode Index<T>::RefineIndex(const std::vector<std::shared_ptr<Helper::DiskIO>> &p_indexStreams,
                                IAbortOperation *p_abort, std::vector<SizeType> *p_mapping)
{
    if (m_index == nullptr || m_versionMap.Count() == 0)
        return ErrorCode::EmptyIndex;

    while (!AllFinished())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    std::lock_guard<std::mutex> lock(m_dataAddLock);
    std::unique_lock<std::shared_timed_mutex> uniquelock(m_dataDeleteLock);

    std::vector<SizeType> headOldtoNew;
    ErrorCode ret;

    if ((ret = m_index->RefineIndex(p_indexStreams, nullptr, &headOldtoNew)) != ErrorCode::Success)
        return ret;

    std::vector<SizeType> OldtoNew;
    std::vector<SizeType> NewtoOld;
    SizeType newR = m_versionMap.Count();
    if (p_mapping == nullptr) p_mapping = &OldtoNew;
    p_mapping->resize(newR);
    
    for (SizeType i = 0; i < newR; i++)
    {
        if (!m_versionMap.Deleted(i))
        {
            NewtoOld.push_back(i);
            (*p_mapping)[i] = i;
        }
        else
        {
            while (m_versionMap.Deleted(newR - 1) && newR > i)
                newR--;
            if (newR == i)
                break;
            NewtoOld.push_back(newR - 1);
            (*p_mapping)[newR - 1] = i;
            newR--;
        }
    }

    COMMON::Dataset<std::uint64_t> new_vectorTranslateMap(m_index->GetNumSamples() - m_index->GetNumDeleted(), 1,
                                                          m_index->m_iDataBlockSize, m_index->m_iDataCapacity);
    for (int i = 0; i < m_vectorTranslateMap.R(); i++)
    {
        if (m_index->ContainSample(i))
        {
            auto oldID = *(m_vectorTranslateMap[i]);
            if (oldID == MaxSize)
            {
                // Special case: including head vectors in postings means map all IDs to MaxSize
                *(new_vectorTranslateMap[headOldtoNew[i]]) = oldID;
            }
            else if (oldID >= p_mapping->size())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "SPANNIndex::RefineIndex: Vector %d with old ID %llu cannot be mapped! p_mapping size: %llu.\n", i, oldID, p_mapping->size());
            }
            else {
                if (m_versionMap.Deleted(oldID))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "SPANNIndex::RefineIndex: Vector %d with old ID %llu is deleted in disk index, but still in head index!\n", i, oldID);
                }
                *(new_vectorTranslateMap[headOldtoNew[i]]) = (*p_mapping)[oldID];
            }
        }
    }
    new_vectorTranslateMap.Save(p_indexStreams[m_index->GetIndexFiles()->size()]);

    COMMON::VersionLabel new_versionMap;
    new_versionMap.Initialize(newR, m_index->m_iDataBlockSize, m_index->m_iDataCapacity);
    for (SizeType i = 0; i < newR; i++)
        new_versionMap.SetVersion(i, m_versionMap.GetVersion(NewtoOld[i]));
    new_versionMap.Save(m_options.m_indexDirectory + FolderSep + m_options.m_deleteIDFile);

    if (nullptr != m_pMetadata)
    {
        if (p_indexStreams.size() < GetIndexFiles()->size() + 2)
            return ErrorCode::LackOfInputs;
        if ((ret = m_pMetadata->RefineMetadata(NewtoOld, p_indexStreams[GetIndexFiles()->size()],
                                               p_indexStreams[GetIndexFiles()->size() + 1])) != ErrorCode::Success)
            return ret;
    }
    for (int i = 0; i < p_indexStreams.size(); i++)
    {
        p_indexStreams[i]->ShutDown();
    }

    if ((ret = m_extraSearcher->RefineIndex(m_index, false, &headOldtoNew, p_mapping)) != ErrorCode::Success)
        return ret;

    return ret;
}

template <typename T> ErrorCode Index<T>::SetParameter(const char *p_param, const char *p_value, const char *p_section)
{
    if (SPTAG::Helper::StrUtils::StrEqualIgnoreCase(p_section, "BuildHead") &&
        !SPTAG::Helper::StrUtils::StrEqualIgnoreCase(p_param, "isExecute"))
    {
        const auto index = AcquireWriterIndex();
        if (index != nullptr)
            return index->SetParameter(p_param, p_value);
        else
            m_headParameters[p_param] = p_value;
    }
    else
    {
        m_options.SetParameter(p_section, p_param, p_value);
    }
    if (SPTAG::Helper::StrUtils::StrEqualIgnoreCase(p_param, "DistCalcMethod"))
    {
        if (m_pQuantizer)
        {
            m_fComputeDistance = m_pQuantizer->DistanceCalcSelector<T>(m_options.m_distCalcMethod);
            m_iBaseSquare = (m_options.m_distCalcMethod == DistCalcMethod::Cosine)
                                ? m_pQuantizer->GetBase() * m_pQuantizer->GetBase()
                                : 1;
        }
        else
        {
            m_fComputeDistance = COMMON::DistanceCalcSelector<T>(m_options.m_distCalcMethod);
            m_iBaseSquare = (m_options.m_distCalcMethod == DistCalcMethod::Cosine)
                                ? COMMON::Utils::GetBase<T>() * COMMON::Utils::GetBase<T>()
                                : 1;
        }
    }
    return ErrorCode::Success;
}

template <typename T> std::string Index<T>::GetParameter(const char *p_param, const char *p_section) const
{
    if (SPTAG::Helper::StrUtils::StrEqualIgnoreCase(p_section, "BuildHead") &&
        !SPTAG::Helper::StrUtils::StrEqualIgnoreCase(p_param, "isExecute"))
    {
        const auto index = AcquireWriterIndex();
        if (index != nullptr)
            return index->GetParameter(p_param);
        else
        {
            auto iter = m_headParameters.find(p_param);
            if (iter != m_headParameters.end())
                return iter->second;
            return "Undefined!";
        }
    }
    else
    {
        return m_options.GetParameter(p_section, p_param);
    }
}

// Add insert entry to persistent buffer
template <typename T>
ErrorCode Index<T>::AddIndex(const void *p_data, SizeType p_vectorNum, DimensionType p_dimension,
                             std::shared_ptr<MetadataSet> p_metadataSet, bool p_withMetaIndex, bool p_normalized)
{
    // The deferred caller already retains checkpoint admission until completion.
    // Reacquiring it on the worker could wait behind a Checkpoint which itself
    // is waiting for that caller to finish.
    std::shared_lock<std::shared_timed_mutex> checkpointAdmission(m_checkPointLock, std::defer_lock);
    if (m_extraSearcher == nullptr || !m_extraSearcher->OnAppendWorker()) checkpointAdmission.lock();
    if ((m_options.m_storage == Storage::STATIC) || m_extraSearcher == nullptr)
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Only Support KV Extra Update\n");
        return ErrorCode::Fail;
    }

    if (p_data == nullptr || p_vectorNum == 0 || p_dimension == 0)
        return ErrorCode::EmptyData;
    if (p_dimension != GetFeatureDim())
        return ErrorCode::DimensionSizeMismatch;
    if (!RequireQueryRootWriteAdmission("append")) return ErrorCode::DiskIOFail;

    if (m_options.m_enableBlockDelta && !m_extraSearcher->OnAppendWorker())
        return RunAppendTransaction({}, [&] {
            return AddIndex(p_data, p_vectorNum, p_dimension, p_metadataSet, p_withMetaIndex, p_normalized);
        }, static_cast<std::size_t>(p_vectorNum));

    SizeType begin, end;
    {
        std::lock_guard<std::mutex> lock(m_dataAddLock);
        if (!RequireQueryRootWriteAdmission("append")) return ErrorCode::DiskIOFail;

        begin = m_versionMap.GetVectorNum();
        end = begin + p_vectorNum;

        if (begin == 0)
        {
            return ErrorCode::EmptyIndex;
        }

        if (m_versionMap.AddBatch(p_vectorNum) != ErrorCode::Success)
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "MemoryOverFlow: VID: %d, Map Size:%d\n", begin,
                         m_versionMap.BufferSize());
            return ErrorCode::MemoryOverFlow;
        }

        if (m_pMetadata != nullptr)
        {
            if (p_metadataSet != nullptr)
            {
                m_pMetadata->AddBatch(*p_metadataSet);
                if (HasMetaMapping())
                {
                    for (SizeType i = begin; i < end; i++)
                    {
                        ByteArray meta = m_pMetadata->GetMetadata(i);
                        std::string metastr((char *)meta.Data(), meta.Length());
                        UpdateMetaMapping(metastr, i);
                    }
                }
            }
            else
            {
                for (SizeType i = begin; i < end; i++)
                    m_pMetadata->Add(ByteArray::c_empty);
            }
        }
    }

    std::shared_ptr<VectorSet> vectorSet;
    if (m_options.m_distCalcMethod == DistCalcMethod::Cosine && !p_normalized)
    {
        ByteArray arr = ByteArray::Alloc(sizeof(T) * p_vectorNum * p_dimension);
        memcpy(arr.Data(), p_data, sizeof(T) * p_vectorNum * p_dimension);
        vectorSet.reset(new BasicVectorSet(arr, GetEnumValueType<T>(), p_dimension, p_vectorNum));
        int base = COMMON::Utils::GetBase<T>();
        for (SizeType i = 0; i < p_vectorNum; i++)
        {
            COMMON::Utils::Normalize((T *)(vectorSet->GetVector(i)), p_dimension, base);
        }
    }
    else
    {
        vectorSet.reset(
            new BasicVectorSet(ByteArray((std::uint8_t *)p_data, sizeof(T) * p_vectorNum * p_dimension, false),
                               GetEnumValueType<T>(), p_dimension, p_vectorNum));
    }

    auto workSpace = m_workSpaceFactory->GetWorkSpace();
    if (!workSpace)
    {
        workSpace.reset(new ExtraWorkSpace());
        m_extraSearcher->InitWorkSpace(workSpace.get(), false);
    }
    else
    {
        m_extraSearcher->InitWorkSpace(workSpace.get(), true);
    }
    workSpace->m_deduper.clear();
    workSpace->m_postingIDs.clear();
    return m_extraSearcher->AddIndex(workSpace.get(), vectorSet, AcquireWriterIndex(), begin);
}

template <typename T>
ErrorCode Index<T>::PreviewInsertRoutes(const void* p_data, DimensionType p_dimension,
                                        std::vector<InsertRoutePreview>& routes)
{
    std::shared_lock<std::shared_timed_mutex> checkpointAdmission(m_checkPointLock);
    routes.clear();
    if ((m_options.m_storage == Storage::STATIC) || m_extraSearcher == nullptr) return ErrorCode::Fail;
    if (p_data == nullptr || p_dimension == 0) return ErrorCode::EmptyData;
    if (p_dimension != GetFeatureDim()) return ErrorCode::DimensionSizeMismatch;
    // Unlike AddIndex, this path does not allocate a VersionLabel slot or
    // invoke AddIndexInternal; it only evaluates the current writer topology.
    return m_extraSearcher->PreviewInsertRoutes(p_data, p_dimension, AcquireWriterIndex(), routes);
}

template <typename T>
ErrorCode Index<T>::Check()
{
    std::atomic<ErrorCode> ret = ErrorCode::Success;
    const auto memoryIndex = AcquireWriterIndex();
    while (!AllFinished())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    //if ((ret = m_index->Check()) != ErrorCode::Success)
    //    return ret;

    std::vector<std::thread> mythreads;
    mythreads.reserve(m_options.m_iSSDNumberOfThreads);
    std::atomic_size_t sent(0);
    std::vector<std::uint8_t> checked(m_extraSearcher->GetNumBlocks(), false);
    for (int tid = 0; tid < m_options.m_iSSDNumberOfThreads; tid++)
    {
        mythreads.emplace_back([&, tid]() {
            auto workSpace = m_workSpaceFactory->GetWorkSpace();
            if (!workSpace)
            {
                workSpace.reset(new ExtraWorkSpace());
                m_extraSearcher->InitWorkSpace(workSpace.get(), false);
            }
            else
            {
                m_extraSearcher->InitWorkSpace(workSpace.get(), true);
            }
            size_t i = 0;
            while (true)
            {
                i = sent.fetch_add(1);
                if (i < memoryIndex->GetNumSamples())
                {
                    if (memoryIndex->ContainSample(i))
                    {
                        if (m_extraSearcher->CheckPosting(i, &checked, workSpace.get()) != ErrorCode::Success)
                        {
                            ret = ErrorCode::Fail;
                            return;
                        }

                        auto translatedID = *(m_vectorTranslateMap[i]);
                        if (translatedID >= m_versionMap.Count() && translatedID != MaxSize)
                        {
                            ret = ErrorCode::Fail;
                            return;
                        }
                    }
                }
                else
                {
                    return;
                }
            }
            workSpace->m_queryRoot = {}; // completed I/O must not pin an old version in the workspace cache
        m_workSpaceFactory->ReturnWorkSpace(std::move(workSpace));
        });
    }
    for (auto &t : mythreads)
    {
        t.join();
    }
    mythreads.clear();
    return ret.load();
}

template <typename T> ErrorCode Index<T>::DeleteIndex(const SizeType &p_id)
{
    std::shared_lock<std::shared_timed_mutex> checkpointAdmission(m_checkPointLock);
    std::shared_lock<std::shared_timed_mutex> sharedlock(m_dataDeleteLock);
    RootCommitGuard commit(*this); // protect the mutation as well as its root decision
    if (!RequireQueryRootWriteAdmission("delete")) return ErrorCode::DiskIOFail;
    const auto result = m_extraSearcher->DeleteIndex(p_id);
    if (result != ErrorCode::Success || !m_options.m_enableBlockDelta || m_queryRoots == nullptr) return result;
    return CommitAndPublishQueryRoot() ? ErrorCode::Success : ErrorCode::DiskIOFail;
}

template <typename T> ErrorCode Index<T>::DeleteIndex(const void *p_vectors, SizeType p_vectorNum)
{
    // TODO: Support batch delete
    DimensionType p_dimension = GetFeatureDim();
    std::shared_ptr<VectorSet> vectorSet;
    if (m_options.m_distCalcMethod == DistCalcMethod::Cosine)
    {
        ByteArray arr = ByteArray::Alloc(sizeof(T) * p_vectorNum * p_dimension);
        memcpy(arr.Data(), p_vectors, sizeof(T) * p_vectorNum * p_dimension);
        vectorSet.reset(new BasicVectorSet(arr, GetEnumValueType<T>(), p_dimension, p_vectorNum));
        int base = COMMON::Utils::GetBase<T>();
        for (SizeType i = 0; i < p_vectorNum; i++)
        {
            COMMON::Utils::Normalize((T *)(vectorSet->GetVector(i)), p_dimension, base);
        }
    }
    else
    {
        vectorSet.reset(new BasicVectorSet(ByteArray((std::uint8_t *)p_vectors, sizeof(T) * p_vectorNum * p_dimension, false),
                                           GetEnumValueType<T>(), p_dimension, p_vectorNum));
    }

    auto workSpace = m_workSpaceFactory->GetWorkSpace();
    if (!workSpace)
    {
        workSpace.reset(new ExtraWorkSpace());
        m_extraSearcher->InitWorkSpace(workSpace.get(), false);
    }
    else
    {
        m_extraSearcher->InitWorkSpace(workSpace.get(), true);
    }
    workSpace->m_deduper.clear();
    workSpace->m_postingIDs.clear();

    SizeType p_id = m_extraSearcher->SearchVector(workSpace.get(), vectorSet, AcquireWriterIndex());
    if (p_id == -1)
        return ErrorCode::VectorNotFound;
    return DeleteIndex(p_id);
}
} // namespace SPANN
} // namespace SPTAG

#define DefineVectorValueType(Name, Type) template class SPTAG::SPANN::Index<Type>;

#include "inc/Core/DefinitionList.h"
#undef DefineVectorValueType
