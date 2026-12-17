// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#ifndef _SPTAG_SPANN_IEXTRASEARCHER_H_
#define _SPTAG_SPANN_IEXTRASEARCHER_H_

#include "Options.h"
#include "BlockDeltaDirectory.h"
#include "QueryRoot.h"
#include "UpdateCommitCoordinator.h"

#include "inc/Core/VectorIndex.h"
#include "inc/Core/Common/VersionLabel.h"
#include "inc/Helper/AsyncFileReader.h"
#include "inc/Helper/VectorSetReader.h"
#include "inc/Helper/ConcurrentSet.h"
#include <memory>
#include <vector>
#include <chrono>
#include <atomic>
#include <set>
#include <limits>

extern "C" void split44_workspace_lease(const char*,const void*,int) __attribute__((weak));

#if defined(__GNUC__)
extern "C" void u1_append_admission_probe(const char*, const void*) __attribute__((weak));
#endif
namespace SPTAG {
    namespace SPANN {

        // Head search may expand a small, fixed number of extra posting routes when
        // Split publishes multiple heads with byte-identical centers. The unique-center
        // budget remains SearchInternalResultNum.
        inline constexpr int BlockDeltaDuplicateCenterExpansionLimit = 8;

        struct SearchStats
        {
            inline static constexpr std::uint64_t kUnset = std::numeric_limits<std::uint64_t>::max();
            struct ResolvedGenerations
            {
                std::uint64_t bkt = kUnset;
                std::uint64_t routing = kUnset;
                std::uint64_t translation = kUnset;
                std::uint64_t postingMeta = kUnset;
                std::uint64_t blockDelta = kUnset;
                std::uint64_t visibility = kUnset;
            };

            void UpdateMixedTopology()
            {
                std::set<std::uint64_t> distinct;
                for (const auto value : {m_resolvedGen.bkt, m_resolvedGen.routing, m_resolvedGen.translation,
                                         m_resolvedGen.postingMeta, m_resolvedGen.blockDelta, m_resolvedGen.visibility})
                    if (value != kUnset) distinct.emplace(value);
                m_resolvedCount = 0;
                for (const auto value : {m_resolvedGen.bkt, m_resolvedGen.routing, m_resolvedGen.translation,
                                         m_resolvedGen.postingMeta, m_resolvedGen.blockDelta, m_resolvedGen.visibility})
                    if (value != kUnset) ++m_resolvedCount;
                m_mixedTopology = distinct.size() > 1 ? 1U : 0U;
                m_mixedTopologyDetected = m_mixedTopology != 0;
            }

            struct HeadCandidate
            {
                int rank = -1;
                SizeType headID = -1;
                SizeType routeID = -1;
                SizeType translatedVID = -1;
                float distance = MaxDist;
                int uniqueCenterRank = -1;
                bool duplicateCenter = false;
                bool withinDistanceLimit = false;
                bool routeValid = false;
                bool admitted = false;
            };

            struct PostingAccess
            {
                SizeType routeID = -1;
                SizeType baseKey = -1;
                std::uint64_t baseBytes = 0;
                std::uint64_t deltaBytes = 0;
                std::uint64_t directoryEpoch = 0;
                std::vector<std::int64_t> physicalPageIDs;
                std::vector<SizeType> baseScannedVIDs;
                std::vector<SizeType> baseDeletedVIDs;
                std::vector<SizeType> baseDeduplicatedVIDs;
                std::vector<SizeType> baseTopKAdmittedVIDs;
                std::vector<SizeType> deltaScannedVIDs;
                std::vector<SizeType> deltaDeletedVIDs;
                std::vector<SizeType> deltaDeduplicatedVIDs;
                std::vector<SizeType> deltaTopKAdmittedVIDs;
            };

            SearchStats()
                : m_check(0),
                m_exCheck(0),
                m_totalListElementsCount(0),
                m_diskIOCount(0),
                m_diskAccessCount(0),
                m_totalSearchLatency(0),
                m_totalLatency(0),
                m_exLatency(0),
                m_asyncLatency0(0),
                m_asyncLatency1(0),
                m_asyncLatency2(0),
                m_queueLatency(0),
                m_sleepLatency(0),
                m_compLatency(0),
                m_diskReadLatency(0),
                m_exSetUpLatency(0),
                m_threadID(0),
                m_collectHeadCandidates(false),
                m_collectPostingAccesses(false)
            {
            }

            int m_check;

            int m_exCheck;

            int m_totalListElementsCount;

            int m_diskIOCount;

            int m_diskAccessCount;

            double m_totalSearchLatency;

            double m_totalLatency;

            double m_exLatency;

            double m_asyncLatency0;

            double m_asyncLatency1;

            double m_asyncLatency2;

            double m_queueLatency;

            double m_sleepLatency;

            double m_compLatency;

            double m_diskReadLatency;

            double m_exSetUpLatency;

            std::chrono::steady_clock::time_point m_searchRequestTime;

            int m_threadID;

            // Gate-73: default-off timestamps for the production disk-search
            // workspace path.  The interval includes GetWorkSpace and, when
            // the thread-local slot is empty, allocation plus InitWorkSpace;
            // it must not be labelled lock wait.
            bool m_collectGate73Phases{false};
            std::uint64_t m_gate73WorkspaceAcquireBeginUs{0};
            std::uint64_t m_gate73WorkspaceAcquiredUs{0};
            bool m_gate73WorkspaceReused{false};

            // Gate-74: default-off, per-query aggregate posting-path
            // observation.  `readCall` is the wall time of db->MultiGet,
            // which includes submission/completion handling and is not a
            // device-only latency.  The scan interval deliberately remains
            // fused because decoding, filtering, deduplication and distance
            // computation share the production hot loop.
            bool m_collectGate74PostingPhases{false};
            std::uint64_t m_gate74PostWorkspaceBeginUs{0};
            std::uint64_t m_gate74ExtraSearchBeginUs{0};
            std::uint64_t m_gate74ReadCallBeginUs{0};
            std::uint64_t m_gate74ReadCallEndUs{0};
            std::uint64_t m_gate74ValidationEndUs{0};
            std::uint64_t m_gate74ScanBeginUs{0};
            std::uint64_t m_gate74ScanEndUs{0};
            std::uint64_t m_gate74PostWorkspaceEndUs{0};
            std::uint64_t m_gate74ReadRequestCount{0};
            std::uint64_t m_gate74ReadBytes{0};
            std::uint64_t m_gate74PostingCount{0};
            std::uint64_t m_gate74DistanceCount{0};

            std::uint64_t m_queryRootTopologyVersion{0};
            std::uint64_t m_queryRootHeadGeneration{0};
            std::uint64_t m_queryRootStorageEpoch{0};
            std::uint64_t m_queryRootVisibilityHash{0};

            // Disabled for normal queries; recall diagnostics use this to attribute route admission.
            bool m_collectHeadCandidates;
            std::vector<HeadCandidate> m_headCandidates;

            // Disabled for normal measurements; H1 enables this for one-shot layout accounting.
            bool m_collectPostingAccesses;
            std::vector<PostingAccess> m_postingAccesses;

            // These values are written only at the point where the query
            // dereferences the corresponding immutable component object. Never
            // substitute QueryRoot's header generation: that would be tautological.
            ResolvedGenerations m_resolvedGen;
            std::uint32_t m_resolvedCount = 0;
            std::uint32_t m_mixedTopology = 0;
            bool m_mixedChecksumOK = true;

            // Set by the posting reader only when a query fails an actual
            // posting checksum/metadata checksum validation.  This is kept
            // separate from the ErrorCode so telemetry does not classify all
            // disk I/O failures as checksum failures.
            bool m_checksumFailure = false;

            // Set only when the query actually observes a route -> physical-base
            // mismatch while reading postings (used by the negative control).
            bool m_mixedTopologyDetected = false;
            SizeType m_mixedRoute = -1;
            SizeType m_mixedMetadataBaseKey = -1;
            SizeType m_mixedBlockDeltaBaseKey = -1;
        };

        // Default-off, read-only diagnostic data.  It is deliberately kept at
        // the storage/searcher boundary so callers cannot infer membership from
        // filenames or an independently parsed on-disk format.
        struct TargetMembershipRecord
        {
            SizeType targetVID = -1;
            SizeType routeID = -1;
            SizeType physicalBaseKey = -1;
            bool inBase = false;
            bool inDelta = false;
            bool visible = false;
            std::uint64_t vectorHash = 0;
            std::vector<SizeType> headIDs;
        };

        struct TargetMembershipCoverage
        {
            size_t plannedRoutes = 0;
            size_t completedRoutes = 0;
            size_t decodedBaseRecords = 0;
            size_t decodedDeltaRecords = 0;
            std::string reason;
        };

        struct IndexStats {
            std::atomic_uint32_t m_headMiss{ 0 };
            uint32_t m_appendTaskNum{ 0 };
            uint32_t m_splitNum{ 0 };
            uint32_t m_theSameHeadNum{ 0 };
            uint32_t m_reAssignNum{ 0 };
            uint32_t m_garbageNum{ 0 };
            uint64_t m_reAssignScanNum{ 0 };
            uint32_t m_mergeNum{ 0 };

            //Split
            double m_splitCost{ 0 };
            double m_getCost{ 0 };
            double m_putCost{ 0 };
            double m_clusteringCost{ 0 };
            double m_updateHeadCost{ 0 };
            double m_reassignScanCost{ 0 };
            double m_reassignScanIOCost{ 0 };

            // Append
            double m_appendCost{ 0 };
            double m_appendIOCost{ 0 };

            // reAssign
            double m_reAssignCost{ 0 };
            double m_selectCost{ 0 };
            double m_reAssignAppendCost{ 0 };

            // GC
            double m_garbageCost{ 0 };

            void PrintStat(int finishedInsert, bool cost = false, bool reset = false) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "After %d insertion, head vectors split %d times, head missing %d times, same head %d times, reassign %d times, reassign scan %ld times, garbage collection %d times, merge %d times\n",
                    finishedInsert, m_splitNum, m_headMiss.load(), m_theSameHeadNum, m_reAssignNum, m_reAssignScanNum, m_garbageNum, m_mergeNum);

                if (cost) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "AppendTaskNum: %d, TotalCost: %.3lf us, PerCost: %.3lf us\n", m_appendTaskNum, m_appendCost, m_appendCost / m_appendTaskNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "AppendTaskNum: %d, AppendIO TotalCost: %.3lf us, PerCost: %.3lf us\n", m_appendTaskNum, m_appendIOCost, m_appendIOCost / m_appendTaskNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SplitNum: %d, TotalCost: %.3lf ms, PerCost: %.3lf ms\n", m_splitNum, m_splitCost, m_splitCost / m_splitNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SplitNum: %d, Read TotalCost: %.3lf us, PerCost: %.3lf us\n", m_splitNum, m_getCost, m_getCost / m_splitNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SplitNum: %d, Clustering TotalCost: %.3lf us, PerCost: %.3lf us\n", m_splitNum, m_clusteringCost, m_clusteringCost / m_splitNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SplitNum: %d, UpdateHead TotalCost: %.3lf ms, PerCost: %.3lf ms\n", m_splitNum, m_updateHeadCost, m_updateHeadCost / m_splitNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SplitNum: %d, Write TotalCost: %.3lf us, PerCost: %.3lf us\n", m_splitNum, m_putCost, m_putCost / m_splitNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SplitNum: %d, ReassignScan TotalCost: %.3lf ms, PerCost: %.3lf ms\n", m_splitNum, m_reassignScanCost, m_reassignScanCost / m_splitNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SplitNum: %d, ReassignScanIO TotalCost: %.3lf us, PerCost: %.3lf us\n", m_splitNum, m_reassignScanIOCost, m_reassignScanIOCost / m_splitNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "GCNum: %d, TotalCost: %.3lf us, PerCost: %.3lf us\n", m_garbageNum, m_garbageCost, m_garbageCost / m_garbageNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ReassignNum: %d, TotalCost: %.3lf us, PerCost: %.3lf us\n", m_reAssignNum, m_reAssignCost, m_reAssignCost / m_reAssignNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ReassignNum: %d, Select TotalCost: %.3lf us, PerCost: %.3lf us\n", m_reAssignNum, m_selectCost, m_selectCost / m_reAssignNum);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ReassignNum: %d, ReassignAppend TotalCost: %.3lf us, PerCost: %.3lf us\n", m_reAssignNum, m_reAssignAppendCost, m_reAssignAppendCost / m_reAssignNum);
                }

                if (reset) {
                    m_splitNum = 0;
                    m_headMiss = 0;
                    m_theSameHeadNum = 0;
                    m_reAssignNum = 0;
                    m_reAssignScanNum = 0;
                    m_mergeNum = 0;
                    m_garbageNum = 0;
                    m_appendTaskNum = 0;
                    m_splitCost = 0;
                    m_clusteringCost = 0;
                    m_garbageCost = 0;
                    m_updateHeadCost = 0;
                    m_getCost = 0;
                    m_putCost = 0;
                    m_reassignScanCost = 0;
                    m_reassignScanIOCost = 0;
                    m_appendCost = 0;
                    m_appendIOCost = 0;
                    m_reAssignCost = 0;
                    m_selectCost = 0;
                    m_reAssignAppendCost = 0;
                }
            }
        };

        struct ExtraWorkSpace : public SPTAG::COMMON::IWorkSpace
        {
            ExtraWorkSpace() {}

            // The workspace alone owns its return callback. Transfer it out and
            // clear ownership BEFORE invoking it, including early-return paths.
            void Release() {
                std::function<void()> returnLease;
                returnLease.swap(m_callback);
                if (returnLease) returnLease();
            }

            ~ExtraWorkSpace() { Release(); }

            ExtraWorkSpace(ExtraWorkSpace& other) {
                Initialize(other.m_deduper.MaxCheck(), other.m_deduper.HashTableExponent(), (int)other.m_pageBuffers.size(), (int)(other.m_pageBuffers[0].GetPageSize()), other.m_blockIO, other.m_enableDataCompression);
            }

            void Initialize(int p_maxCheck, int p_hashExp, int p_internalResultNum, int p_maxPages, bool p_blockIO, bool enableDataCompression) {
                m_deduper.Init(p_maxCheck, p_hashExp);
                Clear(p_internalResultNum, p_maxPages, p_blockIO, enableDataCompression);
                m_relaxedMono = false;
            }

            void Initialize(va_list& arg) {
                int maxCheck = va_arg(arg, int);
                int hashExp = va_arg(arg, int);
                int internalResultNum = va_arg(arg, int);
                int maxPages = va_arg(arg, int);
                bool blockIo = bool(va_arg(arg, int));
                bool enableDataCompression = bool(va_arg(arg, int));
                Initialize(maxCheck, hashExp, internalResultNum, maxPages, blockIo, enableDataCompression);
            }

            void Clear(int p_internalResultNum, int p_maxPages, bool p_blockIO, bool enableDataCompression) {
                if (p_internalResultNum > m_pageBuffers.size() || p_maxPages > m_pageBuffers[0].GetPageSize()) {
                    m_postingIDs.reserve(p_internalResultNum);
                    m_pageBuffers.resize(p_internalResultNum);
                    for (int pi = 0; pi < p_internalResultNum; pi++) {
                        m_pageBuffers[pi].ReservePageBuffer(p_maxPages);
                    }
                    m_blockIO = p_blockIO;
                    if (p_blockIO) {
                        int numPages = (p_maxPages >> PageSizeEx);
                        m_diskRequests.resize(p_internalResultNum * numPages);
			            //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "WorkSpace Init %d*%d reqs\n", p_internalResultNum, numPages);
                        for (int pi = 0; pi < p_internalResultNum; pi++) {
                            for (int pg = 0; pg < numPages; pg++) {
                                int rid = pi * numPages + pg;
                                auto& req = m_diskRequests[rid];

                                req.m_buffer = (char*)(m_pageBuffers[pi].GetBuffer() + ((std::uint64_t)pg << PageSizeEx));
                                req.m_extension = &m_processIocp;
#ifdef _MSC_VER
                                memset(&(req.myres.m_col), 0, sizeof(OVERLAPPED));
                                req.myres.m_col.m_data = (void*)(&req);
#else
                                memset(&(req.myiocb), 0, sizeof(struct iocb));
                                req.myiocb.aio_buf = reinterpret_cast<uint64_t>(req.m_buffer);
                                req.myiocb.aio_data = reinterpret_cast<uintptr_t>(&req);
#endif
                            }
                        }
                    }
                    else {
                        m_diskRequests.resize(p_internalResultNum);
			            //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "WorkSpace Init %d reqs\n", p_internalResultNum);
                        for (int pi = 0; pi < p_internalResultNum; pi++) {
                            auto& req = m_diskRequests[pi];

                            req.m_buffer = (char*)(m_pageBuffers[pi].GetBuffer());
                            req.m_extension = &m_processIocp;
#ifdef _MSC_VER
                            memset(&(req.myres.m_col), 0, sizeof(OVERLAPPED));
                            req.myres.m_col.m_data = (void*)(&req);
#else
                            memset(&(req.myiocb), 0, sizeof(struct iocb));
                            req.myiocb.aio_buf = reinterpret_cast<uint64_t>(req.m_buffer);
                            req.myiocb.aio_data = reinterpret_cast<uintptr_t>(&req);
#endif
                        }
                    }
                }

                m_enableDataCompression = enableDataCompression;
                if (enableDataCompression) {
                    m_decompressBuffer.ReservePageBuffer(p_maxPages);
                }
            }

            std::vector<int> m_postingIDs;

            COMMON::OptHashPosVector m_deduper;

            Helper::RequestQueue m_processIocp;

            std::vector<Helper::PageBuffer<std::uint8_t>> m_pageBuffers;

            bool m_blockIO = false;

            bool m_enableDataCompression = false;

            Helper::PageBuffer<std::uint8_t> m_decompressBuffer;

            std::vector<Helper::AsyncReadRequest> m_diskRequests;

            int m_ri = 0;

            int m_pi = 0;

            int m_offset = 0;

            bool m_loadPosting = false;

            bool m_relaxedMono = false;

            int m_loadedPostingNum = 0;

            std::function<bool(const ByteArray&)> m_filterFunc;

            std::function<void()> m_callback;

            // Set once at query admission by SPANN::Index. Dynamic storage must use
            // this snapshot instead of acquiring a second block-delta root mid-query.
            QueryRootDirectory::Snapshot m_queryRoot;
        };

        // Read-only result of the same assignment calculation used by
        // ExtraDynamicSearcher::AddIndexInternal. No vector ID or mutable
        // version state is represented, so callers cannot reserve or append.
        struct InsertRoutePreview
        {
            SizeType headID = -1;
            SizeType routeID = -1;
            std::uint64_t logicalRecords = 0;
            std::uint64_t capacityLimit = 0;
            bool canAcceptOne = false;
        };

        class IExtraSearcher
        {
        public:
            IExtraSearcher()
            {
            }

            ~IExtraSearcher()
            {
            }
            virtual bool Available() = 0;

            virtual bool LoadIndex(Options& p_options, COMMON::VersionLabel& p_versionMap, COMMON::Dataset<std::uint64_t>& m_vectorTranslateMap,  std::shared_ptr<VectorIndex> m_index) = 0;

            virtual ErrorCode SearchIndex(ExtraWorkSpace* p_exWorkSpace,
                QueryResult& p_queryResults,
                std::shared_ptr<VectorIndex> p_index,
                SearchStats* p_stats, std::set<int>* truth = nullptr, std::map<int, std::set<int>>* found = nullptr) = 0;

            virtual ErrorCode SearchIterativeNext(ExtraWorkSpace* p_exWorkSpace, QueryResult& p_headResults,
                QueryResult& p_queryResults,
                std::shared_ptr<VectorIndex> p_index, const VectorIndex* p_spann) = 0;

            virtual ErrorCode SearchIndexWithoutParsing(ExtraWorkSpace* p_exWorkSpace) = 0;

            virtual ErrorCode SearchNextInPosting(ExtraWorkSpace* p_exWorkSpace, QueryResult& p_headResults,
                QueryResult& p_queryResults,
                std::shared_ptr<VectorIndex>& p_index, const VectorIndex* p_spann) = 0;

            virtual bool BuildIndex(std::shared_ptr<Helper::VectorSetReader>& p_reader, 
                std::shared_ptr<VectorIndex> p_index, 
                Options& p_opt, COMMON::VersionLabel& p_versionMap, COMMON::Dataset<std::uint64_t>& p_vectorTranslateMap, SizeType upperBound = -1) = 0;

            virtual void InitWorkSpace(ExtraWorkSpace* p_exWorkSpace, bool clear = false) = 0;

            virtual ErrorCode GetPostingDebug(ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorIndex> p_index, SizeType vid, std::vector<SizeType>& VIDs, std::shared_ptr<VectorSet>& vecs) = 0;

            // A one-shot, explicitly requested scan of the immutable snapshot.
            // Normal search never calls this method.
            virtual ErrorCode ResolveTargetMembership(
                const QueryRootDirectory::Snapshot&, const std::set<SizeType>&,
                std::vector<TargetMembershipRecord>&, TargetMembershipCoverage&)
            {
                return ErrorCode::Undefined;
            }
            
            virtual ErrorCode RefineIndex(std::shared_ptr<VectorIndex>& p_index, bool p_prereassign = true,
                                          std::vector<SizeType> *p_headmapping = nullptr,
                                          std::vector<SizeType> *p_mapping = nullptr)
            {
                return ErrorCode::Undefined;
            }
            virtual ErrorCode AddIndex(ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorSet>& p_vectorSet,
                std::shared_ptr<VectorIndex> p_index, SizeType p_begin) { return ErrorCode::Undefined; }
            virtual ErrorCode AddIndexCoordinatorBatch(
                ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorSet>& p_vectorSet,
                std::shared_ptr<VectorIndex> p_index, SizeType p_begin,
                const std::shared_ptr<UpdateCommitBatchContext>&)
            {
                return AddIndex(p_exWorkSpace, p_vectorSet, std::move(p_index), p_begin);
            }
            virtual ErrorCode PreviewInsertRoutes(const void*, DimensionType, std::shared_ptr<VectorIndex>,
                                                  std::vector<InsertRoutePreview>&)
            {
                return ErrorCode::Undefined;
            }
            virtual ErrorCode DeleteIndex(SizeType p_id) { return ErrorCode::Undefined; }

            virtual bool AllFinished() { return false; }
            virtual ErrorCode AsyncStatus() const { return ErrorCode::Success; }
            virtual void GetDBStats() { return; }
            virtual int64_t GetNumBlocks() { return 0; }
            virtual void GetIndexStats(int finishedInsert, bool cost, bool reset) { return; }
            virtual void ForceCompaction() { return; }
            virtual BlockDeltaDirectory::MaintenanceStats GetBlockDeltaMaintenanceStats() const { return {}; }
            virtual size_t GetBlockDeltaMaxActivePostingVectorsForTesting() { return 0; }
            virtual std::vector<BlockDeltaDirectory::CompactionEvent> GetBlockDeltaCompactionEvents() const { return {}; }
            virtual std::vector<BlockDeltaDirectory::AppendBatchEvent> GetBlockDeltaAppendBatchEvents() const { return {}; }
            virtual bool PopulateQueryRoot(QueryRootDirectory::Candidate&) { return false; }
            virtual ErrorCode CompactBlockDeltaForTesting(SizeType) { return ErrorCode::Undefined; }
            virtual std::vector<SizeType> GetBlockDeltaRoutesWithDeltaForTesting() const { return {}; }
            virtual bool BlockDeltaCompactionBarrierEntered() const { return false; }
            virtual bool BlockDeltaCompactionPlanBarrierEntered() const { return false; }
            // Gate-47I test-only observation.  Values are published only at
            // completed production stages; callers must not use this to alter
            // compaction control flow.
            virtual int BlockDeltaCompactionStageForTesting() const { return 0; }
            struct BlockDeltaLiveObservation
            {
                std::uint64_t snapshotEpoch = 0;
                size_t logicalRouteCount = 0;
                std::vector<SizeType> logicalRouteCandidates;
                size_t liveDeltaCount = 0;
                size_t liveDeltaRecordCount = 0;
                std::vector<SizeType> liveDeltaRouteIDs;
                std::vector<std::uint64_t> liveDeltaFirstSequences;
                std::vector<std::uint64_t> liveDeltaLastSequences;
                size_t physicalBaseKeyCount = 0;
                size_t deltaMetadataCount = 0;
            };
            virtual BlockDeltaLiveObservation GetBlockDeltaLiveObservationForTesting() const { return {}; }
            virtual BlockDeltaDirectory::CompactionPlan GetBlockDeltaCompactionPlanForTesting(SizeType) const { return {}; }
            virtual void SetQueryRoot(std::shared_ptr<QueryRootDirectory>) {}

            // Storage may freeze/export its immutable state, but the owning Index is
            // the only component permitted to commit and publish a query root.
            virtual bool ExportQueryRootStorageCandidate(BlockDeltaDirectory::Snapshot&) const { return false; }
            virtual bool ExportQueryRootStorageCheckpoint(std::vector<BlockDeltaDirectory::CheckpointRoute>&) const { return false; }
            virtual bool ExportQueryRootStorageCheckpoint(
                const BlockDeltaDirectory::Snapshot&,
                std::vector<BlockDeltaDirectory::CheckpointRoute>&) const { return false; }
            virtual bool ExportQueryRootStorageCheckpoint(
                const BlockDeltaDirectory::Snapshot&, const std::vector<SizeType>&,
                std::vector<BlockDeltaDirectory::CheckpointRoute>&) const { return false; }
            // Encoding-only append fast path.  Each view owns an immutable
            // storage snapshot; it is not suitable for checkpoint/recovery state.
            virtual bool ExportQueryRootStorageCheckpointView(
                const BlockDeltaDirectory::Snapshot&, const std::vector<SizeType>&,
                std::vector<BlockDeltaDirectory::CheckpointRouteView>&) const { return false; }
            virtual bool RestoreQueryRootStorageCandidate(std::vector<BlockDeltaDirectory::CheckpointRoute>) { return false; }
            // Logical posting durability cursor. This is the last block-delta
            // append batch whose durable records are represented by the storage
            // snapshot exported into a QueryRoot candidate; it is not a FILEIO
            // byte offset or block-allocation frontier.
            virtual std::uint64_t GetCommittedBlockDeltaBatchID() const { return 0; }
            virtual bool RestoreCommittedBlockDeltaBatchID(std::uint64_t batchID) { return batchID == 0; }
            virtual bool RestoreQueryRootWriterMetadata(
                const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>&) { return false; }
            virtual bool ValidateQueryRootPostingChecksums(
                const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>&) { return false; }
            virtual bool ReclaimUnreferencedQueryRootStorage(
                const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>&,
                const std::string&) { return false; }
            virtual bool ReclaimOrphanedQueryRootStorageReceipts(std::uint64_t, const std::string&) { return false; }
            virtual std::vector<SizeType> GetLiveStorageKeysForTesting() const { return {}; }
            virtual size_t ActivePhysicalReadLeaseCountForTesting() const { return 0; }
            virtual ErrorCode ReadLeasedBaseForTesting(SizeType,std::string&,std::shared_ptr<void>) { return ErrorCode::Undefined; }
            virtual bool ValidateQueryRootStorageTransaction(std::uint64_t transactionID, std::uint64_t artifactHash) const
            {
                return transactionID == 0 && artifactHash == 0;
            }
            virtual bool ActivateQueryRootStorageTransaction(std::uint64_t transactionID, std::uint64_t artifactHash)
            {
                return transactionID == 0 && artifactHash == 0;
            }
            virtual bool RetireQueryRootStorageTransaction(std::uint64_t transactionID) { return transactionID == 0; }
            // Called only after the QueryRoot manifest commit is durable and
            // before the in-memory QueryRoot becomes visible.
            virtual bool CommitPreparedQueryRootStorageCandidate(const QueryRootDirectory::Candidate& candidate)
            {
                return candidate.storageTransactionID == 0 && candidate.storageArtifactHash == 0;
            }
            virtual void SetQueryRootCommitRequester(
                std::function<bool(const std::vector<SizeType>&,
                                   const std::shared_ptr<UpdateCommitBatchContext>&)>) {}
            virtual void SetQueryRootWriteAdmission(std::function<bool()>) {}
            virtual bool OnAppendWorker() const { return false; }
            virtual ErrorCode RunOnAppendWorker(const std::function<ErrorCode()>& work,
                const std::shared_ptr<UpdateCommitBatchContext>& = {}, std::size_t = 1) { return work(); }

            virtual bool CheckValidPosting(SizeType postingID) = 0;
            virtual ErrorCode CheckPosting(SizeType postingiD, std::vector<std::uint8_t> *visited = nullptr,
                                           ExtraWorkSpace *p_exWorkSpace = nullptr) = 0;
            virtual SizeType SearchVector(ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorSet>& p_vectorSet,
                std::shared_ptr<VectorIndex> p_index, int testNum = 64, SizeType VID = -1) { return -1; }
            virtual void ForceGC(ExtraWorkSpace* p_exWorkSpace, VectorIndex* p_index) { return; }
            virtual ErrorCode ForceSplitForTesting(std::shared_ptr<VectorIndex>&) { return ErrorCode::Undefined; }

            virtual ErrorCode GetWritePosting(ExtraWorkSpace *p_exWorkSpace, SizeType pid, std::string &posting,
                                              bool write = false)
            {
                return ErrorCode::Undefined;
            }

            virtual ErrorCode Checkpoint(std::string prefix) { return ErrorCode::Success; }
            virtual ErrorCode ClearWALAfterQueryRootCommit() { return ErrorCode::Success; }
            // Release physical storage only after Index has made the matching
            // QueryRoot candidate durable and visible.
            virtual bool FinalizeQueryRootStorageCommit(std::string prefix) { return true; }
        };
    } // SPANN
} // SPTAG

#endif // _SPTAG_SPANN_IEXTRASEARCHER_H_
