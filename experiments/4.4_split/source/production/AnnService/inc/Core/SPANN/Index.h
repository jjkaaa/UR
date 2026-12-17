#include "inc/Core/SPANN/Split44Observe.h"
// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#ifndef _SPTAG_SPANN_INDEX_H_
#define _SPTAG_SPANN_INDEX_H_

#include "inc/Core/Common.h"
#include "inc/Core/VectorIndex.h"

#include "inc/Core/Common/CommonUtils.h"
#include "inc/Core/Common/DistanceUtils.h"
#include "inc/Core/Common/SIMDUtils.h"
#include "inc/Core/Common/QueryResultSet.h"
#include "inc/Core/Common/BKTree.h"
#include "inc/Core/Common/WorkSpacePool.h"
#include "inc/Core/Common/FineGrainedLock.h"
#include "inc/Core/Common/VersionLabel.h"
#include "inc/Core/Common/PostingSizeRecord.h"

#include "inc/Core/Common/LabelSet.h"
#include "inc/Helper/SimpleIniReader.h"
#include "inc/Helper/StringConvert.h"
#include "inc/Helper/ThreadPool.h"
#include "inc/Helper/ConcurrentSet.h"
#include "inc/Helper/VectorSetReader.h"
#include "inc/Core/Common/IQuantizer.h"

#include "IExtraSearcher.h"
#include "QueryRoot.h"
#include "QueryRootManifest.h"
#include "inc/Core/SPANN/DecisionSchema.h"
#include "ControlPlaneTelemetry.h"
#include "UpdateCommitCoordinator.h"
#include "Options.h"

#include <functional>
#include <optional>
#include <shared_mutex>

namespace SPTAG
{

    namespace Helper
    {
        class IniReader;
    }


    namespace SPANN
    {
        enum class QueryRootCommitState : std::uint8_t
        {
            Healthy = 0,
            CommittedNotPublished = 1,
            Published = 2,
            CommitUnknown = 3
        };

        enum class QueryRootCommitStage : std::uint8_t
        {
            None = 0,
            ManifestCommitted = 1,
            ManifestPublished = 2,
            StorageActivated = 3,
            DirectoryPublished = 4,
            BindingRecoveryRequired = 5,
            UncommittedAppendRecoveryRequired = 6
        };

        template<typename T>
	    class SPANNResultIterator;

        template<typename T>
        class Index : public VectorIndex
        {
        private:
            std::shared_ptr<VectorIndex> m_index;
	        COMMON::Dataset<std::uint64_t> m_vectorTranslateMap;
            std::unordered_map<std::string, std::string> m_headParameters;

            COMMON::VersionLabel m_versionMap;
            std::shared_ptr<IExtraSearcher> m_extraSearcher;
            std::shared_ptr<QueryRootDirectory> m_queryRoots;
        std::unique_ptr<QueryRootManifest> m_queryRootManifest;
        std::shared_ptr<gate44::DecisionByteBudget> m_acceptanceBudget;
        bool m_acceptanceBudgetBound{false};

    public:
        // Must be called immediately after construction and before Initialize/
        // LoadIndex. Ordinary production callers leave this unset.
        bool BindAcceptanceBudget(std::shared_ptr<gate44::DecisionByteBudget> budget) override {
            if (!budget || m_queryRootManifest != nullptr || m_acceptanceBudgetBound) return false;
            m_acceptanceBudget = std::move(budget); m_acceptanceBudgetBound = true; return true;
        }
    private:
            std::unique_ptr<MetadataSet> m_recoveredQueryRootMetadata;
            std::mutex m_queryRootCommitLock;
            // Same-thread re-entry is permitted only while this guard owns C.
            // The actual append worker already owns T; callers never hold C
            // while waiting for that worker. Other threads still take C normally.
            inline static thread_local Index<T>* s_commitOwner = nullptr;
            class RootCommitGuard {
                Index<T>& index;
                Index<T>* previous;
                std::unique_lock<std::mutex> lock;
            public:
                explicit RootCommitGuard(Index<T>& i)
                    : index(i), previous(s_commitOwner), lock(i.m_queryRootCommitLock, std::defer_lock) {
                    if (s_commitOwner != &i) lock.lock();
                    s_commitOwner = &i;
                }
                ~RootCommitGuard() { s_commitOwner = previous; }
            };
            std::atomic<std::uint64_t> m_lastDurableCoordinatorBatch{0};
            std::atomic<QueryRootCommitState> m_queryRootCommitState{QueryRootCommitState::Healthy};
            QueryRootCommitStage m_queryRootCommitStage = QueryRootCommitStage::None;
            std::optional<QueryRootDirectory::Candidate> m_pendingQueryRootCandidate;
            std::optional<std::vector<BlockDeltaDirectory::CheckpointRoute>> m_pendingQueryRootCheckpoint;
            bool m_pendingQueryRootCheckpointUnchanged = false;
            using UpdateCoordinator = UpdateCommitCoordinator<std::vector<T>>;
            std::unique_ptr<UpdateCoordinator> m_updateCoordinator;
            std::mutex m_updateCoordinatorLock;
            std::atomic<std::uint64_t> m_nextLegacyUpdateRequestID{1};
            std::unique_ptr<SPTAG::COMMON::IWorkSpaceFactory<ExtraWorkSpace>> m_workSpaceFactory;

            Options m_options;

            std::function<float(const T*, const T*, DimensionType)> m_fComputeDistance;
            int m_iBaseSquare;

            std::mutex m_dataAddLock;
            std::shared_timed_mutex m_dataDeleteLock;
            std::shared_timed_mutex m_checkPointLock;
            std::atomic<bool> m_checkpointBarrierEntered{false};

            bool CommitAndPublishQueryRoot(bool consolidateMetadata = false, bool clearStorageReference = false,
                                           const std::vector<SizeType>* changedRoutes = nullptr,
                                           const std::shared_ptr<UpdateCommitBatchContext>& coordinatorBatch = {});
            bool RetryQueryRootCommit();
            bool QueryRootWriteAdmissionOpen() const
            {
                return m_queryRootCommitState.load(std::memory_order_acquire) == QueryRootCommitState::Healthy;
            }
            bool RequireQueryRootWriteAdmission(const char* operation) const
            {
                if (QueryRootWriteAdmissionOpen()) return true;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "QueryRoot write admission rejected for %s: committed root requires recovery.\n",
                             operation);
                return false;
            }
            void ReclaimCommittedQueryRootGenerations();
            UpdateCoordinator* EnsureUpdateCoordinator()
            {
                std::lock_guard<std::mutex> lock(m_updateCoordinatorLock);
                if (m_updateCoordinator != nullptr) return m_updateCoordinator.get();
                typename UpdateCoordinator::Config config;
                config.maxBatchUpdates = static_cast<size_t>(std::max(1, m_options.m_updateCoordinatorMaxBatchUpdates));
                config.maxBatchBytes = static_cast<size_t>(std::max(1, m_options.m_updateCoordinatorMaxBatchBytes));
                config.maxTouchedRoutes = static_cast<size_t>(std::max(1, m_options.m_updateCoordinatorMaxTouchedRoutes));
                config.maxRoutesPerUpdate = static_cast<size_t>(std::max(1, m_options.m_replicaCount));
                config.maxWait = std::chrono::microseconds(std::max(0, m_options.m_updateCoordinatorMaxWaitUs));
                config.maxQueueRequests = static_cast<size_t>(std::max(1, m_options.m_updateCoordinatorMaxQueueRequests));
                config.maxQueueUpdates = std::max(config.maxBatchUpdates, config.maxQueueRequests);
                config.maxQueueBytes = std::max(config.maxBatchBytes, config.maxBatchBytes * 4);
                std::uint64_t nextBatchID = 1;
                QueryRootManifest::Descriptor recoveredDecision;
                if (m_queryRootManifest != nullptr)
                {
                    recoveredDecision = m_queryRootManifest->Current();
                    nextBatchID = std::max<std::uint64_t>(1, recoveredDecision.requestDecision.batchID + 1);
                }
                m_updateCoordinator = std::make_unique<UpdateCoordinator>(
                    config,
                    [this](const std::shared_ptr<UpdateCommitBatchContext>& context,
                           const std::vector<std::shared_ptr<const typename UpdateCoordinator::Request>>& requests) {
                        typename UpdateCoordinator::BatchExecutionResult execution;
                        const auto admission = m_queryRootCommitState.load(std::memory_order_acquire);
                        if (admission != QueryRootCommitState::Healthy) {
                            if (admission == QueryRootCommitState::CommittedNotPublished ||
                                admission == QueryRootCommitState::Published) {
                                execution.outcome = UpdateCommitOutcome::PendingRetryable;
                                for (const auto& request : requests)
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Warning,
                                                 "U1_COORDINATOR_ADMISSION_RETRY,request=%llu,state=%u,site=Index::EnsureUpdateCoordinator.executor.pre_execute,file=%s,line=%d\n",
                                                 static_cast<unsigned long long>(request->requestID),
                                                 static_cast<unsigned>(admission), __FILE__, __LINE__);
                            } else {
                                execution.outcome = admission == QueryRootCommitState::CommitUnknown
                                    ? UpdateCommitOutcome::CommitUnknown : UpdateCommitOutcome::Failed;
                            }
                            return execution;
                        }
                        size_t total = 0;
                        for (const auto& request : requests) total += request->updateCount;
                        std::vector<T> combined;
                        combined.reserve(total * static_cast<size_t>(GetFeatureDim()));
                        for (const auto& request : requests)
                            combined.insert(combined.end(), request->payload.begin(), request->payload.end());
                        const auto result = ExecuteUpdateCoordinatorBatch(context, combined,
                                                                          static_cast<SizeType>(total));
                        execution.rootVersion = GetQueryRootTopologyVersion();
                        const auto commitState = m_queryRootCommitState.load(std::memory_order_acquire);
                        execution.durable = result == ErrorCode::Success ||
                            ((commitState == QueryRootCommitState::CommittedNotPublished || commitState == QueryRootCommitState::Published) &&
                             m_lastDurableCoordinatorBatch.load(std::memory_order_acquire) == context->batchID);
                        execution.published = result == ErrorCode::Success && !QueryRootRecoveryRequired();
                        execution.outcome = commitState == QueryRootCommitState::CommitUnknown
                            ? UpdateCommitOutcome::CommitUnknown
                            : result == ErrorCode::Success ? UpdateCommitOutcome::DurableSuccess
                            : result == ErrorCode::RequestTooLarge
                                ? UpdateCommitOutcome::RequestTooLarge
                                : UpdateCommitOutcome::PendingRetryable;
                        return execution;
                    }, nextBatchID,
                    [this](UpdateCommitResult& result) {
                        if (!result.durable || result.published) return result.published;
                        if (!RetryQueryRootCommit()) return false;
                        result.rootVersion = GetQueryRootTopologyVersion();
                        return !QueryRootRecoveryRequired();
                    });
                if (recoveredDecision.requestDecision.Present() &&
                    !recoveredDecision.requestDecision.requests.empty())
                    m_updateCoordinator->RestoreDurable(
                        recoveredDecision.requestDecision.requests,
                        recoveredDecision.requestDecision.batchID,
                        recoveredDecision.requestDecision.transactionID,
                        recoveredDecision.rootVersion);
                return m_updateCoordinator.get();
            }

            ErrorCode ExecuteUpdateCoordinatorBatch(
                const std::shared_ptr<UpdateCommitBatchContext>& context,
                std::vector<T>& data, SizeType vectorNum)
            {
                ApiStageTrace::Context observationContext(context && !context->requests.empty()?context->requests.front().requestID:0,context?context->batchID:0);ApiStageTrace::Span observation(4);
                if (context == nullptr || vectorNum <= 0 ||
                    data.size() != static_cast<size_t>(vectorNum) * GetFeatureDim())
                    return ErrorCode::EmptyData;
                if (!RequireQueryRootWriteAdmission("coordinator-batch")) return ErrorCode::DiskIOFail;
                std::shared_lock<std::shared_timed_mutex> checkpointLock(m_checkPointLock);
                return RunAppendTransaction(context, [&]() -> ErrorCode {
                SizeType begin;
                {
                    std::lock_guard<std::mutex> dataLock(m_dataAddLock);
                    if (!RequireQueryRootWriteAdmission("coordinator-batch")) return ErrorCode::DiskIOFail;
                    ApiStageTrace::Span allocationObservation(5);
                    begin = m_versionMap.GetVectorNum();
                    if (begin == 0) return ErrorCode::EmptyIndex;
                    if (m_versionMap.AddBatch(vectorNum) != ErrorCode::Success) return ErrorCode::MemoryOverFlow;
                    if (m_pMetadata != nullptr)
                    {
                        for (SizeType i = 0; i < vectorNum; ++i)
                            m_pMetadata->Add(ByteArray::c_empty);
                    }
                }
                std::uint64_t cursor = static_cast<std::uint64_t>(begin);
                for (auto& request : context->requests)
                {
                    request.firstVID = cursor;
                    request.lastVID = cursor + request.updateCount - 1;
                    cursor = request.lastVID + 1;
                }
                context->requestTableHash = HashUpdateRequestDecisionTable(context->requests);
                std::shared_ptr<VectorSet> vectorSet;
                if (m_options.m_distCalcMethod == DistCalcMethod::Cosine)
                {
                    const int base = COMMON::Utils::GetBase<T>();
                    for (SizeType i = 0; i < vectorNum; ++i)
                        COMMON::Utils::Normalize(data.data() + static_cast<size_t>(i) * GetFeatureDim(),
                                                 GetFeatureDim(), base);
                }
                vectorSet.reset(new BasicVectorSet(
                    ByteArray(reinterpret_cast<std::uint8_t*>(data.data()), data.size() * sizeof(T), false),
                    GetEnumValueType<T>(), GetFeatureDim(), vectorNum));
                auto workSpace = m_workSpaceFactory->GetWorkSpace();
                if (!workSpace)
                {
                    workSpace.reset(new ExtraWorkSpace());
                    m_extraSearcher->InitWorkSpace(workSpace.get(), false);
                }
                else m_extraSearcher->InitWorkSpace(workSpace.get(), true);
                workSpace->m_deduper.clear();
                workSpace->m_postingIDs.clear();
                return m_extraSearcher->AddIndexCoordinatorBatch(
                    workSpace.get(), vectorSet, AcquireWriterIndex(), begin, context);
                });
            }
            ErrorCode RunAppendTransaction(const std::shared_ptr<UpdateCommitBatchContext>& context,
                                           const std::function<ErrorCode()>& work, std::size_t legacyUpdates = 0)
            {
                const auto updates = context ? static_cast<std::size_t>(context->updateCount) : legacyUpdates;
                const auto replicas = static_cast<std::size_t>(std::max(1, m_options.m_replicaCount));
                if (updates > std::numeric_limits<std::size_t>::max() / replicas) return ErrorCode::RequestTooLarge;
                const auto queuedRecords = std::max<std::size_t>(1, updates * replicas);
                return m_extraSearcher->RunOnAppendWorker([&] {
                    Split44::Request observationRequest(context && !context->requests.empty() ? context->requests.front().requestID : 0);
#if defined(__GNUC__)
                    if (u1_append_admission_probe) u1_append_admission_probe("before_commit_lock", context.get());
#endif
                    RootCommitGuard commit(*this); // T is already owned by the actual worker.
#if defined(__GNUC__)
                    if (u1_append_admission_probe) u1_append_admission_probe("commit_lock_acquired", context.get());
#endif
                    if (!RequireQueryRootWriteAdmission("append-worker-authoritative"))
                        return ErrorCode::DiskIOFail; // no allocation or assignment has occurred
#if defined(__GNUC__)
                    if (u1_append_admission_probe) u1_append_admission_probe("admitted_before_allocate", context.get());
#endif
                    const auto before = m_versionMap.GetVectorNum();
                    const auto fence = [&] {
                        if (m_versionMap.GetVectorNum() != before && QueryRootWriteAdmissionOpen()) {
                            m_queryRootCommitStage = QueryRootCommitStage::UncommittedAppendRecoveryRequired;
                            m_queryRootCommitState.store(QueryRootCommitState::CommittedNotPublished,
                                                         std::memory_order_release);
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                "U1 append mutation requires restart: request=%llu stage=uncommitted-append.\n",
                                static_cast<unsigned long long>(context && !context->requests.empty()
                                    ? context->requests.front().requestID : 0));
                        }
                    };
                    try {
                        const auto result = work();
                        if (result != ErrorCode::Success) fence();
                        return result;
                    } catch (...) { fence(); throw; }
                }, context, queuedRecords);
            }
            std::shared_ptr<VectorIndex> LoadMemoryIndex() const
            {
                return std::atomic_load_explicit(&m_index, std::memory_order_acquire);
            }
            void StoreMemoryIndex(std::shared_ptr<VectorIndex> index)
            {
                std::atomic_store_explicit(&m_index, std::move(index), std::memory_order_release);
            }
            std::shared_ptr<VectorIndex> AcquireWriterIndex() const
            {
                if (m_options.m_enableBlockDelta && m_queryRoots != nullptr)
                {
                    const auto root = m_queryRoots->AcquireSnapshot();
                    const auto writer = root.BKTWriter();
                    if (writer != nullptr && writer->Valid()) return writer->Writer();
                }
                return LoadMemoryIndex();
            }

 

        public:
            Index()
            {
                m_workSpaceFactory = std::make_unique<SPTAG::COMMON::ThreadLocalWorkSpaceFactory<ExtraWorkSpace>>();
                //m_workSpaceFactory = std::make_unique<SPTAG::COMMON::SharedPoolWorkSpaceFactory<ExtraWorkSpace>>();
                m_fComputeDistance = std::function<float(const T*, const T*, DimensionType)>(COMMON::DistanceCalcSelector<T>(m_options.m_distCalcMethod));
                m_iBaseSquare = (m_options.m_distCalcMethod == DistCalcMethod::Cosine) ? COMMON::Utils::GetBase<T>() * COMMON::Utils::GetBase<T>() : 1;
            }

            ~Index()
            {
                std::lock_guard<std::mutex> lock(m_updateCoordinatorLock);
                if (m_updateCoordinator != nullptr)
                    m_updateCoordinator->Shutdown(std::chrono::milliseconds(5000));
            }

            inline std::shared_ptr<VectorIndex> GetMemoryIndex() { return AcquireWriterIndex(); }
            inline std::shared_ptr<IExtraSearcher> GetDiskIndex() { return m_extraSearcher; }
            inline Options* GetOptions() { return &m_options; }
            const gate44::DecisionByteBudget* AcceptanceBudgetIdentityForTesting() const { return m_acceptanceBudget.get(); }
            typename UpdateCoordinator::Config UpdateCoordinatorConfigForTesting()
            {
                return EnsureUpdateCoordinator()->ConfigForTesting();
            }

            using UpdateFuture = typename UpdateCoordinator::Future;
            UpdateFuture SubmitIndexSPFresh(std::uint64_t requestID, const void* data,
                                            SizeType vectorNum, DimensionType dimension,
                                            std::chrono::milliseconds timeout = std::chrono::milliseconds::max())
            {
                ApiStageTrace::Context observationContext(requestID);ApiStageTrace::Span observation(2);
                typename UpdateCoordinator::Request request;
                request.requestID = requestID;
                if (data == nullptr || vectorNum <= 0 || dimension != GetFeatureDim())
                {
                    request.inputHash = 1;
                    request.updateCount = 0;
                    return EnsureUpdateCoordinator()->Submit(std::move(request));
                }
                const auto elements = static_cast<size_t>(vectorNum) * dimension;
                request.updateCount = static_cast<size_t>(vectorNum);
                request.payloadBytes = elements * sizeof(T);
                // Enforce the two independent single-request caps before copying
                // caller memory.  Submit performs the authoritative rejection and
                // deliberately does not register the request ID.
                if (request.updateCount > static_cast<size_t>(std::max(1, m_options.m_updateCoordinatorMaxBatchUpdates)) ||
                    request.payloadBytes > static_cast<size_t>(std::max(1, m_options.m_updateCoordinatorMaxBatchBytes)))
                {
                    request.inputHash = 1;
                    return EnsureUpdateCoordinator()->Submit(std::move(request));
                }
                const auto* typed = static_cast<const T*>(data);
                request.payload.assign(typed, typed + elements);
                std::uint64_t hash = 1469598103934665603ULL;
                const auto* bytes = reinterpret_cast<const std::uint8_t*>(request.payload.data());
                for (size_t index = 0; index < request.payloadBytes; ++index)
                {
                    hash ^= bytes[index];
                    hash *= 1099511628211ULL;
                }
                request.inputHash = hash == 0 ? 1 : hash;
                if (timeout != std::chrono::milliseconds::max())
                    request.deadline = UpdateCoordinator::Clock::now() + timeout;
                return EnsureUpdateCoordinator()->Submit(std::move(request));
            }

            inline SizeType GetNumSamples() const { return m_versionMap.Count(); }
#ifdef SPTAG_COORDINATOR_OBSERVABILITY
            void ResetEarlyRouteCapRejectionCountForTesting()
            {
                EnsureUpdateCoordinator()->ResetEarlyRouteCapRejectionCountForTesting();
            }
            std::uint64_t GetEarlyRouteCapRejectionCountForTesting()
            {
                return EnsureUpdateCoordinator()->EarlyRouteCapRejectionCountForTesting();
            }
#endif
            std::uint64_t GetQueryRootTopologyVersion() const
            {
                return m_queryRoots == nullptr ? 0 : m_queryRoots->AcquireSnapshot().TopologyVersion();
            }
            QueryRootCommitState GetQueryRootCommitState() const
            {
                return m_queryRootCommitState.load(std::memory_order_acquire);
            }
            ErrorCode RecoverQueryRootCommit()
            {
                return RetryQueryRootCommit() ? ErrorCode::Success : ErrorCode::DiskIOFail;
            }
            bool QueryRootRecoveryRequired() const
            {
                return !QueryRootWriteAdmissionOpen();
            }
            // The owner must destroy/reopen the index when recovery returns DiskIOFail.
            // Index cannot safely restart itself while callers may still hold references.
            std::uint64_t GetQueryRootHeadGeneration() const
            {
                return m_queryRoots == nullptr ? 0 : m_queryRoots->AcquireSnapshot().HeadGeneration();
            }
            std::uint64_t GetQueryRootStorageTransactionID() const
            {
                return m_queryRoots == nullptr ? 0 : m_queryRoots->AcquireSnapshot().StorageTransactionID();
            }
            SizeType GetQueryRootVisibilityCount() const
            {
                return m_queryRoots == nullptr ? 0 : m_queryRoots->AcquireSnapshot().VisibilityCount();
            }
            SizeType GetQueryRootMetadataCount() const
            {
                if (m_queryRoots == nullptr) return 0;
                const auto metadata = m_queryRoots->AcquireSnapshot().Metadata();
                return metadata == nullptr ? 0 : metadata->Count();
            }
            size_t GetQueryRootHeadCount() const
            {
                return m_queryRoots == nullptr ? 0 : m_queryRoots->AcquireSnapshot().HeadCount();
            }
            size_t GetQueryRootRouteCount() const
            {
                return m_queryRoots == nullptr ? 0 : m_queryRoots->AcquireSnapshot().RouteCount();
            }
            size_t GetQueryRootPhysicalBaseCount() const
            {
                return m_queryRoots == nullptr ? 0 : m_queryRoots->AcquireSnapshot().PhysicalBaseCount();
            }
            size_t GetQueryRootNonIdentityPhysicalBaseCount() const
            {
                return m_queryRoots == nullptr ? 0 : m_queryRoots->AcquireSnapshot().NonIdentityPhysicalBaseCount();
            }
            std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata> GetQueryRootPostingMetadata() const
            {
                if (m_queryRoots == nullptr) return {};
                return m_queryRoots->AcquireSnapshot().ExportCandidate().postingMetadata;
            }
            ErrorCode ReadLeasedBaseForTesting(SizeType key,std::string& out,std::shared_ptr<void> token) { return m_extraSearcher->ReadLeasedBaseForTesting(key,out,std::move(token)); }
            bool FinalizeStorageForTesting() { return m_extraSearcher->FinalizeQueryRootStorageCommit(m_options.m_persistentBufferPath); }
            bool ValidateQueryRootPostingChecksums()
            {
                return m_queryRoots != nullptr && m_extraSearcher != nullptr &&
                    m_extraSearcher->ValidateQueryRootPostingChecksums(GetQueryRootPostingMetadata());
            }
            ErrorCode AsyncStatus() const
            {
                return m_extraSearcher == nullptr ? ErrorCode::Success : m_extraSearcher->AsyncStatus();
            }
            bool BlockDeltaCompactionBarrierEntered() const
            {
                return m_extraSearcher != nullptr && m_extraSearcher->BlockDeltaCompactionBarrierEntered();
            }
            bool BlockDeltaCompactionPlanBarrierEntered() const
            {
                return m_extraSearcher != nullptr && m_extraSearcher->BlockDeltaCompactionPlanBarrierEntered();
            }
            int BlockDeltaCompactionStageForTesting() const
            {
                return m_extraSearcher == nullptr ? 0 : m_extraSearcher->BlockDeltaCompactionStageForTesting();
            }
            ErrorCode CompactBlockDeltaForTesting(SizeType routeID)
            {
                return m_extraSearcher == nullptr ? ErrorCode::Undefined :
                    m_extraSearcher->CompactBlockDeltaForTesting(routeID);
            }
            std::vector<SizeType> GetBlockDeltaRoutesWithDeltaForTesting() const
            {
                return m_extraSearcher == nullptr ? std::vector<SizeType>{} :
                    m_extraSearcher->GetBlockDeltaRoutesWithDeltaForTesting();
            }
            IExtraSearcher::BlockDeltaLiveObservation GetBlockDeltaLiveObservationForTesting() const
            {
                return m_extraSearcher == nullptr ? IExtraSearcher::BlockDeltaLiveObservation{} :
                    m_extraSearcher->GetBlockDeltaLiveObservationForTesting();
            }
            BlockDeltaDirectory::CompactionPlan GetBlockDeltaCompactionPlanForTesting(SizeType routeID) const
            {
                return m_extraSearcher == nullptr ? BlockDeltaDirectory::CompactionPlan{} :
                    m_extraSearcher->GetBlockDeltaCompactionPlanForTesting(routeID);
            }
            std::vector<SizeType> GetLiveStorageKeysForTesting() const
            {
                return m_extraSearcher == nullptr ? std::vector<SizeType>{} :
                    m_extraSearcher->GetLiveStorageKeysForTesting();
            }
            size_t ActivePhysicalReadLeaseCountForTesting() const
            {
                return m_extraSearcher == nullptr
                           ? 0
                           : m_extraSearcher->ActivePhysicalReadLeaseCountForTesting();
            }
            // Process-local observation of the production guard/replay stores.
            // These accessors neither reset nor create a coordinator/searcher.
            std::uint64_t GetEarlyRouteCapRejectionCountForDiagnostics()
            {
                std::lock_guard<std::mutex> lock(m_updateCoordinatorLock);
                return m_updateCoordinator == nullptr ? 0
                                                      : m_updateCoordinator->EarlyRouteCapRejectionCountForDiagnostics();
            }
            inline DimensionType GetFeatureDim() const { return m_index->GetFeatureDim(); }
            inline SizeType GetValueSize() const { return m_options.m_dim * sizeof(T); }

            inline int GetCurrMaxCheck() const { return m_options.m_maxCheck; }
            inline int GetNumThreads() const { return m_options.m_iSSDNumberOfThreads; }
            inline DistCalcMethod GetDistCalcMethod() const { return m_options.m_distCalcMethod; }
            inline IndexAlgoType GetIndexAlgoType() const { return IndexAlgoType::SPANN; }
            inline VectorValueType GetVectorValueType() const { return GetEnumValueType<T>(); }

            void SetQuantizer(std::shared_ptr<SPTAG::COMMON::IQuantizer> quantizer);
            void SetMetadata(MetadataSet* p_new) override;

            inline float AccurateDistance(const void* pX, const void* pY) const { 
                if (m_options.m_distCalcMethod == DistCalcMethod::L2) return m_fComputeDistance((const T*)pX, (const T*)pY, m_options.m_dim);

                float xy = m_iBaseSquare - m_fComputeDistance((const T*)pX, (const T*)pY, m_options.m_dim);
                float xx = m_iBaseSquare - m_fComputeDistance((const T*)pX, (const T*)pX, m_options.m_dim);
                float yy = m_iBaseSquare - m_fComputeDistance((const T*)pY, (const T*)pY, m_options.m_dim);
                return 1.0f - xy / (sqrt(xx) * sqrt(yy));
            }
            inline float ComputeDistance(const void* pX, const void* pY) const { return m_fComputeDistance((const T*)pX, (const T*)pY, m_options.m_dim); }
            inline float GetDistance(const void* target, const SizeType idx) const {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "GetDistance NOT SUPPORT FOR SPANN");
                return -1;
            }
            inline bool ContainSample(const SizeType idx) const { return idx >= 0 && idx < m_versionMap.Count() && !m_versionMap.Deleted(idx); }

            std::shared_ptr<std::vector<std::uint64_t>> BufferSize() const
            {
                std::shared_ptr<std::vector<std::uint64_t>> buffersize(new std::vector<std::uint64_t>);
                auto headIndexBufferSize = m_index->BufferSize();
                buffersize->insert(buffersize->end(), headIndexBufferSize->begin(), headIndexBufferSize->end());
                buffersize->push_back(sizeof(long long) * m_index->GetNumSamples());
                return std::move(buffersize);
            }

            std::shared_ptr<std::vector<std::string>> GetIndexFiles() const
            {
                std::shared_ptr<std::vector<std::string>> files(new std::vector<std::string>);
                auto headfiles = m_index->GetIndexFiles();
                for (auto file : *headfiles) {
                    files->push_back(m_options.m_headIndexFolder + FolderSep + file);
                }
                files->push_back(m_options.m_headIDFile);
                return std::move(files);
            }

            ErrorCode SaveConfig(std::shared_ptr<Helper::DiskIO> p_configout);
            ErrorCode SaveIndexData(const std::vector<std::shared_ptr<Helper::DiskIO>>& p_indexStreams);

            ErrorCode LoadConfig(Helper::IniReader& p_reader);
            ErrorCode LoadIndexData(const std::vector<std::shared_ptr<Helper::DiskIO>>& p_indexStreams);
            ErrorCode LoadIndexDataFromMemory(const std::vector<ByteArray>& p_indexBlobs);

            ErrorCode BuildIndex(const void* p_data, SizeType p_vectorNum, DimensionType p_dimension, bool p_normalized = false, bool p_shareOwnership = false);
            ErrorCode BuildIndex(bool p_normalized = false);
            ErrorCode SearchIndex(QueryResult &p_query, bool p_searchDeleted = false) const;
            ErrorCode SearchIndexWithStats(QueryResult& p_query, SearchStats* p_stats) const;
            ErrorCode SearchIndexWithMixedTopologyForTesting(QueryResult& p_query, SearchStats* p_stats) const;
            ErrorCode SearchIndexWithFrozenEvaluatorForTesting(
                QueryResult& p_query, std::shared_ptr<const VectorIndex> p_evaluator) const;
            BlockDeltaDirectory::MaintenanceStats GetBlockDeltaMaintenanceStats() const
            {
                return m_extraSearcher == nullptr ? BlockDeltaDirectory::MaintenanceStats{}
                                                  : m_extraSearcher->GetBlockDeltaMaintenanceStats();
            }
            size_t GetBlockDeltaMaxActivePostingVectorsForTesting()
            {
                return m_extraSearcher == nullptr ? 0
                                                  : m_extraSearcher->GetBlockDeltaMaxActivePostingVectorsForTesting();
            }
            ErrorCode ForceSplitForTesting()
            {
                if (m_extraSearcher == nullptr) return ErrorCode::Undefined;
                if (!RequireQueryRootWriteAdmission("split")) return ErrorCode::DiskIOFail;
                auto writer = AcquireWriterIndex();
                return m_extraSearcher->ForceSplitForTesting(writer);
            }
            std::vector<BlockDeltaDirectory::CompactionEvent> GetBlockDeltaCompactionEvents() const
            {
                return m_extraSearcher == nullptr ? std::vector<BlockDeltaDirectory::CompactionEvent>{}
                                                  : m_extraSearcher->GetBlockDeltaCompactionEvents();
            }
            std::vector<BlockDeltaDirectory::AppendBatchEvent> GetBlockDeltaAppendBatchEvents() const
            {
                return m_extraSearcher == nullptr ? std::vector<BlockDeltaDirectory::AppendBatchEvent>{}
                                                  : m_extraSearcher->GetBlockDeltaAppendBatchEvents();
            }
            bool WriteControlPlaneTelemetry() const
            {
                return !ControlPlaneTelemetry::Enabled() || ControlPlaneTelemetry::WriteConfigured();
            }
            size_t GetControlPlaneTelemetryRecordCount() const
            {
                return ControlPlaneTelemetry::RecordCount();
            }

            std::shared_ptr<ResultIterator> GetIterator(const void* p_target, bool p_searchDeleted = false, std::function<bool(const ByteArray&)> p_filterFunc = nullptr, int p_maxCheck = 0) const;
            ErrorCode SearchIndexIterativeNext(QueryResult& p_results, COMMON::WorkSpace* workSpace, int batch, int& resultCount, bool p_isFirst, bool p_searchDeleted = false) const;
            ErrorCode SearchIndexIterativeEnd(std::unique_ptr<COMMON::WorkSpace> workSpace) const;
            ErrorCode SearchIndexIterativeEnd(std::unique_ptr<SPANN::ExtraWorkSpace> extraWorkspace) const;
            bool SearchIndexIterativeFromNeareast(QueryResult& p_query, COMMON::WorkSpace* p_space, bool p_isFirst, bool p_searchDeleted = false) const;
            std::unique_ptr<COMMON::WorkSpace> RentWorkSpace(int batch, std::function<bool(const ByteArray&)> p_filterFunc = nullptr, int p_maxCheck = 0) const;
            ErrorCode SearchIndexIterative(QueryResult& p_headQuery, QueryResult& p_query, COMMON::WorkSpace* p_indexWorkspace, ExtraWorkSpace* p_extraWorkspace, int p_batch, int& resultCount, bool first) const;

            ErrorCode SearchIndexWithFilter(QueryResult& p_query, std::function<bool(const ByteArray&)> filterFunc, int maxCheck = 0, bool p_searchDeleted = false) const;

            ErrorCode SearchDiskIndex(QueryResult& p_query, SearchStats* p_stats = nullptr) const;
	        ErrorCode SearchDiskIndexIterative(QueryResult& p_headQuery, QueryResult& p_query, ExtraWorkSpace* extraWorkspace) const;
            ErrorCode DebugSearchDiskIndex(QueryResult& p_query, int p_subInternalResultNum, int p_internalResultNum,
                SearchStats* p_stats = nullptr, std::set<int>* truth = nullptr, std::map<int, std::set<int>>* found = nullptr) const;
            ErrorCode ResolveTargetMembership(const std::set<SizeType>& targets,
                                              std::vector<TargetMembershipRecord>& records,
                                              TargetMembershipCoverage& coverage) const;
            ErrorCode UpdateIndex();

            ErrorCode SetParameter(const char* p_param, const char* p_value, const char* p_section = nullptr);
            std::string GetParameter(const char* p_param, const char* p_section = nullptr) const;

            inline const void* GetSample(const SizeType idx) const { return nullptr; }
            inline SizeType GetNumDeleted() const { return m_versionMap.GetDeleteCount(); }
            inline bool NeedRefine() const
            {
                return m_versionMap.GetDeleteCount() > (size_t)(GetNumSamples() * m_options.m_fDeletePercentageForRefine);
            }
            ErrorCode RefineSearchIndex(QueryResult &p_query, bool p_searchDeleted = false) const { return ErrorCode::Undefined; }
            ErrorCode SearchTree(QueryResult& p_query) const { return ErrorCode::Undefined; }
            ErrorCode AddIndex(const void* p_data, SizeType p_vectorNum, DimensionType p_dimension, std::shared_ptr<MetadataSet> p_metadataSet, bool p_withMetaIndex = false, bool p_normalized = false);
            ErrorCode PreviewInsertRoutes(const void* p_data, DimensionType p_dimension,
                                          std::vector<InsertRoutePreview>& routes);
            ErrorCode DeleteIndex(const SizeType& p_id);

            ErrorCode DeleteIndex(const void* p_vectors, SizeType p_vectorNum);
            ErrorCode RefineIndex(const std::vector<std::shared_ptr<Helper::DiskIO>> &p_indexStreams,
                                  IAbortOperation *p_abort, std::vector<SizeType> *p_mapping);
            ErrorCode RefineIndex(std::shared_ptr<VectorIndex>& p_newIndex) { return ErrorCode::Undefined; }

            ErrorCode Check() override;

            ErrorCode SetWorkSpaceFactory(std::unique_ptr<SPTAG::COMMON::IWorkSpaceFactory<SPTAG::COMMON::IWorkSpace>> up_workSpaceFactory)
            {
                SPTAG::COMMON::IWorkSpaceFactory<SPTAG::COMMON::IWorkSpace>* raw_generic_ptr = up_workSpaceFactory.release();
                if (!raw_generic_ptr) return ErrorCode::Fail;


                SPTAG::COMMON::IWorkSpaceFactory<ExtraWorkSpace>* raw_specialized_ptr = dynamic_cast<SPTAG::COMMON::IWorkSpaceFactory<ExtraWorkSpace>*>(raw_generic_ptr);
                if (!raw_specialized_ptr)
                {
                    // If it is of type SPTAG::COMMON::WorkSpace, we should pass on to child index
                    if (!m_index) 
                    {
                        delete raw_generic_ptr;
                        return ErrorCode::Fail;
                    }
                    else
                    {
                        return m_index->SetWorkSpaceFactory(std::unique_ptr<SPTAG::COMMON::IWorkSpaceFactory<SPTAG::COMMON::IWorkSpace>>(raw_generic_ptr));
                    }
                    
                }
                else
                {
                    m_workSpaceFactory = std::unique_ptr<SPTAG::COMMON::IWorkSpaceFactory<ExtraWorkSpace>>(raw_specialized_ptr);
                    return ErrorCode::Success;
                }
            }

            SizeType GetGlobalVID(SizeType vid)
            {
                return static_cast<SizeType>(*(m_vectorTranslateMap[vid]));
            }

            ErrorCode GetPostingDebug(SizeType vid, std::vector<SizeType>& VIDs, std::shared_ptr<VectorSet>& vecs);

        private:
            bool CheckHeadIndexType();
            void SelectHeadAdjustOptions(int p_vectorCount);
            int SelectHeadDynamicallyInternal(const std::shared_ptr<COMMON::BKTree> p_tree, int p_nodeID, const Options& p_opts, std::vector<int>& p_selected);
            void SelectHeadDynamically(const std::shared_ptr<COMMON::BKTree> p_tree, int p_vectorCount, std::vector<int>& p_selected);

            template <typename InternalDataType>
            bool SelectHeadInternal(std::shared_ptr<Helper::VectorSetReader>& p_reader);

            ErrorCode BuildIndexInternal(std::shared_ptr<Helper::VectorSetReader>& p_reader);
            bool InitializeQueryRoot();
            ErrorCode SearchIndexWithStatsAndEvaluator(QueryResult& p_query, SearchStats* p_stats,
                                                       std::shared_ptr<VectorIndex> p_evaluator,
                                                       bool p_useRootEvaluator,
                                                       bool p_forceMixedTopology = false) const;

        public:
            bool AllFinished() { if (m_options.m_storage != Storage::STATIC) return m_extraSearcher->AllFinished(); return true; }

            void GetDBStat() { 
                if (m_options.m_storage != Storage::STATIC) m_extraSearcher->GetDBStats();
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Current Vector Num: %d, Deleted: %d .\n", GetNumSamples(), GetNumDeleted());
            }

            void GetIndexStat(int finishedInsert, bool cost, bool reset) { if (m_options.m_storage != Storage::STATIC) m_extraSearcher->GetIndexStats(finishedInsert, cost, reset); }
            
            void ForceCompaction() { if (m_options.m_storage == Storage::ROCKSDBIO) m_extraSearcher->ForceCompaction(); }

            void StopMerge() { m_options.m_inPlace = true; }

            void OpenMerge() { m_options.m_inPlace = false; }

            void ForceGC() { 
                auto workSpace = m_workSpaceFactory->GetWorkSpace();
                if (!workSpace) {
                    workSpace.reset(new ExtraWorkSpace());
                    m_extraSearcher->InitWorkSpace(workSpace.get(), false);
                }
                else {
                    m_extraSearcher->InitWorkSpace(workSpace.get(), true);
                }
                workSpace->m_deduper.clear();
                workSpace->m_postingIDs.clear();
                m_extraSearcher->ForceGC(workSpace.get(), m_index.get()); 
            }
            
            ErrorCode Checkpoint() {
                ControlPlaneTelemetry::Scope checkpointTelemetry(ControlPlaneTelemetry::Kind::Checkpoint);
                const auto checkpointTelemetryStart = ControlPlaneTelemetry::Start();
                if (!RequireQueryRootWriteAdmission("checkpoint")) return ErrorCode::DiskIOFail;
                UpdateCoordinator* coordinator = nullptr;
                {
                    std::lock_guard<std::mutex> coordinatorLock(m_updateCoordinatorLock);
                    coordinator = m_updateCoordinator.get();
                }
                if (coordinator != nullptr &&
                    !coordinator->PauseAndDrain(std::chrono::milliseconds(30000)))
                {
                    coordinator->Resume();
                    return ErrorCode::DiskIOFail;
                }
                struct CoordinatorResume
                {
                    UpdateCoordinator* value;
                    ~CoordinatorResume() { if (value != nullptr) value->Resume(); }
                } coordinatorResume{coordinator};
                // Close writer admission before draining so no new writer can cross
                // the checkpoint snapshot boundary.
                std::unique_lock<std::shared_timed_mutex> lock(m_checkPointLock);
                if (!RequireQueryRootWriteAdmission("checkpoint")) return ErrorCode::DiskIOFail;
                const char* checkpointBarrier = std::getenv("SPTAG_CHECKPOINT_ADMISSION_BARRIER");
                if (checkpointBarrier != nullptr && std::strcmp(checkpointBarrier, "1") == 0)
                {
                    m_checkpointBarrierEntered.store(true, std::memory_order_release);
                    while ((checkpointBarrier = std::getenv("SPTAG_CHECKPOINT_ADMISSION_BARRIER")) != nullptr &&
                           std::strcmp(checkpointBarrier, "1") == 0)
                        std::this_thread::yield();
                    m_checkpointBarrierEntered.store(false, std::memory_order_release);
                }
                while (!AllFinished())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                }

                if (m_options.m_persistentBufferPath == "") return ErrorCode::FailedCreateFile;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Locking Index\n");

                // Flush block pool states & block mapping states
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Saving storage states\n");
                ErrorCode ret;
                if ((ret = m_extraSearcher->Checkpoint(m_options.m_persistentBufferPath)) != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "checkpoint_failure layer=index_checkpoint stage=extra_searcher_return code=%d\n",
                                 static_cast<int>(ret));
                    return ret;
                }

                /** Flush the checkpoint file: SPTAG states, block pool states, block mapping states **/
                std::string filename = m_options.m_persistentBufferPath + FolderSep + m_options.m_headIndexFolder;
                // Flush SPTAG
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Saving in-memory index to %s\n", filename.c_str());
                if ((ret = m_index->SaveIndex(filename)) != ErrorCode::Success)
                    return ret;
                const char* failpoint = std::getenv("SPTAG_QUERY_ROOT_FAILPOINT");
                if (m_options.m_enableBlockDelta && failpoint != nullptr &&
                    std::strcmp(failpoint, "checkpoint_after_staging") == 0)
                    return ErrorCode::DiskIOFail;
                // Checkpoint files are staging artifacts. QueryRootManifest is the only
                // recovery authority, so publish the complete post-checkpoint root before
                // reporting checkpoint success.
                if (m_options.m_enableBlockDelta && !CommitAndPublishQueryRoot(true))
                    return ErrorCode::DiskIOFail;
                if (m_options.m_enableBlockDelta)
                {
                    const auto committed = m_queryRoots->AcquireSnapshot();
                    const auto transactionID = committed.StorageTransactionID();
                    if (transactionID != 0 &&
                        (!CommitAndPublishQueryRoot(false, true) ||
                         !m_extraSearcher->RetireQueryRootStorageTransaction(transactionID)))
                        return ErrorCode::DiskIOFail;
                }
                if ((ret = m_extraSearcher->ClearWALAfterQueryRootCommit()) != ErrorCode::Success)
                    return ret;
                if (m_options.m_enableBlockDelta &&
                    !m_extraSearcher->FinalizeQueryRootStorageCommit(m_options.m_persistentBufferPath))
                    return ErrorCode::DiskIOFail;
                if (m_options.m_enableBlockDelta)
                {
                    // At this point the QueryRoot commit, storage finalize and
                    // reader drain have all completed.  Retire only receipts
                    // that the controller recorded as activated and that are no
                    // longer the current root transaction; prepared/unknown
                    // staging artifacts remain protected for recovery.
                    const auto current = m_queryRoots->AcquireSnapshot();
                    const auto currentTransaction = current.StorageTransactionID();
                    if (!m_extraSearcher->ReclaimOrphanedQueryRootStorageReceipts(
                            currentTransaction, m_options.m_persistentBufferPath))
                        return ErrorCode::DiskIOFail;
                }
                if (m_options.m_enableBlockDelta)
                {
                    const auto reclaimStart = ControlPlaneTelemetry::Start();
                    ReclaimCommittedQueryRootGenerations();
                    ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::reclaimUs, reclaimStart);
                }
                if (auto* record = checkpointTelemetry.Get())
                {
                    record->rootVersion = GetQueryRootTopologyVersion();
                    record->checkpointUs = ControlPlaneTelemetry::ElapsedUs(checkpointTelemetryStart);
                }
                checkpointTelemetry.Success();
                return ErrorCode::Success;
            }
            bool CheckpointAdmissionBarrierEntered() const
            {
                return m_checkpointBarrierEntered.load(std::memory_order_acquire);
            }

            ErrorCode AddIndexSPFresh(const void *p_data, SizeType p_vectorNum, DimensionType p_dimension, SizeType* VID) {
                if (m_options.m_storage == Storage::STATIC || m_extraSearcher == nullptr) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Only Support KV Extra Update\n");
                    return ErrorCode::Fail;
                }
                if (p_data == nullptr || p_vectorNum == 0 || p_dimension == 0) return ErrorCode::EmptyData;
                if (p_dimension != GetFeatureDim()) return ErrorCode::DimensionSizeMismatch;
                const auto requestID = (std::uint64_t{1} << 63) |
                    m_nextLegacyUpdateRequestID.fetch_add(1, std::memory_order_relaxed);
                const auto result = SubmitIndexSPFresh(requestID, p_data, p_vectorNum, p_dimension).get();
                if (result.outcome == UpdateCommitOutcome::DurableSuccess)
                {
                    if (VID != nullptr)
                        for (SizeType index = 0; index < p_vectorNum; ++index)
                            VID[index] = static_cast<SizeType>(result.firstVID + index);
                    return ErrorCode::Success;
                }
                if (result.outcome == UpdateCommitOutcome::RequestTooLarge) return ErrorCode::RequestTooLarge;
                if (result.outcome == UpdateCommitOutcome::RequestIDPayloadConflict)
                    return ErrorCode::RequestIDPayloadConflict;
                if (result.outcome == UpdateCommitOutcome::QueueFull) return ErrorCode::QueueFull;
                if (result.outcome == UpdateCommitOutcome::AbortedRetryable ||
                    result.outcome == UpdateCommitOutcome::Cancelled)
                    return ErrorCode::RequestTimeout;
                return ErrorCode::DiskIOFail;
            }
        };
    } // namespace SPANN
} // namespace SPTAG

#endif // _SPTAG_SPANN_INDEX_H_
