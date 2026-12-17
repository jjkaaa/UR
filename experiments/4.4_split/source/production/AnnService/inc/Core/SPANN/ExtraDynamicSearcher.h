#include "inc/Core/SPANN/Split44Observe.h"
extern "C" int u1_tail_close_fault(const char*) __attribute__((weak));
extern "C" void u1_protocol_before_lease(const int*,unsigned long) __attribute__((weak));
// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#ifndef _SPTAG_SPANN_EXTRADYNAMICSEARCHER_H_
#define _SPTAG_SPANN_EXTRADYNAMICSEARCHER_H_

#include "inc/Helper/VectorSetReader.h"
#include "inc/Helper/AsyncFileReader.h"
#include "IExtraSearcher.h"
#include "ExtraStaticSearcher.h"
#include "inc/Core/Common/TruthSet.h"
#include "inc/Helper/KeyValueIO.h"
#include "inc/Helper/ConcurrentSet.h"
#include "inc/Core/Common/FineGrainedLock.h"
#include "inc/Core/Common/Checksum.h"
#include "PersistentBuffer.h"
#include "inc/Core/Common/PostingSizeRecord.h"
#include "ExtraFileController.h"
#include "BlockDeltaDirectory.h"
#include "QueryRoot.h"
#include "ControlPlaneTelemetry.h"
#include "inc/Core/SPANN/DecisionSchema.h"
#include <chrono>
#include <array>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <fstream>
#include <fcntl.h>
#include <cstdint>
#include <map>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <climits>
#include <cstdlib>
#include <future>
#include <iterator>
#include <numeric>
#include <utility>
#include <unistd.h>
#include <random>
#include <sstream>
#include <thread>

#ifdef SPDK
#include "ExtraSPDKController.h"
#endif

#ifdef ROCKSDB
#include "ExtraRocksDBController.h"
// enable rocksdb io_uring
extern "C" bool RocksDbIOUringEnable() { return true; }
#endif

extern "C" void u1_read_token_observer(const std::shared_ptr<void>&) __attribute__((weak));
#if defined(__GNUC__)
extern "C" void u1_append_admission_probe(const char*, const void*) __attribute__((weak));
#endif
namespace SPTAG::SPANN {
    class ReassignTestAdapter;
    template <typename ValueType>
    class ExtraDynamicSearcher : public IExtraSearcher
    {
        friend class ReassignTestAdapter;
        struct AppendPair
        {
            std::string BKTID;
            int headID;
            std::string posting;

            AppendPair(std::string p_BKTID = "", int p_headID = -1, std::string p_posting = "") : BKTID(p_BKTID), headID(p_headID), posting(p_posting) {}
            inline bool operator < (const AppendPair& rhs) const
            {
                return std::strcmp(BKTID.c_str(), rhs.BKTID.c_str()) < 0;
            }

            inline bool operator > (const AppendPair& rhs) const
            {
                return std::strcmp(BKTID.c_str(), rhs.BKTID.c_str()) > 0;
            }
        };

        class MergeAsyncJob : public Helper::ThreadPool::Job
        {
        private:
            VectorIndex* m_index;
            ExtraDynamicSearcher<ValueType>* m_extraIndex;
            SizeType headID;
            bool disableReassign;
            std::function<void()> m_callback;
        public:
            MergeAsyncJob(VectorIndex* headIndex, ExtraDynamicSearcher<ValueType>* extraIndex, SizeType headID, bool disableReassign, std::function<void()> p_callback)
                : m_index(headIndex), m_extraIndex(extraIndex), headID(headID), disableReassign(disableReassign), m_callback(std::move(p_callback)) {}

            ~MergeAsyncJob() {}
            inline void exec(IAbortOperation* p_abort) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot support job.exec(abort)!\n");
            }
            inline void exec(void* p_workSpace, IAbortOperation* p_abort) override {
                ErrorCode ret = m_extraIndex->MergePostings((ExtraWorkSpace*)p_workSpace, m_index, headID, !disableReassign);
                if (ret != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "async_status_failure source=MergeAsyncJob::exec stage=MergePostings code=%d worker=merge_async_job operation_id=%lld\n",
                                 static_cast<int>(ret), static_cast<long long>(headID));
                    m_extraIndex->m_asyncStatus = ret;
                }
                if (m_callback != nullptr) {
                    m_callback();
                }
            }
        };

        class SplitAsyncJob : public Helper::ThreadPool::Job
        {
        private:
            VectorIndex* m_index;
            ExtraDynamicSearcher<ValueType>* m_extraIndex;
            SizeType headID;
            bool disableReassign;
            std::function<void()> m_callback;
        public:
            SplitAsyncJob(VectorIndex* headIndex, ExtraDynamicSearcher<ValueType>* extraIndex, SizeType headID, bool disableReassign, std::function<void()> p_callback)
                : m_index(headIndex), m_extraIndex(extraIndex), headID(headID), disableReassign(disableReassign), m_callback(std::move(p_callback)) {}

            ~SplitAsyncJob() {}
            inline void exec(IAbortOperation* p_abort) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot support job.exec(abort)!\n");
            }
            inline void exec(void* p_workSpace, IAbortOperation* p_abort) override {
                ErrorCode ret = m_extraIndex->Split((ExtraWorkSpace*)p_workSpace, m_index, headID, !disableReassign);
                if (ret != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "async_status_failure source=SplitAsyncJob::exec stage=Split code=%d worker=split_async_job operation_id=%lld\n",
                                 static_cast<int>(ret), static_cast<long long>(headID));
                    m_extraIndex->m_asyncStatus = ret;
                }
                if (m_callback != nullptr) {
                    m_callback();
                }
            }
        };

        class ReassignAsyncJob : public Helper::ThreadPool::Job
        {
        private:
            // The queued job must retain the real owner for its whole lifetime.
            // A raw pointer here allowed Split/Rebase to retire the object while
            // Reassign was still queued.
            std::shared_ptr<VectorIndex> m_indexOwner;
            ExtraDynamicSearcher<ValueType>* m_extraIndex;
            std::shared_ptr<std::string> vectorInfo;
            SizeType HeadPrev;
            std::function<void()> m_callback;
        public:
            ReassignAsyncJob(std::shared_ptr<VectorIndex> indexOwner, ExtraDynamicSearcher<ValueType>* extraIndex,
                std::shared_ptr<std::string> vectorInfo, SizeType HeadPrev, std::function<void()> p_callback)
                : m_indexOwner(std::move(indexOwner)), m_extraIndex(extraIndex), vectorInfo(std::move(vectorInfo)), HeadPrev(HeadPrev), m_callback(std::move(p_callback)) {}

            ~ReassignAsyncJob() {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "reassign_owner_release task=%lld object=%p searcher=%p thread=%zu\n",
                             static_cast<long long>(HeadPrev),
                             static_cast<void*>(m_indexOwner.get()),
                             static_cast<void*>(m_extraIndex),
                             std::hash<std::thread::id>{}(std::this_thread::get_id()));
            }
            
            inline void exec(IAbortOperation* p_abort) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot support job.exec(abort)!\n");
            }

            void exec(void* p_workSpace, IAbortOperation* p_abort) override {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "reassign_job_begin task=%lld object=%p searcher=%p thread=%zu\n",
                             static_cast<long long>(HeadPrev),
                             static_cast<void*>(m_indexOwner.get()),
                             static_cast<void*>(m_extraIndex),
                             std::hash<std::thread::id>{}(std::this_thread::get_id()));
                ErrorCode ret = m_extraIndex->Reassign((ExtraWorkSpace*)p_workSpace, m_indexOwner.get(), vectorInfo, HeadPrev);
                if (ret != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "async_status_failure source=ReassignAsyncJob::exec stage=Reassign code=%d worker=reassign_async_job operation_id=%lld\n",
                                 static_cast<int>(ret), static_cast<long long>(HeadPrev));
                    m_extraIndex->m_asyncStatus = ret;
                }
                if (m_callback != nullptr) {
                    m_callback();
                }
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "reassign_job_end task=%lld object=%p searcher=%p thread=%zu status=%d\n",
                             static_cast<long long>(HeadPrev),
                             static_cast<void*>(m_indexOwner.get()),
                             static_cast<void*>(m_extraIndex),
                             std::hash<std::thread::id>{}(std::this_thread::get_id()),
                             static_cast<int>(ret));
            }
        };

        struct BlockDeltaCompactionTask
        {
            SizeType routeID = -1;
            unsigned int attempts = 0;
            std::chrono::steady_clock::time_point readyAt;
            std::chrono::steady_clock::time_point queuedAt;
        };

        inline static thread_local ExtraDynamicSearcher<ValueType>* s_appendTransactionWorker = nullptr;
        static void ObserveAppendAdmission(const char* site,
            const std::shared_ptr<UpdateCommitBatchContext>& context) {
#if defined(__GNUC__)
            if (u1_append_admission_probe) u1_append_admission_probe(site, context.get());
#endif
        }
        struct BlockDeltaAppendTask
        {
            SizeType routeID = -1;
            std::function<ErrorCode()> deferred;
            std::size_t deferredRecordBudget = 0;
            std::exception_ptr deferredException;
            std::string payload;
            std::vector<BlockDeltaDirectory::Record> records;
            std::uint64_t requestID = 0;
            std::uint64_t submissionID = 0;
            std::shared_ptr<UpdateCommitBatchContext> coordinatorBatch;
            bool atomicSubmission = false;
            std::chrono::steady_clock::time_point queuedAt;
            std::mutex completionLock;
            std::condition_variable completionCV;
            bool complete = false;
            ErrorCode result = ErrorCode::Fail;
        };

        class SPDKThreadPool : public Helper::ThreadPool
        {
        public:
            void initSPDK(int numberOfThreads, ExtraDynamicSearcher<ValueType>* extraIndex) 
            {
                m_abort.SetAbort(false);
                for (int i = 0; i < numberOfThreads; i++)
                {
                    m_threads.emplace_back([this, extraIndex] {
                        Job *j;
                        ExtraWorkSpace workSpace;
                        extraIndex->InitWorkSpace(&workSpace);
                        while (get(j))
                        {
                            try 
                            {
                                j->exec(&workSpace, &m_abort);
                            }
                            catch (std::exception& e) {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "ThreadPool: exception in %s %s\n", typeid(*j).name(), e.what());
                            }
                            delete j;
                            currentJobs--;
                        }
                    });
                }
            }
        };

    private:
        std::shared_ptr<Helper::Concurrent::ConcurrentQueue<int>> m_freeWorkSpaceIds;
        std::atomic<int> m_workspaceCount = 0;

        Helper::Concurrent::ConcurrentPriorityQueue<AppendPair> m_asyncAppendQueue;
        std::mutex m_asyncAppendLock;

        std::shared_ptr<Helper::KeyValueIO> db;

        COMMON::VersionLabel* m_versionMap;
        Options* m_opt;

        std::mutex m_dataAddLock;

        std::mutex m_mergeLock;

        COMMON::FineGrainedRWLock m_rwLocks;

        std::unique_ptr<BlockDeltaDirectory> m_blockDeltaDirectory;
        std::weak_ptr<QueryRootDirectory> m_queryRoots;
        std::string m_blockDeltaLogPath;
        std::string m_blockDeltaManifestPath;
        std::string m_blockDeltaMetricsPath;
        std::mutex m_blockDeltaLogLock;
        std::mutex m_blockDeltaBaseVersionLock;
        std::mutex m_blockDeltaAppendLock;
        std::condition_variable m_blockDeltaAppendCV;
        std::deque<std::shared_ptr<BlockDeltaAppendTask>> m_blockDeltaAppendQueue;
        std::size_t m_blockDeltaDeferredQueuedRecords = 0; // protected by append queue mutex
        std::thread m_blockDeltaAppendWorker;
        bool m_blockDeltaAppendWorkerStarted = false;
        bool m_blockDeltaAppendWorkerStopping = false;
        bool m_blockDeltaAppendWorkerActive = false;
        std::uint64_t m_blockDeltaNextAppendRequestID = 1;
        std::uint64_t m_blockDeltaNextSubmissionID = 1;
        std::uint64_t m_blockDeltaNextAppendBatchID = 1;
        // Highest durable append batch already applied to the immutable
        // BlockDeltaDirectory state. QueryRoot binds this value to the exact
        // snapshot it exports; FILEIO allocation remains deliberately separate.
        std::atomic<std::uint64_t> m_blockDeltaDurableAppliedBatchID{0};
        std::mutex m_blockDeltaCompactionLock;
        std::condition_variable m_blockDeltaCompactionCV;
        std::deque<BlockDeltaCompactionTask> m_blockDeltaCompactionQueue;
        std::unordered_set<SizeType> m_blockDeltaCompactionRoutes;
        std::thread m_blockDeltaCompactionWorker;
        bool m_blockDeltaCompactionWorkerStarted = false;
        bool m_blockDeltaCompactionWorkerStopping = false;
        bool m_blockDeltaCompactionWorkerActive = false;

        struct PendingSplitCandidate
        {
            std::thread::id owner;
            std::uint64_t parentTopologyVersion = 0;
            QueryRootDirectory::Candidate candidate;
            std::vector<BlockDeltaDirectory::CheckpointRoute> checkpoint;
        };
        struct PendingCompactionCandidate
        {
            std::thread::id owner;
            QueryRootDirectory::Candidate candidate;
            // Identity captured from the real compaction path.  These fields
            // are observational in gate-44: they do not affect publish or
            // recovery until the decision store is explicitly enabled.
            struct IdentityContext
            {
                SizeType route = -1;
                std::uint64_t firstSequence = 0, lastSequence = 0;
                size_t recordCount = 0;
                std::uint64_t compactionTransaction = 0;
                SizeType stagedBaseKey = -1;
                std::uint64_t stagedArtifactHash = 0;
                bool intentReady = false;
                bool bindingReady = false;
            } identity;
        };
        std::recursive_mutex m_blockDeltaTopologyMutationLock;
        mutable std::mutex m_pendingSplitLock;
        std::unique_ptr<PendingSplitCandidate> m_pendingSplit;
        std::unique_ptr<PendingCompactionCandidate> m_pendingCompaction;
        std::atomic<std::uint64_t> m_nextSplitTransaction{1};
        // Diagnostic-only correlation sequence.  It is never consulted by
        // admission, retry, publication or recovery decisions.
        std::atomic<std::uint64_t> m_epochCorrelationSequence{0};
        std::atomic<bool> m_blockDeltaCompactionBarrierEntered{false};
        // Test-only post-Reset barrier: exactly one compaction per searcher waits,
        // so a competing real compaction can progress while the original plan is held.
        std::atomic<std::uint64_t> m_blockDeltaCompactionBarrierTickets{0};
        std::atomic<bool> m_blockDeltaCompactionPlanBarrierEntered{false};
        std::atomic<std::uint64_t> m_blockDeltaCompactionPlanBarrierTickets{0};
        // Gate-47I: a default-off test observation of completed production
        // stages.  It is never read by production compaction decisions.
        std::atomic<int> m_blockDeltaCompactionStage{0};

        COMMON::PostingSizeRecord m_postingSizes;

        COMMON::Checksum m_checkSum;
        COMMON::Dataset<ChecksumType> m_checkSums;

        IndexStats m_stat;

        // Default-empty test seams. Production continues through RNGSelection
        // and Append; the friend adapter uses these only to bound lifecycle
        // tests before a disk-backed index exists.
        std::function<bool(std::vector<Edge>&, int&)> m_reassignTestSelection;
        std::function<ErrorCode()> m_reassignTestAppend;

        std::shared_ptr<PersistentBuffer> m_wal;

        std::mutex m_runningLock;
        std::unordered_set<SizeType>m_splitList;

        Helper::Concurrent::ConcurrentMap<SizeType, SizeType> m_mergeList;
        std::shared_timed_mutex m_mergeListLock;

        // Owners registered at the boundary where a shared writer is available.
        // This is deliberately a weak map: queued jobs take a strong reference,
        // while the searcher must not keep retired writers alive indefinitely.
        mutable std::mutex m_indexOwnerLock;
        mutable std::unordered_map<VectorIndex*, std::weak_ptr<VectorIndex>> m_indexOwners;

        void RegisterIndexOwner(const std::shared_ptr<VectorIndex>& owner)
        {
            if (!owner) return;
            std::lock_guard<std::mutex> lock(m_indexOwnerLock);
            m_indexOwners[owner.get()] = owner;
        }

        std::shared_ptr<VectorIndex> ResolveIndexOwner(VectorIndex* raw) const
        {
            if (raw == nullptr) return nullptr;
            std::lock_guard<std::mutex> lock(m_indexOwnerLock);
            auto it = m_indexOwners.find(raw);
            if (it == m_indexOwners.end()) return nullptr;
            auto owner = it->second.lock();
            if (!owner) m_indexOwners.erase(it);
            return owner;
        }

    private:
        struct InjectedBackendTag {};

        void InitializeCore(SPANN::Options& p_opt, std::shared_ptr<Helper::KeyValueIO> injectedBackend)
        {
            m_opt = &p_opt;
            m_metaDataSize = sizeof(int) + sizeof(uint8_t);
            m_vectorInfoSize = p_opt.m_dim * sizeof(ValueType) + m_metaDataSize;
            p_opt.m_postingPageLimit = max(p_opt.m_postingPageLimit, static_cast<int>((p_opt.m_postingVectorLimit * m_vectorInfoSize + PageSize - 1) / PageSize));
            p_opt.m_searchPostingPageLimit = p_opt.m_postingPageLimit;
            m_postingSizeLimit = p_opt.m_postingPageLimit * PageSize / m_vectorInfoSize;
            if (const char* testLimit = std::getenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT")) {
                const auto parsed = std::strtol(testLimit, nullptr, 10);
                if (parsed > 0 && parsed < m_postingSizeLimit) m_postingSizeLimit = static_cast<int>(parsed);
            }
            m_bufferSizeLimit = p_opt.m_bufferLength * PageSize / m_vectorInfoSize;
            if (const char* testLimit = std::getenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT")) {
                const auto parsed = std::strtol(testLimit, nullptr, 10);
                if (parsed >= 0 && parsed < m_bufferSizeLimit) m_bufferSizeLimit = static_cast<int>(parsed);
            }

            if (injectedBackend) {
                db = std::move(injectedBackend);
            } else if (p_opt.m_storage == Storage::FILEIO) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ExtraDynamicSearcher:UseFileIO\n");
                db.reset(new FileIO(p_opt));
            } else if (p_opt.m_storage == Storage::SPDKIO) {
#ifdef SPDK
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ExtraDynamicSearcher:UseSPDK\n");
                db.reset(new SPDKIO(p_opt));
#else
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "ExtraDynamicSearcher:SPDK unsupport! Use -DSPDK to enable SPDK when doing cmake.\n");
                return;
#endif
            } else if (p_opt.m_storage == Storage::ROCKSDBIO) {
#ifdef ROCKSDB
                std::string indexDir = (p_opt.m_recovery) ? p_opt.m_persistentBufferPath + FolderSep : p_opt.m_indexDirectory + FolderSep;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ExtraDynamicSearcher:UseKV\n");
                db.reset(new RocksDBIO((indexDir + p_opt.m_KVFile).c_str(), p_opt.m_useDirectIO, p_opt.m_enableWAL, p_opt.m_recovery));
#else
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "ExtraDynamicSearcher:RocksDB unsupport! Use -DROCKSDB to enable RocksDB when doing cmake.\n");
                return;
#endif
            }

            m_hardLatencyLimit = std::chrono::microseconds((int)(p_opt.m_latencyLimit) * 1000);
            m_mergeThreshold = p_opt.m_mergeThreshold;
            m_checkSum.Initialize(!p_opt.m_checksumCheck, 0, 0);
            int maxIOThreads = max(p_opt.m_ioThreads, (2 * max(p_opt.m_searchThreadNum, p_opt.m_iSSDNumberOfThreads) +
                p_opt.m_insertThreadNum + p_opt.m_reassignThreadNum + p_opt.m_appendThreadNum +
                (p_opt.m_enableBlockDelta ? 1 : 0)));
            m_freeWorkSpaceIds.reset(new Helper::Concurrent::ConcurrentQueue<int>());
            for (int i = 0; i < maxIOThreads; i++) m_freeWorkSpaceIds->push(i);
            m_workspaceCount = maxIOThreads;
        }

        ExtraDynamicSearcher(SPANN::Options& p_opt, std::shared_ptr<Helper::KeyValueIO> backend, InjectedBackendTag)
        {
            InitializeCore(p_opt, std::move(backend));
        }

    public:
        static void ResetBlockDeltaReplayInvocationCount()
        {
            BlockDeltaReplayInvocationCounter().store(0, std::memory_order_release);
        }

        static std::uint64_t GetBlockDeltaReplayInvocationCount()
        {
            return BlockDeltaReplayInvocationCounter().load(std::memory_order_acquire);
        }

        static bool GetLastBlockDeltaReplayTornTail()
        {
            return BlockDeltaReplayLastTornTail().load(std::memory_order_acquire);
        }

        static std::uint64_t GetLastBlockDeltaReplayLastGoodOffset()
        {
            return BlockDeltaReplayLastGoodOffset().load(std::memory_order_acquire);
        }

        static void ResetCoordinatorLateRouteCapDiagnostics()
        {
            CoordinatorLateRouteCapCheckCounter().store(0, std::memory_order_release);
            CoordinatorLateRouteCapRejectionCounter().store(0, std::memory_order_release);
        }

        static std::uint64_t GetCoordinatorLateRouteCapCheckCount()
        {
            return CoordinatorLateRouteCapCheckCounter().load(std::memory_order_acquire);
        }

        static std::uint64_t GetCoordinatorLateRouteCapRejectionCount()
        {
            return CoordinatorLateRouteCapRejectionCounter().load(std::memory_order_acquire);
        }

        ExtraDynamicSearcher(SPANN::Options& p_opt) {
            InitializeCore(p_opt, nullptr);
            return;
            m_opt = &p_opt;
            m_metaDataSize = sizeof(int) + sizeof(uint8_t);
            m_vectorInfoSize = p_opt.m_dim * sizeof(ValueType) + m_metaDataSize;
            p_opt.m_postingPageLimit = max(p_opt.m_postingPageLimit, static_cast<int>((p_opt.m_postingVectorLimit * m_vectorInfoSize + PageSize - 1) / PageSize));
            p_opt.m_searchPostingPageLimit = p_opt.m_postingPageLimit;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Setting index with posting page limit:%d\n", p_opt.m_postingPageLimit);
            m_postingSizeLimit = p_opt.m_postingPageLimit * PageSize / m_vectorInfoSize;
            if (const char* testLimit = std::getenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT"))
            {
                const auto parsed = std::strtol(testLimit, nullptr, 10);
                if (parsed > 0 && parsed < m_postingSizeLimit) m_postingSizeLimit = static_cast<int>(parsed);
            }
            m_bufferSizeLimit = p_opt.m_bufferLength * PageSize / m_vectorInfoSize;
            if (const char* testLimit = std::getenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT"))
            {
                const auto parsed = std::strtol(testLimit, nullptr, 10);
                if (parsed >= 0 && parsed < m_bufferSizeLimit) m_bufferSizeLimit = static_cast<int>(parsed);
            }

            if(p_opt.m_storage == Storage::FILEIO) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ExtraDynamicSearcher:UseFileIO\n");
                db.reset(new FileIO(p_opt));
            }
            else if (p_opt.m_storage == Storage::SPDKIO) {
#ifdef SPDK
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ExtraDynamicSearcher:UseSPDK\n");
                db.reset(new SPDKIO(p_opt));
#else
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "ExtraDynamicSearcher:SPDK unsupport! Use -DSPDK to enable SPDK when doing cmake.\n");
                return;
#endif
            } 
            else if (p_opt.m_storage == Storage::ROCKSDBIO) {
#ifdef ROCKSDB
                std::string indexDir = (p_opt.m_recovery)? p_opt.m_persistentBufferPath + FolderSep: p_opt.m_indexDirectory + FolderSep;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ExtraDynamicSearcher:UseKV\n");
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ExtraDynamicSearcher:dbPath:%s\n", (indexDir + p_opt.m_KVFile).c_str());
                db.reset(new RocksDBIO((indexDir + p_opt.m_KVFile).c_str(), p_opt.m_useDirectIO, p_opt.m_enableWAL, p_opt.m_recovery));
#else
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "ExtraDynamicSearcher:RocksDB unsupport! Use -DROCKSDB to enable RocksDB when doing cmake.\n");
                return;
#endif
            }

            
            m_hardLatencyLimit = std::chrono::microseconds((int)(p_opt.m_latencyLimit) * 1000);
            m_mergeThreshold = p_opt.m_mergeThreshold;
            m_checkSum.Initialize(!p_opt.m_checksumCheck, 0, 0);

            int maxIOThreads =  max(p_opt.m_ioThreads, (2 * max(p_opt.m_searchThreadNum, p_opt.m_iSSDNumberOfThreads) +
                                    p_opt.m_insertThreadNum + p_opt.m_reassignThreadNum + p_opt.m_appendThreadNum +
                                    (p_opt.m_enableBlockDelta ? 1 : 0)));
            m_freeWorkSpaceIds.reset(new Helper::Concurrent::ConcurrentQueue<int>());
            for (int i = 0; i < maxIOThreads; i++) {
                m_freeWorkSpaceIds->push(i);
            }
            m_workspaceCount = maxIOThreads;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Posting size limit: %d, search limit: %f, merge threshold: %d\n", m_postingSizeLimit, p_opt.m_latencyLimit, m_mergeThreshold);
        }

        ~ExtraDynamicSearcher()
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                         "searcher_destruct_begin object=%p thread=%zu\n",
                         static_cast<void*>(this),
                         std::hash<std::thread::id>{}(std::this_thread::get_id()));
            StopBlockDeltaAppendWorker();
            StopBlockDeltaCompactionWorker();
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                         "searcher_destruct_end object=%p thread=%zu\n",
                         static_cast<void*>(this),
                         std::hash<std::thread::id>{}(std::this_thread::get_id()));
        }

        virtual bool Available() override
        {
            return db->Available();
        }

        //headCandidates: search data structrue for "vid" vector
        //headID: the head vector that stands for vid
        bool IsAssumptionBroken(VectorIndex* p_index, SizeType headID, ValueType* vector, SizeType vid)
        {
            COMMON::QueryResultSet<ValueType> headCandidates(vector, m_opt->m_reassignK);
            std::shared_ptr<std::uint8_t> rec_query;
            if (p_index->m_pQuantizer) {
                rec_query.reset((uint8_t*)ALIGN_ALLOC(p_index->m_pQuantizer->ReconstructSize()), [=](std::uint8_t* ptr) { ALIGN_FREE(ptr); });
                p_index->m_pQuantizer->ReconstructVector((const uint8_t*)headCandidates.GetTarget(), rec_query.get());
                headCandidates.SetTarget((ValueType*)(rec_query.get()), p_index->m_pQuantizer);
            }
            p_index->SearchIndex(headCandidates);
            int replicaCount = 0;
            BasicResult* queryResults = headCandidates.GetResults();
            std::vector<Edge> selections(static_cast<size_t>(m_opt->m_replicaCount));
            for (int i = 0; i < headCandidates.GetResultNum() && replicaCount < m_opt->m_replicaCount; ++i) {
                if (queryResults[i].VID == -1) {
                    break;
                }
                // RNG Check.
                bool rngAccpeted = true;
                for (int j = 0; j < replicaCount; ++j) {
                    float nnDist = p_index->ComputeDistance(
                        p_index->GetSample(queryResults[i].VID),
                        p_index->GetSample(selections[j].node));
                    if (nnDist < queryResults[i].Dist) {
                        rngAccpeted = false;
                        break;
                    }
                }
                if (!rngAccpeted)
                    continue;

                selections[replicaCount].node = queryResults[i].VID;
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "head:%d\n", queryResults[i].VID);
                if (selections[replicaCount].node == headID) return false;
                ++replicaCount;
            }
            return true;
        }

        //Measure that in "headID" posting list, how many vectors break their assumption
        int QuantifyAssumptionBroken(VectorIndex* p_index, SizeType headID, std::string& postingList, SizeType SplitHead, std::vector<SizeType>& newHeads, std::set<int>& brokenID, int topK = 0, float ratio = 1.0)
        {
            int assumptionBrokenNum = 0;
            int postVectorNum = postingList.size() / m_vectorInfoSize;
            uint8_t* postingP = reinterpret_cast<uint8_t*>(postingList.data());
            float minDist;
            float maxDist;
            float avgDist = 0;
            std::vector<float> distanceSet;

            for (int j = 0; j < postVectorNum; j++) {
                uint8_t* vectorId = postingP + j * m_vectorInfoSize;
                SizeType vid = *(reinterpret_cast<int*>(vectorId));
                uint8_t version = *(reinterpret_cast<uint8_t*>(vectorId + sizeof(int)));
                float_t dist = p_index->ComputeDistance(reinterpret_cast<ValueType*>(vectorId + m_metaDataSize), p_index->GetSample(headID));
                // if (dist < Epsilon) SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "head found: vid: %d, head: %d\n", vid, headID);
                avgDist += dist;
                distanceSet.push_back(dist);
                if (m_versionMap->Deleted(vid) || m_versionMap->GetVersion(vid) != version) continue;
                
                if (brokenID.find(vid) == brokenID.end() && IsAssumptionBroken(p_index, headID, reinterpret_cast<ValueType*>(vectorId + m_metaDataSize), vid)) {
                    /*
                    float_t headDist = p_index->ComputeDistance(headCandidates.GetTarget(), p_index->GetSample(SplitHead));
                    float_t newHeadDist_1 = p_index->ComputeDistance(headCandidates.GetTarget(), p_index->GetSample(newHeads[0]));
                    float_t newHeadDist_2 = p_index->ComputeDistance(headCandidates.GetTarget(), p_index->GetSample(newHeads[1]));

                    float_t splitDist = p_index->ComputeDistance(p_index->GetSample(SplitHead), p_index->GetSample(headID));

                    float_t headToNewHeadDist_1 = p_index->ComputeDistance(p_index->GetSample(headID), p_index->GetSample(newHeads[0]));
                    float_t headToNewHeadDist_2 = p_index->ComputeDistance(p_index->GetSample(headID), p_index->GetSample(newHeads[1]));

                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "broken vid to head distance: %f, to split head distance: %f\n", dist, headDist);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "broken vid to new head 1 distance: %f, to new head 2 distance: %f\n", newHeadDist_1, newHeadDist_2);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "head to spilit head distance: %f\n", splitDist);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "head to new head 1 distance: %f, to new head 2 distance: %f\n", headToNewHeadDist_1, headToNewHeadDist_2);
                    */
                    assumptionBrokenNum++;
                    brokenID.insert(vid);
                }
            }

            if (assumptionBrokenNum != 0) {
                std::sort(distanceSet.begin(), distanceSet.end());
                minDist = distanceSet[1];
                maxDist = distanceSet.back();
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "distance: min: %f, max: %f, avg: %f, 50th: %f\n", minDist, maxDist, avgDist/postVectorNum, distanceSet[distanceSet.size() * 0.5]);
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "assumption broken num: %d\n", assumptionBrokenNum);
                float_t splitDist = p_index->ComputeDistance(p_index->GetSample(SplitHead), p_index->GetSample(headID));

                float_t headToNewHeadDist_1 = p_index->ComputeDistance(p_index->GetSample(headID), p_index->GetSample(newHeads[0]));
                float_t headToNewHeadDist_2 = p_index->ComputeDistance(p_index->GetSample(headID), p_index->GetSample(newHeads[1]));

                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "head to spilt head distance: %f/%d/%.2f\n", splitDist, topK, ratio);
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "head to new head 1 distance: %f, to new head 2 distance: %f\n", headToNewHeadDist_1, headToNewHeadDist_2);
            }

            return assumptionBrokenNum;
        }

        int QuantifySplitCaseA(VectorIndex* p_index, std::vector<SizeType>& newHeads, std::vector<std::string>& postingLists, SizeType SplitHead, int split_order, std::set<int>& brokenID)
        {
            int assumptionBrokenNum = 0;
            assumptionBrokenNum += QuantifyAssumptionBroken(p_index, newHeads[0], postingLists[0], SplitHead, newHeads, brokenID);
            assumptionBrokenNum += QuantifyAssumptionBroken(p_index, newHeads[1], postingLists[1], SplitHead, newHeads, brokenID);
            int vectorNum = (postingLists[0].size() + postingLists[1].size()) / m_vectorInfoSize;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "After Split%d, Top0 nearby posting lists, caseA : %d/%d\n", split_order, assumptionBrokenNum, vectorNum);
            return assumptionBrokenNum;
        }

        //Measure that around "headID", how many vectors break their assumption
        //"headID" is the head vector before split
        void QuantifySplitCaseB(ExtraWorkSpace* p_exWorkSpace, VectorIndex* p_index, SizeType headID, std::vector<SizeType>& newHeads, SizeType SplitHead, int split_order, int assumptionBrokenNum_top0, std::set<int>& brokenID)
        {
            COMMON::QueryResultSet<ValueType> nearbyHeads((ValueType*)(p_index->GetSample(headID)), m_opt->m_reassignK);
            std::shared_ptr<std::uint8_t> rec_query;
            if (p_index->m_pQuantizer) {
                rec_query.reset((uint8_t*)ALIGN_ALLOC(p_index->m_pQuantizer->ReconstructSize()), [=](std::uint8_t* ptr) { ALIGN_FREE(ptr); });
                p_index->m_pQuantizer->ReconstructVector((const uint8_t*)nearbyHeads.GetTarget(), rec_query.get());
                nearbyHeads.SetTarget((ValueType*)(rec_query.get()), p_index->m_pQuantizer);
            }
            p_index->SearchIndex(nearbyHeads);
            std::vector<std::string> postingLists;
            std::string postingList;
            BasicResult* queryResults = nearbyHeads.GetResults();
            int topk = 8;
            int assumptionBrokenNum = assumptionBrokenNum_top0;
            int assumptionBrokenNum_topK = assumptionBrokenNum_top0;
            int i;
            int containedHead = 0;
            if (assumptionBrokenNum_top0 != 0) containedHead++;
            int vectorNum = 0;
            float furthestDist = 0;
            for (i = 0; i < nearbyHeads.GetResultNum(); i++) {
                if (queryResults[i].VID == -1) {
                    break;
                }
                furthestDist = queryResults[i].Dist;
                if (i == topk) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "After Split%d, Top%d nearby posting lists, caseB : %d in %d/%d\n", split_order, i, assumptionBrokenNum, containedHead, vectorNum);
                    topk *= 2;
                }
                if (queryResults[i].VID == newHeads[0] || queryResults[i].VID == newHeads[1]) continue;
                db->Get(queryResults[i].VID, &postingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests));
                vectorNum += postingList.size() / m_vectorInfoSize;
                int tempNum = QuantifyAssumptionBroken(p_index, queryResults[i].VID, postingList, SplitHead, newHeads, brokenID, i, queryResults[i].Dist / queryResults[1].Dist);
                assumptionBrokenNum += tempNum;
                if (tempNum != 0) containedHead++;
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "After Split%d, Top%d nearby posting lists, caseB : %d in %d/%d\n", split_order, i, assumptionBrokenNum, containedHead, vectorNum);
        }

        void QuantifySplit(ExtraWorkSpace* p_exWorkSpace, VectorIndex* p_index, SizeType headID, std::vector<std::string>& postingLists, std::vector<SizeType>& newHeads, SizeType SplitHead, int split_order)
        {
            std::set<int> brokenID;
            brokenID.clear();
            // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Split Quantify: %d, head1:%d, head2:%d\n", split_order, newHeads[0], newHeads[1]);
            int assumptionBrokenNum = QuantifySplitCaseA(p_index, newHeads, postingLists, SplitHead, split_order, brokenID);
            QuantifySplitCaseB(p_exWorkSpace, p_index, headID, newHeads, SplitHead, split_order, assumptionBrokenNum, brokenID);
        }

        bool CheckIsNeedReassign(VectorIndex* p_index, std::vector<SizeType>& newHeads, ValueType* data, SizeType splitHead, float_t headToSplitHeadDist, float_t currentHeadDist, bool isInSplitHead, SizeType currentHead)
        {

            float_t splitHeadDist = p_index->ComputeDistance(data, p_index->GetSample(splitHead));

            if (isInSplitHead) {
                if (splitHeadDist >= currentHeadDist) return false;
            }
            else {
                float_t newHeadDist_1 = p_index->ComputeDistance(data, p_index->GetSample(newHeads[0]));
                float_t newHeadDist_2 = p_index->ComputeDistance(data, p_index->GetSample(newHeads[1]));
                if (splitHeadDist <= newHeadDist_1 && splitHeadDist <= newHeadDist_2) return false;
                if (currentHeadDist <= newHeadDist_1 && currentHeadDist <= newHeadDist_2) return false;
            }
            return true;
        }

        inline void Serialize(char* ptr, SizeType VID, std::uint8_t version, const void* vector) {
            memcpy(ptr, &VID, sizeof(VID));
            memcpy(ptr + sizeof(VID), &version, sizeof(version));
            memcpy(ptr + m_metaDataSize, vector, m_vectorInfoSize - m_metaDataSize);
        }

        void CalculatePostingDistribution(VectorIndex* p_index)
        {
            int top = m_postingSizeLimit / 10 + 1;
            int page = m_opt->m_postingPageLimit + 1;
            std::vector<int> lengthDistribution(top, 0);
            std::vector<int> sizeDistribution(page + 2, 0);
            int deletedHead = 0;
            for (int i = 0; i < p_index->GetNumSamples(); i++) {
                if (!p_index->ContainSample(i)) deletedHead++;
                lengthDistribution[m_postingSizes.GetSize(i) / 10]++;
                int size = m_postingSizes.GetSize(i) * m_vectorInfoSize;
                if (size < PageSize) {
                    if (size < 512) sizeDistribution[0]++;
                    else if (size < 1024) sizeDistribution[1]++;
                    else sizeDistribution[2]++;
                }
                else {
                    sizeDistribution[size / PageSize + 2]++;
                }
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Posting Length (Vector Num):\n");
            for (int i = 0; i < top; ++i)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "%d ~ %d: %d, \n", i * 10, (i + 1) * 10 - 1, lengthDistribution[i]);
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Posting Length (Data Size):\n");
            for (int i = 0; i < page + 2; ++i)
            {
                if (i <= 2) {
                    if (i == 0) SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "0 ~ 512 B: %d, \n", sizeDistribution[0] - deletedHead);
                    else if (i == 1) SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "512 B ~ 1 KB: %d, \n", sizeDistribution[1]);
                    else SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "1 KB ~ 4 KB: %d, \n", sizeDistribution[2]);
                }
                else
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "%d ~ %d KB: %d, \n", (i - 2) * 4, (i - 1) * 4, sizeDistribution[i]);
            }
        }

        void PrintErrorInPosting(std::string &posting, SizeType headID)
        {
            SizeType postVectorNum = posting.size() / m_vectorInfoSize;
            uint8_t *vectorId = reinterpret_cast<uint8_t *>(posting.data());
            for (int j = 0; j < postVectorNum; j++, vectorId += m_vectorInfoSize)
            {
                SizeType VID = *((SizeType *)(vectorId));
                if (VID < 0 || VID >= m_versionMap->Count())
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "PrintErrorInPosting found wrong VID:%d in headID:%d (should be less than %d)\n", VID,
                                 headID, m_versionMap->Count());
                }
            }
        }

        // TODO
        ErrorCode RefineIndex(std::shared_ptr<VectorIndex>& p_index,
                              bool p_prereassign, std::vector<SizeType> *p_headmapping, std::vector<SizeType> *p_mapping) override
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Begin RefineIndex\n");

            COMMON::PostingSizeRecord new_postingSizes;
            COMMON::Dataset<ChecksumType> new_checkSums;
            if (!p_prereassign)
            {
                new_postingSizes.Initialize(p_index->GetNumSamples() - p_index->GetNumDeleted(),
                            p_index->m_iDataBlockSize, p_index->m_iDataCapacity);
                new_checkSums.Initialize(p_index->GetNumSamples() - p_index->GetNumDeleted(), 1,
                                            p_index->m_iDataBlockSize, p_index->m_iDataCapacity);
            }
            std::atomic_bool doneReassign = false;
            Helper::Concurrent::ConcurrentSet<SizeType> mergelist;
            while (!doneReassign) {
                auto preReassignTimeBegin = std::chrono::high_resolution_clock::now();
                std::atomic<ErrorCode> finalcode = ErrorCode::Success;
                doneReassign = true;
                std::vector<std::thread> threads;
                std::atomic_int nextPostingID(0);
                int currentPostingNum = p_index->GetNumSamples();
                int limit = m_postingSizeLimit * m_opt->m_preReassignRatio;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Batch PreReassign, Current PostingNum: %d, Current Limit: %d\n", currentPostingNum, limit);
                auto func = [&]()
                {
                    ErrorCode ret;
                    int index = 0;
                    ExtraWorkSpace workSpace;
                    InitWorkSpace(&workSpace);
                    while (true)
                    {
                        index = nextPostingID.fetch_add(1);
                        if (index < currentPostingNum)
                        {
                            if ((index & ((1 << 14) - 1)) == 0)
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Sent %.2lf%%...\n", index * 100.0 / currentPostingNum);
                            }
                            if (p_prereassign)
                            {
                                if (m_postingSizes.GetSize(index) >= limit)
                                {
                                    doneReassign = false;
                                    Split(&workSpace, p_index.get(), index, false, p_prereassign);
                                }
                            }
                            else
                            {
                                if (!p_index->ContainSample(index))
                                    continue;

                                // ForceCompaction
                                std::string postingList;
                                if ((ret = db->Get(index, &postingList, MaxTimeout, &(workSpace.m_diskRequests))) !=
                                        ErrorCode::Success ||
                                    !m_checkSum.ValidateChecksum(postingList.c_str(), (int)(postingList.size()),
                                                                *m_checkSums[index]))
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                                 "RefineIndex failed to get posting %d, required size:%d, read size:%d "
                                                 "checksum issue:%d\n",
                                                 index, (int)(m_postingSizes.GetSize(index) * m_vectorInfoSize),
                                                 (int)(postingList.size()), (int)(ret == ErrorCode::Success));
                                    PrintErrorInPosting(postingList, index);
                                    finalcode = ErrorCode::Fail;
                                    //return;
                                }
                                SizeType postVectorNum = (SizeType)(postingList.size() / m_vectorInfoSize);
                                auto *postingP = reinterpret_cast<uint8_t *>(postingList.data());
                                uint8_t *vectorId = postingP;
                                int vectorCount = 0;
                                for (int j = 0; j < postVectorNum;
                                     j++, vectorId += m_vectorInfoSize)
                                {
                                    uint8_t version = *(vectorId + sizeof(SizeType));
                                    SizeType VID = *((SizeType *)(vectorId));

                                    if (m_versionMap->Deleted(VID) || m_versionMap->GetVersion(VID) != version)
                                        continue;

                                    *((SizeType *)(vectorId)) = (*p_mapping)[VID];
                                    if (j != vectorCount)
                                    {
                                        memcpy(postingP + vectorCount * m_vectorInfoSize, vectorId, m_vectorInfoSize);
                                    }
                                    vectorCount++;
                                }

                                if (vectorCount <= m_mergeThreshold) mergelist.insert(p_headmapping->at(index));

                                postingList.resize(vectorCount * m_vectorInfoSize);
                                if ((ret = db->Put(p_headmapping->at(index), postingList, MaxTimeout,
                                                       &(workSpace.m_diskRequests))) !=
                                    ErrorCode::Success)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                                    "RefineIndex Failed to write back compacted posting\n");
                                    finalcode = ret;
                                    return;
                                }
                                new_postingSizes.UpdateSize(p_headmapping->at(index), vectorCount);
                                *new_checkSums[p_headmapping->at(index)] =
                                    m_checkSum.CalcChecksum(postingList.c_str(), (int)(postingList.size()));
                                if (m_opt->m_consistencyCheck && (ret = db->Check(p_headmapping->at(index), new_postingSizes.GetSize(p_headmapping->at(index)) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                                    "RefineIndex: Check failed after Put %d\n",
                                                    p_headmapping->at(index));
                                    finalcode = ret;
                                    return;
                                }
                            }
                        }
                        else
                        {
                            return;
                        }
                    }
                };
                for (int j = 0; j < m_opt->m_iSSDNumberOfThreads; j++) { threads.emplace_back(func); }
                for (auto& thread : threads) { thread.join(); }
                auto preReassignTimeEnd = std::chrono::high_resolution_clock::now();
                double elapsedSeconds = std::chrono::duration_cast<std::chrono::seconds>(preReassignTimeEnd - preReassignTimeBegin).count();
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "rebuild cost: %.2lf s\n", elapsedSeconds);

                if (finalcode != ErrorCode::Success)
                    return finalcode;

                if (p_prereassign)
                {
                    Checkpoint(m_opt->m_indexDirectory);
                    p_index->SaveIndex(m_opt->m_indexDirectory + FolderSep + m_opt->m_headIndexFolder);
                    CalculatePostingDistribution(p_index.get());
                }
                else
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Saving posting size\n");
                    std::string p_persistenRecord = m_opt->m_indexDirectory + FolderSep + m_opt->m_ssdInfoFile;
                    new_postingSizes.Save(p_persistenRecord);
                    std::string p_checksumPath = m_opt->m_indexDirectory + FolderSep + m_opt->m_checksumFile;
                    new_checkSums.Save(p_checksumPath);
                    db->Checkpoint(m_opt->m_indexDirectory);

                    if ((finalcode = m_postingSizes.Load(p_persistenRecord, p_index->m_iDataBlockSize,
                                                         p_index->m_iDataCapacity)) != ErrorCode::Success)
                        return finalcode;
                    if ((finalcode = m_checkSums.Load(p_checksumPath, p_index->m_iDataBlockSize,
                                                      p_index->m_iDataCapacity)) != ErrorCode::Success)
                        return finalcode;
                    
                    if ((finalcode = m_versionMap->Load(m_opt->m_indexDirectory + FolderSep + m_opt->m_deleteIDFile,
                                                        p_index->m_iDataBlockSize, p_index->m_iDataCapacity)) !=
                        ErrorCode::Success)
                        return finalcode;
                    if ((finalcode = m_vectorTranslateMap->Load(
                             m_opt->m_indexDirectory + FolderSep + m_opt->m_headIDFile, p_index->m_iDataBlockSize,
                             p_index->m_iDataCapacity)) != ErrorCode::Success)
                        return finalcode;
                    if ((finalcode =
                             VectorIndex::LoadIndex(m_opt->m_indexDirectory + FolderSep + m_opt->m_headIndexFolder,
                                                    p_index)) != ErrorCode::Success)
                        return finalcode;

                    if (mergelist.size() > 0)
                    {
                        for (SizeType pid : mergelist)
                        {
                            MergeAsync(p_index.get(), pid);
                        }
                        Checkpoint(m_opt->m_indexDirectory);
                        p_index->SaveIndex(m_opt->m_indexDirectory + FolderSep + m_opt->m_headIndexFolder);
                        m_vectorTranslateMap->Save(m_opt->m_indexDirectory + FolderSep + m_opt->m_headIDFile);
                    }
                }
                
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: ReWriting SSD Info\n");
            }
            return ErrorCode::Success;
        }
        
        ErrorCode Split(ExtraWorkSpace* p_exWorkSpace, VectorIndex* p_index, const SizeType headID, bool reassign = false,
                        bool preReassign = false, bool requirelock = true,
                        std::shared_ptr<VectorIndex>* writerOwner = nullptr,
                        bool forceTopologySplit = false)
        {
            if (IsBlockDeltaEnabled())
            {
                const char* enabled = std::getenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
                if (enabled == nullptr || std::strcmp(enabled, "1") != 0)
                {
                    if (SplitTelemetryEnabled())
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                     "split_telemetry,event=cow_gate,cow_env=%s,block_delta=1,decision=reject\n",
                                     enabled == nullptr ? "unset" : enabled);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Warning,
                                 "Split is disabled while block-delta base generations are enabled.\n");
                    return ErrorCode::Undefined;
                }
                if (SplitTelemetryEnabled())
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                 "split_telemetry,event=cow_gate,cow_env=1,block_delta=1,decision=accept\n");
                return SplitBlockDeltaCOW(p_exWorkSpace, p_index, headID, reassign, preReassign, writerOwner,
                                          forceTopologySplit);
            }
            auto splitBegin = std::chrono::high_resolution_clock::now();
            std::vector<SizeType> newHeadsID;
            std::vector<std::string> newPostingLists;
            ErrorCode ret;
            bool theSameHead = false;
            double elapsedMSeconds;
            {
                std::unique_lock<std::shared_timed_mutex> lock(m_rwLocks[headID], std::defer_lock);
                if (requirelock) lock.lock();

                int retry = 0;
             Retry:
                if (!p_index->ContainSample(headID)) return ErrorCode::Success;

                std::string postingList;
                auto splitGetBegin = std::chrono::high_resolution_clock::now();
                if ((ret=db->Get(headID, &postingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) !=
                    ErrorCode::Success || !m_checkSum.ValidateChecksum(postingList.c_str(), (int)(postingList.size()), *m_checkSums[headID]))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Split fail to get oversized postings: key=%d required size=%d read size=%d checksum "
                                 "issue=%d\n",
                                 headID, (int)(m_postingSizes.GetSize(headID) * m_vectorInfoSize),
                                 (int)(postingList.size()), (int)(ret == ErrorCode::Success));
                    return ret;
                }
                auto splitGetEnd = std::chrono::high_resolution_clock::now();
                elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(splitGetEnd - splitGetBegin).count();
                m_stat.m_getCost += elapsedMSeconds;
                // reinterpret postingList to vectors and IDs
                auto* postingP = reinterpret_cast<uint8_t*>(postingList.data());
                SizeType postVectorNum = (SizeType)(postingList.size() / m_vectorInfoSize);
               
                //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "DEBUG: db get Posting %d successfully with length %d real length:%d vectorNum:%d\n", headID, (int)(postingList.size()), m_postingSizes.GetSize(headID), postVectorNum);
                COMMON::Dataset<ValueType> smallSample(postVectorNum, m_opt->m_dim, p_index->m_iDataBlockSize, p_index->m_iDataCapacity, (ValueType*)postingP, true, nullptr, m_metaDataSize, m_vectorInfoSize);
                //COMMON::Dataset<ValueType> smallSample(0, m_opt->m_dim, p_index->m_iDataBlockSize, p_index->m_iDataCapacity);  // smallSample[i] -> VID
                //std::vector<int> localIndicesInsert(postVectorNum);  // smallSample[i] = j <-> localindices[j] = i
                //std::vector<uint8_t> localIndicesInsertVersion(postVectorNum);
                std::vector<int> localIndices;
                localIndices.reserve(postVectorNum);
                uint8_t* vectorId = postingP;
                for (int j = 0; j < postVectorNum; j++, vectorId += m_vectorInfoSize)
                {
                    //LOG(Helper::LogLevel::LL_Info, "vector index/total:id: %d/%d:%d\n", j, m_postingSizes[headID].load(), *(reinterpret_cast<int*>(vectorId)));
                    uint8_t version = *(vectorId + sizeof(int));
                    int VID = *((int*)(vectorId));
                    if (VID < 0 || VID >= m_versionMap->Count())
                    {
                        if (retry < 3)
                        {
                            retry++;
                            goto Retry;
                        }
                        else
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "Split fail: Get posting %d fail after 3 times retries.\n", headID);
                            return ErrorCode::DiskIOFail;
                        }
                    }
                        
		    //if (VID >= m_versionMap->Count()) SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "DEBUG: vector ID:%d total size:%d\n", VID, m_versionMap->Count());
                    if (m_versionMap->Deleted(VID) || m_versionMap->GetVersion(VID) != version) continue;

                    //localIndicesInsert[index] = VID;
                    //localIndicesInsertVersion[index] = version;
                    //smallSample.AddBatch(1, (ValueType*)(vectorId + m_metaDataSize));
                    localIndices.push_back(j);
                }
                // double gcEndTime = sw.getElapsedMs();
                // m_splitGcCost += gcEndTime;
		
                if (!preReassign && localIndices.size() < m_postingSizeLimit)
                {

                    //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "DEBUG: in place or not prereassign & index < m_postingSizeLimit. GC begin...\n");
                    char* ptr = (char*)(postingList.c_str());
                    for (int j = 0; j < localIndices.size(); j++, ptr += m_vectorInfoSize)
                    {
                        if (j == localIndices[j]) continue;
                        memcpy(ptr, postingList.c_str() + localIndices[j] * m_vectorInfoSize, m_vectorInfoSize);
                        //Serialize(ptr, localIndicesInsert[j], localIndicesInsertVersion[j], smallSample[j]);
                    }
                    postingList.resize(localIndices.size() * m_vectorInfoSize);
                    if ((ret=db->Put(headID, postingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Split Fail to write back postings\n");
                        return ret;
                    }
                    m_postingSizes.UpdateSize(headID, localIndices.size());
                    *m_checkSums[headID] = m_checkSum.CalcChecksum(postingList.c_str(), (int)(postingList.size()));
                    if (m_opt->m_consistencyCheck && (ret = db->Check(headID, m_postingSizes.GetSize(headID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Split: Check failed after Put %d\n", headID);
                        return ret;
                    }
                    m_stat.m_garbageNum++;
                    auto GCEnd = std::chrono::high_resolution_clock::now();
                    elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(GCEnd - splitBegin).count();
                    m_stat.m_garbageCost += elapsedMSeconds;
                    {
                        std::lock_guard<std::mutex> tmplock(m_runningLock);
                        // SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"erase: %d\n", headID);
                        m_splitList.erase(headID);
                    }
                    //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "GC triggered: %d, new length: %d\n", headID, index);
                    return ErrorCode::Success;
                }

                auto clusterBegin = std::chrono::high_resolution_clock::now();
                // k = 2, maybe we can change the split number, now it is fixed
                SPTAG::COMMON::KmeansArgs<ValueType> args(2, smallSample.C(), (SizeType)localIndices.size(), 1, p_index->GetDistCalcMethod(), p_index->m_pQuantizer);
                std::shuffle(localIndices.begin(), localIndices.end(), std::mt19937(std::random_device()()));

                int numClusters = SPTAG::COMMON::KmeansClustering(smallSample, localIndices, 0, (SizeType)localIndices.size(), args, 1000, 100.0F, false, nullptr);

                auto clusterEnd = std::chrono::high_resolution_clock::now();
                elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(clusterEnd - clusterBegin).count();
                m_stat.m_clusteringCost += elapsedMSeconds;
                // int numClusters = ClusteringSPFresh(smallSample, localIndices, 0, localIndices.size(), args, 10, false, m_opt->m_virtualHead);
                if (numClusters <= 1)
                {
                    int cut = 1;
                    if (m_opt->m_oneClusterCutMax) cut = m_postingSizeLimit;
                    std::string newpostingList(cut * m_vectorInfoSize, '\0');
                    char* ptr = (char*)(newpostingList.c_str());
                    float totaldist = 0.0f;
                    for (int j = 0; j < cut; j++, ptr += m_vectorInfoSize)
                    {
                        totaldist += p_index->ComputeDistance(ptr + sizeof(int) + 1, args.centers);
                        memcpy(ptr, postingList.c_str() + localIndices[j] * m_vectorInfoSize, m_vectorInfoSize);
                        //Serialize(ptr, localIndicesInsert[j], localIndicesInsertVersion[j], smallSample[j]);
                    }
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Cluserting Failed (The same vector), Cluster total dist:%f Only Keep %d vectors.\n", totaldist, cut);
                   
                    if ((ret=db->Put(headID, newpostingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Split fail to override postings cut to limit\n");
                        return ret;
                    }
                    m_postingSizes.UpdateSize(headID, cut);
                    *m_checkSums[headID] =
                        m_checkSum.CalcChecksum(newpostingList.c_str(), (int)(newpostingList.size()));
                    if (m_opt->m_consistencyCheck && (ret = db->Check(headID, m_postingSizes.GetSize(headID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Split: Consolidate Check failed after Put %d\n", headID);
                        return ret;
                    }
                    {
                        std::lock_guard<std::mutex> tmplock(m_runningLock);
                        m_splitList.erase(headID);
                    }
                    return ErrorCode::Success;
                }

                long long newHeadVID = -1;
                int first = 0;                
                newPostingLists.resize(2);
                for (int k = 0; k < 2; k++) {
                    if (args.counts[k] == 0)	continue;
                    
                    newPostingLists[k].resize(args.counts[k] * m_vectorInfoSize);
                    char* ptr = (char*)(newPostingLists[k].c_str());
                    for (int j = 0; j < args.counts[k]; j++, ptr += m_vectorInfoSize)
                    {
                        memcpy(ptr, postingList.c_str() + localIndices[first + j] * m_vectorInfoSize, m_vectorInfoSize);
                        //Serialize(ptr, localIndicesInsert[localIndices[first + j]], localIndicesInsertVersion[localIndices[first + j]], smallSample[localIndices[first + j]]);
                    }
                    if (!theSameHead && p_index->ComputeDistance(args.centers + k * args._D, p_index->GetSample(headID)) < Epsilon) {
                        newHeadsID.push_back(headID);
                        newHeadVID = headID;
                        theSameHead = true;
                        auto splitPutBegin = std::chrono::high_resolution_clock::now();
                        if (!preReassign && (ret=db->Put(newHeadVID, newPostingLists[k], MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success) {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to override postings\n");
                            return ret;
                        }
                        m_postingSizes.UpdateSize(newHeadVID, args.counts[k]);
                        *m_checkSums[newHeadVID] =
                            m_checkSum.CalcChecksum(newPostingLists[k].c_str(), (int)(newPostingLists[k].size()));
                        if (m_opt->m_consistencyCheck && (ret = db->Check(newHeadVID, m_postingSizes.GetSize(newHeadVID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Split: Cluster Write Check failed after Put %d\n", newHeadVID);
                            return ret;
                        }
                        auto splitPutEnd = std::chrono::high_resolution_clock::now();
                        elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(splitPutEnd - splitPutBegin).count();
                        m_stat.m_putCost += elapsedMSeconds;
                        m_stat.m_theSameHeadNum++;
                    }
                    else {
                        int begin, end = 0;
                        p_index->AddIndexId(args.centers + k * args._D, 1, m_opt->m_dim, begin, end);
                        {
                            std::lock_guard<std::mutex> tmplock(m_runningLock);
                            m_vectorTranslateMap->AddBatch(1);
                        }
                        if (m_opt->m_excludehead)
                        {
                            SizeType VID = *((SizeType*)(postingP + args.clusterIdx[k] * m_vectorInfoSize));
                            uint8_t version = *((uint8_t*)(postingP + args.clusterIdx[k] * m_vectorInfoSize + sizeof(SizeType)));
                            *(m_vectorTranslateMap->At(begin)) = VID;
                            m_versionMap->IncVersion(VID, &version);
                        }
                        else
                        {
                            *(m_vectorTranslateMap->At(begin)) = MaxSize;
                        }
                        newHeadVID = begin;
                        newHeadsID.push_back(begin);
                        auto splitPutBegin = std::chrono::high_resolution_clock::now();
                        if (!preReassign && (ret=db->Put(newHeadVID, newPostingLists[k], MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success) {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to add new postings\n");
                            return ret;
                        }                        
                        auto splitPutEnd = std::chrono::high_resolution_clock::now();
                        elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(splitPutEnd - splitPutBegin).count();
                        m_stat.m_putCost += elapsedMSeconds;

                        std::lock_guard<std::mutex> tmplock(m_dataAddLock);
                        if (m_postingSizes.AddBatch(1) == ErrorCode::MemoryOverFlow || m_checkSums.AddBatch(1) == ErrorCode::MemoryOverFlow)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "MemoryOverFlow: NnewHeadVID: %d, Map Size:%d\n",
                                         newHeadVID, m_postingSizes.BufferSize());
                            return ErrorCode::MemoryOverFlow;
                        }
                        m_postingSizes.UpdateSize(newHeadVID, args.counts[k]);
                        *m_checkSums[newHeadVID] =
                            m_checkSum.CalcChecksum(newPostingLists[k].c_str(), (int)(newPostingLists[k].size()));
                        if (m_opt->m_consistencyCheck && (ret = db->Check(newHeadVID, m_postingSizes.GetSize(newHeadVID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Split: Cluster Write Check failed after Put %d\n", newHeadVID);
                            return ret;
                        }
                         
                        auto updateHeadBegin = std::chrono::high_resolution_clock::now();
                        p_index->AddIndexIdx(begin, end);
                        auto updateHeadEnd = std::chrono::high_resolution_clock::now();
                        elapsedMSeconds = std::chrono::duration_cast<std::chrono::milliseconds>(updateHeadEnd - updateHeadBegin).count();
                        m_stat.m_updateHeadCost += elapsedMSeconds;
                    }
                    //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Head id: %d split into : %d, length: %d\n", headID, newHeadVID, args.counts[k]);
                    first += args.counts[k];
                }
                if (!theSameHead) {
                    p_index->DeleteIndex(headID);
                    m_postingSizes.UpdateSize(headID, 0);
                    *m_checkSums[headID] = 0;
                    if ((ret=db->Delete(headID)) != ErrorCode::Success)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to delete old posting in Split\n");
                        return ret;
                    }
                }
            }
            {
                std::lock_guard<std::mutex> tmplock(m_runningLock);
                //SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"erase: %d\n", headID);
                m_splitList.erase(headID);
            }
            m_stat.m_splitNum++;
            if (reassign) {
                auto reassignScanBegin = std::chrono::high_resolution_clock::now();

                CollectReAssign(p_exWorkSpace, p_index, headID, newPostingLists, newHeadsID, theSameHead);

                auto reassignScanEnd = std::chrono::high_resolution_clock::now();
                elapsedMSeconds = std::chrono::duration_cast<std::chrono::milliseconds>(reassignScanEnd - reassignScanBegin).count();

                m_stat.m_reassignScanCost += elapsedMSeconds;
            }
            auto splitEnd = std::chrono::high_resolution_clock::now();
            elapsedMSeconds = std::chrono::duration_cast<std::chrono::milliseconds>(splitEnd - splitBegin).count();
            m_stat.m_splitCost += elapsedMSeconds;
            return ErrorCode::Success;
        }

        ErrorCode MergePostings(ExtraWorkSpace *p_exWorkSpace, VectorIndex* p_index, SizeType headID, bool reassign = false)
        {
            if (IsBlockDeltaEnabled())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Warning,
                             "MergePostings is disabled while block-delta base generations are enabled.\n");
                return ErrorCode::Undefined;
            }
            {
                if (!m_mergeLock.try_lock()) {
                    auto* curJob = new MergeAsyncJob(p_index, this, headID, reassign, nullptr);
                    m_splitThreadPool->add(curJob);
                    return ErrorCode::Success;
                }
                std::unique_lock<std::shared_timed_mutex> lock(m_rwLocks[headID]);

                if (!p_index->ContainSample(headID)) {
                    m_mergeLock.unlock();
                    return ErrorCode::Success;
                }

                std::string mergedPostingList;
                std::set<SizeType> vectorIdSet;

                std::string currentPostingList;
                ErrorCode ret;
                if ((ret = db->Get(headID, &currentPostingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) !=
                        ErrorCode::Success ||
                    !m_checkSum.ValidateChecksum(currentPostingList.c_str(), (int)(currentPostingList.size()), *m_checkSums[headID]))
                {
                    SPTAGLIB_LOG(
                        Helper::LogLevel::LL_Error,
                        "Fail to get original merge postings: %d, required size:%d, get size:%d, checksum issue:%d\n",
                        headID, (int)(m_postingSizes.GetSize(headID) * m_vectorInfoSize),
                        (int)(currentPostingList.size()), (int)(ret == ErrorCode::Success));
                    PrintErrorInPosting(currentPostingList, headID);
                    m_mergeLock.unlock();
                    return ret;
                }

                auto* postingP = reinterpret_cast<uint8_t*>(currentPostingList.data());
                size_t postVectorNum = currentPostingList.size() / m_vectorInfoSize;
                int currentLength = 0;
                uint8_t* vectorId = postingP;
                for (int j = 0; j < postVectorNum; j++, vectorId += m_vectorInfoSize)
                {
                    int VID = *((int*)(vectorId));
                    uint8_t version = *(vectorId + sizeof(int));
                    if (m_versionMap->Deleted(VID) || m_versionMap->GetVersion(VID) != version) continue;
                    vectorIdSet.insert(VID);
                    mergedPostingList += currentPostingList.substr(j * m_vectorInfoSize, m_vectorInfoSize);
                    currentLength++;
                }
                int totalLength = currentLength;

                if (currentLength > m_mergeThreshold)
                {
                    if ((ret=db->Put(headID, mergedPostingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Merge Fail to write back postings\n");
                        m_mergeLock.unlock();
                        return ret;
                    }

                    m_postingSizes.UpdateSize(headID, currentLength);
                    *m_checkSums[headID] =
                        m_checkSum.CalcChecksum(mergedPostingList.c_str(), (int)(mergedPostingList.size()));

                    if (m_opt->m_consistencyCheck && (ret = db->Check(headID, m_postingSizes.GetSize(headID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Merge: Check failed after Put %d\n", headID);
                        m_mergeLock.unlock();
                        return ret;
                    }
                    {
                        std::unique_lock<std::shared_timed_mutex> lock(m_mergeListLock);
                        m_mergeList.unsafe_erase(headID);
                    }
                    m_mergeLock.unlock();
                    return ErrorCode::Success;
                }

                COMMON::QueryResultSet<ValueType> queryResults((ValueType*)(p_index->GetSample(headID)), m_opt->m_internalResultNum);
                std::shared_ptr<std::uint8_t> rec_query;
                if (p_index->m_pQuantizer) {
                    rec_query.reset((uint8_t*)ALIGN_ALLOC(p_index->m_pQuantizer->ReconstructSize()), [=](std::uint8_t* ptr) { ALIGN_FREE(ptr); });
                    p_index->m_pQuantizer->ReconstructVector((const uint8_t*)queryResults.GetTarget(), rec_query.get());
                    queryResults.SetTarget((ValueType*)(rec_query.get()), p_index->m_pQuantizer);
                }
                p_index->SearchIndex(queryResults);

                std::string nextPostingList;
                for (int i = 1; i < queryResults.GetResultNum(); ++i)
                {
                    BasicResult* queryResult = queryResults.GetResult(i);
                    int nextLength = m_postingSizes.GetSize(queryResult->VID);
                    bool listContains = false;
                    {
                        std::shared_lock<std::shared_timed_mutex> anotherLock(m_mergeListLock);
                        listContains = (m_mergeList.find(queryResult->VID) != m_mergeList.end());
                    }
                    if (currentLength + nextLength < m_postingSizeLimit && !listContains)
                    {
                        {
                            std::unique_lock<std::shared_timed_mutex> anotherLock(m_rwLocks[queryResult->VID], std::defer_lock);
                            // SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"Locked: %d, to be lock: %d\n", headID, queryResult->VID);
                            if (m_rwLocks.hash_func(queryResult->VID) != m_rwLocks.hash_func(headID)) anotherLock.lock();
                            if (!p_index->ContainSample(queryResult->VID)) continue;
                            if ((ret=db->Get(queryResult->VID, &nextPostingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success || 
                                !m_checkSum.ValidateChecksum(nextPostingList.c_str(), (int)(nextPostingList.size()), *m_checkSums[queryResult->VID])) {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                             "Fail to get to be merged postings: %d, required size:%d get size:%d, "
                                             "checksum issue:%d\n",
                                             queryResult->VID,
                                             (int)(m_postingSizes.GetSize(queryResult->VID) * m_vectorInfoSize),
                                             (int)(nextPostingList.size()), (int)(ret == ErrorCode::Success));
                                PrintErrorInPosting(nextPostingList, queryResult->VID);
                                m_mergeLock.unlock();
                                return ret;
                            }
                            postingP = reinterpret_cast<uint8_t*>(nextPostingList.data());
                            postVectorNum = nextPostingList.size() / m_vectorInfoSize;
                            nextLength = 0;
                            vectorId = postingP;
                            for (int j = 0; j < postVectorNum; j++, vectorId += m_vectorInfoSize)
                            {
                                int VID = *((int*)(vectorId));
                                uint8_t version = *(vectorId + sizeof(int));
                                if (m_versionMap->Deleted(VID) || m_versionMap->GetVersion(VID) != version) continue;
                                if (vectorIdSet.find(VID) == vectorIdSet.end()) {
                                    mergedPostingList += nextPostingList.substr(j * m_vectorInfoSize, m_vectorInfoSize);
                                    totalLength++;
                                }
                                nextLength++;
                            }
                            if (currentLength > nextLength) 
                            {
                                p_index->DeleteIndex(queryResult->VID);
                                if ((ret=db->Put(headID, mergedPostingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success) {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "MergePostings fail to override postings after merge\n");
                                    m_mergeLock.unlock();
                                    return ret;
                                }
                                m_postingSizes.UpdateSize(queryResult->VID, 0);
                                *m_checkSums[queryResult->VID] = 0;
                                m_postingSizes.UpdateSize(headID, totalLength);
                                *m_checkSums[headID] =
                                    m_checkSum.CalcChecksum(mergedPostingList.c_str(), (int)(mergedPostingList.size()));
                                if (m_opt->m_consistencyCheck && (ret = db->Check(headID, m_postingSizes.GetSize(headID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "MergePostings fail to check old posting %d in Merge\n", headID);
                                    m_mergeLock.unlock();
                                    return ret;
                                }
                                if ((ret=db->Delete(queryResult->VID)) != ErrorCode::Success)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to delete old posting in Merge\n");
                                    m_mergeLock.unlock();
                                    return ret;
                                }
                            } else
                            {
                                p_index->DeleteIndex(headID);
                                if ((ret=db->Put(queryResult->VID, mergedPostingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success) {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "MergePostings fail to override postings after merge\n");
                                    m_mergeLock.unlock();
                                    return ret;
                                }
                                m_postingSizes.UpdateSize(queryResult->VID, totalLength);
                                *m_checkSums[queryResult->VID] =
                                    m_checkSum.CalcChecksum(mergedPostingList.c_str(), (int)(mergedPostingList.size()));
                                m_postingSizes.UpdateSize(headID, 0);
                                *m_checkSums[headID] = 0;
                                if (m_opt->m_consistencyCheck && (ret = db->Check(queryResult->VID, m_postingSizes.GetSize(queryResult->VID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "MergePostings fail to check nearby posting %d in Merge\n", queryResult->VID);
                                    m_mergeLock.unlock();
                                    return ret;
                                }
                                if ((ret = db->Delete(headID)) != ErrorCode::Success)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to delete old posting in Merge\n");
                                    m_mergeLock.unlock();
                                    return ret;
                                }
                            }
                            if (m_rwLocks.hash_func(queryResult->VID) != m_rwLocks.hash_func(headID)) anotherLock.unlock();
                        }

                        // SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"Release: %d, Release: %d\n", headID, queryResult->VID);
                        lock.unlock();
                        m_mergeLock.unlock();

                        if (reassign) 
                        {
                            SizeType deletedHead = -1;
                            /* ReAssign */
                            if (currentLength > nextLength) 
                            {
                                /* ReAssign queryResult->VID*/
                                postingP = reinterpret_cast<uint8_t*>(nextPostingList.data());
                                for (int j = 0; j < nextLength; j++) {
                                    uint8_t* vectorId = postingP + j * m_vectorInfoSize;
                                    // SizeType vid = *(reinterpret_cast<SizeType*>(vectorId));
                                    ValueType* vector = reinterpret_cast<ValueType*>(vectorId + m_metaDataSize);
                                    float origin_dist = p_index->ComputeDistance(p_index->GetSample(queryResult->VID), vector);
                                    float current_dist = p_index->ComputeDistance(p_index->GetSample(headID), vector);
                                    if (current_dist > origin_dist)
                                        ReassignAsync(p_index, std::make_shared<std::string>((char*)vectorId, m_vectorInfoSize), headID);
                                }
                                deletedHead = queryResult->VID;
                            } else
                            {
                                /* ReAssign headID*/
                                postingP = reinterpret_cast<uint8_t*>(currentPostingList.data());
                                for (int j = 0; j < currentLength; j++) {
                                    uint8_t* vectorId = postingP + j * m_vectorInfoSize;
                                    // SizeType vid = *(reinterpret_cast<SizeType*>(vectorId));
                                    ValueType* vector = reinterpret_cast<ValueType*>(vectorId + m_metaDataSize);
                                    float origin_dist = p_index->ComputeDistance(p_index->GetSample(headID), vector);
                                    float current_dist = p_index->ComputeDistance(p_index->GetSample(queryResult->VID), vector);
                                    if (current_dist > origin_dist)
                                        ReassignAsync(p_index, std::make_shared<std::string>((char*)vectorId, m_vectorInfoSize), queryResult->VID);
                                }
                                deletedHead = headID;
                            }

                            if (m_opt->m_excludehead)
                            {
                                SizeType vid = (SizeType)(*(m_vectorTranslateMap->At(deletedHead)));
                                if (vid != MaxSize && !m_versionMap->Deleted(vid))
                                {
                                    std::shared_ptr<std::string> vectorinfo =
                                        std::make_shared<std::string>(m_vectorInfoSize, ' ');
                                    Serialize(vectorinfo->data(), vid, m_versionMap->GetVersion(vid),
                                              p_index->GetSample(deletedHead));
                                    ReassignAsync(p_index, vectorinfo, -1);
                                }
                            }
                        }

                        {
                            std::unique_lock<std::shared_timed_mutex> lock(m_mergeListLock);
                            m_mergeList.unsafe_erase(headID);
                        }
                        m_stat.m_mergeNum++;

                        return ErrorCode::Success;
                    }
                }
                mergedPostingList.resize(currentLength * m_vectorInfoSize);
                if ((ret=db->Put(headID, mergedPostingList, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Merge Fail to write back postings\n");
                    return ret;
                }

                m_postingSizes.UpdateSize(headID, currentLength);
                *m_checkSums[headID] =
                    m_checkSum.CalcChecksum(mergedPostingList.c_str(), (int)(mergedPostingList.size()));

                if (m_opt->m_consistencyCheck && (ret = db->Check(headID, m_postingSizes.GetSize(headID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Merge: Check failed after put original posting %d\n", headID);
                    return ret;
                }
                {
                    std::unique_lock<std::shared_timed_mutex> lock(m_mergeListLock);
                    m_mergeList.unsafe_erase(headID);
                }
                m_mergeLock.unlock();
            }
            return ErrorCode::Success;
        }

        inline void SplitAsync(VectorIndex* p_index, SizeType headID, std::function<void()> p_callback = nullptr)
        {
            // SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"Into SplitAsync, current headID: %d, size: %d\n", headID, m_postingSizes.GetSize(headID));
            // tbb::concurrent_hash_map<SizeType, SizeType>::const_accessor headIDAccessor;
            // if (m_splitList.find(headIDAccessor, headID)) {
            //     return;
            // }
            // tbb::concurrent_hash_map<SizeType, SizeType>::value_type workPair(headID, headID);
            // m_splitList.insert(workPair);
            {
                std::lock_guard<std::mutex> tmplock(m_runningLock);

                if (m_splitList.find(headID) != m_splitList.end()) {
                    // SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"Already in queue\n");
                    return;
                }
                m_splitList.insert(headID);
            }

            auto* curJob = new SplitAsyncJob(p_index, this, headID, m_opt->m_disableReassign, p_callback);
            m_splitThreadPool->add(curJob);
            // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Add to thread pool\n");
        }

        inline void MergeAsync(VectorIndex* p_index, SizeType headID, std::function<void()> p_callback = nullptr)
        {
            if (m_splitThreadPool == nullptr)
                throw std::runtime_error("MergeAsync requires initialized legacy maintenance thread pool");
            Helper::Concurrent::ConcurrentMap<SizeType, SizeType>::value_type workPair(headID, headID);
            {
                std::shared_lock<std::shared_timed_mutex> lock(m_mergeListLock);
                auto res = m_mergeList.insert(workPair);
                if (!res.second)
                {
                    // Already in queue
                    return;
                }
            }

            auto* curJob = new MergeAsyncJob(p_index, this, headID, m_opt->m_disableReassign, p_callback);
            m_splitThreadPool->add(curJob);
        }

        inline void ReassignAsync(VectorIndex* p_index, std::shared_ptr<std::string> vectorInfo, SizeType HeadPrev, std::function<void()> p_callback = nullptr)
        {
            auto owner = ResolveIndexOwner(p_index);
            if (!owner)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "async_status_failure source=ReassignAsync stage=owner_resolution code=%d operation_id=%lld\n",
                             static_cast<int>(ErrorCode::Undefined), static_cast<long long>(HeadPrev));
                m_asyncStatus = ErrorCode::Undefined;
                return;
            }
            auto* curJob = new ReassignAsyncJob(std::move(owner), this, std::move(vectorInfo), HeadPrev, p_callback);
            m_splitThreadPool->add(curJob);
        }

        // Explicit-owner entry point for callers that already hold the writer
        // shared_ptr. This closes the capture-to-enqueue lifetime window.
        inline void ReassignAsync(std::shared_ptr<VectorIndex> indexOwner,
                                  std::shared_ptr<std::string> vectorInfo, SizeType HeadPrev,
                                  std::function<void()> p_callback = nullptr)
        {
            if (!indexOwner)
            {
                m_asyncStatus = ErrorCode::Undefined;
                return;
            }
            RegisterIndexOwner(indexOwner);
            auto* curJob = new ReassignAsyncJob(std::move(indexOwner), this, std::move(vectorInfo), HeadPrev, p_callback);
            m_splitThreadPool->add(curJob);
        }


        ErrorCode CollectReAssign(ExtraWorkSpace *p_exWorkSpace, VectorIndex *p_index, SizeType headID,
                                  std::vector<std::string> &postingLists, std::vector<SizeType> &newHeadsID,
                                  bool theSameHead,
                                  const std::shared_ptr<VectorIndex>& writerOwner = {})
        {
            // COW publication replaces the writer object.  Its post-publish
            // reassign scan must enqueue against that exact shared owner, not
            // rediscover it from a raw address after the replacement boundary.
            if (writerOwner != nullptr && writerOwner.get() != p_index)
                return ErrorCode::Undefined;
            const auto queueReassign = [&](std::shared_ptr<std::string> vectorInfo, SizeType previousHead) {
                if (writerOwner != nullptr)
                    ReassignAsync(writerOwner, std::move(vectorInfo), previousHead);
                else
                    ReassignAsync(p_index, std::move(vectorInfo), previousHead);
            };
            auto headVector = reinterpret_cast<const ValueType*>(p_index->GetSample(headID));
            if (m_opt->m_excludehead && !theSameHead)
            {
                SizeType vid = (SizeType)(*(m_vectorTranslateMap->At(headID)));
                if (vid != MaxSize && !m_versionMap->Deleted(vid))
                {
                    std::shared_ptr<std::string> vectorinfo = std::make_shared<std::string>(m_vectorInfoSize, ' ');
                    Serialize(vectorinfo->data(), vid, m_versionMap->GetVersion(vid), headVector);
                    queueReassign(vectorinfo, -1);
                }
            }
            std::vector<float> newHeadsDist;
            std::set<SizeType> reAssignVectorsTopK;
            newHeadsDist.push_back(p_index->ComputeDistance(p_index->GetSample(headID), p_index->GetSample(newHeadsID[0])));
            newHeadsDist.push_back(p_index->ComputeDistance(p_index->GetSample(headID), p_index->GetSample(newHeadsID[1])));
            for (int i = 0; i < postingLists.size(); i++) {
                auto& postingList = postingLists[i];
                size_t postVectorNum = postingList.size() / m_vectorInfoSize;
                auto* postingP = reinterpret_cast<uint8_t*>(postingList.data());
                for (int j = 0; j < postVectorNum; j++) {
                    uint8_t* vectorId = postingP + j * m_vectorInfoSize;
                    SizeType vid = *(reinterpret_cast<SizeType*>(vectorId));
                    // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "VID: %d, Head: %d\n", vid, newHeadsID[i]);
                    uint8_t version = *(reinterpret_cast<uint8_t*>(vectorId + sizeof(int)));
                    ValueType* vector = reinterpret_cast<ValueType*>(vectorId + m_metaDataSize);
                    if (reAssignVectorsTopK.find(vid) == reAssignVectorsTopK.end() && !m_versionMap->Deleted(vid) && m_versionMap->GetVersion(vid) == version) {
                        m_stat.m_reAssignScanNum++;
                        float dist = p_index->ComputeDistance(p_index->GetSample(newHeadsID[i]), vector);
                        if (CheckIsNeedReassign(p_index, newHeadsID, vector, headID, newHeadsDist[i], dist, true, newHeadsID[i])) {
                            queueReassign(std::make_shared<std::string>((char*)vectorId, m_vectorInfoSize), newHeadsID[i]);
                            reAssignVectorsTopK.insert(vid);
                        }
                    }
                }
            }
            if (m_opt->m_reassignK > 0) {
                std::vector<SizeType> HeadPrevTopK;
                newHeadsDist.clear();
                newHeadsDist.resize(0);
                COMMON::QueryResultSet<ValueType> nearbyHeads((ValueType*)headVector, m_opt->m_reassignK);
                std::shared_ptr<std::uint8_t> rec_query;
                if (p_index->m_pQuantizer) {
                    rec_query.reset((uint8_t*)ALIGN_ALLOC(p_index->m_pQuantizer->ReconstructSize()), [=](std::uint8_t* ptr) { ALIGN_FREE(ptr); });
                    p_index->m_pQuantizer->ReconstructVector((const uint8_t*)nearbyHeads.GetTarget(), rec_query.get());
                    nearbyHeads.SetTarget((ValueType*)(rec_query.get()), p_index->m_pQuantizer);
                }
                p_index->SearchIndex(nearbyHeads);
                BasicResult* queryResults = nearbyHeads.GetResults();
                for (int i = 0; i < nearbyHeads.GetResultNum(); i++) {
                    auto vid = queryResults[i].VID;
                    if (vid == -1) break;

                    if (find(newHeadsID.begin(), newHeadsID.end(), vid) == newHeadsID.end()) {
                        HeadPrevTopK.push_back(vid);
                        newHeadsID.push_back(vid);
                        newHeadsDist.push_back(queryResults[i].Dist);
                    }
                }
                auto reassignScanIOBegin = std::chrono::high_resolution_clock::now();
                ErrorCode ret;
                if ((ret = db->MultiGet(HeadPrevTopK, p_exWorkSpace->m_pageBuffers, m_hardLatencyLimit,
                                        &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success ||
                    !ValidatePostings(HeadPrevTopK, p_exWorkSpace->m_pageBuffers))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "ReAssign can't get all the near postings\n");
                    return ret;
                }

                auto reassignScanIOEnd = std::chrono::high_resolution_clock::now();
                auto elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(reassignScanIOEnd - reassignScanIOBegin).count();
                m_stat.m_reassignScanIOCost += elapsedMSeconds;

                for (int i = 0; i < HeadPrevTopK.size(); i++)
                {
                    auto &buffer = (p_exWorkSpace->m_pageBuffers[i]);
                    size_t postVectorNum = (int)(buffer.GetAvailableSize() / m_vectorInfoSize);
                    auto *postingP = buffer.GetBuffer();
                    for (int j = 0; j < postVectorNum; j++) {
                        uint8_t* vectorId = postingP + j * m_vectorInfoSize;
                        SizeType vid = *(reinterpret_cast<SizeType*>(vectorId));
                        // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "%d: VID: %d, Head: %d, size:%d/%d\n", i, vid, HeadPrevTopK[i], postingLists.size(), HeadPrevTopK.size());
                        uint8_t version = *(reinterpret_cast<uint8_t*>(vectorId + sizeof(SizeType)));
                        ValueType* vector = reinterpret_cast<ValueType*>(vectorId + m_metaDataSize);
                        if (reAssignVectorsTopK.find(vid) == reAssignVectorsTopK.end() && !m_versionMap->Deleted(vid) && m_versionMap->GetVersion(vid) == version) {
                            m_stat.m_reAssignScanNum++;
                            float dist = p_index->ComputeDistance(p_index->GetSample(HeadPrevTopK[i]), vector);
                            if (CheckIsNeedReassign(p_index, newHeadsID, vector, headID, newHeadsDist[i], dist, false, HeadPrevTopK[i])) {
                                queueReassign(std::make_shared<std::string>((char*)vectorId, m_vectorInfoSize), HeadPrevTopK[i]);
                                reAssignVectorsTopK.insert(vid);
                            }
                        }
                    }
                }
            }
            return ErrorCode::Success;
        }

        bool RNGSelection(std::vector<Edge>& selections, ValueType* queryVector, VectorIndex* p_index, SizeType p_fullID, int& replicaCount, int checkHeadID = -1)
        {
            COMMON::QueryResultSet<ValueType> queryResults(queryVector, m_opt->m_internalResultNum);
            std::shared_ptr<std::uint8_t> rec_query;
            if (p_index->m_pQuantizer) {
                rec_query.reset((uint8_t*)ALIGN_ALLOC(p_index->m_pQuantizer->ReconstructSize()), [=](std::uint8_t* ptr) { ALIGN_FREE(ptr); });
                p_index->m_pQuantizer->ReconstructVector((const uint8_t*)queryResults.GetTarget(), rec_query.get());
                queryResults.SetTarget((ValueType*)(rec_query.get()), p_index->m_pQuantizer);
            }
            p_index->SearchIndex(queryResults);

            replicaCount = 0;
            for (int i = 0; i < queryResults.GetResultNum() && replicaCount < m_opt->m_replicaCount; ++i)
            {
                BasicResult* queryResult = queryResults.GetResult(i);
                if (queryResult->VID == -1) {
                    break;
                }
                // RNG Check.
                bool rngAccpeted = true;
                for (int j = 0; j < replicaCount; ++j)
                {
                    float nnDist = p_index->ComputeDistance(p_index->GetSample(queryResult->VID),
                        p_index->GetSample(selections[j].node));
                    if (m_opt->m_rngFactor * nnDist <= queryResult->Dist)
                    {
                        rngAccpeted = false;
                        break;
                    }
                }
                if (!rngAccpeted) continue;
                selections[replicaCount].node = queryResult->VID;
                selections[replicaCount].tonode = p_fullID;
                selections[replicaCount].distance = queryResult->Dist;
                if (selections[replicaCount].node == checkHeadID) {
                    return false;
                }
                ++replicaCount;
            }
            return true;
        }

        void InitWorkSpace(ExtraWorkSpace* p_exWorkSpace, bool clear = false) override
        {
            const int searchRouteCapacity = m_opt->m_searchInternalResultNum +
                (IsBlockDeltaEnabled() ? BlockDeltaDuplicateCenterExpansionLimit : 0);
            if (clear) {
                p_exWorkSpace->Clear(searchRouteCapacity, (max(m_opt->m_postingPageLimit, m_opt->m_searchPostingPageLimit) + m_opt->m_bufferLength) << PageSizeEx, true, m_opt->m_enableDataCompression);
            }
            else {
                p_exWorkSpace->Initialize(m_opt->m_maxCheck, m_opt->m_hashExp, max(searchRouteCapacity, m_opt->m_reassignK), (max(m_opt->m_postingPageLimit, m_opt->m_searchPostingPageLimit) + m_opt->m_bufferLength) << PageSizeEx, true, m_opt->m_enableDataCompression);
                int wid = 0;
                if (m_freeWorkSpaceIds == nullptr || !m_freeWorkSpaceIds->try_pop(wid))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "FreeWorkSpaceIds is not initalized or the workspace number is not enough! Please increase iothread number.\n");
                    p_exWorkSpace->m_diskRequests[0].m_status = -1;
                    return;
                }
                p_exWorkSpace->m_diskRequests[0].m_status = wid;
                p_exWorkSpace->m_callback = [m_freeWorkSpaceIds = m_freeWorkSpaceIds, wid, owner = p_exWorkSpace] () {
                    if (split44_workspace_lease) split44_workspace_lease("release",owner,wid);
                    if (m_freeWorkSpaceIds) m_freeWorkSpaceIds->push(wid);
                };
                if (split44_workspace_lease) split44_workspace_lease("acquire",p_exWorkSpace,wid);
            }
        }

        ErrorCode AsyncAppend(ExtraWorkSpace* p_exWorkSpace, VectorIndex* p_index, SizeType headID, int appendNum, std::string& appendPosting, int reassignThreshold = 0)
        {
            if (m_asyncAppendQueue.size() >= m_opt->m_asyncAppendQueueSize) {
                std::lock_guard<std::mutex> lock(m_asyncAppendLock);
                if (m_asyncAppendQueue.size() < m_opt->m_asyncAppendQueueSize) {
                    m_asyncAppendQueue.push(AppendPair(p_index->GetPriorityID(headID), headID, appendPosting));
                    return ErrorCode::Success;
                }

                AppendPair workPair;
                ErrorCode ret;
                while (m_asyncAppendQueue.try_pop(workPair)) {
                    if ((ret = Append(p_exWorkSpace, p_index, workPair.headID, 1, workPair.posting, reassignThreshold)) != ErrorCode::Success) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "AsyncAppend: Append failed in async queue processing, headID: %d\n", workPair.headID);
                        return ret;
                    }
                }
            } else {
                m_asyncAppendQueue.push(AppendPair(p_index->GetPriorityID(headID), headID, appendPosting));
            }
            return ErrorCode::Success;
        }

        ErrorCode Append(ExtraWorkSpace* p_exWorkSpace, VectorIndex* p_index, SizeType headID, int appendNum,
                         std::string& appendPosting, int reassignThreshold = 0,
                         std::shared_ptr<VectorIndex>* writerOwner = nullptr)
        {
            if (writerOwner != nullptr && *writerOwner != nullptr)
                RegisterIndexOwner(*writerOwner);
            auto appendBegin = std::chrono::high_resolution_clock::now();
            if (appendPosting.empty()) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Error! empty append posting!\n");
            }

            if (appendNum == 0) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Error!, headID :%d, appendNum:%d\n", headID, appendNum);
            }

        checkDeleted:
            if (!p_index->ContainSample(headID)) {
                for (int i = 0; i < appendNum; i++)
                {
                    uint32_t idx = i * m_vectorInfoSize;
                    SizeType VID = *(int*)(&appendPosting[idx]);
                    uint8_t version = *(uint8_t*)(&appendPosting[idx + sizeof(int)]);
                    auto vectorInfo = std::make_shared<std::string>(appendPosting.c_str() + idx, m_vectorInfoSize);
                    if (m_versionMap->GetVersion(VID) == version) {
                        // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Head Miss To ReAssign: VID: %d, current version: %d\n", *(int*)(&appendPosting[idx]), version);
                        m_stat.m_headMiss++;
                        ReassignAsync(p_index, vectorInfo, headID);
                    }
                    // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Head Miss Do Not To ReAssign: VID: %d, version: %d, current version: %d\n", *(int*)(&appendPosting[idx]), m_versionMap->GetVersion(*(int*)(&appendPosting[idx])), version);
                }
                return ErrorCode::Success;
            }
            double appendIOSeconds = 0;
            {
                //std::shared_lock<std::shared_timed_mutex> lock(m_rwLocks[headID]); //ROCKSDB
                std::unique_lock<std::shared_timed_mutex> lock(m_rwLocks[headID], std::defer_lock);
                if (!OnAppendWorker()) lock.lock(); // worker owns T; never wait for a caller's stripe
                ErrorCode ret;
                if (!p_index->ContainSample(headID)) {
                    if (lock.owns_lock()) lock.unlock();
                    goto checkDeleted;
                }
                const auto blockDeltaSnapshot = IsBlockDeltaEnabled()
                    ? m_blockDeltaDirectory->AcquireSnapshot()
                    : BlockDeltaDirectory::Snapshot{};
                const auto postingSize = IsBlockDeltaEnabled()
                    ? LogicalBlockDeltaPostingSize(blockDeltaSnapshot, headID)
                    : static_cast<size_t>(m_postingSizes.GetSize(headID));
                const auto postingLimit = static_cast<size_t>(m_postingSizeLimit + m_bufferSizeLimit);
                const bool blockDeltaCanAccept = IsBlockDeltaEnabled() &&
                    BlockDeltaPostingCanAccept(blockDeltaSnapshot, headID, static_cast<size_t>(appendNum));
                if (IsBlockDeltaEnabled() && SplitTelemetryEnabled())
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                 "split_telemetry,event=route_capacity,route=%d,logical_before=%zu,append=%d,limit=%zu,can_accept=%d\n",
                                 headID, postingSize, appendNum, postingLimit, blockDeltaCanAccept ? 1 : 0);
                if ((IsBlockDeltaEnabled() && !blockDeltaCanAccept) ||
                    (!IsBlockDeltaEnabled() && postingSize + static_cast<size_t>(appendNum) >
                     static_cast<size_t>(m_postingSizeLimit + m_bufferSizeLimit))) {
                    if (IsBlockDeltaEnabled())
                    {
                        // Only the pre-Reset stale-parent path is allowed to
                        // rebuild.  In particular, do not turn a post-Reset
                        // DiskIOFail into a blind replay of the same prefix.
                        unsigned int compactionAttempts = 0;
                        for (;;)
                        {
                            bool compactionRetryable = false;
                            ret = CompactBlockDelta(headID, p_exWorkSpace, &compactionRetryable);
                            if (ret == ErrorCode::Success) break;
                            if (ret != ErrorCode::Fail || !compactionRetryable ||
                                compactionAttempts >= kBlockDeltaCompactionMaxRetries)
                                return ret;
                            ++compactionAttempts;
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Warning,
                                         "compaction_rebuild_retry,route=%d,attempt=%u,limit=%u,source=Append\n",
                                         headID, compactionAttempts, kBlockDeltaCompactionMaxRetries);
                        }
                    }
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Warning, "After appending, the number of vectors in %d exceeds the postingsize + buffersize (%d + %d)! Do split now...\n", headID, m_postingSizeLimit, m_bufferSizeLimit);
                    ret = Split(p_exWorkSpace, p_index, headID, !m_opt->m_disableReassign, false, false, writerOwner);
                    if (ret != ErrorCode::Success)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Split %d failed code=%d writer_owner=%d\n", headID,
                                     static_cast<int>(ret), writerOwner != nullptr && *writerOwner != nullptr ? 1 : 0);
                        if (ret == ErrorCode::Fail)
                        {
                            // A stale topology candidate is safe to rebuild: SplitBlockDeltaCOW
                            // rolls back its staged transaction before returning this code.
                            ret = Split(p_exWorkSpace, p_index, headID, !m_opt->m_disableReassign,
                                        false, false, writerOwner);
                            if (ret == ErrorCode::Success)
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                             "Split %d rebuilt_after_stale_candidate=1\n", headID);
                        }
                        if (ret == ErrorCode::Success) { if (lock.owns_lock()) lock.unlock(); goto checkDeleted; }
                        return ret;
                    }
                    else if (writerOwner != nullptr && *writerOwner != nullptr)
                        p_index = writerOwner->get();
                    if (lock.owns_lock()) lock.unlock();
                    goto checkDeleted;
                }

                auto appendIOBegin = std::chrono::high_resolution_clock::now();
                if (IsBlockDeltaEnabled())
                {
                    ret = AppendBlockDelta(headID, appendPosting);
                    if (ret != ErrorCode::Success) return ret;
                }
                else if ((ret = db->Merge(
                         headID, appendPosting, MaxTimeout, &(p_exWorkSpace->m_diskRequests),
                         [this, prefixChecksum = *m_checkSums[headID]](const void *val, const int size) -> bool {
                    return this->m_checkSum.ValidateChecksum((const char*)val, size, prefixChecksum);
                })) != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Merge failed for %d! Posting Size:%d, limit: %d\n", headID, m_postingSizes.GetSize(headID), m_postingSizeLimit);
                    GetDBStats();
                    return ret;
                }
                auto appendIOEnd = std::chrono::high_resolution_clock::now();
                appendIOSeconds = std::chrono::duration_cast<std::chrono::microseconds>(appendIOEnd - appendIOBegin).count();
                if (!IsBlockDeltaEnabled())
                    *m_checkSums[headID] =
                        m_checkSum.AppendChecksum(*m_checkSums[headID], appendPosting.c_str(), (int)(appendPosting.size()));
                if (!IsBlockDeltaEnabled()) m_postingSizes.IncSize(headID, appendNum);
                if (IsBlockDeltaEnabled() &&
                    m_blockDeltaDirectory->NeedsCompaction(m_blockDeltaDirectory->AcquireSnapshot(), headID,
                                                           m_opt->m_blockDeltaCompactionBytes))
                {
                    ScheduleBlockDeltaCompaction(headID);
                }
                if (!IsBlockDeltaEnabled() && m_opt->m_consistencyCheck &&
                    (ret = db->Check(headID, m_postingSizes.GetSize(headID) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Append: Check failed after Merge %d, append %d vectors with size %d\n", headID, appendNum, (int)(appendPosting.size()));
                    return ret;
                }
            }
            const auto currentPostingSize = IsBlockDeltaEnabled()
                ? LogicalBlockDeltaPostingSize(m_blockDeltaDirectory->AcquireSnapshot(), headID)
                : static_cast<size_t>(m_postingSizes.GetSize(headID));
            if (currentPostingSize > static_cast<size_t>(m_postingSizeLimit + reassignThreshold)) {
                // SizeType VID = *(int*)(&appendPosting[0]);
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Split Triggered by inserting VID: %d, reAssign: %d\n", VID, reassignThreshold);
                // GetDBStats();
                // if (m_postingSizes.GetSize(headID) > 120) {
                //     GetDBStats();
                // }
                // Split has not been migrated to base-generation publish. Do not enqueue an
                // asynchronous Split that will later poison checkpoint status with Undefined.
                if (!IsBlockDeltaEnabled())
                {
                    if (!reassignThreshold) SplitAsync(p_index, headID);
                    else Split(p_exWorkSpace, p_index, headID, !m_opt->m_disableReassign);
                }
                // SplitAsync(p_index, headID);
            }
            auto appendEnd = std::chrono::high_resolution_clock::now();
            double elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(appendEnd - appendBegin).count();
            if (!reassignThreshold) {
                m_stat.m_appendTaskNum++;
                m_stat.m_appendIOCost += appendIOSeconds;
                m_stat.m_appendCost += elapsedMSeconds;
            }
            // } else {
            //     SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ReAssign Append To: %d\n", headID);
            // }
            return ErrorCode::Success;
        }
        
        ErrorCode Reassign(ExtraWorkSpace* p_exWorkSpace, VectorIndex* p_index, std::shared_ptr<std::string> vectorInfo, SizeType HeadPrev)
        {
            SizeType VID = *((SizeType*)vectorInfo->c_str());
            uint8_t version = *((uint8_t*)(vectorInfo->c_str() + sizeof(VID)));
            // return;
            // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ReassignID: %d, version: %d, current version: %d, HeadPrev: %d\n", VID, version, m_versionMap->GetVersion(VID), HeadPrev);
            if (m_versionMap->Deleted(VID) || m_versionMap->GetVersion(VID) != version) {
                return ErrorCode::Success;
            }
            auto reassignBegin = std::chrono::high_resolution_clock::now();

            m_stat.m_reAssignNum++;

            auto selectBegin = std::chrono::high_resolution_clock::now();
            std::vector<Edge> selections(static_cast<size_t>(m_opt->m_replicaCount));
            int replicaCount;
            bool isNeedReassign = m_reassignTestSelection
                ? m_reassignTestSelection(selections, replicaCount)
                : RNGSelection(selections, (ValueType*)(vectorInfo->c_str() + m_metaDataSize), p_index, VID, replicaCount, HeadPrev);
            auto selectEnd = std::chrono::high_resolution_clock::now();
            auto elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(selectEnd - selectBegin).count();
            m_stat.m_selectCost += elapsedMSeconds;

            auto reassignAppendBegin = std::chrono::high_resolution_clock::now();
            // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Need ReAssign\n");
            if (isNeedReassign && m_versionMap->GetVersion(VID) == version) {
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Update Version: VID: %d, version: %d, current version: %d\n", VID, version, m_versionMap.GetVersion(VID));
                m_versionMap->IncVersion(VID, &version);
                (*vectorInfo)[sizeof(VID)] = version;

                //LOG(Helper::LogLevel::LL_Info, "Reassign: oldVID:%d, replicaCount:%d, candidateNum:%d, dist0:%f\n", oldVID, replicaCount, i, selections[0].distance);
                for (int i = 0; i < replicaCount && m_versionMap->GetVersion(VID) == version; i++) {
                    //LOG(Helper::LogLevel::LL_Info, "Reassign: headID :%d, oldVID:%d, newVID:%d, posting length: %d, dist: %f, string size: %d\n", headID, oldVID, VID, m_postingSizes[headID].load(), selections[i].distance, newPart.size());
                    ErrorCode tmp = m_reassignTestAppend
                        ? m_reassignTestAppend()
                        : Append(p_exWorkSpace, p_index, selections[i].node, 1, *vectorInfo, 3);
                    if (ErrorCode::Success != tmp) {
                        const auto roots = m_queryRoots.lock();
                        const auto root = roots == nullptr ? QueryRootDirectory::Snapshot{} : roots->AcquireSnapshot();
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "reassign_append_failure,vid=%d,record_version=%u,current_version=%u,head_prev=%d,target_route=%d,append_code=%d,root_topology=%llu,root_generation=%llu\n",
                                     VID, static_cast<unsigned>(version), static_cast<unsigned>(m_versionMap->GetVersion(VID)),
                                     HeadPrev, selections[i].node, static_cast<int>(tmp),
                                     static_cast<unsigned long long>(root.Valid() ? root.TopologyVersion() : 0),
                                     static_cast<unsigned long long>(root.Valid() ? root.HeadGeneration() : 0));
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Head Miss: VID: %d, current version: %d, another re-assign\n", VID, version);
                        return tmp;
                    }
                }
            }
            auto reassignAppendEnd = std::chrono::high_resolution_clock::now();
            elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(reassignAppendEnd - reassignAppendBegin).count();
            m_stat.m_reAssignAppendCost += elapsedMSeconds;

            auto reassignEnd = std::chrono::high_resolution_clock::now();
            elapsedMSeconds = std::chrono::duration_cast<std::chrono::microseconds>(reassignEnd - reassignBegin).count();
            m_stat.m_reAssignCost += elapsedMSeconds;
            return ErrorCode::Success;
        }

        bool LoadIndex(Options& p_opt, COMMON::VersionLabel& p_versionMap, COMMON::Dataset<std::uint64_t>& p_vectorTranslateMap,  std::shared_ptr<VectorIndex> m_index) override {
            m_versionMap = &p_versionMap;
            m_opt = &p_opt;
	        m_vectorTranslateMap = &p_vectorTranslateMap;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "DataBlockSize: %d, Capacity: %d\n", m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
            std::string versionmapPath = m_opt->m_indexDirectory + FolderSep + m_opt->m_deleteIDFile;
            std::string postingSizePath = m_opt->m_indexDirectory + FolderSep + m_opt->m_ssdInfoFile;
            std::string checksumPath = m_opt->m_indexDirectory + FolderSep + m_opt->m_checksumFile;
            if (m_opt->m_recovery) {
                versionmapPath = m_opt->m_persistentBufferPath + FolderSep + m_opt->m_deleteIDFile;
                postingSizePath = m_opt->m_persistentBufferPath + FolderSep + m_opt->m_ssdInfoFile;
                checksumPath = m_opt->m_persistentBufferPath + FolderSep + m_opt->m_checksumFile;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery: Loading version map\n");
                m_versionMap->Load(versionmapPath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery: Loading posting size\n");
                m_postingSizes.Load(postingSizePath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery: Loading posting checksum\n");
                m_checkSums.Load(checksumPath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery: Current vector num: %d.\n", m_versionMap->Count());
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery:Current posting num: %d.\n", m_postingSizes.GetPostingNum());
            }
            else if (m_opt->m_storage == Storage::ROCKSDBIO) {
                m_versionMap->Load(versionmapPath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
                m_postingSizes.Load(postingSizePath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
                m_checkSums.Load(checksumPath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Current vector num: %d.\n", m_versionMap->Count());
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Current posting num: %d.\n", m_postingSizes.GetPostingNum());
            } else if (m_opt->m_storage == Storage::SPDKIO || m_opt->m_storage == Storage::FILEIO) {
		        if (fileexists((m_opt->m_indexDirectory + FolderSep + m_opt->m_ssdIndex).c_str())) {
                	m_versionMap->Initialize(m_opt->m_vectorSize, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
			        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Copying data from static to SPDK\n");
			        std::shared_ptr<IExtraSearcher> storeExtraSearcher;
			        storeExtraSearcher.reset(new ExtraStaticSearcher<ValueType>());
			        if (!storeExtraSearcher->LoadIndex(*m_opt, *m_versionMap, p_vectorTranslateMap, m_index)) {
			            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Load Static Index Initialize Error\n");
			            return false;
			        }
			        int totalPostingNum = m_index->GetNumSamples();

			        m_postingSizes.Initialize((SizeType)(totalPostingNum), m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
                    m_checkSums.Initialize((SizeType)(totalPostingNum), 1, m_opt->m_datasetRowsInBlock,
                                           m_opt->m_datasetCapacity);

			        std::vector<std::thread> threads;
			        std::atomic_size_t vectorsSent(0);
                    ErrorCode ret = ErrorCode::Success;
			        auto func = [&]() {
                        ExtraWorkSpace workSpace;
                        InitWorkSpace(&workSpace);
                        size_t index = 0;
                        while (true)
                        {
                            index = vectorsSent.fetch_add(1);
                            if (index < totalPostingNum)
                            {

                                if ((index & ((1 << 14) - 1)) == 0)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Copy to SPDK: Sent %.2lf%%...\n",
                                                 index * 100.0 / totalPostingNum);
                                }
                                std::string tempPosting;
                                if (storeExtraSearcher->GetWritePosting(&workSpace, index, tempPosting) !=
                                    ErrorCode::Success)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Static Index Read Posting fail\n");
                                    ret = ErrorCode::Fail;
                                    return;
                                }
                                int vectorNum = (int)(tempPosting.size() / (m_vectorInfoSize - sizeof(uint8_t)));

                                if (vectorNum > m_postingSizeLimit)
                                    vectorNum = m_postingSizeLimit;
                                auto *postingP = reinterpret_cast<char *>(tempPosting.data());
                                std::string newPosting(m_vectorInfoSize * vectorNum, '\0');
                                char *ptr = (char *)(newPosting.c_str());
                                for (int j = 0; j < vectorNum; ++j, ptr += m_vectorInfoSize)
                                {
                                    char *vectorInfo = postingP + j * (m_vectorInfoSize - sizeof(uint8_t));
                                    int VID = *(reinterpret_cast<int *>(vectorInfo));
                                    uint8_t version = m_versionMap->GetVersion(VID);
                                    memcpy(ptr, &VID, sizeof(int));
                                    memcpy(ptr + sizeof(int), &version, sizeof(uint8_t));
                                    memcpy(ptr + sizeof(int) + sizeof(uint8_t), vectorInfo + sizeof(int),
                                           m_vectorInfoSize - sizeof(uint8_t) - sizeof(int));
                                }
                                if (GetWritePosting(&workSpace, index, newPosting, true) != ErrorCode::Success)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Index Write Posting fail\n");                                  
                                    ret = ErrorCode::Fail;
                                    return;
                                }
                            }
                            else
                            {
                                return;
                            }
                        }
                    };
			    for (int j = 0; j < m_opt->m_iSSDNumberOfThreads; j++) { threads.emplace_back(func); }
			    for (auto& thread : threads) { thread.join(); }
                if (ret != ErrorCode::Success)
                    return false;
		    } else {
                        m_versionMap->Load(versionmapPath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
                        m_postingSizes.Load(postingSizePath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
                        m_checkSums.Load(checksumPath, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
		    } 
	    }
            if (!InitializeBlockDelta()) return false;
            if (m_opt->m_update) {
                if (m_splitThreadPool == nullptr) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: initialize thread pools, append: %d, reassign %d\n", m_opt->m_appendThreadNum, m_opt->m_reassignThreadNum);

                    m_splitThreadPool = std::make_shared<SPDKThreadPool>();
                    m_splitThreadPool->initSPDK(m_opt->m_appendThreadNum, this);
                    //m_reassignThreadPool = std::make_shared<SPDKThreadPool>();
                    //m_reassignThreadPool->initSPDK(m_opt->m_reassignThreadNum, this);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: finish initialization\n");
                }
                
                if (m_opt->m_enableWAL && !m_opt->m_persistentBufferPath.empty()) {
                    std::string p_persistenWAL = m_opt->m_persistentBufferPath + FolderSep + "WAL";
                    std::shared_ptr<Helper::KeyValueIO> pdb;
#ifdef ROCKSDB
                    pdb.reset(new RocksDBIO(p_persistenWAL.c_str(), false, false));
                    m_wal.reset(new PersistentBuffer(pdb));
#else
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "SPFresh: Wal only support RocksDB! Please use -DROCKSDB when doing cmake.\n");
                    return false;
#endif
                } 
            }

            /** recover the previous WAL **/
            if (m_opt->m_recovery && m_opt->m_enableWAL && m_wal) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery: WAL\n");
                std::string assignment;
                int countAssignment = 0;
                if (!m_wal->StartToScan(assignment)) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery: No log\n");
                    return true;
                }
                ExtraWorkSpace workSpace;
                InitWorkSpace(&workSpace);
                do {
                    countAssignment++;
                    if (countAssignment % 10000 == 0) SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Process %d logs\n", countAssignment);
                    char* ptr = (char*)(assignment.c_str());
                    SizeType VID = *(reinterpret_cast<SizeType*>(ptr));
                    if (assignment.size() == m_vectorInfoSize) {
                        if (VID >= m_versionMap->GetVectorNum()) {
                            if (m_versionMap->AddBatch(VID - m_versionMap->GetVectorNum() + 1) != ErrorCode::Success) {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "MemoryOverFlow: VID: %d, Map Size:%d\n", VID, m_versionMap->BufferSize());
                                return false;
                            }
                        }
                        std::shared_ptr<VectorSet> vectorSet;
                        vectorSet.reset(new BasicVectorSet(ByteArray((std::uint8_t*)ptr + sizeof(SizeType) + sizeof(uint8_t), sizeof(ValueType) * 1 * m_opt->m_dim, false),
                            GetEnumValueType<ValueType>(), m_opt->m_dim, 1));
                        AddIndex(&workSpace, vectorSet, m_index, VID);
                    } else {
                        m_versionMap->Delete(VID);
                    }
                } while (m_wal->NextToScan(assignment));
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recovery: No more to repeat, wait for rebalance\n");
                while(!AllFinished())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                }
            }
            return true;
        }
        bool ValidatePostings(
            std::vector<SizeType> &pids, std::vector<Helper::PageBuffer<std::uint8_t>> &postings)
        {
            if (!m_opt->m_checksumInRead) return true;

            for (int i = 0; i < pids.size(); i++)
            {
                if (!m_checkSum.ValidateChecksum((const char *)(postings[i].GetBuffer()),
                                                 postings[i].GetAvailableSize(), *m_checkSums[pids[i]]))
                {
                    SPTAGLIB_LOG(
                        Helper::LogLevel::LL_Error,
                        "ValidatePostings fail: posting id:%d, required size:%d, buffer size:%d, checksum:%d\n",
                        pids[i], (int)(m_postingSizes.GetSize(pids[i]) * m_vectorInfoSize), (int)(postings[i].GetAvailableSize()), (int)(*m_checkSums[pids[i]]));
                    return false;
                }
            }
            return true;
        }

        bool ValidatePostings(std::vector<SizeType> &pids, std::vector<std::string> &postings)
        {
            if (!m_opt->m_checksumInRead) return true;

            ErrorCode ret;
            for (int i = 0; i < pids.size(); i++)
            {
                if (!m_checkSum.ValidateChecksum(postings[i].c_str(),
                                                 postings[i].size(), *m_checkSums[pids[i]]))
                {
                    SPTAGLIB_LOG(
                        Helper::LogLevel::LL_Error,
                        "ValidatePostings fail: posting id:%d, required size:%d, buffer size:%d, checksum:%d\n",
                        pids[i], (int)(m_postingSizes.GetSize(pids[i]) * m_vectorInfoSize),
                        (int)(postings[i].size()), (int)(*m_checkSums[pids[i]]));
                    PrintErrorInPosting(postings[i], pids[i]);
                    return false;
                }
            }
            return true;
        }

        virtual ErrorCode SearchIndex(ExtraWorkSpace* p_exWorkSpace,
            QueryResult& p_queryResults,
            std::shared_ptr<VectorIndex> p_index,
            SearchStats* p_stats, std::set<int>* truth, std::map<int, std::set<int>>* found) override
        {
            if (p_stats) p_stats->m_exSetUpLatency = 0;

            const auto gate74NowUs = []() -> std::uint64_t {
                return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()).count());
            };
            const bool gate74Enabled = p_stats != nullptr && p_stats->m_collectGate74PostingPhases;
            if (gate74Enabled) p_stats->m_gate74ExtraSearchBeginUs = gate74NowUs();

            COMMON::QueryResultSet<ValueType>& queryResults = *((COMMON::QueryResultSet<ValueType>*) & p_queryResults);
            const auto deleted = [this, p_exWorkSpace, p_stats](SizeType vectorID) {
                if (p_exWorkSpace->m_queryRoot.Valid() && p_stats != nullptr)
                {
                    p_stats->m_resolvedGen.visibility = p_exWorkSpace->m_queryRoot.VisibilityGeneration();
                    p_stats->UpdateMixedTopology();
                }
                return IsBlockDeltaEnabled() && p_exWorkSpace->m_queryRoot.Valid()
                           ? p_exWorkSpace->m_queryRoot.Deleted(vectorID)
                           : m_versionMap->Deleted(vectorID);
            };
            if (queryResults.GetResult(0)->VID != -1)
            {
                int head = 0;
                for (int i = 0; i < queryResults.GetResultNum(); ++i)
                {
                    SPTAG::BasicResult* ri = queryResults.GetResult(i);
                    if (ri->VID != -1 && !deleted(ri->VID) && !p_exWorkSpace->m_deduper.CheckAndSet(ri->VID))
                    {
                        if (head != i)
                        {
                            SPTAG::BasicResult* rhead = queryResults.GetResult(head);
                            *rhead = *ri;
                            ri->VID = -1;
                            ri->Dist = MaxDist;
                        }
 
                        ++head;
                    }
                    else
                    {
                        ri->VID = -1;
                        ri->Dist = MaxDist;
                    }
                }
            }

            int diskRead = 0;
            int diskIO = 0;
            int listElements = 0;

            double compLatency = 0;
            double readLatency = 0;
            std::chrono::microseconds remainLimit;
            if (p_stats) remainLimit = m_hardLatencyLimit - std::chrono::microseconds((int)p_stats->m_totalLatency);
            else remainLimit = m_hardLatencyLimit;

            BlockDeltaDirectory::Snapshot blockDeltaSnapshot;
            if (IsBlockDeltaEnabled())
            {
                blockDeltaSnapshot = p_exWorkSpace->m_queryRoot.Valid()
                                         ? p_exWorkSpace->m_queryRoot.BlockDelta()
                                         : m_blockDeltaDirectory->AcquireSnapshot();
                if (p_stats != nullptr && p_exWorkSpace->m_queryRoot.Valid())
                {
                    // Record the generation carried by the BlockDelta snapshot
                    // actually used below, never QueryRoot's header generation.
                    p_stats->m_resolvedGen.blockDelta = p_exWorkSpace->m_queryRoot.BlockDeltaGeneration();
                    p_stats->UpdateMixedTopology();
                }
            }
            std::vector<SizeType> physicalPostingIDs;
            std::vector<SizeType>* postingKeys = &p_exWorkSpace->m_postingIDs;
            BlockDeltaDirectory::PhysicalReadLease physicalReadLease;
            if (IsBlockDeltaEnabled())
            {
                physicalPostingIDs.reserve(p_exWorkSpace->m_postingIDs.size());
                for (const auto routeID : p_exWorkSpace->m_postingIDs)
                {
                    const auto baseKey = blockDeltaSnapshot.BaseKey(routeID);
                    if (p_exWorkSpace->m_queryRoot.Valid())
                    {
                        const auto* metadata = p_exWorkSpace->m_queryRoot.Metadata(routeID);
                        if (p_stats != nullptr && metadata != nullptr)
                        {
                            // This is the metadata object dereferenced for the
                            // physical base lookup, not a snapshot header value.
                            p_stats->m_resolvedGen.postingMeta = p_exWorkSpace->m_queryRoot.PostingMetadataGeneration();
                            p_stats->UpdateMixedTopology();
                            if (p_stats->m_mixedRoute == -1)
                            {
                                p_stats->m_mixedRoute = routeID;
                                p_stats->m_mixedMetadataBaseKey = metadata->physicalBaseKey;
                                p_stats->m_mixedBlockDeltaBaseKey = baseKey;
                            }
                        }
                        if (metadata == nullptr || metadata->physicalBaseKey != baseKey)
                        {
                            if (p_stats != nullptr)
                            {
                                p_stats->m_mixedTopologyDetected = true;
                                p_stats->m_mixedRoute = routeID;
                                p_stats->m_mixedMetadataBaseKey = metadata == nullptr ? -1 : metadata->physicalBaseKey;
                                p_stats->m_mixedBlockDeltaBaseKey = baseKey;
                            }
                            return ErrorCode::DiskIOFail;
                        }
                    }
                    physicalPostingIDs.push_back(baseKey);
                }
                postingKeys = &physicalPostingIDs;
                if (::u1_protocol_before_lease) ::u1_protocol_before_lease(physicalPostingIDs.data(),physicalPostingIDs.size());
                physicalReadLease = m_blockDeltaDirectory->AcquirePhysicalReadLease(physicalPostingIDs);
                const auto lifetimeToken = physicalReadLease.LifetimeToken();
                if (!physicalPostingIDs.empty() && !physicalReadLease.Valid()) return ErrorCode::DiskIOFail;
                if (::u1_read_token_observer) ::u1_read_token_observer(lifetimeToken);
                for (auto& request : p_exWorkSpace->m_diskRequests) request.m_lifetimeToken = lifetimeToken;
            }
            if (gate74Enabled)
            {
                p_stats->m_gate74ReadRequestCount = static_cast<std::uint64_t>(postingKeys->size());
                p_stats->m_gate74PostingCount = static_cast<std::uint64_t>(p_exWorkSpace->m_postingIDs.size());
                p_stats->m_gate74ReadCallBeginUs = gate74NowUs();
            }
            auto readStart = std::chrono::high_resolution_clock::now();
            const auto readResult = db->MultiGet(*postingKeys, p_exWorkSpace->m_pageBuffers, remainLimit,
                                                 &(p_exWorkSpace->m_diskRequests));
            if (gate74Enabled) p_stats->m_gate74ReadCallEndUs = gate74NowUs();
            for (auto& request : p_exWorkSpace->m_diskRequests) request.m_lifetimeToken.reset();
            if (readResult != ErrorCode::Success)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[SearchIndex] read postings fail!\n");
                return ErrorCode::DiskIOFail;
            }
            if (p_exWorkSpace->m_queryRoot.Valid())
            {
                for (size_t pi = 0; pi < p_exWorkSpace->m_postingIDs.size(); ++pi)
                {
                    const auto* metadata = p_exWorkSpace->m_queryRoot.Metadata(p_exWorkSpace->m_postingIDs[pi]);
                    if (metadata == nullptr ||
                        !m_checkSum.ValidateChecksum(reinterpret_cast<const char*>(p_exWorkSpace->m_pageBuffers[pi].GetBuffer()),
                                                     p_exWorkSpace->m_pageBuffers[pi].GetAvailableSize(), metadata->checksum))
                    {
                        if (p_stats != nullptr) p_stats->m_checksumFailure = true;
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[SearchIndex] QueryRoot posting metadata mismatch.\n");
                        return ErrorCode::DiskIOFail;
                    }
                }
            }
            else if (!ValidatePostings(*postingKeys, p_exWorkSpace->m_pageBuffers))
            {
                if (p_stats != nullptr) p_stats->m_checksumFailure = true;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[SearchIndex] read postings fail!\n");
                return ErrorCode::DiskIOFail;
            }
            if (gate74Enabled)
            {
                for (auto& buffer : p_exWorkSpace->m_pageBuffers)
                    p_stats->m_gate74ReadBytes += static_cast<std::uint64_t>(buffer.GetAvailableSize());
                p_stats->m_gate74ValidationEndUs = gate74NowUs();
                p_stats->m_gate74ScanBeginUs = p_stats->m_gate74ValidationEndUs;
            }
            auto readEnd = std::chrono::high_resolution_clock::now();
            readLatency += ((double)std::chrono::duration_cast<std::chrono::microseconds>(readEnd - readStart).count());

            const auto postingListCount = static_cast<uint32_t>(p_exWorkSpace->m_postingIDs.size());
            for (uint32_t pi = 0; pi < postingListCount; ++pi) {
                auto curPostingID = p_exWorkSpace->m_postingIDs[pi];
                auto& buffer = (p_exWorkSpace->m_pageBuffers[pi]);
                char* p_postingListFullData = (char*)(buffer.GetBuffer());
                int vectorNum = (int)(buffer.GetAvailableSize() / m_vectorInfoSize);

                diskIO += ((buffer.GetAvailableSize() + PageSize - 1) >> PageSizeEx);
                diskRead += (int)(buffer.GetAvailableSize());
                
                //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "DEBUG: postingList %d size:%d m_vectorInfoSize:%d vectorNum:%d\n", pi, (int)(postingList.size()), m_vectorInfoSize, vectorNum);
                int realNum = vectorNum;
                listElements += vectorNum;
                auto compStart = std::chrono::high_resolution_clock::now();
                std::vector<SizeType> baseScannedVIDs;
                std::vector<SizeType> baseDeletedVIDs;
                std::vector<SizeType> baseDeduplicatedVIDs;
                std::vector<SizeType> baseTopKAdmittedVIDs;
                for (int i = 0; i < vectorNum; i++) {
                    char* vectorInfo = p_postingListFullData + i * m_vectorInfoSize;
                    int vectorID = *(reinterpret_cast<int*>(vectorInfo));

                    if (p_stats != nullptr && p_stats->m_collectPostingAccesses)
                        baseScannedVIDs.push_back(vectorID);

		            //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "DEBUG: vectorID:%d\n", vectorID);
                    if (deleted(vectorID)) {
                        if (p_stats != nullptr && p_stats->m_collectPostingAccesses)
                            baseDeletedVIDs.push_back(vectorID);
                        realNum--;
                        listElements--;
                        continue;
                    }
                    if(p_exWorkSpace->m_deduper.CheckAndSet(vectorID)) {
                        if (p_stats != nullptr && p_stats->m_collectPostingAccesses)
                            baseDeduplicatedVIDs.push_back(vectorID);
                        listElements--;
                        continue;
                    }
                    auto distance2leaf = p_index->ComputeDistance(queryResults.GetQuantizedTarget(), vectorInfo + m_metaDataSize);
                    if (gate74Enabled) ++p_stats->m_gate74DistanceCount;
                    if (queryResults.AddPoint(vectorID, distance2leaf) &&
                        p_stats != nullptr && p_stats->m_collectPostingAccesses)
                        baseTopKAdmittedVIDs.push_back(vectorID);
                }
                std::string deltaPosting;
                std::vector<SizeType> deltaScannedVIDs;
                std::vector<SizeType> deltaDeletedVIDs;
                std::vector<SizeType> deltaDeduplicatedVIDs;
                std::vector<SizeType> deltaTopKAdmittedVIDs;
                if (IsBlockDeltaEnabled())
                {
                    deltaPosting = m_blockDeltaDirectory->ReadDeltaPayload(blockDeltaSnapshot, curPostingID);
                    const int deltaVectorNum = static_cast<int>(deltaPosting.size() / m_vectorInfoSize);
                    realNum += deltaVectorNum;
                    listElements += deltaVectorNum;
                    for (int i = 0; i < deltaVectorNum; ++i)
                    {
                        char* vectorInfo = deltaPosting.data() + i * m_vectorInfoSize;
                        int vectorID = *(reinterpret_cast<int*>(vectorInfo));
                        if (p_stats != nullptr && p_stats->m_collectPostingAccesses)
                            deltaScannedVIDs.push_back(vectorID);
                        if (deleted(vectorID))
                        {
                            if (p_stats != nullptr && p_stats->m_collectPostingAccesses)
                                deltaDeletedVIDs.push_back(vectorID);
                            --realNum;
                            --listElements;
                            continue;
                        }
                        if (p_exWorkSpace->m_deduper.CheckAndSet(vectorID))
                        {
                            if (p_stats != nullptr && p_stats->m_collectPostingAccesses)
                                deltaDeduplicatedVIDs.push_back(vectorID);
                            --listElements;
                            continue;
                        }
                        auto distance2leaf = p_index->ComputeDistance(queryResults.GetQuantizedTarget(),
                                                                      vectorInfo + m_metaDataSize);
                        if (gate74Enabled) ++p_stats->m_gate74DistanceCount;
                        if (queryResults.AddPoint(vectorID, distance2leaf) &&
                            p_stats != nullptr && p_stats->m_collectPostingAccesses)
                            deltaTopKAdmittedVIDs.push_back(vectorID);
                    }
                }
                if (p_stats != nullptr && p_stats->m_collectPostingAccesses)
                {
                    SearchStats::PostingAccess access;
                    access.routeID = curPostingID;
                    access.baseKey = (*postingKeys)[pi];
                    access.baseBytes = buffer.GetAvailableSize();
                    access.deltaBytes = deltaPosting.size();
                    access.directoryEpoch = IsBlockDeltaEnabled() ? blockDeltaSnapshot.Epoch() : 0;
                    db->GetPhysicalPageIDs(access.baseKey, access.physicalPageIDs);
                    access.baseScannedVIDs = std::move(baseScannedVIDs);
                    access.baseDeletedVIDs = std::move(baseDeletedVIDs);
                    access.baseDeduplicatedVIDs = std::move(baseDeduplicatedVIDs);
                    access.baseTopKAdmittedVIDs = std::move(baseTopKAdmittedVIDs);
                    access.deltaScannedVIDs = std::move(deltaScannedVIDs);
                    access.deltaDeletedVIDs = std::move(deltaDeletedVIDs);
                    access.deltaDeduplicatedVIDs = std::move(deltaDeduplicatedVIDs);
                    access.deltaTopKAdmittedVIDs = std::move(deltaTopKAdmittedVIDs);
                    p_stats->m_postingAccesses.emplace_back(std::move(access));
                }
                auto compEnd = std::chrono::high_resolution_clock::now();
                if (!IsBlockDeltaEnabled() && m_opt->m_asyncMergeInSearch && realNum <= m_mergeThreshold) MergeAsync(p_index.get(), curPostingID); // TODO: Control merge

                compLatency += ((double)std::chrono::duration_cast<std::chrono::microseconds>(compEnd - compStart).count());

                if (truth) {
                    for (int i = 0; i < vectorNum; ++i) {
                        char* vectorInfo = p_postingListFullData + i * m_vectorInfoSize;
                        int vectorID = *(reinterpret_cast<int*>(vectorInfo));
                        if (truth->count(vectorID) != 0)
                            (*found)[curPostingID].insert(vectorID);
                    }
                    for (size_t offset = 0; offset < deltaPosting.size(); offset += m_vectorInfoSize)
                    {
                        int vectorID = *(reinterpret_cast<int*>(deltaPosting.data() + offset));
                        if (truth->count(vectorID) != 0) (*found)[curPostingID].insert(vectorID);
                    }
                }
            }

            if (gate74Enabled) p_stats->m_gate74ScanEndUs = gate74NowUs();

            if (p_stats)
            {
                p_stats->m_compLatency = compLatency / 1000;
                p_stats->m_diskReadLatency = readLatency / 1000;
                p_stats->m_totalListElementsCount = listElements;
                p_stats->m_diskIOCount = diskIO;
                p_stats->m_diskAccessCount = diskRead / 1024;
            }
            queryResults.SetScanned(listElements);
            return ErrorCode::Success;
        }

        virtual ErrorCode SearchIndexWithoutParsing(ExtraWorkSpace* p_exWorkSpace)
        {
            if (IsBlockDeltaEnabled())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "Iterative search is not supported while block-delta mode is enabled.\n");
                return ErrorCode::Undefined;
            }
            int retry = 0;
            ErrorCode ret = ErrorCode::Undefined;
            while (retry < 2 && ret != ErrorCode::Success)
            {
                ret = db->MultiGet(p_exWorkSpace->m_postingIDs, p_exWorkSpace->m_pageBuffers, m_hardLatencyLimit,
                                   &(p_exWorkSpace->m_diskRequests));
                retry++;
            }
            if (ret == ErrorCode::Success &&
                !ValidatePostings(p_exWorkSpace->m_postingIDs, p_exWorkSpace->m_pageBuffers))
            {
                return ErrorCode::DiskIOFail;
            }
            return ret;
        }

        virtual ErrorCode SearchNextInPosting(ExtraWorkSpace* p_exWorkSpace, QueryResult& p_headResults,
            QueryResult& p_queryResults,
            std::shared_ptr<VectorIndex>& p_index, const VectorIndex* p_spann)
        {
            COMMON::QueryResultSet<ValueType>& headResults = *((COMMON::QueryResultSet<ValueType>*) & p_headResults);
            COMMON::QueryResultSet<ValueType>& queryResults = *((COMMON::QueryResultSet<ValueType>*) & p_queryResults);
            bool foundResult = false;
            BasicResult* head = headResults.GetResult(p_exWorkSpace->m_ri);
            while (!foundResult && p_exWorkSpace->m_pi < p_exWorkSpace->m_postingIDs.size()) {
                if (head && head->VID != -1 && p_exWorkSpace->m_ri <= p_exWorkSpace->m_pi) {
                    if (!m_versionMap->Deleted(head->VID) && !p_exWorkSpace->m_deduper.CheckAndSet(head->VID) &&
                    (p_exWorkSpace->m_filterFunc == nullptr || p_exWorkSpace->m_filterFunc(p_spann->GetMetadata(head->VID)))) {
                        queryResults.AddPoint(head->VID, head->Dist);
                        foundResult = true;
                    }
                    head = headResults.GetResult(++p_exWorkSpace->m_ri);
                    continue;
                }
                auto& buffer = (p_exWorkSpace->m_pageBuffers[p_exWorkSpace->m_pi]);
                char* p_postingListFullData = (char*)(buffer.GetBuffer());
                int vectorNum = (int)(buffer.GetAvailableSize() / m_vectorInfoSize);
                while (p_exWorkSpace->m_offset < vectorNum) {
                    char* vectorInfo = p_postingListFullData + p_exWorkSpace->m_offset * m_vectorInfoSize;
                    p_exWorkSpace->m_offset++;

                    int vectorID = *(reinterpret_cast<int*>(vectorInfo));
                    if (vectorID >= m_versionMap->Count()) return ErrorCode::Key_OverFlow;
                    if (m_versionMap->Deleted(vectorID)) continue;
                    if (p_exWorkSpace->m_deduper.CheckAndSet(vectorID)) continue;
                    if (p_exWorkSpace->m_filterFunc != nullptr && !p_exWorkSpace->m_filterFunc(p_spann->GetMetadata(vectorID))) continue;

                    auto distance2leaf = p_index->ComputeDistance(queryResults.GetQuantizedTarget(), vectorInfo + m_metaDataSize);
                    queryResults.AddPoint(vectorID, distance2leaf);
                    foundResult = true;
                    break;
                }
                if (p_exWorkSpace->m_offset == vectorNum) {
                    p_exWorkSpace->m_pi++;
                    p_exWorkSpace->m_offset = 0;
                }
            }
            while (!foundResult && head && head->VID != -1) {
                if (!m_versionMap->Deleted(head->VID) && !p_exWorkSpace->m_deduper.CheckAndSet(head->VID) &&
                (p_exWorkSpace->m_filterFunc == nullptr || p_exWorkSpace->m_filterFunc(p_spann->GetMetadata(head->VID)))) {
                    queryResults.AddPoint(head->VID, head->Dist);
                    foundResult = true;
                }
                head = headResults.GetResult(++p_exWorkSpace->m_ri);
            }
            if (foundResult) p_queryResults.SetScanned(p_queryResults.GetScanned() + 1);
            return (foundResult) ? ErrorCode::Success : ErrorCode::VectorNotFound;
        }

        virtual ErrorCode SearchIterativeNext(ExtraWorkSpace* p_exWorkSpace, QueryResult& p_headResults,
            QueryResult& p_query,
            std::shared_ptr<VectorIndex> p_index, const VectorIndex* p_spann)
        {
            if (p_exWorkSpace->m_loadPosting) {
                ErrorCode ret = SearchIndexWithoutParsing(p_exWorkSpace);
                if (ret != ErrorCode::Success) return ret;
                p_exWorkSpace->m_ri = 0;
                p_exWorkSpace->m_pi = 0;
                p_exWorkSpace->m_offset = 0;
                p_exWorkSpace->m_loadPosting = false;
            }

            return SearchNextInPosting(p_exWorkSpace, p_headResults, p_query, p_index, p_spann);
        }

        std::string GetPostingListFullData(
            int postingListId,
            size_t p_postingListSize,
            Selection& p_selections,
            std::shared_ptr<VectorSet> p_fullVectors,
            bool p_enableDeltaEncoding = false,
            bool p_enablePostingListRearrange = false,
            const ValueType* headVector = nullptr)
        {
            std::string postingListFullData("");
            std::string vectors("");
            std::string vectorIDs("");
            size_t selectIdx = p_selections.lower_bound(postingListId);
            // iterate over all the vectors in the posting list
            for (int i = 0; i < p_postingListSize; ++i)
            {
                if (p_selections[selectIdx].node != postingListId)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Selection ID NOT MATCH! node:%d offset:%zu\n", postingListId, selectIdx);
                    throw std::runtime_error("Selection ID mismatch");
                }
                std::string vectorID("");
                std::string vector("");

                int vid = p_selections[selectIdx++].tonode;
                vectorID.append(reinterpret_cast<char*>(&vid), sizeof(int));

                ValueType* p_vector = reinterpret_cast<ValueType*>(p_fullVectors->GetVector(vid));
                if (p_enableDeltaEncoding)
                {
                    DimensionType n = p_fullVectors->Dimension();
                    std::vector<ValueType> p_vector_delta(n);
                    for (auto j = 0; j < n; j++)
                    {
                        p_vector_delta[j] = p_vector[j] - headVector[j];
                    }
                    vector.append(reinterpret_cast<char*>(&p_vector_delta[0]), p_fullVectors->PerVectorDataSize());
                }
                else
                {
                    vector.append(reinterpret_cast<char*>(p_vector), p_fullVectors->PerVectorDataSize());
                }

                if (p_enablePostingListRearrange)
                {
                    vectorIDs += vectorID;
                    vectors += vector;
                }
                else
                {
                    postingListFullData += (vectorID + vector);
                }
            }
            if (p_enablePostingListRearrange)
            {
                return vectors + vectorIDs;
            }
            return postingListFullData;
        }

        bool BuildIndex(std::shared_ptr<Helper::VectorSetReader>& p_reader, std::shared_ptr<VectorIndex> p_headIndex, Options& p_opt, COMMON::VersionLabel& p_versionMap, COMMON::Dataset<std::uint64_t>& p_vectorTranslateMap, SizeType upperBound = -1) override {
            m_versionMap = &p_versionMap;
            m_vectorTranslateMap = &p_vectorTranslateMap;
            m_opt = &p_opt;

            int numThreads = m_opt->m_iSSDNumberOfThreads;
            int candidateNum = m_opt->m_internalResultNum;
            std::unordered_map<SizeType, SizeType> headVectorIDS;
            if (m_opt->m_headIDFile.empty()) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Not found VectorIDTranslate!\n");
                return false;
            }

            for (int i = 0; i < p_vectorTranslateMap.R(); i++)
            {
                headVectorIDS[static_cast<SizeType>(*(p_vectorTranslateMap[i]))] = i;
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loaded %u Vector IDs\n", static_cast<uint32_t>(headVectorIDS.size()));

            SizeType fullCount = 0;
            {
                auto fullVectors = p_reader->GetVectorSet();
                fullCount = fullVectors->Count();
                m_vectorInfoSize = fullVectors->PerVectorDataSize() + m_metaDataSize;
            }
            if (upperBound > 0) fullCount = upperBound;

            // m_metaDataSize = sizeof(int) + sizeof(uint8_t) + sizeof(float);
            m_metaDataSize = sizeof(int) + sizeof(uint8_t);

            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Build SSD Index.\n");

            Selection selections(static_cast<size_t>(fullCount) * m_opt->m_replicaCount, m_opt->m_tmpdir);
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Full vector count:%d Edge bytes:%llu selection size:%zu, capacity size:%zu\n", fullCount, sizeof(Edge), selections.m_selections.size(), selections.m_selections.capacity());
            std::vector<std::atomic_int> replicaCount(fullCount);
            std::vector<std::atomic_int> postingListSize(p_headIndex->GetNumSamples());
            for (auto& pls : postingListSize) pls = 0;
            std::unordered_set<SizeType> emptySet;
            SizeType batchSize = (fullCount + m_opt->m_batches - 1) / m_opt->m_batches;

            auto t1 = std::chrono::high_resolution_clock::now();
            if (p_opt.m_batches > 1)
            {
                if (selections.SaveBatch() != ErrorCode::Success)
                {
                    return false;
                }
            }
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Preparation done, start candidate searching.\n");
                SizeType sampleSize = m_opt->m_samples;
                std::vector<SizeType> samples(sampleSize, 0);
                for (int i = 0; i < m_opt->m_batches; i++) {
                    SizeType start = i * batchSize;
                    SizeType end = min(start + batchSize, fullCount);
                    auto fullVectors = p_reader->GetVectorSet(start, end);
                    if (m_opt->m_distCalcMethod == DistCalcMethod::Cosine && !p_reader->IsNormalized()) fullVectors->Normalize(m_opt->m_iSSDNumberOfThreads);

                    if (p_opt.m_batches > 1) {
                        if (selections.LoadBatch(static_cast<size_t>(start) * p_opt.m_replicaCount, static_cast<size_t>(end) * p_opt.m_replicaCount) != ErrorCode::Success)
                        {
                            return false;
                        }
                        emptySet.clear();
                        for (auto& pair : headVectorIDS) {
                            if (pair.first >= start && pair.first < end) emptySet.insert(pair.first - start);
                        }
                    }
                    else {
                        for (auto& pair : headVectorIDS) {
                            emptySet.insert(pair.first);
                        }
                    }

                    int sampleNum = 0;
                    for (int j = start; j < end && sampleNum < sampleSize; j++)
                    {
                        if (headVectorIDS.count(j) == 0) samples[sampleNum++] = j - start;
                    }

                    float acc = 0;
                    for (int j = 0; j < sampleNum; j++)
                    {
                        COMMON::Utils::atomic_float_add(&acc, COMMON::TruthSet::CalculateRecall(p_headIndex.get(), fullVectors->GetVector(samples[j]), candidateNum));
                    }
                    acc = acc / sampleNum;
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Batch %d vector(%d,%d) loaded with %d vectors (%zu) HeadIndex acc @%d:%f.\n", i, start, end, fullVectors->Count(), selections.m_selections.size(), candidateNum, acc);

                    p_headIndex->ApproximateRNG(fullVectors, emptySet, candidateNum, selections.m_selections.data(), m_opt->m_replicaCount, numThreads, m_opt->m_gpuSSDNumTrees, m_opt->m_gpuSSDLeafSize, m_opt->m_rngFactor, m_opt->m_numGPUs);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Batch %d finished!\n", i);

                    for (SizeType j = start; j < end; j++) {
                        replicaCount[j] = 0;
                        size_t vecOffset = j * (size_t)m_opt->m_replicaCount;
                        if (headVectorIDS.count(j) == 0) {
                            for (int resNum = 0; resNum < m_opt->m_replicaCount && selections[vecOffset + resNum].node != INT_MAX; resNum++) {
                                ++postingListSize[selections[vecOffset + resNum].node];
                                selections[vecOffset + resNum].tonode = j;
                                ++replicaCount[j];
                            }
                        } else if (!p_opt.m_excludehead) {
                                selections[vecOffset].node = headVectorIDS[j];
                                selections[vecOffset].tonode = j;
                                ++postingListSize[selections[vecOffset].node];
                                ++replicaCount[j];
                        }
                    }

                    if (p_opt.m_batches > 1)
                    {
                        if (selections.SaveBatch() != ErrorCode::Success)
                        {
                            return false;
                        }
                    }
                }
            }
            auto t2 = std::chrono::high_resolution_clock::now();
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Searching replicas ended. Search Time: %.2lf mins\n", ((double)std::chrono::duration_cast<std::chrono::seconds>(t2 - t1).count()) / 60.0);

            if (p_opt.m_batches > 1)
            {
                if (selections.LoadBatch(0, static_cast<size_t>(fullCount) * p_opt.m_replicaCount) != ErrorCode::Success)
                {
                    return false;
                }
            }

            // Sort results either in CPU or GPU
            VectorIndex::SortSelections(&selections.m_selections);

            auto t3 = std::chrono::high_resolution_clock::now();
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Time to sort selections:%.2lf sec.\n", ((double)std::chrono::duration_cast<std::chrono::seconds>(t3 - t2).count()) + ((double)std::chrono::duration_cast<std::chrono::milliseconds>(t3 - t2).count()) / 1000);
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Posting size limit: %d\n", m_postingSizeLimit);
            {
                std::vector<int> replicaCountDist(m_opt->m_replicaCount + 1, 0);
                for (int i = 0; i < replicaCount.size(); ++i)
                {
                    if (headVectorIDS.count(i) > 0) continue;
                    ++replicaCountDist[replicaCount[i]];
                }

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Before Posting Cut:\n");
                for (int i = 0; i < replicaCountDist.size(); ++i)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Replica Count Dist: %d, %d\n", i, replicaCountDist[i]);
                }
            }

            Helper::Concurrent::ConcurrentSet<SizeType> zeroReplicaSet;
            std::atomic_int64_t originalSize(0), relaxSize(0);
            {
                std::vector<std::thread> mythreads;
                mythreads.reserve(m_opt->m_iSSDNumberOfThreads);
                std::atomic_size_t sent(0);
                int relaxLimit = m_postingSizeLimit + m_bufferSizeLimit;
                for (int tid = 0; tid < m_opt->m_iSSDNumberOfThreads; tid++)
                {
                    mythreads.emplace_back([&, tid]() {
                        size_t i = 0;
                        while (true)
                        {
                            i = sent.fetch_add(1);
                            if (i < postingListSize.size())
                            {
                                if (postingListSize[i] <= m_postingSizeLimit)
                                    originalSize += postingListSize[i];
                                else
                                    originalSize += m_postingSizeLimit;

                                if (postingListSize[i] <= relaxLimit)
                                {
                                    relaxSize += postingListSize[i];
                                    continue;
                                }
                                relaxSize += relaxLimit;

                                std::size_t selectIdx =
                                    std::lower_bound(selections.m_selections.begin(), selections.m_selections.end(), i,
                                                     Selection::g_edgeComparer) -
                                    selections.m_selections.begin();

                                for (size_t dropID = relaxLimit;
                                     dropID < postingListSize[i]; ++dropID)
                                {
                                    int tonode = selections.m_selections[selectIdx + dropID].tonode;
                                    --replicaCount[tonode];
                                    if (replicaCount[tonode] == 0)
                                    {
                                        zeroReplicaSet.insert(tonode);
                                    }
                                }
                                postingListSize[i] = relaxLimit;
                            }
                            else
                            {
                                return;
                            }
                        }
                    });
                }
                for (auto &t : mythreads)
                {
                    t.join();
                }
                mythreads.clear();
            }
            {
                std::vector<int> replicaCountDist(m_opt->m_replicaCount + 1, 0);
                for (int i = 0; i < replicaCount.size(); ++i)
                {
                    ++replicaCountDist[replicaCount[i]];
                }

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "After Posting Cut:\n");
                for (int i = 0; i < replicaCountDist.size(); ++i)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Replica Count Dist: %d, %d\n", i, replicaCountDist[i]);
                }
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Posting cut original:%lld relax:%lld\n", originalSize.load(),
                         relaxSize.load());

    //         if (m_opt->m_outputEmptyReplicaID)
    //         {
    //             std::vector<int> replicaCountDist(m_opt->m_replicaCount + 1, 0);
    //             auto ptr = SPTAG::f_createIO();
    //             if (ptr == nullptr || !ptr->Initialize("EmptyReplicaID.bin", std::ios::binary | std::ios::out)) {
    //                 SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to create EmptyReplicaID.bin!\n");
    //                 return false;
    //             }
    //             for (int i = 0; i < replicaCount.size(); ++i)
    //             {
    //                 if (headVectorIDS.count(i) > 0) continue;

    //                 ++replicaCountDist[replicaCount[i]];

    //                 if (replicaCount[i] < 2)
    //                 {
    //                     long long vid = i;
    //                     if (ptr->WriteBinary(sizeof(vid), reinterpret_cast<char*>(&vid)) != sizeof(vid)) {
    //                         SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failt to write EmptyReplicaID.bin!");
    //                         return false;
    //                     }
    //                 }
    //             }

    //             SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "After Posting Cut:\n");
    //             for (int i = 0; i < replicaCountDist.size(); ++i)
    //             {
    //                 SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Replica Count Dist: %d, %d\n", i, replicaCountDist[i]);
    //             }
    //         }


            auto t4 = std::chrono::high_resolution_clock::now();
            SPTAGLIB_LOG(SPTAG::Helper::LogLevel::LL_Info, "Time to perform posting cut:%.2lf sec.\n", ((double)std::chrono::duration_cast<std::chrono::seconds>(t4 - t3).count()) + ((double)std::chrono::duration_cast<std::chrono::milliseconds>(t4 - t3).count()) / 1000);

            auto fullVectors = p_reader->GetVectorSet();
            if (m_opt->m_distCalcMethod == DistCalcMethod::Cosine && !p_reader->IsNormalized() && !p_headIndex->m_pQuantizer) fullVectors->Normalize(m_opt->m_iSSDNumberOfThreads);

            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: initialize versionMap\n");
            m_versionMap->Initialize(fullCount, p_headIndex->m_iDataBlockSize, p_headIndex->m_iDataCapacity);

            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: Writing values to DB\n");

            m_postingSizes.Initialize((SizeType)(postingListSize.size()), p_headIndex->m_iDataBlockSize,
                                      p_headIndex->m_iDataCapacity);
            for (int i = 0; i < postingListSize.size(); i++)
            {
                m_postingSizes.UpdateSize(i, postingListSize[i].load());
            }

            m_checkSums.Initialize((SizeType)(postingListSize.size()), 1, p_headIndex->m_iDataBlockSize,
                                   p_headIndex->m_iDataCapacity);

            if (ErrorCode::Success != WriteDownAllPostingToDB(selections, fullVectors)) return false;

            if (m_opt->m_update && !m_opt->m_allowZeroReplica && zeroReplicaSet.size() > 0)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: initialize thread pools, append: %d, reassign %d\n", m_opt->m_appendThreadNum, m_opt->m_reassignThreadNum);
                m_splitThreadPool = std::make_shared<SPDKThreadPool>();
                m_splitThreadPool->initSPDK(m_opt->m_appendThreadNum, this);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: finish initialization, zeroReplicaCount:%d\n", (int)(zeroReplicaSet.size()));

                ExtraWorkSpace workSpace;
                InitWorkSpace(&workSpace);
                for (SizeType it : zeroReplicaSet)
                {
                    std::shared_ptr<VectorSet> vectorSet(new BasicVectorSet(ByteArray((std::uint8_t*)fullVectors->GetVector(it), sizeof(ValueType) * m_opt->m_dim, false),
                        GetEnumValueType<ValueType>(), m_opt->m_dim, 1));
                    if (AddIndex(&workSpace, vectorSet, p_headIndex, it) != ErrorCode::Success) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to add index for zero replica ID: %d\n", it);
                        return false;
                    }
                }
                while (!AllFinished())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                }

                if (p_headIndex->SaveIndex(m_opt->m_indexDirectory + FolderSep + m_opt->m_headIndexFolder) != ErrorCode::Success) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to save head index!\n");
                    return false;
                }

                if (m_vectorTranslateMap->Save(m_opt->m_indexDirectory + FolderSep + m_opt->m_headIDFile) != ErrorCode::Success) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to save vector ID translate map!\n");
                    return false;
                }
            }

            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: Writing SSD Info and checkSum\n");
            m_postingSizes.Save(m_opt->m_indexDirectory + FolderSep + m_opt->m_ssdInfoFile);
            m_checkSums.Save(m_opt->m_indexDirectory + FolderSep + m_opt->m_checksumFile);

            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "SPFresh: save versionMap\n");
            m_versionMap->Save(m_opt->m_indexDirectory + FolderSep + m_opt->m_deleteIDFile);

            auto t5 = std::chrono::high_resolution_clock::now();
            double elapsedSeconds = std::chrono::duration_cast<std::chrono::seconds>(t5 - t1).count();
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Total used time: %.2lf minutes (about %.2lf hours).\n", elapsedSeconds / 60.0, elapsedSeconds / 3600.0);
            return true;
        }

        ErrorCode WriteDownAllPostingToDB(Selection& p_postingSelections, std::shared_ptr<VectorSet> p_fullVectors) {

            std::vector<std::thread> threads;
            std::atomic_size_t vectorsSent(0);
            ErrorCode ret = ErrorCode::Success;
            auto func = [&]()
            {
                ExtraWorkSpace workSpace;
                InitWorkSpace(&workSpace);
                size_t index = 0;
                while (true)
                {
                    index = vectorsSent.fetch_add(1);
                    if (index < m_postingSizes.GetPostingNum()) {
                        std::string postinglist(m_vectorInfoSize * m_postingSizes.GetSize(index), '\0');
                        char* ptr = (char*)postinglist.c_str();
			            std::size_t selectIdx = p_postingSelections.lower_bound((int)index);
                        for (int j = 0; j < m_postingSizes.GetSize(index); ++j)
                        {
                            if (p_postingSelections[selectIdx].node != index) {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Selection ID NOT MATCH\n");
                                ret = ErrorCode::Fail;
                                return;
                            }
                            SizeType fullID = p_postingSelections[selectIdx++].tonode;
                            // if (id == 0) SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "ID: %d\n", fullID);
                            uint8_t version = m_versionMap->GetVersion(fullID);
                            // First Vector ID, then version, then Vector
                            Serialize(ptr, fullID, version, p_fullVectors->GetVector(fullID));
                            ptr += m_vectorInfoSize;
                        }
                        ErrorCode tmp;
                        if ((tmp = db->Put(index, postinglist, MaxTimeout, &(workSpace.m_diskRequests))) !=
                            ErrorCode::Success)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[WriteDB] Put fail!\n");
                            ret = tmp;
                            return;
                        }
                        *m_checkSums[index] = m_checkSum.CalcChecksum(postinglist.c_str(), (int)(postinglist.size()));
                        if (m_opt->m_consistencyCheck && (tmp = db->Check(index, m_postingSizes.GetSize(index) * m_vectorInfoSize, nullptr)) !=
                            ErrorCode::Success)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "WriteDB: Check failed after Put %d\n", index);
                            ret = tmp;
                            return;
                        }
                    }
                    else
                    {
                        return;
                    }
                }
            };

            for (int j = 0; j < m_opt->m_iSSDNumberOfThreads; j++) { threads.emplace_back(func); }
            for (auto& thread : threads) { thread.join(); }
	        return ret;
        }

        ErrorCode AddIndex(ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorSet>& p_vectorSet,
            std::shared_ptr<VectorIndex> p_index, SizeType begin) override {
            return AddIndexInternal(p_exWorkSpace, p_vectorSet, std::move(p_index), begin, {});
        }

        ErrorCode AddIndexCoordinatorBatch(
            ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorSet>& p_vectorSet,
            std::shared_ptr<VectorIndex> p_index, SizeType begin,
            const std::shared_ptr<UpdateCommitBatchContext>& coordinatorBatch) override {
            if (coordinatorBatch == nullptr || coordinatorBatch->requests.empty()) return ErrorCode::Fail;
            return AddIndexInternal(p_exWorkSpace, p_vectorSet, std::move(p_index), begin, coordinatorBatch);
        }

        ErrorCode PreviewInsertRoutes(const void* vector, DimensionType dimension,
                                      std::shared_ptr<VectorIndex> index,
                                      std::vector<InsertRoutePreview>& routes) override
        {
            routes.clear();
            if (vector == nullptr || dimension != m_opt->m_dim || index == nullptr || m_blockDeltaDirectory == nullptr)
                return ErrorCode::Undefined;
            std::vector<Edge> selections(static_cast<size_t>(m_opt->m_replicaCount));
            int replicaCount = 0;
            // This is the exact selection function used by AddIndexInternal.
            // MaxSize is only copied into Edge::tonode and is never committed.
            RNGSelection(selections, const_cast<ValueType*>(reinterpret_cast<const ValueType*>(vector)),
                         index.get(), MaxSize, replicaCount);
            const auto snapshot = m_blockDeltaDirectory->AcquireSnapshot();
            const auto limit = static_cast<size_t>(m_postingSizeLimit + m_bufferSizeLimit);
            for (int i = 0; i < replicaCount; ++i)
            {
                const auto routeID = selections[i].node;
                if (routeID < 0 || !index->ContainSample(routeID)) return ErrorCode::Fail;
                const auto logical = LogicalBlockDeltaPostingSize(snapshot, routeID);
                routes.push_back({routeID, routeID, static_cast<std::uint64_t>(logical),
                                  static_cast<std::uint64_t>(limit),
                                  BlockDeltaPostingCanAccept(snapshot, routeID, 1)});
            }
            return ErrorCode::Success;
        }

        bool OnAppendWorker() const override { return s_appendTransactionWorker == this; }

        ErrorCode RunOnAppendWorker(const std::function<ErrorCode()>& work,
            const std::shared_ptr<UpdateCommitBatchContext>& context = {}, std::size_t queuedRecords = 1) override
        {
            if (!IsBlockDeltaEnabled()) return work();
            // Positive AsyncAppendQueueSize is an estimated replica-record
            // backlog budget for whole transactions, not a second queue whose
            // incomplete replicas could outlive the transaction acknowledgement.
            if (m_opt->m_asyncAppendQueueSize < 0) return ErrorCode::Undefined;
            if (OnAppendWorker()) return work();
            auto task = std::make_shared<BlockDeltaAppendTask>();
            task->deferred = work;
            task->deferredRecordBudget = std::max<std::size_t>(1, queuedRecords);
            task->coordinatorBatch = context;
            task->atomicSubmission = true;
            task->queuedAt = std::chrono::steady_clock::now();
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaAppendLock);
                if (!m_blockDeltaAppendWorkerStarted || m_blockDeltaAppendWorkerStopping ||
                    m_blockDeltaAppendQueue.size() >= kBlockDeltaAppendQueueLimit)
                    return ErrorCode::DiskIOFail;
                if (m_opt->m_asyncAppendQueueSize > 0) {
                    const auto budget = static_cast<std::size_t>(m_opt->m_asyncAppendQueueSize);
                    // Never split a legal atomic batch. An empty backlog may
                    // admit one oversized batch (bounded by request admission);
                    // additional batches must fit the remaining configured budget.
                    if (m_blockDeltaDeferredQueuedRecords != 0 &&
                        (m_blockDeltaDeferredQueuedRecords > budget ||
                         task->deferredRecordBudget > budget - m_blockDeltaDeferredQueuedRecords))
                        return ErrorCode::DiskIOFail; // retryable, still before mutation
                }
                task->submissionID = m_blockDeltaNextSubmissionID++;
                m_blockDeltaAppendQueue.emplace_back(task);
                m_blockDeltaDeferredQueuedRecords += task->deferredRecordBudget;
            }
            m_blockDeltaAppendCV.notify_one();
            std::exception_ptr observerException;
            try { ObserveAppendAdmission("deferred_enqueued", context); }
            catch (...) { observerException = std::current_exception(); }
            const auto result = WaitBlockDeltaAppend(task);
            if (task->deferredException) std::rethrow_exception(task->deferredException);
            if (observerException) std::rethrow_exception(observerException);
            return result;
        }

        ErrorCode AddIndexInternal(
            ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorSet>& p_vectorSet,
            std::shared_ptr<VectorIndex> p_index, SizeType begin,
            const std::shared_ptr<UpdateCommitBatchContext>& coordinatorBatch) {
            ApiStageTrace::Span routeObservation(6);

            std::vector<std::pair<SizeType, std::string>> pendingBlockDeltaAppends;
            auto flushPendingBlockDeltaAppends = [&]() {
                if (pendingBlockDeltaAppends.empty()) return ErrorCode::Success;
                auto result = AppendBlockDeltaBatch(pendingBlockDeltaAppends, coordinatorBatch);
                // Another writer can fill a route after the optimistic capacity check above
                // but before the batch acquires its route locks. The batch is still untouched
                // on Posting_SizeError, so fall back to Append, which compacts/splits under the
                // route lock and retries against the newly published writer topology.
                if (result == ErrorCode::Posting_SizeError && coordinatorBatch == nullptr)
                {
                    m_blockDeltaDirectory->RecordAppendBatchCapacityFallback();
                    result = ErrorCode::Success;
                    for (auto& append : pendingBlockDeltaAppends)
                    {
                        result = Append(p_exWorkSpace, p_index.get(), append.first, 1, append.second, 0, &p_index);
                        if (result != ErrorCode::Success) break;
                    }
                }
                pendingBlockDeltaAppends.clear();
                return result;
            };
            {
            ApiStageTrace::Span routeLoopObservation(21);
            for (int v = 0; v < p_vectorSet->Count(); v++) {
                SizeType VID = begin + v;
                std::vector<Edge> selections(static_cast<size_t>(m_opt->m_replicaCount));
                int replicaCount;
                RNGSelection(selections, (ValueType*)(p_vectorSet->GetVector(v)), p_index.get(), VID, replicaCount);

                uint8_t version = m_versionMap->GetVersion(VID);
                std::string appendPosting(m_vectorInfoSize, '\0');
                Serialize((char*)(appendPosting.c_str()), VID, version, p_vectorSet->GetVector(v));
                if (m_opt->m_enableWAL && m_wal) {
                    if (m_wal->PutAssignment(appendPosting) != ErrorCode::Success)
                        return ErrorCode::DiskIOFail;
                }
                if (IsBlockDeltaEnabled() && (m_opt->m_asyncAppendQueueSize == 0 || OnAppendWorker()))
                {
                    std::vector<std::pair<SizeType, std::string>> appends;
                    appends.reserve(replicaCount);
                    bool canBatch = true;
                    for (int i = 0; i < replicaCount; ++i)
                    {
                        const auto routeID = selections[i].node;
                        const auto snapshot = m_blockDeltaDirectory->AcquireSnapshot();
                        if (!p_index->ContainSample(routeID) ||
                            !BlockDeltaPostingCanAccept(snapshot, routeID, 1))
                        {
                            canBatch = false;
                            break;
                        }
                        appends.emplace_back(routeID, appendPosting);
                    }
                    if (canBatch)
                    {
                        pendingBlockDeltaAppends.insert(pendingBlockDeltaAppends.end(),
                                                        std::make_move_iterator(appends.begin()),
                                                        std::make_move_iterator(appends.end()));
                        continue;
                    }
                }
                const auto flushed = flushPendingBlockDeltaAppends();
                if (flushed != ErrorCode::Success) return flushed;
                for (int i = 0; i < replicaCount; i++)
                {
                    // AppendAsync(selections[i].node, 1, appendPosting_ptr);
                    ErrorCode ret;
                    if (m_opt->m_asyncAppendQueueSize > 0 && !OnAppendWorker()) {
                        if ((ret = AsyncAppend(p_exWorkSpace, p_index.get(), selections[i].node, 1, appendPosting)) != ErrorCode::Success)
                            return ret;
                    } else {
                        if ((ret = Append(p_exWorkSpace, p_index.get(), selections[i].node, 1, appendPosting, 0,
                                          &p_index)) !=
                            ErrorCode::Success)
                            return ret;
                    }
                }
            }
            } // route loop excludes the final pending flush; nested in-loop waits remain visible as code7.
            return flushPendingBlockDeltaAppends();
        }

        ErrorCode DeleteIndex(SizeType p_id) override {
            if (m_opt->m_enableWAL && m_wal) {
                std::string assignment(sizeof(SizeType), '\0');
                memcpy((char*)assignment.c_str(), &p_id, sizeof(SizeType));
                if (m_wal->PutAssignment(assignment) != ErrorCode::Success)
                    return ErrorCode::DiskIOFail;
            }
            if (m_versionMap->Delete(p_id)) return ErrorCode::Success;
            return ErrorCode::VectorNotFound;
        }

        ErrorCode AsyncStatus() const { return m_asyncStatus; }

        SizeType SearchVector(ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorSet>& p_vectorSet,
            std::shared_ptr<VectorIndex> p_index, int testNum = 64, SizeType VID = -1) override {
            
            QueryResult queryResults(p_vectorSet->GetVector(0), testNum, false);
            p_index->SearchIndex(queryResults);
            
            std::set<SizeType> checked;
            std::string postingList;
            for (int i = 0; i < queryResults.GetResultNum(); ++i)
            {
                if (db->Get(queryResults.GetResult(i)->VID, &postingList, MaxTimeout,
                            &(p_exWorkSpace->m_diskRequests)) != ErrorCode::Success ||
                    !m_checkSum.ValidateChecksum(postingList.c_str(), (int)(postingList.size()), *m_checkSums[queryResults.GetResult(i)->VID]))
                {
                    continue;
                }
                int vectorNum = (int)(postingList.size() / m_vectorInfoSize);

                for (int j = 0; j < vectorNum; j++) {
                    char* vectorInfo = (char* )postingList.data() + j * m_vectorInfoSize;
                    int vectorID = *(reinterpret_cast<int*>(vectorInfo));
                    if(checked.find(vectorID) != checked.end() || m_versionMap->Deleted(vectorID)) {
                        continue;
                    }
                    checked.insert(vectorID);
                    if (VID != -1 && VID == vectorID) SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Find %d in %dth posting\n", VID, i);
                    auto distance2leaf = p_index->ComputeDistance(queryResults.GetQuantizedTarget(), vectorInfo + m_metaDataSize);
                    if (distance2leaf < 1e-6) return vectorID;
                }
            }
            return -1;
        }

        void ForceGC(ExtraWorkSpace* p_exWorkSpace, VectorIndex* p_index) override {
            for (int i = 0; i < p_index->GetNumSamples(); i++) {
                if (!p_index->ContainSample(i)) continue;
                Split(p_exWorkSpace, p_index, i, false);
            }
        }

        ErrorCode ForceSplitForTesting(std::shared_ptr<VectorIndex>& writer) override
        {
            if (!IsBlockDeltaEnabled() || writer == nullptr) return ErrorCode::Undefined;
            const auto roots = m_queryRoots.lock();
            if (roots == nullptr) return ErrorCode::Undefined;
            const auto root = roots->AcquireSnapshot();
            ExtraWorkSpace workspace;
            InitWorkSpace(&workspace);
            for (SizeType headID = 0; headID < writer->GetNumSamples(); ++headID)
            {
                const auto routeID = root.RouteForHead(headID);
                const auto* metadata = root.Metadata(routeID);
                if (routeID >= 0 && metadata != nullptr && metadata->vectorCount >= 4)
                {
                    const auto result = Split(&workspace, writer.get(), headID, false, false, true, &writer, true);
                    if (result != ErrorCode::Key_NotFound) return result;
                }
            }
            return ErrorCode::Key_NotFound;
        }

        bool AllFinished()
        {
            const bool taskDiag = std::getenv("SPTAG_TASKPOOL_DIAG") != nullptr;
            const bool splitBusy = m_splitThreadPool != nullptr && !m_splitThreadPool->allClear();
            bool appendBusy = false;
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaAppendLock);
                appendBusy = !m_blockDeltaAppendQueue.empty() || m_blockDeltaAppendWorkerActive;
            }
            bool compactionBusy = false;
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaCompactionLock);
                compactionBusy = !m_blockDeltaCompactionQueue.empty() || m_blockDeltaCompactionWorkerActive;
            }
            const bool finished = !splitBusy && !appendBusy && !compactionBusy;
            if (taskDiag && !finished)
            {
                static std::atomic_uint64_t diagSamples{0};
                const auto sample = diagSamples.fetch_add(1, std::memory_order_relaxed);
                if ((sample & 0x3ffU) == 0)
                {
                    std::fprintf(stderr,
                                 "TASKPOOL_DIAG all_finished=0 split_busy=%d split_jobs=%zu split_running=%u append_busy=%d compaction_busy=%d sample=%llu\n",
                                 splitBusy ? 1 : 0,
                                 m_splitThreadPool == nullptr ? 0 : m_splitThreadPool->jobsize(),
                                 m_splitThreadPool == nullptr ? 0 : m_splitThreadPool->runningJobs(),
                                 appendBusy ? 1 : 0, compactionBusy ? 1 : 0,
                                 static_cast<unsigned long long>(sample));
                    std::fflush(stderr);
                }
            }
            return finished;
        }
        void ForceCompaction() override { db->ForceCompaction(); }
        BlockDeltaDirectory::MaintenanceStats GetBlockDeltaMaintenanceStats() const override
        {
            return IsBlockDeltaEnabled() ? m_blockDeltaDirectory->GetMaintenanceStats()
                                         : BlockDeltaDirectory::MaintenanceStats{};
        }
        size_t GetBlockDeltaMaxActivePostingVectorsForTesting() override
        {
            if (!IsBlockDeltaEnabled()) return 0;
            const auto snapshot = m_blockDeltaDirectory->AcquireSnapshot();
            size_t maximum = 0;
            for (const auto& route : m_blockDeltaDirectory->ExportCheckpoint(snapshot))
            {
                if (route.deltaRecords.empty()) continue;
                maximum = std::max(maximum, LogicalBlockDeltaPostingSize(snapshot, route.routeID));
            }
            return maximum;
        }
        std::vector<BlockDeltaDirectory::CompactionEvent> GetBlockDeltaCompactionEvents() const override
        {
            return IsBlockDeltaEnabled() ? m_blockDeltaDirectory->GetCompactionEvents()
                                         : std::vector<BlockDeltaDirectory::CompactionEvent>{};
        }
        std::vector<BlockDeltaDirectory::AppendBatchEvent> GetBlockDeltaAppendBatchEvents() const override
        {
            return IsBlockDeltaEnabled() ? m_blockDeltaDirectory->GetAppendBatchEvents()
                                         : std::vector<BlockDeltaDirectory::AppendBatchEvent>{};
        }
        bool PopulateQueryRoot(QueryRootDirectory::Candidate& root) override
        {
            if (!IsBlockDeltaEnabled()) return false;
            {
                std::lock_guard<std::mutex> lock(m_pendingSplitLock);
                const bool pendingPresent = m_pendingCompaction != nullptr;
                const bool ownerMatch = pendingPresent && m_pendingCompaction->owner == std::this_thread::get_id();
                if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
                    capture != nullptr && std::strcmp(capture, "1") == 0)
                    std::cerr << "GATE44_POPULATE_SELECT pending_present=" << (pendingPresent ? 1 : 0)
                              << " owner_match=" << (ownerMatch ? 1 : 0)
                              << " selected_source=" << (ownerMatch ? "pending" : "current_snapshot")
                              << " identity_present=" << (ownerMatch && m_pendingCompaction->identity.intentReady ? 1 : 0)
                              << "\n";
                if (m_pendingSplit != nullptr && m_pendingSplit->owner == std::this_thread::get_id())
                {
                    if (root.topologyVersion != m_pendingSplit->parentTopologyVersion + 1) return false;
                    const auto& split = m_pendingSplit->candidate;
                    root.headGeneration = split.headGeneration;
                    root.headIndex = split.headIndex;
                    root.bktQueryState = split.bktQueryState;
                    root.bktWriterState = split.bktWriterState;
                    root.headRouting = split.headRouting;
                    root.translation = split.translation;
                    root.postingMetadata = split.postingMetadata;
                    root.storageTransactionID = split.storageTransactionID;
                    root.storageArtifactHash = split.storageArtifactHash;
                    root.blockDelta = split.blockDelta;
                    return root.blockDelta.Valid();
                }
                if (m_pendingCompaction != nullptr && m_pendingCompaction->owner == std::this_thread::get_id())
                {
                    const auto& compaction = m_pendingCompaction->candidate;
                    for (const auto& metadata : compaction.postingMetadata)
                        root.postingMetadata[metadata.first] = metadata.second;
                    root.storageTransactionID = compaction.storageTransactionID;
                    root.storageArtifactHash = compaction.storageArtifactHash;
                    root.compactionTransactionID = m_pendingCompaction->identity.compactionTransaction;
                    root.compactionRouteID = m_pendingCompaction->identity.route;
                    root.compactionFirstSequence = m_pendingCompaction->identity.firstSequence;
                    root.compactionLastSequence = m_pendingCompaction->identity.lastSequence;
                    root.compactionRecordCount = m_pendingCompaction->identity.recordCount;
                    root.blockDelta = compaction.blockDelta;
                    return root.blockDelta.Valid();
                }
            }
            root.blockDelta = m_blockDeltaDirectory->AcquireSnapshot();
            if (!root.blockDelta.Valid()) return false;
            root.postingMetadata.clear();
            for (const auto& head : root.headRouting)
            {
                const auto routeID = head.second;
                const auto baseKey = root.blockDelta.BaseKey(routeID);
                if (baseKey < 0 || baseKey >= m_postingSizes.GetPostingNum()) return false;
                root.postingMetadata.emplace(routeID, QueryRootDirectory::PostingMetadata{
                    baseKey, m_postingSizes.GetSize(baseKey), *m_checkSums[baseKey]});
            }
            return true;
        }
        ErrorCode CompactBlockDeltaForTesting(SizeType routeID) override
        {
            ExtraWorkSpace workspace;
            InitWorkSpace(&workspace);
            bool retryable = false;
            return CompactBlockDelta(routeID, &workspace, &retryable);
        }
        std::vector<SizeType> GetBlockDeltaRoutesWithDeltaForTesting() const override
        {
            std::vector<SizeType> routes;
            if (m_blockDeltaDirectory == nullptr) return routes;
            for (const auto& route : m_blockDeltaDirectory->ExportCheckpoint(m_blockDeltaDirectory->AcquireSnapshot()))
                if (!route.deltaRecords.empty()) routes.push_back(route.routeID);
            return routes;
        }

        ErrorCode ResolveTargetMembership(
            const QueryRootDirectory::Snapshot& snapshot, const std::set<SizeType>& targets,
            std::vector<TargetMembershipRecord>& records,
            TargetMembershipCoverage& coverage) override
        {
            records.clear();
            coverage = TargetMembershipCoverage{};
            if (!snapshot.Valid() || db == nullptr || m_blockDeltaDirectory == nullptr) {
                coverage.reason = "snapshot_or_storage_unavailable";
                return ErrorCode::Undefined;
            }

            const auto view = snapshot.CodecView();
            const auto& postings = view.Posting();
            std::unordered_map<SizeType, std::vector<SizeType>> headsByRoute;
            for (const auto& mapping : view.Routing()) headsByRoute[mapping.second].push_back(mapping.first);
            coverage.plannedRoutes = postings.size();
            std::vector<std::pair<SizeType, SizeType>> routes;
            routes.reserve(postings.size());
            for (const auto& item : postings) routes.emplace_back(item.first, item.second.physicalBaseKey);
            ExtraWorkSpace workspace;
            InitWorkSpace(&workspace);
            if (workspace.m_diskRequests.empty()) {
                coverage.reason = "production_workspace_initialization_failed";
                return ErrorCode::Undefined;
            }

            const auto hashBytes = [](const char* data, size_t bytes) {
                std::uint64_t hash = 1469598103934665603ULL;
                for (size_t i = 0; i < bytes; ++i) { hash ^= static_cast<unsigned char>(data[i]); hash *= 1099511628211ULL; }
                return hash;
            };
            const auto appendMatches = [&](SizeType routeID, SizeType baseKey, const char* data,
                                           size_t bytes, bool isBase) {
                if (m_vectorInfoSize == 0 || bytes % m_vectorInfoSize != 0) return;
                for (size_t offset = 0; offset < bytes; offset += m_vectorInfoSize) {
                    const auto vid = *reinterpret_cast<const int*>(data + offset);
                    if (targets.count(vid) == 0) continue;
                    TargetMembershipRecord record;
                    record.targetVID = vid;
                    record.routeID = routeID;
                    record.physicalBaseKey = baseKey;
                    record.inBase = isBase;
                    record.inDelta = !isBase;
                    record.visible = !snapshot.Deleted(vid);
                    record.vectorHash = hashBytes(data + offset, m_vectorInfoSize);
                    const auto heads = headsByRoute.find(routeID);
                    if (heads != headsByRoute.end()) record.headIDs = heads->second;
                    records.emplace_back(std::move(record));
                }
            };

            for (size_t begin = 0; begin < routes.size();) {
                std::vector<SizeType> keys;
                size_t end = begin, pageCount = 0;
                while (end < routes.size()) {
                    const auto* metadata = snapshot.Metadata(routes[end].first);
                    const size_t bytes = metadata == nullptr ? 0 : static_cast<size_t>(metadata->vectorCount) * m_vectorInfoSize;
                    const size_t pages = std::max<size_t>(1, (bytes + PageSize - 1) >> PageSizeEx);
                    if (!keys.empty() && pageCount + pages > workspace.m_diskRequests.size()) break;
                    if (pages > workspace.m_diskRequests.size()) {
                        coverage.reason = "posting_exceeds_production_workspace_route_" + std::to_string(routes[end].first);
                        workspace.Release();
                        return ErrorCode::DiskIOFail;
                    }
                    keys.push_back(routes[end].second);
                    pageCount += pages;
                    ++end;
                }
                std::vector<std::string> buffers;
                const auto ret = db->MultiGet(keys, &buffers, m_hardLatencyLimit, &workspace.m_diskRequests);
                if (ret != ErrorCode::Success || buffers.size() != keys.size()) {
                    coverage.reason = "production_multiget_failed_route_" + std::to_string(routes[begin].first);
                    workspace.Release();
                    return ErrorCode::DiskIOFail;
                }
                for (size_t i = begin; i < end; ++i) {
                    const auto local = i - begin;
                    appendMatches(routes[i].first, routes[i].second, buffers[local].data(), buffers[local].size(), true);
                    coverage.decodedBaseRecords += buffers[local].size() / m_vectorInfoSize;
                    const auto delta = m_blockDeltaDirectory->ReadDeltaPayload(snapshot.BlockDelta(), routes[i].first);
                    appendMatches(routes[i].first, routes[i].second, delta.data(), delta.size(), false);
                    coverage.decodedDeltaRecords += delta.size() / m_vectorInfoSize;
                    ++coverage.completedRoutes;
                }
                begin = end;
            }
            workspace.Release();
            coverage.reason = "complete";
            return ErrorCode::Success;
        }
        IExtraSearcher::BlockDeltaLiveObservation GetBlockDeltaLiveObservationForTesting() const override
        {
            IExtraSearcher::BlockDeltaLiveObservation observation;
            if (m_blockDeltaDirectory == nullptr) return observation;
            const auto snapshot = m_blockDeltaDirectory->AcquireSnapshot();
            observation.snapshotEpoch = snapshot.Epoch();
            const auto routes = m_blockDeltaDirectory->ExportCheckpoint(snapshot);
            observation.logicalRouteCount = routes.size();
            observation.logicalRouteCandidates.reserve(routes.size());
            for (const auto& route : routes)
            {
                observation.logicalRouteCandidates.push_back(route.routeID);
                if (route.baseKey >= 0) ++observation.physicalBaseKeyCount;
                if (!route.deltaRecords.empty())
                {
                    ++observation.liveDeltaCount;
                    observation.liveDeltaRecordCount += route.deltaRecords.size();
                    observation.liveDeltaRouteIDs.push_back(route.routeID);
                    const auto stats = m_blockDeltaDirectory->GetRouteStats(snapshot, route.routeID);
                    observation.liveDeltaFirstSequences.push_back(stats.firstSequence);
                    observation.liveDeltaLastSequences.push_back(stats.lastSequence);
                }
            }
            observation.deltaMetadataCount = observation.liveDeltaRecordCount;
            return observation;
        }
        BlockDeltaDirectory::CompactionPlan GetBlockDeltaCompactionPlanForTesting(SizeType routeID) const override
        {
            if (m_blockDeltaDirectory == nullptr) return {};
            const auto snapshot = m_blockDeltaDirectory->AcquireSnapshot();
            return m_blockDeltaDirectory->PrepareCompaction(snapshot, routeID);
        }
        bool BlockDeltaCompactionBarrierEntered() const override
        {
            return m_blockDeltaCompactionBarrierEntered.load(std::memory_order_acquire);
        }
        bool BlockDeltaCompactionPlanBarrierEntered() const override
        {
            return m_blockDeltaCompactionPlanBarrierEntered.load(std::memory_order_acquire);
        }
        int BlockDeltaCompactionStageForTesting() const override
        {
            return m_blockDeltaCompactionStage.load(std::memory_order_acquire);
        }
        bool ExportQueryRootStorageCandidate(BlockDeltaDirectory::Snapshot& snapshot) const override
        {
            if (!IsBlockDeltaEnabled()) return false;
            snapshot = m_blockDeltaDirectory->AcquireSnapshot();
            return snapshot.Valid();
        }
        bool ExportQueryRootStorageCheckpoint(std::vector<BlockDeltaDirectory::CheckpointRoute>& routes) const override
        {
            if (!IsBlockDeltaEnabled()) return false;
            {
                std::lock_guard<std::mutex> lock(m_pendingSplitLock);
                if (m_pendingSplit != nullptr && m_pendingSplit->owner == std::this_thread::get_id())
                {
                    routes = m_pendingSplit->checkpoint;
                    return true;
                }
            }
            const auto snapshot = m_blockDeltaDirectory->AcquireSnapshot();
            if (!snapshot.Valid()) return false;
            routes = m_blockDeltaDirectory->ExportCheckpoint(snapshot);
            return true;
        }
        bool ExportQueryRootStorageCheckpoint(
            const BlockDeltaDirectory::Snapshot& snapshot,
            std::vector<BlockDeltaDirectory::CheckpointRoute>& routes) const override
        {
            if (!IsBlockDeltaEnabled() || !snapshot.Valid()) return false;
            routes = m_blockDeltaDirectory->ExportCheckpoint(snapshot);
            return !routes.empty();
        }
        bool ExportQueryRootStorageCheckpoint(
            const BlockDeltaDirectory::Snapshot& snapshot, const std::vector<SizeType>& routeIDs,
            std::vector<BlockDeltaDirectory::CheckpointRoute>& routes) const override
        {
            if (!IsBlockDeltaEnabled() || !snapshot.Valid() || routeIDs.empty()) return false;
            routes = m_blockDeltaDirectory->ExportCheckpoint(snapshot, routeIDs);
            return routes.size() == std::unordered_set<SizeType>(routeIDs.begin(), routeIDs.end()).size();
        }
        bool ExportQueryRootStorageCheckpointView(
            const BlockDeltaDirectory::Snapshot& snapshot, const std::vector<SizeType>& routeIDs,
            std::vector<BlockDeltaDirectory::CheckpointRouteView>& routes) const override
        {
            if (!IsBlockDeltaEnabled() || !snapshot.Valid() || routeIDs.empty()) return false;
            routes = m_blockDeltaDirectory->ExportCheckpointView(snapshot, routeIDs);
            return routes.size() == std::unordered_set<SizeType>(routeIDs.begin(), routeIDs.end()).size();
        }
        bool RestoreQueryRootStorageCandidate(std::vector<BlockDeltaDirectory::CheckpointRoute> routes) override
        {
            return IsBlockDeltaEnabled() && m_blockDeltaDirectory->InstallCheckpoint(std::move(routes));
        }
        std::uint64_t GetCommittedBlockDeltaBatchID() const override
        {
            return m_blockDeltaDurableAppliedBatchID.load(std::memory_order_acquire);
        }
        bool RestoreCommittedBlockDeltaBatchID(std::uint64_t batchID) override
        {
            if (!IsBlockDeltaEnabled()) return batchID == 0;
            std::lock_guard<std::mutex> lock(m_blockDeltaAppendLock);
            if (!m_blockDeltaAppendQueue.empty() || m_blockDeltaAppendWorkerActive) return false;
            m_blockDeltaDurableAppliedBatchID.store(batchID, std::memory_order_release);
            if (batchID == std::numeric_limits<std::uint64_t>::max()) return false;
            m_blockDeltaNextAppendBatchID = std::max(m_blockDeltaNextAppendBatchID, batchID + 1);
            return true;
        }
        bool RestoreQueryRootWriterMetadata(
            const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>& metadata) override
        {
            if (m_opt == nullptr || metadata.empty()) return false;
            SizeType count = 0;
            for (const auto& entry : metadata)
            {
                if (entry.second.physicalBaseKey < 0) return false;
                count = std::max(count, entry.second.physicalBaseKey + 1);
            }
            m_postingSizes.Initialize(count, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
            m_checkSums.Initialize(count, 1, m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
            for (const auto& entry : metadata)
            {
                const auto key = entry.second.physicalBaseKey;
                m_postingSizes.UpdateSize(key, entry.second.vectorCount);
                *m_checkSums[key] = entry.second.checksum;
            }
            return true;
        }
        bool ValidateQueryRootPostingChecksums(
            const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>& metadata) override
        {
            if (db == nullptr) return false;
            ExtraWorkSpace workspace;
            InitWorkSpace(&workspace);
            for (const auto& entry : metadata)
            {
                if (entry.second.physicalBaseKey < 0) return false;
                std::string posting;
                if (db->Get(entry.second.physicalBaseKey, &posting, MaxTimeout, &workspace.m_diskRequests) !=
                        ErrorCode::Success ||
                    !m_checkSum.ValidateChecksum(posting.data(), static_cast<int>(posting.size()), entry.second.checksum))
                    return false;
            }
            return true;
        }
        bool ReclaimUnreferencedQueryRootStorage(
            const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>& metadata,
            const std::string& prefix) override
        {
            if (!IsBlockDeltaEnabled() || db == nullptr || metadata.empty()) return false;
            std::unordered_set<SizeType> reachable;
            reachable.reserve(metadata.size());
            for (const auto& entry : metadata)
            {
                if (entry.second.physicalBaseKey < 0) return false;
                reachable.emplace(entry.second.physicalBaseKey);
            }
            for (int attempt = 0; attempt < 2; ++attempt)
            {
                std::vector<SizeType> live;
                if (!db->GetLiveKeys(live)) return false;
                for (const auto key : live)
                {
                    if (reachable.find(key) != reachable.end()) continue;
                    const auto result = m_blockDeltaDirectory->ReclaimPhysicalBase(key, [this](SizeType base) {
                        const auto rc = db->Delete(base);
                        return rc == ErrorCode::Success || rc == ErrorCode::Key_NotFound;
                    });
                    // Recovery runs before reader admission; a protected orphan is an error,
                    // never a reason to delete through an active snapshot.
                    if (result != BlockDeltaDirectory::ReclaimResult::Reclaimed) return false;
                    const char* failpoint = std::getenv("SPTAG_STORAGE_RECLAIM_FAILPOINT");
                    if (failpoint != nullptr && std::strcmp(failpoint, "after_mapping_delete") == 0)
                    {
                        const char* crash = std::getenv("SPTAG_STORAGE_RECLAIM_CRASH");
                        if (crash != nullptr && std::strcmp(crash, "1") == 0) _exit(86);
                        return false;
                    }
                }
                if (db->CheckpointReclaimedStorage(prefix) != ErrorCode::Success) return false;
                live.clear();
                if (!db->GetLiveKeys(live)) return false;
                bool exact = true;
                for (const auto key : live)
                    if (reachable.find(key) == reachable.end()) { exact = false; break; }
                if (exact && live.size() == reachable.size()) return true;
                SizeType extra = -1, missing = -1;
                for (const auto key : live)
                    if (reachable.find(key) == reachable.end()) { extra = key; break; }
                if (live.size() != reachable.size())
                    for (const auto key : reachable)
                        if (std::find(live.begin(), live.end(), key) == live.end()) { missing = key; break; }
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "QueryRoot storage reclaim mismatch: live=%zu reachable=%zu extra=%d missing=%d.\n",
                             live.size(), reachable.size(), extra, missing);
            }
            return false;
        }
        bool ReclaimOrphanedQueryRootStorageReceipts(std::uint64_t keepTransactionID,
                                                     const std::string& prefix) override
        {
            return IsBlockDeltaEnabled() && db != nullptr &&
                db->ReclaimOrphanedStagedPersistence(keepTransactionID, prefix) == ErrorCode::Success;
        }
        std::vector<SizeType> GetLiveStorageKeysForTesting() const override
        {
            std::vector<SizeType> keys;
            if (db != nullptr) db->GetLiveKeys(keys);
            return keys;
        }
        ErrorCode ReadLeasedBaseForTesting(SizeType key,std::string& value,std::shared_ptr<void> token) override
        {
            if(!token)return ErrorCode::DiskIOFail;
            ExtraWorkSpace workspace;InitWorkSpace(&workspace);
            for(auto& request:workspace.m_diskRequests)request.m_lifetimeToken=token;
            return db->Get(key,&value,MaxTimeout,&workspace.m_diskRequests);
        }
        size_t ActivePhysicalReadLeaseCountForTesting() const override
        {
            return m_blockDeltaDirectory == nullptr
                       ? 0
                       : m_blockDeltaDirectory->ActivePhysicalReadLeaseCountForTesting();
        }
        bool ValidateQueryRootStorageTransaction(std::uint64_t transactionID, std::uint64_t artifactHash) const override
        {
            if (transactionID == 0 || artifactHash == 0) return transactionID == 0 && artifactHash == 0;
            std::uint64_t actualHash = 0;
            return db != nullptr && db->GetStagedPersistenceHash(transactionID, QueryRootStoragePrefix(), actualHash) &&
                   actualHash == artifactHash;
        }
        bool ActivateQueryRootStorageTransaction(std::uint64_t transactionID, std::uint64_t artifactHash) override
        {
            return transactionID == 0 ? artifactHash == 0 :
                   ValidateQueryRootStorageTransaction(transactionID, artifactHash) &&
                   db->ActivateStagedPersistence(transactionID, QueryRootStoragePrefix()) == ErrorCode::Success;
        }
        bool RetireQueryRootStorageTransaction(std::uint64_t transactionID) override
        {
            return transactionID == 0 ||
                   (db != nullptr && db->RetireStagedPersistence(transactionID, QueryRootStoragePrefix()) ==
                                         ErrorCode::Success);
        }
        bool CommitPreparedQueryRootStorageCandidate(const QueryRootDirectory::Candidate& candidate) override
        {
            const bool stageTelemetry = [] {
                const char* configured = std::getenv("SPTAG_QUERY_ROOT_COMMIT_STAGE_TELEMETRY");
                return configured != nullptr && std::strcmp(configured, "1") == 0;
            }();
            const auto stage = [&](const char* name, const char* state, int code = 0,
                                   std::uint64_t parentEpoch = 0, std::uint64_t candidateEpoch = 0) {
                if (!stageTelemetry) return;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "query_root_commit_stage,stage=%s,state=%s,code=%d,transaction=%llu,artifact_hash=%llu,parent_epoch=%llu,candidate_epoch=%llu\n",
                             name, state, code,
                             static_cast<unsigned long long>(candidate.storageTransactionID),
                             static_cast<unsigned long long>(candidate.storageArtifactHash),
                             static_cast<unsigned long long>(parentEpoch),
                             static_cast<unsigned long long>(candidateEpoch));
            };
            if (candidate.storageTransactionID == 0 || candidate.storageArtifactHash == 0)
            {
                stage("staged_activation", "not_required");
                stage("block_delta_directory_publish", "not_required");
                stage("writer_metadata_restore", "not_required");
                stage("translation_map_install", "not_required");
                return candidate.storageTransactionID == 0 && candidate.storageArtifactHash == 0;
            }
            if (!IsBlockDeltaEnabled() || m_blockDeltaDirectory == nullptr ||
                !ValidateQueryRootStorageTransaction(candidate.storageTransactionID,
                                                     candidate.storageArtifactHash))
            {
                stage("staged_activation", "not_executed", static_cast<int>(ErrorCode::Fail));
                stage("block_delta_directory_publish", "not_executed");
                stage("writer_metadata_restore", "not_executed");
                stage("translation_map_install", "not_executed");
                return false;
            }
            bool preparedHere = false;
            {
                std::lock_guard<std::mutex> lock(m_pendingSplitLock);
                preparedHere = (m_pendingSplit != nullptr &&
                    m_pendingSplit->owner == std::this_thread::get_id() &&
                    m_pendingSplit->candidate.storageTransactionID == candidate.storageTransactionID &&
                    m_pendingSplit->candidate.storageArtifactHash == candidate.storageArtifactHash) ||
                    (m_pendingCompaction != nullptr &&
                     m_pendingCompaction->owner == std::this_thread::get_id() &&
                     m_pendingCompaction->candidate.storageTransactionID == candidate.storageTransactionID &&
                     m_pendingCompaction->candidate.storageArtifactHash == candidate.storageArtifactHash);
            }
            if (!preparedHere)
            {
                stage("staged_activation", "enter");
                const auto activation = db->ActivateStagedPersistence(candidate.storageTransactionID,
                                                                        QueryRootStoragePrefix());
                stage("staged_activation", activation == ErrorCode::Success ? "success" : "failure",
                      static_cast<int>(activation));
                stage("block_delta_directory_publish", "not_required");
                stage("writer_metadata_restore", "not_required");
                stage("translation_map_install", "not_required");
                return activation == ErrorCode::Success;
            }
            const auto parent = m_blockDeltaDirectory->AcquireSnapshot();
            if (!parent.Valid() || !candidate.blockDelta.Valid())
            {
                stage("staged_activation", "not_executed", static_cast<int>(ErrorCode::Fail));
                stage("block_delta_directory_publish", "not_executed");
                stage("writer_metadata_restore", "not_executed");
                stage("translation_map_install", "not_executed");
                return false;
            }
            if (candidate.blockDelta.Epoch() != parent.Epoch() &&
                candidate.blockDelta.Epoch() != parent.Epoch() + 1)
            {
                stage("staged_activation", "not_executed", static_cast<int>(ErrorCode::Fail), parent.Epoch(), candidate.blockDelta.Epoch());
                stage("block_delta_directory_publish", "not_executed", 0, parent.Epoch(), candidate.blockDelta.Epoch());
                stage("writer_metadata_restore", "not_executed");
                stage("translation_map_install", "not_executed");
                return false;
            }
            // The mapping may become live after the durable manifest point because
            // the old QueryRoot cannot route to its child keys. Publish the storage
            // snapshot only after activation, then Index publishes the QueryRoot.
            stage("staged_activation", "enter", 0, parent.Epoch(), candidate.blockDelta.Epoch());
            const auto activation = db->ActivateStagedPersistence(candidate.storageTransactionID, QueryRootStoragePrefix());
            if (activation != ErrorCode::Success)
            {
                stage("staged_activation", "failure", static_cast<int>(activation), parent.Epoch(), candidate.blockDelta.Epoch());
                stage("block_delta_directory_publish", "not_executed");
                stage("writer_metadata_restore", "not_executed");
                stage("translation_map_install", "not_executed");
                return false;
            }
            stage("staged_activation", "success", 0, parent.Epoch(), candidate.blockDelta.Epoch());
            if (candidate.blockDelta.Epoch() == parent.Epoch() + 1)
            {
                stage("block_delta_directory_publish", "enter", 0, parent.Epoch(), candidate.blockDelta.Epoch());
                if (!m_blockDeltaDirectory->PublishCandidate(parent, candidate.blockDelta))
                {
                    stage("block_delta_directory_publish", "failure", static_cast<int>(ErrorCode::Fail), parent.Epoch(), candidate.blockDelta.Epoch());
                    stage("writer_metadata_restore", "not_executed");
                    stage("translation_map_install", "not_executed");
                    return false;
                }
                stage("block_delta_directory_publish", "success", 0, parent.Epoch(), candidate.blockDelta.Epoch());
            }
            else stage("block_delta_directory_publish", "not_required", 0, parent.Epoch(), candidate.blockDelta.Epoch());
            stage("writer_metadata_restore", "enter");
            if (!RestoreQueryRootWriterMetadata(candidate.postingMetadata))
            {
                stage("writer_metadata_restore", "failure", static_cast<int>(ErrorCode::Fail));
                stage("translation_map_install", "not_executed");
                return false;
            }
            stage("writer_metadata_restore", "success");
            if (m_vectorTranslateMap == nullptr)
            {
                stage("translation_map_install", "failure", static_cast<int>(ErrorCode::Fail));
                return false;
            }
            stage("translation_map_install", "enter");
            m_vectorTranslateMap->Initialize(static_cast<SizeType>(candidate.translation.size()), 1,
                                             m_opt->m_datasetRowsInBlock, m_opt->m_datasetCapacity);
            for (SizeType headID = 0; headID < static_cast<SizeType>(candidate.translation.size()); ++headID)
                *m_vectorTranslateMap->At(headID) = candidate.translation[static_cast<size_t>(headID)];
            stage("translation_map_install", "success");
            return true;
        }
        void SetQueryRootCommitRequester(
            std::function<bool(const std::vector<SizeType>&,
                               const std::shared_ptr<UpdateCommitBatchContext>&)> requester) override
        {
            std::lock_guard<std::mutex> lock(m_queryRootCommitRequesterLock);
            m_queryRootCommitRequester = std::move(requester);
        }
        void SetQueryRootWriteAdmission(std::function<bool()> admission) override
        {
            std::lock_guard<std::mutex> lock(m_queryRootCommitRequesterLock);
            m_queryRootWriteAdmission = std::move(admission);
        }
        void SetQueryRoot(std::shared_ptr<QueryRootDirectory> root) override { m_queryRoots = std::move(root); }
        void GetDBStats() override { 
            db->GetStat();
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "remain splitJobs: %d, reassignJobs: %d, running split: %d, running reassign: %d\n", m_splitThreadPool->jobsize(), 0, m_splitThreadPool->runningJobs(), 0);
        }

        int64_t GetNumBlocks() override
        {
            return db->GetNumBlocks();   
        }

        void GetIndexStats(int finishedInsert, bool cost, bool reset) override { m_stat.PrintStat(finishedInsert, cost, reset); }

        bool CheckValidPosting(SizeType postingID) override {
            return (postingID < m_postingSizes.GetPostingNum()) && (m_postingSizes.GetSize(postingID) > 0);
        }

        virtual ErrorCode CheckPosting(SizeType postingID, std::vector<std::uint8_t> *visited = nullptr,
                                       ExtraWorkSpace *p_exWorkSpace = nullptr) override
        {
            if (postingID < 0 || postingID >= m_postingSizes.GetPostingNum())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[CheckPosting]: Error postingID %d (should be 0 ~ %d)\n",
                             postingID, m_postingSizes.GetPostingNum());
                return ErrorCode::Key_OverFlow;
            }
            if (m_postingSizes.GetSize(postingID) < 0)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[CheckPosting]: postingID %d has wrong size:%d\n", postingID,
                             m_postingSizes.GetSize(postingID));
                return ErrorCode::Posting_SizeError;
            }
            ErrorCode ret = IsBlockDeltaEnabled() ? ErrorCode::Success
                                                  : db->Check(postingID, m_postingSizes.GetSize(postingID) * m_vectorInfoSize, visited);
            if (ret != ErrorCode::Success)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[CheckPosting]: postingID %d has wrong meta data\n",
                             postingID);
                return ret;
            }

                        
            if (m_opt->m_checksumInRead && p_exWorkSpace != nullptr)
            {
                std::string posting;
                if ((ret = db->Get(postingID, &posting, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) !=
                        ErrorCode::Success ||
                    !m_checkSum.ValidateChecksum(posting.c_str(), (int)(posting.size()), *m_checkSums[postingID]))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[CheckPosting] Get checksum fail %d!\n", postingID);
                    PrintErrorInPosting(posting, postingID);
                    return ret;
                }
            }
            return ErrorCode::Success;
        }

        ErrorCode GetWritePosting(ExtraWorkSpace* p_exWorkSpace, SizeType pid, std::string& posting, bool write = false) override {
            ErrorCode ret;
            if (write) {
                if (IsBlockDeltaEnabled())
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Warning,
                                 "GetWritePosting write is disabled while block-delta base generations are enabled.\n");
                    return ErrorCode::Undefined;
                }
                if ((ret = db->Put(pid, posting, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[GetWritePosting] Put fail!\n");
                    return ret;
                }
                    
                m_postingSizes.UpdateSize(pid, posting.size() / m_vectorInfoSize);
                *m_checkSums[pid] = m_checkSum.CalcChecksum(posting.c_str(), (int)(posting.size()));
                if (m_opt->m_consistencyCheck && (ret = db->Check(pid, m_postingSizes.GetSize(pid) * m_vectorInfoSize, nullptr)) != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[GetWritePosting] Check fail!\n");
                    return ret;
                }
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "PostingSize: %d\n", m_postingSizes.GetSize(pid));
            } else {
                BlockDeltaDirectory::Snapshot snapshot;
                SizeType baseKey = pid;
                if (IsBlockDeltaEnabled())
                {
                    snapshot = m_blockDeltaDirectory->AcquireSnapshot();
                    baseKey = snapshot.BaseKey(pid);
                }
                if ((ret = db->Get(baseKey, &posting, MaxTimeout, &(p_exWorkSpace->m_diskRequests))) != ErrorCode::Success ||
                    !m_checkSum.ValidateChecksum(posting.c_str(), (int)(posting.size()), *m_checkSums[baseKey]))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[GetWritePosting] Get fail!\n");
                    return ret;
                }
                if (IsBlockDeltaEnabled())
                {
                    posting += m_blockDeltaDirectory->ReadDeltaPayload(snapshot, pid);
                }
            }
            return ErrorCode::Success;
        }

        ErrorCode Checkpoint(std::string prefix) override {
            /**flush SPTAG, versionMap, block mapping, block pool**/
            /** Wait **/
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Waiting for index update complete\n");
            while(!AllFinished())
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            if (m_asyncStatus != ErrorCode::Success) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "checkpoint_failure layer=ExtraDynamicSearcher::Checkpoint stage=async_status code=%d\n", static_cast<int>(m_asyncStatus));
                return m_asyncStatus;
            }

            std::string p_persistenMap = prefix + FolderSep + m_opt->m_deleteIDFile;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Saving version map\n");
            
            ErrorCode ret;
            if ((ret = m_versionMap->Save(p_persistenMap)) != ErrorCode::Success) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "checkpoint_failure layer=ExtraDynamicSearcher::Checkpoint stage=version_map_save code=%d\n", static_cast<int>(ret));
                return ret;
            }

            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Saving posting size\n");
            std::string p_persistenRecord = prefix + FolderSep + m_opt->m_ssdInfoFile;
            if ((ret = m_postingSizes.Save(p_persistenRecord)) != ErrorCode::Success) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "checkpoint_failure layer=ExtraDynamicSearcher::Checkpoint stage=posting_sizes_save code=%d\n", static_cast<int>(ret));
                return ret;
            }

            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Saving posting checksum\n");
            std::string p_checksumPath = prefix + FolderSep + m_opt->m_checksumFile;
            if ((ret = m_checkSums.Save(p_checksumPath)) != ErrorCode::Success) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "checkpoint_failure layer=ExtraDynamicSearcher::Checkpoint stage=checksum_save code=%d\n", static_cast<int>(ret));
                return ret;
            }

            if ((ret = db->Checkpoint(prefix)) != ErrorCode::Success) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "checkpoint_failure layer=ExtraDynamicSearcher::Checkpoint stage=db_checkpoint code=%d\n", static_cast<int>(ret));
                return ret;
            }
            if (IsBlockDeltaEnabled() &&
                (!WriteBlockDeltaManifest(prefix + FolderSep + "block_delta.manifest") ||
                 !ResetBlockDeltaLog(prefix + FolderSep + "block_delta.log")))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "checkpoint_failure layer=ExtraDynamicSearcher::Checkpoint stage=block_delta_manifest_or_log_reset code=%d\n", static_cast<int>(ErrorCode::DiskIOFail));
                return ErrorCode::DiskIOFail;
            }
            return ErrorCode::Success;
        }

        ErrorCode ClearWALAfterQueryRootCommit() override
        {
            if (!m_opt->m_enableWAL || !m_wal) return ErrorCode::Success;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                         "QueryRoot checkpoint committed, delete previous WAL records\n");
            return m_wal->ClearPreviousRecord() == ErrorCode::Success ?
                ErrorCode::Success : ErrorCode::DiskIOFail;
        }

        bool FinalizeQueryRootStorageCommit(std::string prefix) override
        {
            if (!IsBlockDeltaEnabled()) return true;
            if (!ReclaimRetiredBlockDeltaBases()) return false;
            // Delete updates FILEIO's in-memory mapping and free-block pool. Persist that
            // update only after the matching QueryRoot commit made this base unreachable.
            return db->Checkpoint(prefix) == ErrorCode::Success;
        }

        ErrorCode GetPostingDebug(ExtraWorkSpace* p_exWorkSpace, std::shared_ptr<VectorIndex> p_index, SizeType vid, std::vector<SizeType>& VIDs, std::shared_ptr<VectorSet>& vecs) {
            std::string posting;
            ErrorCode ret = GetWritePosting(p_exWorkSpace, vid, posting, false);
            if (ret != ErrorCode::Success) return ret;
            int vectorNum = (int)(posting.size() / m_vectorInfoSize);
            int vectorNum_real = vectorNum;
            for (int j = 0; j < vectorNum; j++) {
                char* vectorInfo = (char*)posting.data() + j * m_vectorInfoSize;
                int vectorID = *(reinterpret_cast<int*>(vectorInfo));
                uint8_t version = *(reinterpret_cast<uint8_t*>(vectorInfo + sizeof(int)));
                if(m_versionMap->GetVersion(vectorID) != version) {
                    vectorNum_real--;
                }
                
            }
            VIDs.resize(vectorNum_real);
            ByteArray vector_array = ByteArray::Alloc(sizeof(ValueType) * vectorNum_real * m_opt->m_dim);
            vecs.reset(new BasicVectorSet(vector_array, GetEnumValueType<ValueType>(), m_opt->m_dim, vectorNum_real));

            for (int j = 0, i = 0; j < vectorNum; j++) {
                char* vectorInfo = (char*)posting.data() + j * m_vectorInfoSize;
                int vectorID = *(reinterpret_cast<int*>(vectorInfo));
                uint8_t version = *(reinterpret_cast<uint8_t*>(vectorInfo + sizeof(int)));
                if(m_versionMap->GetVersion(vectorID) != version) {
                    continue;
                }
                VIDs[i] = vectorID;
                auto outVec = vecs->GetVector(i);
                memcpy(outVec, (void*)(vectorInfo + sizeof(int) + sizeof(uint8_t)), sizeof(ValueType) * m_opt->m_dim);
                i++;
            }
            return ErrorCode::Success;
        }

    private:

        static std::atomic<std::uint64_t>& BlockDeltaReplayInvocationCounter()
        {
            static std::atomic<std::uint64_t> counter{0};
            return counter;
        }

        static std::atomic<bool>& BlockDeltaReplayLastTornTail()
        {
            static std::atomic<bool> value{false};
            return value;
        }

        static std::atomic<std::uint64_t>& BlockDeltaReplayLastGoodOffset()
        {
            static std::atomic<std::uint64_t> value{0};
            return value;
        }

        static std::atomic<std::uint64_t>& CoordinatorLateRouteCapCheckCounter()
        {
            static std::atomic<std::uint64_t> counter{0};
            return counter;
        }

        static std::atomic<std::uint64_t>& CoordinatorLateRouteCapRejectionCounter()
        {
            static std::atomic<std::uint64_t> counter{0};
            return counter;
        }

        enum class BlockDeltaLogOperation : std::uint8_t
        {
            Append = 1,
            Reset = 2,
            Checkpoint = 3,
            Prepare = 4,
            AppendBatchPrepare = 5,
            AppendBatchCommit = 6
        };

        struct BlockDeltaLogHeader
        {
            std::uint32_t magic;
            std::uint8_t operation;
            std::uint8_t reserved[3];
            SizeType routeID;
            std::uint64_t payloadBytes;
        };

        static constexpr std::uint32_t kBlockDeltaLogMagic = 0x42444c31; // BDL1
        static constexpr std::uint32_t kBlockDeltaLogMagicV2 = 0x42444c32; // BDL2
        static constexpr std::uint8_t kBlockDeltaLogVersion = 2;
        static constexpr size_t kBlockDeltaLogHeaderV2Bytes = 24;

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

        static std::uint32_t BlockDeltaLogChecksum(const char* data, size_t bytes)
        {
            std::uint32_t hash = 2166136261u;
            for (size_t i = 0; i < bytes; ++i) hash = (hash ^ static_cast<unsigned char>(data[i])) * 16777619u;
            return hash;
        }

        static bool SyncParentDirectory(const std::string& path)
        {
            auto parent = std::filesystem::path(path).parent_path();
            if (parent.empty()) parent = ".";
            const int fd = open(parent.c_str(), O_RDONLY | O_DIRECTORY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced;
        }

        bool IsBlockDeltaEnabled() const
        {
            return m_opt != nullptr && m_opt->m_enableBlockDelta;
        }

        std::string QueryRootStoragePrefix() const
        {
            return m_opt->m_persistentBufferPath.empty() ? m_opt->m_indexDirectory : m_opt->m_persistentBufferPath;
        }

        bool RebaseQueryRootAfterBlockDelta(
            std::vector<SizeType> changedRoutes = {},
            const std::shared_ptr<UpdateCommitBatchContext>& coordinatorBatch = {})
        {
            const auto dispatchStart = ControlPlaneTelemetry::Start();
            std::function<bool(const std::vector<SizeType>&,
                               const std::shared_ptr<UpdateCommitBatchContext>&)> requester;
            { std::lock_guard<std::mutex> lock(m_queryRootCommitRequesterLock); requester = m_queryRootCommitRequester; }
            ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::rootDispatchUs, dispatchStart);
            if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
                capture != nullptr && std::strcmp(capture, "1") == 0)
                std::cerr << "GATE44_REQUESTER_ENTER thread=" << std::hash<std::thread::id>{}(std::this_thread::get_id())
                          << " changed_routes=" << changedRoutes.size() << "\n";
            const bool result = requester ? requester(changedRoutes, coordinatorBatch) : false;
            if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
                capture != nullptr && std::strcmp(capture, "1") == 0)
                std::cerr << "GATE44_REQUESTER_EXIT thread=" << std::hash<std::thread::id>{}(std::this_thread::get_id())
                          << " result=" << (result ? 1 : 0) << "\n";
            return result;
        }

        bool QueryRootWriteAdmissionOpen()
        {
            std::function<bool()> admission;
            { std::lock_guard<std::mutex> lock(m_queryRootCommitRequesterLock); admission = m_queryRootWriteAdmission; }
            return !admission || admission();
        }

        size_t LogicalBlockDeltaPostingSize(const BlockDeltaDirectory::Snapshot& snapshot,
                                            SizeType routeID)
        {
            const auto baseKey = snapshot.BaseKey(routeID);
            if (baseKey < 0 || baseKey >= m_postingSizes.GetPostingNum())
                return std::numeric_limits<size_t>::max();
            const auto baseSize = m_postingSizes.GetSize(baseKey);
            if (baseSize < 0) return std::numeric_limits<size_t>::max();
            return static_cast<size_t>(baseSize) +
                   m_blockDeltaDirectory->GetRouteStats(snapshot, routeID).deltaRecords;
        }

        bool BlockDeltaPostingCanAccept(const BlockDeltaDirectory::Snapshot& snapshot,
                                        SizeType routeID, size_t appendCount)
        {
            const auto size = LogicalBlockDeltaPostingSize(snapshot, routeID);
            const auto limit = static_cast<size_t>(m_postingSizeLimit + m_bufferSizeLimit);
            return size <= limit && appendCount <= limit - size;
        }

        static bool SplitTelemetryEnabled()
        {
            const char* configured = std::getenv("SPTAG_SPLIT_TELEMETRY");
            return configured != nullptr && std::strcmp(configured, "1") == 0;
        }

        ErrorCode SplitBlockDeltaCOW(ExtraWorkSpace* workspace, VectorIndex* sourceWriter, SizeType headID,
                                     bool reassign, bool preReassign,
                                     std::shared_ptr<VectorIndex>* writerOwner,
                                     bool forceTopologySplit = false)
        {
            if (!QueryRootWriteAdmissionOpen()) return ErrorCode::DiskIOFail;
            if (workspace == nullptr || sourceWriter == nullptr || preReassign || m_opt->m_excludehead ||
                m_blockDeltaDirectory == nullptr || db == nullptr)
                return ErrorCode::Undefined;
            Split44::Scope splitObservation(0,headID,0);
            std::lock_guard<std::recursive_mutex> topologyLock(m_blockDeltaTopologyMutationLock);
            if (!QueryRootWriteAdmissionOpen()) return ErrorCode::DiskIOFail;
            const auto roots = m_queryRoots.lock();
            if (roots == nullptr) return ErrorCode::Undefined;
            const auto root = roots->AcquireSnapshot();
            if (!root.Valid()) return ErrorCode::Undefined;
            const auto currentWriterState = root.BKTWriter();
            if (currentWriterState == nullptr || !currentWriterState->Valid()) return ErrorCode::Undefined;
            const auto currentWriter = currentWriterState->Writer();
            sourceWriter = currentWriter.get();
            RegisterIndexOwner(currentWriter);
            if (writerOwner != nullptr) *writerOwner = currentWriter;
            const auto routeID = root.RouteForHead(headID);
            const auto* sourceMetadata = root.Metadata(routeID);
            if (routeID < 0 || sourceMetadata == nullptr || !sourceWriter->ContainSample(headID))
                return ErrorCode::Success;
            Split44::event("parent_metadata",root.TopologyVersion(),routeID,sourceMetadata->vectorCount,headID);
            const bool splitTelemetryEnabled = SplitTelemetryEnabled();
            static std::atomic<std::uint64_t> splitTelemetrySequence{0};
            const auto splitAttemptID = splitTelemetryEnabled
                ? splitTelemetrySequence.fetch_add(1, std::memory_order_relaxed) + 1 : 0;
            const auto splitMonotonicUs = []() -> std::uint64_t {
                return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()).count());
            };
            const auto splitStartUs = splitTelemetryEnabled ? splitMonotonicUs() : 0;
            struct SplitTelemetryEnd
            {
                bool enabled;
                std::uint64_t attemptID;
                std::uint64_t startUs;
                std::uint64_t transactionID = 0;
                bool published = false;
                const char* result = "returned_before_publish";
                ErrorCode returnStatus = ErrorCode::Undefined;
                ErrorCode Finish(ErrorCode status)
                {
                    if (enabled)
                    {
                        returnStatus = status;
                        result = status == ErrorCode::Success ? "completed" :
                            (published ? "published_then_error" : "returned_error");
                    }
                    return status;
                }
                ~SplitTelemetryEnd()
                {
                    if (!enabled) return;
                    const auto endUs = static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now().time_since_epoch()).count());
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                 "split_telemetry,event=split_end,attempt_id=%llu,transaction=%llu,start_monotonic_us=%llu,end_monotonic_us=%llu,published=%d,status=%d,result=%s\n",
                                 static_cast<unsigned long long>(attemptID),
                                 static_cast<unsigned long long>(transactionID),
                                 static_cast<unsigned long long>(startUs),
                                 static_cast<unsigned long long>(endUs), published ? 1 : 0,
                                 static_cast<int>(returnStatus), result);
                }
            } splitTelemetry{splitTelemetryEnabled, splitAttemptID, splitStartUs};
            if (SplitTelemetryEnabled())
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "split_telemetry,event=split_begin,attempt_id=%llu,start_monotonic_us=%llu,route=%d,parent_head=%d,parent_topology=%llu,parent_generation=%llu\n",
                             static_cast<unsigned long long>(splitAttemptID),
                             static_cast<unsigned long long>(splitStartUs),
                             routeID, headID, static_cast<unsigned long long>(root.TopologyVersion()),
                             static_cast<unsigned long long>(root.HeadGeneration()));
            const auto splitFail = [&](const char* stage, long long value = 0) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "split_cow_failure stage=%s head=%lld route=%lld root_generation=%llu root_topology=%llu value=%lld\n",
                             stage, static_cast<long long>(headID), static_cast<long long>(routeID),
                             static_cast<unsigned long long>(root.HeadGeneration()),
                             static_cast<unsigned long long>(root.TopologyVersion()), value);
                return splitTelemetry.Finish(ErrorCode::Fail);
            };

            Split44::Phase parent_readPhase("parent_read_begin","parent_read_end",root.TopologyVersion(),routeID);
            std::string posting;
            auto ret = db->Get(sourceMetadata->physicalBaseKey, &posting, MaxTimeout,
                               &workspace->m_diskRequests);
            if (ret != ErrorCode::Success ||
                !m_checkSum.ValidateChecksum(posting.data(), static_cast<int>(posting.size()),
                                             sourceMetadata->checksum))
                return splitTelemetry.Finish(ErrorCode::DiskIOFail);
            posting += m_blockDeltaDirectory->ReadDeltaPayload(root.BlockDelta(), routeID);
            if (posting.empty() || posting.size() % static_cast<size_t>(m_vectorInfoSize) != 0)
                return splitTelemetry.Finish(ErrorCode::Posting_SizeError);

            auto* postingBytes = reinterpret_cast<std::uint8_t*>(posting.data());
            const auto postingVectors = static_cast<SizeType>(posting.size() / m_vectorInfoSize);
            COMMON::Dataset<ValueType> sample(postingVectors, m_opt->m_dim, sourceWriter->m_iDataBlockSize,
                                              sourceWriter->m_iDataCapacity,
                                              reinterpret_cast<ValueType*>(postingBytes), true, nullptr,
                                              m_metaDataSize, m_vectorInfoSize);
            std::vector<int> live;
            live.reserve(postingVectors);
            for (SizeType index = 0; index < postingVectors; ++index)
            {
                const auto* record = postingBytes + static_cast<size_t>(index) * m_vectorInfoSize;
                SizeType vectorID = -1;
                std::memcpy(&vectorID, record, sizeof(vectorID));
                const auto version = *(record + sizeof(vectorID));
                if (vectorID >= 0 && vectorID < m_versionMap->Count() && !m_versionMap->Deleted(vectorID) &&
                    m_versionMap->GetVersion(vectorID) == version)
                    live.push_back(static_cast<int>(index));
            }
            if (live.empty()) return splitTelemetry.Finish(ErrorCode::Posting_SizeError);
            Split44::records("parent_live",routeID,posting.data(),posting.size(),m_vectorInfoSize,live.data(),live.size());
            parent_readPhase.Finish();
            Split44::event("parent_read_result",root.TopologyVersion(),routeID,live.size(),postingVectors);
            Split44::Phase constructionPhase("construction_begin","construction_end",root.TopologyVersion(),routeID);

            splitTelemetry.transactionID = ((root.TopologyVersion() + 1) << 32) ^
                m_nextSplitTransaction.fetch_add(1, std::memory_order_relaxed);
            const auto transactionID = splitTelemetry.transactionID;
            std::vector<SizeType> childHeads;
            std::vector<SizeType> childRoutes;
            std::vector<std::string> childPostings;
            bool sameHead = false;
            std::shared_ptr<VectorIndex> candidateWriter;
            auto splitCandidate = root.ExportCandidate();

            const auto compactPosting = [&](size_t count) {
                std::string result(count * static_cast<size_t>(m_vectorInfoSize), '\0');
                for (size_t index = 0; index < count; ++index)
                    std::memcpy(result.data() + index * static_cast<size_t>(m_vectorInfoSize),
                                posting.data() + static_cast<size_t>(live[index]) * m_vectorInfoSize,
                                m_vectorInfoSize);
                return result;
            };

            if (!forceTopologySplit && !preReassign && live.size() < static_cast<size_t>(m_postingSizeLimit))
            {
                childHeads.push_back(headID);
                childRoutes.push_back(routeID);
                childPostings.emplace_back(compactPosting(live.size()));
                sameHead = true;
            }
            else
            {
                COMMON::KmeansArgs<ValueType> args(2, sample.C(), static_cast<SizeType>(live.size()), 1,
                                                   sourceWriter->GetDistCalcMethod(), sourceWriter->m_pQuantizer);
                std::shuffle(live.begin(), live.end(), std::mt19937(std::random_device()()));
                auto clusters = COMMON::KmeansClustering(sample, live, 0,
                    static_cast<SizeType>(live.size()), args, 1000, 100.0F, false, nullptr);
                if (const char* forced = std::getenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
                    forced != nullptr && std::strcmp(forced, "1") == 0)
                    clusters = 1;
                if (clusters <= 1)
                {
                    if (live.size() < 2) return splitTelemetry.Finish(ErrorCode::Key_NotFound);
                    args.counts[0] = static_cast<SizeType>(live.size() / 2);
                    args.counts[1] = static_cast<SizeType>(live.size()) - args.counts[0];
                    const auto* center = sourceWriter->GetSample(headID);
                    std::memcpy(args.centers, center, static_cast<size_t>(sample.C()) * sizeof(ValueType));
                    std::memcpy(args.centers + sample.C(), center,
                                static_cast<size_t>(sample.C()) * sizeof(ValueType));
                    clusters = 2;
                }
                if (clusters > 1)
                {
                    const auto seedDirectory = m_opt->m_indexDirectory + FolderSep + "query_root_split_seed" +
                        FolderSep + std::to_string(transactionID);
                    auto seed = std::make_shared<BKTWriterState>();
                    const auto source = std::shared_ptr<VectorIndex>(sourceWriter, [](VectorIndex*) {});
                    if (!seed->Create(source, seedDirectory)) return splitTelemetry.Finish(ErrorCode::DiskIOFail);
            candidateWriter = seed->Writer();
            RegisterIndexOwner(candidateWriter);
                    splitCandidate.translation = root.ExportCandidate().translation;

                    int first = 0;
                    for (int cluster = 0; cluster < 2; ++cluster)
                    {
                        if (args.counts[cluster] <= 0) continue;
                        std::string child(static_cast<size_t>(args.counts[cluster]) * m_vectorInfoSize, '\0');
                        for (int index = 0; index < args.counts[cluster]; ++index)
                            std::memcpy(child.data() + static_cast<size_t>(index) * m_vectorInfoSize,
                                        posting.data() + static_cast<size_t>(live[first + index]) * m_vectorInfoSize,
                                        m_vectorInfoSize);
                        first += args.counts[cluster];

                        SizeType childHead = -1;
                        if (!sameHead && sourceWriter->ComputeDistance(args.centers + cluster * args._D,
                                                                        sourceWriter->GetSample(headID)) < Epsilon)
                        {
                            childHead = headID;
                            sameHead = true;
                        }
                        else
                        {
                            int begin = 0, end = 0;
                            const auto addResult = candidateWriter->AddIndexId(args.centers + cluster * args._D, 1, m_opt->m_dim,
                                                                               begin, end);
                            const auto idxResult = addResult == ErrorCode::Success
                                ? candidateWriter->AddIndexIdx(begin, end) : addResult;
                            if (addResult != ErrorCode::Success || begin != static_cast<int>(splitCandidate.translation.size()) ||
                                idxResult != ErrorCode::Success)
                                return splitTelemetry.Finish(splitFail("candidate_writer_add", static_cast<long long>(addResult)));
                            childHead = begin;
                            splitCandidate.translation.emplace_back(MaxSize);
                        }
                        childHeads.push_back(childHead);
                        childRoutes.push_back(childHead == headID ? routeID : childHead);
                        childPostings.emplace_back(std::move(child));
                    }
                    if (childHeads.size() != 2) return splitTelemetry.Finish(splitFail("child_count", static_cast<long long>(childHeads.size())));
                    if (!sameHead && candidateWriter->DeleteIndex(headID) != ErrorCode::Success)
                        return splitTelemetry.Finish(splitFail("candidate_writer_delete", headID));

                    auto queryState = std::make_shared<BKTQueryState>();
                    auto writerState = std::make_shared<BKTWriterState>();
                    const auto queryDirectory = m_opt->m_indexDirectory + FolderSep + "query_root_bkt" + FolderSep +
                                                std::to_string(root.HeadGeneration() + 1);
                    if (!queryState->Create(candidateWriter, queryDirectory) ||
                        !writerState->Recover(queryDirectory))
                        return splitTelemetry.Finish(ErrorCode::DiskIOFail);
                    candidateWriter = writerState->Writer();
                    // Recover() produces the writer that will be published.
                    // Refresh the weak lookup too for raw-pointer callers
                    // outside this COW scan; COW itself passes the strong
                    // owner below.
                    RegisterIndexOwner(candidateWriter);
                    splitCandidate.headGeneration = root.HeadGeneration() + 1;
                    splitCandidate.headIndex = queryState->Evaluator();
                    splitCandidate.bktQueryState = std::move(queryState);
                    splitCandidate.bktWriterState = std::move(writerState);
                }
            }

            if (childHeads.empty() || childHeads.size() != childPostings.size())
                return splitTelemetry.Finish(splitFail("child_posting_mismatch", static_cast<long long>(childPostings.size())));
            constructionPhase.Finish();
            Split44::event("construction_result",root.TopologyVersion(),routeID,childPostings.size(),0);
            for(size_t observationChild=0;observationChild<childPostings.size();++observationChild){
                Split44::records("child",childRoutes[observationChild],childPostings[observationChild].data(),childPostings[observationChild].size(),m_vectorInfoSize);
                Split44::event("child",root.TopologyVersion()+1,childRoutes[observationChild],childPostings[observationChild].size()/m_vectorInfoSize,childHeads[observationChild]);
            }
            Split44::Phase artifact_writePhase("artifact_write_begin","artifact_write_end",root.TopologyVersion(),routeID);
            std::vector<SizeType> physicalKeys;
            physicalKeys.reserve(childPostings.size());
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaBaseVersionLock);
                for (size_t index = 0; index < childPostings.size(); ++index)
                {
                    const auto key = m_postingSizes.GetPostingNum();
                    if (m_postingSizes.AddBatch(1) == ErrorCode::MemoryOverFlow ||
                        m_checkSums.AddBatch(1) == ErrorCode::MemoryOverFlow)
                        return splitTelemetry.Finish(ErrorCode::MemoryOverFlow);
                    physicalKeys.push_back(key);
                }
            }
            for (size_t index = 0; index < childPostings.size(); ++index)
                if (db->StagePut(transactionID, physicalKeys[index], childPostings[index], MaxTimeout,
                                 &workspace->m_diskRequests) != ErrorCode::Success)
                {
                    db->RollbackStaged(transactionID);
                    return splitTelemetry.Finish(ErrorCode::DiskIOFail);
                }
            const auto prefix = QueryRootStoragePrefix();
            if (db->PrepareStagedPersistence(transactionID, prefix) != ErrorCode::Success)
                return splitTelemetry.Finish(ErrorCode::DiskIOFail);
            std::uint64_t artifactHash = 0;
            if (!db->GetStagedPersistenceHash(transactionID, prefix, artifactHash) || artifactHash == 0)
                return splitTelemetry.Finish(ErrorCode::DiskIOFail);

            artifact_writePhase.Finish();
            Split44::event("artifact_write_result",root.TopologyVersion(),routeID,0,0);
            splitCandidate.headRouting.erase(headID);
            splitCandidate.postingMetadata.erase(routeID);
            auto checkpoint = m_blockDeltaDirectory->ExportCheckpoint(root.BlockDelta());
            checkpoint.erase(std::remove_if(checkpoint.begin(), checkpoint.end(), [routeID](const auto& route) {
                return route.routeID == routeID;
            }), checkpoint.end());
            for (size_t index = 0; index < childHeads.size(); ++index)
            {
                const auto checksum = m_checkSum.CalcChecksum(childPostings[index].data(),
                                                               static_cast<int>(childPostings[index].size()));
                splitCandidate.headRouting[childHeads[index]] = childRoutes[index];
                splitCandidate.postingMetadata[childRoutes[index]] = {
                    physicalKeys[index],
                    static_cast<SizeType>(childPostings[index].size() / m_vectorInfoSize),
                    checksum};
                checkpoint.push_back({childRoutes[index], physicalKeys[index], {}});
            }
            BlockDeltaDirectory::Snapshot storageCandidate;
            if (!m_blockDeltaDirectory->BuildCheckpointCandidate(checkpoint, root.BlockDelta(), storageCandidate))
            {
                db->RollbackStaged(transactionID);
                db->RetireStagedPersistence(transactionID, prefix);
                return splitTelemetry.Finish(splitFail("checkpoint_candidate_stale_parent", static_cast<long long>(checkpoint.size())));
            }
            splitCandidate.topologyVersion = root.TopologyVersion() + 1;
            splitCandidate.storageTransactionID = transactionID;
            splitCandidate.storageArtifactHash = artifactHash;
            splitCandidate.blockDelta = storageCandidate;

            if (SplitTelemetryEnabled())
            {
                std::string children;
                for (size_t index = 0; index < childHeads.size(); ++index)
                {
                    if (!children.empty()) children += ";";
                    children += std::to_string(childHeads[index]) + ":" + std::to_string(childRoutes[index]) + ":" +
                        std::to_string(childPostings[index].size() / static_cast<size_t>(m_vectorInfoSize));
                }
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "split_telemetry,event=candidate_prepared,attempt_id=%llu,transaction=%llu,monotonic_us=%llu,parent_route=%d,parent_topology=%llu,candidate_topology=%llu,children=%s\n",
                             static_cast<unsigned long long>(splitAttemptID),
                             static_cast<unsigned long long>(splitTelemetry.transactionID),
                             static_cast<unsigned long long>(splitMonotonicUs()), routeID,
                             static_cast<unsigned long long>(root.TopologyVersion()),
                             static_cast<unsigned long long>(splitCandidate.topologyVersion), children.c_str());
            }

            {
                std::lock_guard<std::mutex> lock(m_pendingSplitLock);
                if (m_pendingSplit != nullptr) return splitTelemetry.Finish(splitFail("pending_split_conflict", 1));
                m_pendingSplit = std::make_unique<PendingSplitCandidate>();
                m_pendingSplit->owner = std::this_thread::get_id();
                m_pendingSplit->parentTopologyVersion = root.TopologyVersion();
                m_pendingSplit->candidate = splitCandidate;
                m_pendingSplit->checkpoint = checkpoint;
            }
            const auto publishCallStartUs = splitTelemetryEnabled ? splitMonotonicUs() : 0;
            Split44::Phase commit_and_publishPhase("commit_and_publish_begin","commit_and_publish_end",root.TopologyVersion(),routeID);
            const bool committed = RebaseQueryRootAfterBlockDelta();
            commit_and_publishPhase.Finish();
            Split44::event("commit_and_publish_result",root.TopologyVersion(),routeID,committed,0);
            const auto publishCallEndUs = splitTelemetryEnabled ? splitMonotonicUs() : 0;
            {
                std::lock_guard<std::mutex> lock(m_pendingSplitLock);
                m_pendingSplit.reset();
            }
            if (!committed)
            {
                if (splitTelemetryEnabled)
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "split_telemetry,event=publish_failed,attempt_id=%llu,transaction=%llu,publish_call_start_monotonic_us=%llu,publish_call_end_monotonic_us=%llu\n",
                                 static_cast<unsigned long long>(splitAttemptID),
                                 static_cast<unsigned long long>(splitTelemetry.transactionID),
                                 static_cast<unsigned long long>(publishCallStartUs),
                                 static_cast<unsigned long long>(publishCallEndUs));
                return splitTelemetry.Finish(ErrorCode::DiskIOFail);
            }
            if (splitTelemetryEnabled)
            {
                splitTelemetry.published = true;
                splitTelemetry.result = "published";
            }
            if (candidateWriter != nullptr && writerOwner != nullptr) *writerOwner = candidateWriter;

            if (SplitTelemetryEnabled())
            {
                const auto publishedRoots = m_queryRoots.lock();
                if (publishedRoots != nullptr)
                {
                    const auto published = publishedRoots->AcquireSnapshot();
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                 "split_telemetry,event=split_published,attempt_id=%llu,transaction=%llu,publish_call_start_monotonic_us=%llu,publish_call_end_monotonic_us=%llu,parent_route=%d,parent_topology=%llu,published_topology=%llu,published_generation=%llu\n",
                                 static_cast<unsigned long long>(splitAttemptID),
                                 static_cast<unsigned long long>(splitTelemetry.transactionID),
                                 static_cast<unsigned long long>(publishCallStartUs),
                                 static_cast<unsigned long long>(publishCallEndUs), routeID,
                                 static_cast<unsigned long long>(root.TopologyVersion()),
                                 static_cast<unsigned long long>(published.TopologyVersion()),
                                 static_cast<unsigned long long>(published.HeadGeneration()));
                }
                else
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "split_telemetry,event=split_published,attempt_id=%llu,transaction=%llu,publish_call_start_monotonic_us=%llu,publish_call_end_monotonic_us=%llu,result=missing_published_root\n",
                                 static_cast<unsigned long long>(splitAttemptID),
                                 static_cast<unsigned long long>(splitTelemetry.transactionID),
                                 static_cast<unsigned long long>(publishCallStartUs),
                                 static_cast<unsigned long long>(publishCallEndUs));
            }

            ++m_stat.m_splitNum;
            if (reassign && candidateWriter != nullptr)
                CollectReAssign(workspace, candidateWriter.get(), headID, childPostings, childHeads, sameHead,
                                candidateWriter);
            splitTelemetry.result = "completed";
            return splitTelemetry.Finish(ErrorCode::Success);
        }

        static bool HitBlockDeltaFailpoint(const char* stage)
        {
            const char* configured = std::getenv("SPTAG_BLOCK_DELTA_FAILPOINT");
            return configured != nullptr && std::strcmp(configured, stage) == 0;
        }
        static bool BlockDeltaCompactionBarrierEnabled()
        {
            const char* configured = std::getenv("SPTAG_BLOCK_DELTA_COMPACTION_BARRIER");
            return configured != nullptr && std::strcmp(configured, "1") == 0;
        }
        static bool BlockDeltaCompactionPlanBarrierEnabled()
        {
            const char* configured = std::getenv("SPTAG_BLOCK_DELTA_TEST_PLAN_BARRIER");
            return configured != nullptr && std::strcmp(configured, "1") == 0;
        }
        static bool Gate47GPrecheckEnabled()
        {
            const char* configured = std::getenv("SPTAG_GATE47G_PRECHECK");
            return configured != nullptr && std::strcmp(configured, "1") == 0;
        }
        static bool Gate47GStageDiagnosticsEnabled()
        {
            const char* configured = std::getenv("SPTAG_GATE47G_STAGE_DIAGNOSTICS");
            return configured != nullptr && std::strcmp(configured, "1") == 0;
        }
        static bool Gate47IStageHandshakeEnabled()
        {
            const char* configured = std::getenv("SPTAG_GATE47I_STAGE_HANDSHAKE");
            return configured != nullptr && std::strcmp(configured, "1") == 0;
        }

        std::vector<BlockDeltaDirectory::Record> MakeBlockDeltaRecords(const std::string& payload) const
        {
            std::vector<BlockDeltaDirectory::Record> records;
            if (m_vectorInfoSize <= 0 || payload.size() % static_cast<size_t>(m_vectorInfoSize) != 0)
                return records;
            records.reserve(payload.size() / m_vectorInfoSize);
            for (size_t offset = 0; offset < payload.size(); offset += m_vectorInfoSize)
            {
                SizeType vectorID;
                std::memcpy(&vectorID, payload.data() + offset, sizeof(vectorID));
                records.push_back({vectorID, payload.substr(offset, m_vectorInfoSize)});
            }
            return records;
        }

        static std::uint64_t ProcessWriteBytes()
        {
            std::ifstream input("/proc/self/io");
            std::string key;
            std::uint64_t value = 0;
            while (input >> key >> value)
                if (key == "write_bytes:") return value;
            return 0;
        }

        std::string MakeBlockDeltaBatchPreparePayload(
            std::uint64_t batchID, const std::vector<std::shared_ptr<BlockDeltaAppendTask>>& tasks) const
        {
            std::string payload(16, '\0');
            StoreLE64(payload.data(), batchID);
            StoreLE32(payload.data() + 8, static_cast<std::uint32_t>(tasks.size()));
            for (const auto& task : tasks)
            {
                const size_t offset = payload.size();
                payload.resize(offset + 8 + task->payload.size());
                StoreLE32(payload.data() + offset, static_cast<std::uint32_t>(task->routeID));
                StoreLE32(payload.data() + offset + 4, static_cast<std::uint32_t>(task->payload.size()));
                std::memcpy(payload.data() + offset + 8, task->payload.data(), task->payload.size());
            }
            return payload;
        }

        bool ReplayBlockDeltaBatchPrepare(const std::string& payload,
                                          std::uint64_t& batchID,
                                          std::vector<std::pair<SizeType, std::string>>& appends) const
        {
            if (payload.size() < 16) return false;
            batchID = LoadLE64(payload.data());
            const auto count = LoadLE32(payload.data() + 8);
            size_t offset = 16;
            appends.clear();
            appends.reserve(count);
            for (std::uint32_t i = 0; i < count; ++i)
            {
                if (offset + 8 > payload.size()) return false;
                const auto routeID = static_cast<SizeType>(LoadLE32(payload.data() + offset));
                const auto bytes = LoadLE32(payload.data() + offset + 4);
                offset += 8;
                if (routeID < 0 || bytes == 0 || offset + bytes > payload.size()) return false;
                appends.emplace_back(routeID, payload.substr(offset, bytes));
                offset += bytes;
            }
            return offset == payload.size();
        }

        std::string MakeBlockDeltaLogRecord(BlockDeltaLogOperation operation, SizeType routeID,
                                            const std::string& payload) const
        {
            std::array<char, kBlockDeltaLogHeaderV2Bytes> header{};
            StoreLE32(header.data(), kBlockDeltaLogMagicV2);
            header[4] = static_cast<char>(kBlockDeltaLogVersion);
            header[5] = static_cast<char>(operation);
            StoreLE32(header.data() + 8, static_cast<std::uint32_t>(routeID));
            StoreLE64(header.data() + 12, static_cast<std::uint64_t>(payload.size()));
            std::string checksumInput(header.data(), 20);
            checksumInput += payload;
            StoreLE32(header.data() + 20, BlockDeltaLogChecksum(checksumInput.data(), checksumInput.size()));
            return std::string(header.data(), header.size()) + payload;
        }

        bool WriteBlockDeltaBatchLog(BlockDeltaLogOperation operation, const std::string& payload,
                                     const char* beforeFsyncFailpoint = nullptr)
        {
            ApiStageTrace::Span logSyncObservation(9);
            const auto telemetryStart = ControlPlaneTelemetry::Start();
            std::lock_guard<std::mutex> lock(m_blockDeltaLogLock);
            if (operation == BlockDeltaLogOperation::AppendBatchPrepare && HitBlockDeltaFailpoint("append_before_write"))
                return false;
            std::ofstream output(m_blockDeltaLogPath, std::ios::binary | std::ios::app);
            if (!output.good()) return false;
            const auto record = MakeBlockDeltaLogRecord(operation, -1, payload);
            if (operation == BlockDeltaLogOperation::AppendBatchPrepare && HitBlockDeltaFailpoint("append_mid_write"))
            {
                output.write(record.data(), static_cast<std::streamsize>(record.size() / 2));
                output.flush();
                return false;
            }
            output.write(record.data(), static_cast<std::streamsize>(record.size()));
            output.flush();
            if (!output.good()) return false;
            if (beforeFsyncFailpoint != nullptr && HitBlockDeltaFailpoint(beforeFsyncFailpoint)) return false;
            const int fd = open(m_blockDeltaLogPath.c_str(), O_RDONLY);
            if (fd < 0) return false;
            const auto fsyncStart = ControlPlaneTelemetry::Start();
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            if (auto* telemetry = ControlPlaneTelemetry::Active())
            {
                telemetry->journalBytes += record.size();
                ++telemetry->journalRecords;
                ++telemetry->fileFsyncCalls;
                telemetry->fileFsyncUs += ControlPlaneTelemetry::ElapsedUs(fsyncStart);
                telemetry->journalWriteUs += ControlPlaneTelemetry::ElapsedUs(telemetryStart);
            }
            return synced && SyncParentDirectory(m_blockDeltaLogPath);
        }

        bool WriteBlockDeltaLog(BlockDeltaLogOperation operation, SizeType routeID, const std::string& payload = {})
        {
            std::lock_guard<std::mutex> lock(m_blockDeltaLogLock);
            std::ofstream output(m_blockDeltaLogPath, std::ios::binary | std::ios::app);
            if (!output.good()) return false;
            std::array<char, kBlockDeltaLogHeaderV2Bytes> header{};
            StoreLE32(header.data(), kBlockDeltaLogMagicV2);
            header[4] = static_cast<char>(kBlockDeltaLogVersion);
            header[5] = static_cast<char>(operation);
            StoreLE32(header.data() + 8, static_cast<std::uint32_t>(routeID));
            StoreLE64(header.data() + 12, static_cast<std::uint64_t>(payload.size()));
            std::string checksumInput(header.data(), 20);
            checksumInput += payload;
            StoreLE32(header.data() + 20, BlockDeltaLogChecksum(checksumInput.data(), checksumInput.size()));
            output.write(header.data(), header.size());
            if (!payload.empty()) output.write(payload.data(), payload.size());
            output.flush();
            if (!output.good()) return false;
            const int fd = open(m_blockDeltaLogPath.c_str(), O_RDONLY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced && SyncParentDirectory(m_blockDeltaLogPath);
        }

        bool WriteBlockDeltaReset(SizeType routeID, size_t recordCount, SizeType baseKey,
                                  std::uint32_t vectorCount, ChecksumType checksum)
        {
            std::array<char, 20> payload{};
            StoreLE64(payload.data(), static_cast<std::uint64_t>(recordCount));
            StoreLE32(payload.data() + sizeof(std::uint64_t), static_cast<std::uint32_t>(baseKey));
            StoreLE32(payload.data() + 12, vectorCount);
            payload[16] = static_cast<char>(checksum);
            return WriteBlockDeltaLog(BlockDeltaLogOperation::Reset, routeID,
                                      std::string(payload.data(), payload.size()));
        }

        bool WriteBlockDeltaPrepare(SizeType routeID, size_t recordCount, SizeType baseKey)
        {
            std::array<char, sizeof(std::uint64_t) + sizeof(std::uint32_t) + sizeof(std::uint32_t)> payload{};
            StoreLE64(payload.data(), static_cast<std::uint64_t>(recordCount));
            StoreLE32(payload.data() + sizeof(std::uint64_t), static_cast<std::uint32_t>(baseKey));
            return WriteBlockDeltaLog(BlockDeltaLogOperation::Prepare, routeID,
                                      std::string(payload.data(), payload.size()));
        }

        bool WriteBlockDeltaManifest(const std::string& manifestPath = {})
        {
            const std::string path = manifestPath.empty() ? m_blockDeltaManifestPath : manifestPath;
            const auto routes = m_blockDeltaDirectory->ExportCheckpoint(m_blockDeltaDirectory->AcquireSnapshot());
            std::string bytes;
            bytes.resize(12, '\0');
            StoreLE32(bytes.data(), 0x42444d32); // BDM2
            bytes[4] = 2;
            StoreLE32(bytes.data() + 8, static_cast<std::uint32_t>(routes.size()));
            for (const auto& route : routes)
            {
                const size_t offset = bytes.size();
                bytes.resize(offset + 12, '\0');
                StoreLE32(bytes.data() + offset, static_cast<std::uint32_t>(route.routeID));
                StoreLE32(bytes.data() + offset + 4, static_cast<std::uint32_t>(route.baseKey));
                StoreLE32(bytes.data() + offset + 8, static_cast<std::uint32_t>(route.deltaRecords.size()));
                for (const auto& record : route.deltaRecords)
                {
                    const size_t recordOffset = bytes.size();
                    bytes.resize(recordOffset + 4 + record.payload.size());
                    StoreLE32(bytes.data() + recordOffset, static_cast<std::uint32_t>(record.payload.size()));
                    std::memcpy(bytes.data() + recordOffset + 4, record.payload.data(), record.payload.size());
                }
            }
            const std::uint32_t checksum = BlockDeltaLogChecksum(bytes.data(), bytes.size());
            const std::string temporary = path + ".tmp";
            std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
            if (!output.good()) return false;
            output.write(bytes.data(), bytes.size());
            char checksumBytes[4];
            StoreLE32(checksumBytes, checksum);
            output.write(checksumBytes, sizeof(checksumBytes));
            output.flush();
            if (!output.good()) return false;
            const int fd = open(temporary.c_str(), O_RDONLY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced && std::rename(temporary.c_str(), path.c_str()) == 0 && SyncParentDirectory(path);
        }

        bool LoadBlockDeltaManifest()
        {
            std::ifstream input(m_blockDeltaManifestPath, std::ios::binary);
            if (!input.good()) return true;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading block-delta manifest %s\n", m_blockDeltaManifestPath.c_str());
            const std::string bytes((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
            if (bytes.size() < 16 || LoadLE32(bytes.data()) != 0x42444d32 ||
                static_cast<std::uint8_t>(bytes[4]) != 2) return false;
            const auto storedChecksum = LoadLE32(bytes.data() + bytes.size() - 4);
            if (BlockDeltaLogChecksum(bytes.data(), bytes.size() - 4) != storedChecksum) return false;
            const auto routeCount = LoadLE32(bytes.data() + 8);
            size_t offset = 12;
            std::vector<BlockDeltaDirectory::CheckpointRoute> routes;
            routes.reserve(routeCount);
            for (std::uint32_t i = 0; i < routeCount; ++i)
            {
                if (offset + 12 > bytes.size() - 4) return false;
                BlockDeltaDirectory::CheckpointRoute route;
                route.routeID = static_cast<SizeType>(LoadLE32(bytes.data() + offset));
                route.baseKey = static_cast<SizeType>(LoadLE32(bytes.data() + offset + 4));
                const auto recordCount = LoadLE32(bytes.data() + offset + 8);
                offset += 12;
                // Checkpoint saved posting sizes and checksums before its manifest.
                // Loading a manifest must validate, not mutate, those persisted datasets.
                if (route.baseKey >= m_postingSizes.GetPostingNum()) return false;
                for (std::uint32_t record = 0; record < recordCount; ++record)
                {
                    if (offset + 4 > bytes.size() - 4) return false;
                    const auto recordBytes = LoadLE32(bytes.data() + offset);
                    offset += 4;
                    if (recordBytes == 0 || offset + recordBytes > bytes.size() - 4 ||
                        recordBytes != static_cast<std::uint32_t>(m_vectorInfoSize)) return false;
                    SizeType vectorID;
                    std::memcpy(&vectorID, bytes.data() + offset, sizeof(vectorID));
                    route.deltaRecords.push_back({vectorID, bytes.substr(offset, recordBytes)});
                    offset += recordBytes;
                }
                routes.emplace_back(std::move(route));
            }
            if (offset != bytes.size() - 4) return false;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Installing block-delta manifest routes=%zu\n", routes.size());
            return m_blockDeltaDirectory->InstallCheckpoint(std::move(routes));
        }

        bool ResetBlockDeltaLog(const std::string& logPath = {})
        {
            std::lock_guard<std::mutex> lock(m_blockDeltaLogLock);
            const std::string path = logPath.empty() ? m_blockDeltaLogPath : logPath;
            const std::string temporary = path + ".tmp";
            const int fd = open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced && std::rename(temporary.c_str(), path.c_str()) == 0 && SyncParentDirectory(path);
        }

        bool ReplayBlockDeltaReset(SizeType routeID, const std::string& payload)
        {
            if (payload.size() != 20) return false;
            const auto recordCount = LoadLE64(payload.data());
            const auto baseKey = static_cast<SizeType>(LoadLE32(payload.data() + sizeof(std::uint64_t)));
            const auto vectorCount = static_cast<int>(LoadLE32(payload.data() + 12));
            const auto checksum = static_cast<ChecksumType>(static_cast<unsigned char>(payload[16]));
            while (m_postingSizes.GetPostingNum() <= baseKey)
            {
                if (m_postingSizes.AddBatch(1) == ErrorCode::MemoryOverFlow ||
                    m_checkSums.AddBatch(1) == ErrorCode::MemoryOverFlow) return false;
            }
            m_postingSizes.UpdateSize(baseKey, vectorCount);
            *m_checkSums[baseKey] = checksum;
            const auto plan = m_blockDeltaDirectory->PrepareCompactionPrefix(
                m_blockDeltaDirectory->AcquireSnapshot(), routeID, static_cast<size_t>(recordCount));
            return plan.Valid() && m_blockDeltaDirectory->CommitCompaction(plan, baseKey, 0, 0, false);
        }

        bool TruncateBlockDeltaLogTail(std::uint64_t lastGoodOffset)
        {
            const auto target = static_cast<off_t>(lastGoodOffset);
            if (target < 0 || static_cast<std::uint64_t>(target) != lastGoodOffset) return false;
            const int fd = open(m_blockDeltaLogPath.c_str(), O_WRONLY);
            if (fd < 0) return false;
            const auto original = lseek(fd, 0, SEEK_END);
            const bool truncated = original >= target && ftruncate(fd, target) == 0;
            const bool fsynced = truncated && fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            if (::u1_tail_close_fault && ::u1_tail_close_fault("block_delta")) return false;
            if (synced)
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "Truncated torn block-delta log tail from %lld to %llu bytes.\n",
                             static_cast<long long>(original),
                             static_cast<unsigned long long>(lastGoodOffset));
            return synced;
        }

        bool ReplayBlockDeltaLog()
        {
            BlockDeltaReplayInvocationCounter().fetch_add(1, std::memory_order_acq_rel);
            BlockDeltaReplayLastTornTail().store(false, std::memory_order_release);
            BlockDeltaReplayLastGoodOffset().store(0, std::memory_order_release);
            std::ifstream input(m_blockDeltaLogPath, std::ios::binary);
            if (!input.good()) return true;

            std::unordered_map<std::uint64_t, std::string> pendingAppendBatches;
            std::uint64_t lastGoodOffset = 0;
            std::uint64_t replayedRecordCount = 0;
            bool tornTail = false;
            while (true)
            {
                BlockDeltaLogHeader header;
                std::uint32_t magic = 0;
                input.read(reinterpret_cast<char*>(&magic), sizeof(magic));
                if (input.eof() && input.gcount() == 0) break;
                // A crash can leave a partial final record after the last flush.
                // Earlier malformed records remain fatal; only an EOF tail is ignored.
                if (input.gcount() != sizeof(magic))
                {
                    if (input.eof()) { tornTail = true; break; }
                    return false;
                }
                if (magic == kBlockDeltaLogMagic)
                {
                    header.magic = magic;
                    input.read(reinterpret_cast<char*>(&header) + sizeof(magic), sizeof(header) - sizeof(magic));
                    if (input.gcount() != static_cast<std::streamsize>(sizeof(header) - sizeof(magic)))
                    {
                        if (input.eof()) { tornTail = true; break; }
                        return false;
                    }
                }
                else if (magic == kBlockDeltaLogMagicV2)
                {
                    std::array<char, kBlockDeltaLogHeaderV2Bytes> raw{};
                    StoreLE32(raw.data(), magic);
                    input.read(raw.data() + sizeof(magic), raw.size() - sizeof(magic));
                    if (input.gcount() != static_cast<std::streamsize>(raw.size() - sizeof(magic)))
                    {
                        if (input.eof()) { tornTail = true; break; }
                        return false;
                    }
                    if (static_cast<std::uint8_t>(raw[4]) != kBlockDeltaLogVersion) return false;
                    header.magic = magic;
                    header.operation = static_cast<std::uint8_t>(raw[5]);
                    header.routeID = static_cast<SizeType>(LoadLE32(raw.data() + 8));
                    header.payloadBytes = LoadLE64(raw.data() + 12);
                    const auto expectedChecksum = LoadLE32(raw.data() + 20);
                    std::string payload(static_cast<size_t>(header.payloadBytes), '\0');
                    if (!payload.empty()) input.read(payload.data(), payload.size());
                    if (!payload.empty() && input.gcount() != static_cast<std::streamsize>(payload.size()))
                    {
                        if (input.eof()) { tornTail = true; break; }
                        return false;
                    }
                    std::string checksumInput(raw.data(), 20);
                    checksumInput += payload;
                    if (BlockDeltaLogChecksum(checksumInput.data(), checksumInput.size()) != expectedChecksum) return false;

                    const auto operation = static_cast<BlockDeltaLogOperation>(header.operation);
                    if (operation == BlockDeltaLogOperation::Append)
                    {
                        auto records = MakeBlockDeltaRecords(payload);
                        if (records.empty() || records.size() * static_cast<size_t>(m_vectorInfoSize) != payload.size()) return false;
                        m_blockDeltaDirectory->AppendBatch(header.routeID, std::move(records));
                    }
                    else if (operation == BlockDeltaLogOperation::AppendBatchPrepare)
                    {
                        std::uint64_t batchID = 0;
                        std::vector<std::pair<SizeType, std::string>> appends;
                        if (!ReplayBlockDeltaBatchPrepare(payload, batchID, appends) ||
                            !pendingAppendBatches.emplace(batchID, payload).second) return false;
                        if (batchID >= m_blockDeltaNextAppendBatchID)
                            m_blockDeltaNextAppendBatchID = batchID + 1;
                    }
                    else if (operation == BlockDeltaLogOperation::AppendBatchCommit)
                    {
                        if (payload.size() != sizeof(std::uint64_t)) return false;
                        const auto batchID = LoadLE64(payload.data());
                        const auto prepared = pendingAppendBatches.find(batchID);
                        if (prepared == pendingAppendBatches.end()) return false;
                        std::uint64_t decodedID = 0;
                        std::vector<std::pair<SizeType, std::string>> appends;
                        if (!ReplayBlockDeltaBatchPrepare(prepared->second, decodedID, appends) || decodedID != batchID)
                            return false;
                        std::vector<std::pair<SizeType, std::vector<BlockDeltaDirectory::Record>>> recordsByRoute;
                        recordsByRoute.reserve(appends.size());
                        for (auto& append : appends)
                        {
                            auto records = MakeBlockDeltaRecords(append.second);
                            if (records.empty() || records.size() * static_cast<size_t>(m_vectorInfoSize) != append.second.size())
                                return false;
                            recordsByRoute.emplace_back(append.first, std::move(records));
                        }
                        if (!m_blockDeltaDirectory->AppendBatches(std::move(recordsByRoute))) return false;
                        m_blockDeltaDurableAppliedBatchID.store(
                            std::max(m_blockDeltaDurableAppliedBatchID.load(std::memory_order_relaxed), batchID),
                            std::memory_order_release);
                        pendingAppendBatches.erase(prepared);
                    }
                    else if (operation == BlockDeltaLogOperation::Checkpoint) {}
                    else if (operation == BlockDeltaLogOperation::Prepare) {}
                    else if (operation == BlockDeltaLogOperation::Reset && ReplayBlockDeltaReset(header.routeID, payload)) {}
                    else return false;
                    lastGoodOffset += kBlockDeltaLogHeaderV2Bytes + header.payloadBytes;
                    ++replayedRecordCount;
                    if (replayedRecordCount == 2 && HitBlockDeltaFailpoint("replay_after_2_records"))
                    {
                        BlockDeltaReplayLastGoodOffset().store(lastGoodOffset, std::memory_order_release);
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "P4B32_REPLAY_FAILPOINT,stage=replay_after_2_records,records=%llu,last_good_offset=%llu\n",
                                     static_cast<unsigned long long>(replayedRecordCount),
                                     static_cast<unsigned long long>(lastGoodOffset));
                        return false;
                    }
                    continue;
                }
                else
                    return false;

                std::string payload(static_cast<size_t>(header.payloadBytes), '\0');
                if (!payload.empty())
                {
                    input.read(payload.data(), payload.size());
                    if (input.gcount() != static_cast<std::streamsize>(payload.size()))
                    {
                        if (input.eof()) { tornTail = true; break; }
                        return false;
                    }
                }

                const auto operation = static_cast<BlockDeltaLogOperation>(header.operation);
                if (operation == BlockDeltaLogOperation::Append)
                {
                    auto records = MakeBlockDeltaRecords(payload);
                    if (records.empty() || records.size() * static_cast<size_t>(m_vectorInfoSize) != payload.size())
                        return false;
                    m_blockDeltaDirectory->AppendBatch(header.routeID, std::move(records));
                }
                else if (operation == BlockDeltaLogOperation::Reset)
                {
                    if (payload.empty())
                    {
                        // Compatibility with the original whole-route Reset record.
                        m_blockDeltaDirectory->CommitCompaction(header.routeID, 0, 0, false);
                    }
                    else if (payload.size() == sizeof(std::uint64_t))
                    {
                        std::uint64_t recordCount = 0;
                        std::memcpy(&recordCount, payload.data(), sizeof(recordCount));
                        if (!m_blockDeltaDirectory->CommitCompactionPrefix(header.routeID,
                                                                            static_cast<size_t>(recordCount),
                                                                            0, 0, false))
                            return false;
                    }
                    else if (payload.size() == sizeof(std::uint64_t) + sizeof(SizeType))
                    {
                        if (!ReplayBlockDeltaReset(header.routeID, payload)) return false;
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (operation == BlockDeltaLogOperation::Checkpoint) {}
                else
                {
                    return false;
                }
                lastGoodOffset += sizeof(BlockDeltaLogHeader) + header.payloadBytes;
                ++replayedRecordCount;
                if (replayedRecordCount == 2 && HitBlockDeltaFailpoint("replay_after_2_records"))
                {
                    BlockDeltaReplayLastGoodOffset().store(lastGoodOffset, std::memory_order_release);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "P4B32_REPLAY_FAILPOINT,stage=replay_after_2_records,records=%llu,last_good_offset=%llu\n",
                                 static_cast<unsigned long long>(replayedRecordCount),
                                 static_cast<unsigned long long>(lastGoodOffset));
                    return false;
                }
            }
            input.close();
            BlockDeltaReplayLastTornTail().store(tornTail, std::memory_order_release);
            BlockDeltaReplayLastGoodOffset().store(lastGoodOffset, std::memory_order_release);
            return !tornTail || TruncateBlockDeltaLogTail(lastGoodOffset);
        }

        bool InitializeBlockDelta()
        {
            if (!IsBlockDeltaEnabled()) return true;
            if (m_opt->m_storage != Storage::FILEIO || m_opt->m_blockDeltaCompactionBytes <= 0)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "Block-delta requires FILEIO and a positive compaction threshold.\n");
                return false;
            }
            if (m_opt->m_blockDeltaAppendBatchRecords <= 0 || m_opt->m_blockDeltaAppendBatchBytes <= 0 ||
                m_opt->m_blockDeltaAppendBatchWaitMs < 0)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Invalid block-delta append batch configuration.\n");
                return false;
            }
            m_blockDeltaDirectory = std::make_unique<BlockDeltaDirectory>();
            m_blockDeltaLogPath = m_opt->m_indexDirectory + FolderSep + "block_delta.log";
            m_blockDeltaManifestPath = m_opt->m_indexDirectory + FolderSep + "block_delta.manifest";
            m_blockDeltaMetricsPath = m_opt->m_indexDirectory + FolderSep + "block_delta_compactions.csv";
            // A committed QueryRoot is the production recovery authority. Legacy
            // block-delta files may be checkpoint staging leftovers, so consuming
            // them first would let an uncommitted sidecar override or reject it.
            std::ifstream queryRootManifest(m_opt->m_indexDirectory + FolderSep + "query_root.manifest",
                                             std::ios::binary);
            if (!queryRootManifest.good() && (!LoadBlockDeltaManifest() || !ReplayBlockDeltaLog()))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot replay block-delta sidecar.\n");
                return false;
            }
            StartBlockDeltaAppendWorker();
            StartBlockDeltaCompactionWorker();
            return true;
        }

        ErrorCode AppendBlockDelta(SizeType routeID, const std::string& payload)
        {
            if (OnAppendWorker()) return AppendBlockDeltaBatch({{routeID, payload}});
            auto task = EnqueueBlockDeltaAppend(routeID, payload);
            if (task == nullptr) return ErrorCode::Posting_SizeError;
            return WaitBlockDeltaAppend(task);
        }

        std::shared_ptr<BlockDeltaAppendTask> EnqueueBlockDeltaAppend(SizeType routeID, const std::string& payload)
        {
            auto records = MakeBlockDeltaRecords(payload);
            if (records.empty() || records.size() * static_cast<size_t>(m_vectorInfoSize) != payload.size())
                return nullptr;
            auto task = std::make_shared<BlockDeltaAppendTask>();
            task->routeID = routeID;
            task->payload = payload;
            task->records = std::move(records);
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaAppendLock);
                if (!m_blockDeltaAppendWorkerStarted || m_blockDeltaAppendWorkerStopping ||
                    m_blockDeltaAppendQueue.size() >= kBlockDeltaAppendQueueLimit)
                    return nullptr;
                task->requestID = m_blockDeltaNextAppendRequestID++;
                task->submissionID = m_blockDeltaNextSubmissionID++;
                task->queuedAt = std::chrono::steady_clock::now();
                m_blockDeltaAppendQueue.emplace_back(task);
            }
            m_blockDeltaAppendCV.notify_one();
            return task;
        }

        ErrorCode WaitBlockDeltaAppend(const std::shared_ptr<BlockDeltaAppendTask>& task)
        {
            std::unique_lock<std::mutex> lock(task->completionLock);
            task->completionCV.wait(lock, [&task] { return task->complete; });
            return task->result;
        }

        ErrorCode AppendBlockDeltaGroup(const std::vector<std::pair<SizeType, std::string>>& appends)
        {
            return AppendBlockDeltaBatch(appends);
        }

        // The caller may submit many logical updates at once. Enqueue them atomically so the
        // single durable worker can form a real group-commit batch before any caller waits.
        ErrorCode AppendBlockDeltaBatch(
            const std::vector<std::pair<SizeType, std::string>>& appends,
            const std::shared_ptr<UpdateCommitBatchContext>& coordinatorBatch = {})
        {
            ApiStageTrace::Span submitWaitObservation(7);
            if (appends.empty()) return ErrorCode::Success;
            std::vector<SizeType> routes;
            routes.reserve(appends.size());
            for (const auto& append : appends) routes.push_back(append.first);
            std::sort(routes.begin(), routes.end());
            routes.erase(std::unique(routes.begin(), routes.end()), routes.end());
            if (coordinatorBatch != nullptr)
            {
                CoordinatorLateRouteCapCheckCounter().fetch_add(1, std::memory_order_acq_rel);
                // Use the coordinator's immutable batch snapshot so early admission,
                // seal accounting and this exact-route defense share one cap source.
                if (routes.size() > coordinatorBatch->maxTouchedRoutes)
                {
                    CoordinatorLateRouteCapRejectionCounter().fetch_add(1, std::memory_order_acq_rel);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "U1_LATE_ROUTE_CAP_REJECTION,updates=%llu,exact_routes=%llu,cap=%llu; "
                                 "transactional version/metadata rollback is required.\n",
                                 static_cast<unsigned long long>(coordinatorBatch->updateCount),
                                 static_cast<unsigned long long>(routes.size()),
                                 static_cast<unsigned long long>(coordinatorBatch->maxTouchedRoutes));
                    return ErrorCode::RequestTooLarge;
                }
            }
            if (coordinatorBatch != nullptr) coordinatorBatch->touchedRoutes = routes.size();
            // Callers keep their original stripe protection. The actual worker
            // must not wait for those callers; its T serializes directory writes.
            auto locks = OnAppendWorker() ? decltype(m_rwLocks.LockExclusiveStripes(routes)){}
                                          : m_rwLocks.LockExclusiveStripes(routes);

            std::vector<std::shared_ptr<BlockDeltaAppendTask>> tasks;
            tasks.reserve(appends.size());
            for (const auto& append : appends)
            {
                auto records = MakeBlockDeltaRecords(append.second);
                if (records.empty() || records.size() * static_cast<size_t>(m_vectorInfoSize) != append.second.size())
                    return ErrorCode::Posting_SizeError;
                auto task = std::make_shared<BlockDeltaAppendTask>();
                task->routeID = append.first;
                task->payload = append.second;
                task->records = std::move(records);
                tasks.emplace_back(std::move(task));
            }
            std::unordered_map<SizeType, size_t> pendingRecords;
            for (const auto& task : tasks) pendingRecords[task->routeID] += task->records.size();
            const auto snapshot = m_blockDeltaDirectory->AcquireSnapshot();
            for (const auto& pending : pendingRecords)
                if (!BlockDeltaPostingCanAccept(snapshot, pending.first, pending.second))
                    return ErrorCode::Posting_SizeError;
            if (OnAppendWorker()) {
                std::unique_lock<std::mutex> ids(m_blockDeltaAppendLock);
                const auto submissionID = m_blockDeltaNextSubmissionID++;
                for (const auto& task : tasks) {
                    task->requestID = m_blockDeltaNextAppendRequestID++;
                    task->submissionID = submissionID;
                    task->coordinatorBatch = coordinatorBatch;
                    task->atomicSubmission = coordinatorBatch != nullptr;
                    task->queuedAt = std::chrono::steady_clock::now();
                }
                ids.unlock();
                const auto result = CommitBlockDeltaAppendBatch(tasks);
                if (result != ErrorCode::Success) return result;
                for (const auto& append : appends)
                    if (m_blockDeltaDirectory->NeedsCompaction(m_blockDeltaDirectory->AcquireSnapshot(),
                            append.first, m_opt->m_blockDeltaCompactionBytes))
                        ScheduleBlockDeltaCompaction(append.first);
                return result;
            }
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaAppendLock);
                if (!m_blockDeltaAppendWorkerStarted || m_blockDeltaAppendWorkerStopping ||
                    tasks.size() > kBlockDeltaAppendQueueLimit - m_blockDeltaAppendQueue.size())
                    return ErrorCode::DiskIOFail;
                const auto submissionID = m_blockDeltaNextSubmissionID++;
                for (const auto& task : tasks)
                {
                    task->requestID = m_blockDeltaNextAppendRequestID++;
                    task->submissionID = submissionID;
                    task->coordinatorBatch = coordinatorBatch;
                    task->atomicSubmission = coordinatorBatch != nullptr;
                    task->queuedAt = std::chrono::steady_clock::now();
                    m_blockDeltaAppendQueue.emplace_back(task);
                }
            }
            m_blockDeltaAppendCV.notify_one();
            for (const auto& task : tasks)
            {
                const auto result = WaitBlockDeltaAppend(task);
                if (result != ErrorCode::Success) return result;
            }
            for (const auto& append : appends)
            {
                if (m_blockDeltaDirectory->NeedsCompaction(m_blockDeltaDirectory->AcquireSnapshot(), append.first,
                                                           m_opt->m_blockDeltaCompactionBytes))
                    ScheduleBlockDeltaCompaction(append.first);
            }
            return ErrorCode::Success;
        }

        void CompleteBlockDeltaAppendTasks(const std::vector<std::shared_ptr<BlockDeltaAppendTask>>& tasks,
                                           ErrorCode result)
        {
            for (const auto& task : tasks)
            {
                std::lock_guard<std::mutex> lock(task->completionLock);
                task->result = result;
                task->complete = true;
                task->completionCV.notify_one();
            }
        }

        ErrorCode CommitBlockDeltaAppendBatch(const std::vector<std::shared_ptr<BlockDeltaAppendTask>>& tasks)
        {
            const auto observationBatch=tasks.empty()?nullptr:tasks.front()->coordinatorBatch;
            ApiStageTrace::Context observationContext(observationBatch&&!observationBatch->requests.empty()?observationBatch->requests.front().requestID:0,observationBatch?observationBatch->batchID:0);ApiStageTrace::Span observation(8);
            const auto controlPlaneStart = ControlPlaneTelemetry::Start();
            if (!QueryRootWriteAdmissionOpen()) return ErrorCode::DiskIOFail;
            std::lock_guard<std::recursive_mutex> topologyLock(m_blockDeltaTopologyMutationLock);
            if (!QueryRootWriteAdmissionOpen()) return ErrorCode::DiskIOFail;
            // A caller's optimistic check may precede a deferred transaction.
            // Validate again under T before writing either durable batch record.
            std::unordered_map<SizeType, size_t> pendingRecords;
            for (const auto& task : tasks) pendingRecords[task->routeID] += task->records.size();
            const auto guardedSnapshot = m_blockDeltaDirectory->AcquireSnapshot();
            for (const auto& pending : pendingRecords)
                if (!BlockDeltaPostingCanAccept(guardedSnapshot, pending.first, pending.second))
                    return ErrorCode::Posting_SizeError;
            const auto writeBefore = ProcessWriteBytes();
            const auto batchID = m_blockDeltaNextAppendBatchID++;
            if (auto* telemetry = ControlPlaneTelemetry::Active()) telemetry->batchID = batchID;
            const auto preparePayload = MakeBlockDeltaBatchPreparePayload(batchID, tasks);
            size_t records = 0;
            size_t payloadBytes = 0;
            for (const auto& task : tasks)
            {
                records += task->records.size();
                payloadBytes += task->payload.size();
            }
            BlockDeltaDirectory::AppendBatchEvent event;
            event.batchID = batchID;
            event.firstRequestID = tasks.front()->requestID;
            event.lastRequestID = tasks.back()->requestID;
            event.records = records;
            event.payloadBytes = payloadBytes;
            if (!WriteBlockDeltaBatchLog(BlockDeltaLogOperation::AppendBatchPrepare, preparePayload,
                                         "append_before_prepare_fsync"))
            {
                const auto writeAfter = ProcessWriteBytes();
                event.processWriteBytes = writeAfter >= writeBefore ? writeAfter - writeBefore : 0;
                m_blockDeltaDirectory->RecordAppendBatch(std::move(event));
                return ErrorCode::DiskIOFail;
            }
            std::string commitPayload(sizeof(std::uint64_t), '\0');
            StoreLE64(commitPayload.data(), batchID);
            if (!WriteBlockDeltaBatchLog(BlockDeltaLogOperation::AppendBatchCommit, commitPayload))
            {
                const auto writeAfter = ProcessWriteBytes();
                event.fsyncs = 1;
                event.processWriteBytes = writeAfter >= writeBefore ? writeAfter - writeBefore : 0;
                m_blockDeltaDirectory->RecordAppendBatch(std::move(event));
                return ErrorCode::DiskIOFail;
            }
            const auto writeAfter = ProcessWriteBytes();
            const auto writeDelta = writeAfter >= writeBefore ? writeAfter - writeBefore : 0;
            event.fsyncs = 2;
            event.processWriteBytes = writeDelta;
            event.committed = true;
            // A crash here is deliberately recovered as a confirmed batch, before callers see success.
            if (HitBlockDeltaFailpoint("append_after_commit_fsync"))
            {
                m_blockDeltaDirectory->RecordAppendBatch(std::move(event));
                return ErrorCode::DiskIOFail;
            }
            std::vector<std::pair<SizeType, std::vector<BlockDeltaDirectory::Record>>> appends;
            appends.reserve(tasks.size());
            for (const auto& task : tasks) appends.emplace_back(task->routeID, task->records);
            const auto appendOldEpoch = m_blockDeltaDirectory->AcquireSnapshot().Epoch();
            bool appendApplied;
            {
                ApiStageTrace::Span directoryApplyObservation(22);
                appendApplied = m_blockDeltaDirectory->AppendBatches(std::move(appends));
                directoryApplyObservation.Status(appendApplied ? 0 : 1);
            }
            if (!appendApplied)
            {
                m_blockDeltaDirectory->RecordAppendBatch(std::move(event));
                return ErrorCode::Fail;
            }
            const auto appendNewEpoch = m_blockDeltaDirectory->AcquireSnapshot().Epoch();
            if (const char* enabled = std::getenv("SPTAG_EPOCH_CORRELATION"); enabled != nullptr && std::strcmp(enabled, "1") == 0)
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "epoch_correlation,seq=%llu,op=append_publish,thread=%zu,source=request,batch=%llu,transaction=0,route=%lld,captured_epoch=0,old_epoch=%llu,new_epoch=%llu,result=success\n",
                             static_cast<unsigned long long>(m_epochCorrelationSequence.fetch_add(1) + 1),
                             std::hash<std::thread::id>{}(std::this_thread::get_id()),
                             static_cast<unsigned long long>(batchID), static_cast<long long>(tasks.front()->routeID),
                             static_cast<unsigned long long>(appendOldEpoch), static_cast<unsigned long long>(appendNewEpoch));
            // Only an applied durable batch can be represented by the candidate
            // exported by RebaseQueryRootAfterBlockDelta below.
            m_blockDeltaDurableAppliedBatchID.store(batchID, std::memory_order_release);
            std::vector<SizeType> changedRoutes;
            changedRoutes.reserve(tasks.size());
            for (const auto& task : tasks) changedRoutes.push_back(task->routeID);
            ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::blockDeltaUs, controlPlaneStart);
            if (!RebaseQueryRootAfterBlockDelta(std::move(changedRoutes), tasks.front()->coordinatorBatch))
            {
                m_blockDeltaDirectory->RecordAppendBatch(std::move(event));
                return ErrorCode::DiskIOFail;
            }
            const auto bookkeepingStart = ControlPlaneTelemetry::Start();
            m_blockDeltaDirectory->RecordAppendBatch(std::move(event));
            ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::blockDeltaUs, bookkeepingStart);
            return ErrorCode::Success;
        }

        void StartBlockDeltaAppendWorker()
        {
            std::lock_guard<std::mutex> lock(m_blockDeltaAppendLock);
            if (m_blockDeltaAppendWorkerStarted) return;
            m_blockDeltaAppendWorkerStarted = true;
            m_blockDeltaAppendWorkerStopping = false;
            m_blockDeltaAppendWorker = std::thread([this] { BlockDeltaAppendWorkerLoop(); });
        }

        void StopBlockDeltaAppendWorker()
        {
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaAppendLock);
                if (!m_blockDeltaAppendWorkerStarted) return;
                m_blockDeltaAppendWorkerStopping = true;
            }
            m_blockDeltaAppendCV.notify_all();
            if (m_blockDeltaAppendWorker.joinable()) m_blockDeltaAppendWorker.join();
            std::lock_guard<std::mutex> lock(m_blockDeltaAppendLock);
            m_blockDeltaAppendWorkerStarted = false;
            m_blockDeltaAppendWorkerActive = false;
        }

        void BlockDeltaAppendWorkerLoop()
        {
            std::unique_lock<std::mutex> lock(m_blockDeltaAppendLock);
            while (true)
            {
                m_blockDeltaAppendCV.wait(lock, [this] {
                    return m_blockDeltaAppendWorkerStopping || !m_blockDeltaAppendQueue.empty();
                });
                if (m_blockDeltaAppendQueue.empty() && m_blockDeltaAppendWorkerStopping) break;

                if (m_blockDeltaAppendQueue.front()->deferred) {
                    auto task = m_blockDeltaAppendQueue.front();
                    m_blockDeltaAppendQueue.pop_front();
                    m_blockDeltaDeferredQueuedRecords -= task->deferredRecordBudget;
                    m_blockDeltaAppendWorkerActive = true;
                    lock.unlock();
                    ErrorCode result = ErrorCode::DiskIOFail;
                    try {
                        ObserveAppendAdmission("before_pre_check", task->coordinatorBatch);
                        if (!QueryRootWriteAdmissionOpen()) {
                            ObserveAppendAdmission("reject_pre", task->coordinatorBatch);
                        } else {
                            ObserveAppendAdmission("before_topology_lock", task->coordinatorBatch);
                            std::lock_guard<std::recursive_mutex> topology(m_blockDeltaTopologyMutationLock);
                            ObserveAppendAdmission("topology_acquired", task->coordinatorBatch);
                            if (!QueryRootWriteAdmissionOpen()) {
                                ObserveAppendAdmission("reject_post", task->coordinatorBatch);
                            } else {
                                // C admission is authoritative; these T checks are
                                // only early rejection optimizations.
                                struct WorkerScope {
                                    ExtraDynamicSearcher<ValueType>* previous;
                                    WorkerScope(ExtraDynamicSearcher<ValueType>* owner)
                                        : previous(s_appendTransactionWorker) { s_appendTransactionWorker = owner; }
                                    ~WorkerScope() { s_appendTransactionWorker = previous; }
                                } scope(this);
                                result = task->deferred();
                            }
                        }
                    } catch (...) { task->deferredException = std::current_exception(); }
                    CompleteBlockDeltaAppendTasks({task}, result);
                    lock.lock();
                    m_blockDeltaAppendWorkerActive = false;
                    m_blockDeltaAppendCV.notify_all();
                    continue;
                }
                std::vector<std::shared_ptr<BlockDeltaAppendTask>> tasks;
                size_t records = 0, bytes = 0;
                const bool fixedSubmissionProbe = [] {
                    const char* configured = std::getenv("SPTAG_P1_FIXED_BATCH_PROBE");
                    return configured != nullptr && std::strcmp(configured, "1") == 0;
                }();
                const auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(std::max(0, m_opt->m_blockDeltaAppendBatchWaitMs));
                while (true)
                {
                    while (!m_blockDeltaAppendQueue.empty())
                    {
                        const auto& next = m_blockDeltaAppendQueue.front();
                        if (next->deferred) break;
                        const bool atomicSubmission = !tasks.empty() && tasks.front()->atomicSubmission;
                        if (!tasks.empty() &&
                            (atomicSubmission || next->atomicSubmission) &&
                            (next->submissionID != tasks.front()->submissionID ||
                             next->atomicSubmission != atomicSubmission))
                            break;
                        if (fixedSubmissionProbe && !tasks.empty() &&
                            next->submissionID != tasks.front()->submissionID)
                            break;
                        const size_t nextRecords = next->records.size();
                        const size_t nextBytes = next->payload.size();
                        if (!fixedSubmissionProbe && !atomicSubmission && !tasks.empty() &&
                            (records + nextRecords > static_cast<size_t>(m_opt->m_blockDeltaAppendBatchRecords) ||
                             bytes + nextBytes > static_cast<size_t>(m_opt->m_blockDeltaAppendBatchBytes)))
                            break;
                        records += nextRecords;
                        bytes += nextBytes;
                        tasks.emplace_back(next);
                        m_blockDeltaAppendQueue.pop_front();
                    }
                    // AppendBlockDeltaBatch enqueues one complete submission while
                    // holding m_blockDeltaAppendLock. Probe mode therefore has an
                    // exact, race-free group boundary without changing production.
                    if ((fixedSubmissionProbe || (!tasks.empty() && tasks.front()->atomicSubmission)) &&
                        !tasks.empty() &&
                        (m_blockDeltaAppendQueue.empty() ||
                         m_blockDeltaAppendQueue.front()->submissionID != tasks.front()->submissionID)) break;
                    if (!tasks.empty() &&
                        (records >= static_cast<size_t>(m_opt->m_blockDeltaAppendBatchRecords) ||
                         bytes >= static_cast<size_t>(m_opt->m_blockDeltaAppendBatchBytes) ||
                         m_blockDeltaAppendWorkerStopping || std::chrono::steady_clock::now() >= deadline))
                        break;
                    if (std::chrono::steady_clock::now() >= deadline) break;
                    m_blockDeltaAppendCV.wait_until(lock, deadline);
                }
                m_blockDeltaAppendWorkerActive = true;
                lock.unlock();
                auto observationBatch=tasks.empty()?nullptr:tasks.front()->coordinatorBatch;
                ApiStageTrace::Context observationContext(observationBatch&&!observationBatch->requests.empty()?observationBatch->requests.front().requestID:0,observationBatch?observationBatch->batchID:0);
                ControlPlaneTelemetry::Scope telemetry(ControlPlaneTelemetry::Kind::Append);
                const auto profilerSetupStart = ControlPlaneTelemetry::Start();
                if (auto* record = telemetry.Get())
                {
                    record->taskCount = tasks.size();
                    record->recordCount = records;
                    // Diagnostic mode reads available O(1) context counts; no extra route/record walk.
                    record->updateCount = observationBatch?observationBatch->updateCount:0;
                    record->touchedRoutes = observationBatch?observationBatch->touchedRoutes:0;
                    if (!tasks.empty() && tasks.front()->coordinatorBatch != nullptr)
                    {
                        const auto& batch = *tasks.front()->coordinatorBatch;
                        record->coordinatorRequests = batch.requests.size();
                        record->coordinatorPayloadBytes = batch.payloadBytes;
                        record->coordinatorSealReason = static_cast<std::uint64_t>(batch.sealReason);
                        const auto updateFill = batch.maxBatchUpdates == 0 ? 0 :
                            batch.updateCount * 1000000ULL / batch.maxBatchUpdates;
                        const auto byteFill = batch.maxBatchBytes == 0 ? 0 :
                            batch.payloadBytes * 1000000ULL / batch.maxBatchBytes;
                        const auto routeFill = batch.maxTouchedRoutes == 0 ? 0 :
                            batch.touchedRoutes * 1000000ULL / batch.maxTouchedRoutes;
                        record->coordinatorFillPpm = std::max({updateFill, byteFill, routeFill});
                        record->queueWaitUs = std::max(record->queueWaitUs,
                                                       batch.coordinatorQueueWaitUs);
                    }
                }
                ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::profilerSetupUs, profilerSetupStart);
                const auto result = CommitBlockDeltaAppendBatch(tasks);
                const auto ackStart = ControlPlaneTelemetry::Start();
                if (auto* record = telemetry.Get())
                {
                    auto accepted = tasks.front()->queuedAt;
                    for (const auto& task : tasks) accepted = std::min(accepted, task->queuedAt);
                    record->durableLatencyUs = static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - accepted).count());
                }
                CompleteBlockDeltaAppendTasks(tasks, result);
                if (auto* record = telemetry.Get(); record != nullptr && !tasks.empty() &&
                    tasks.front()->coordinatorBatch != nullptr)
                {
                    const auto accepted = tasks.front()->coordinatorBatch->firstAcceptedAt;
                    record->clientLatencyUs = static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - accepted).count());
                }
                lock.lock();
                m_blockDeltaAppendWorkerActive = false;
                m_blockDeltaAppendCV.notify_all();
                ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::ackUs, ackStart);
                telemetry.Success(result == ErrorCode::Success);
            }
        }

        void ScheduleBlockDeltaCompaction(SizeType routeID)
        {
            const char* disabled = std::getenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION");
            if (disabled != nullptr && std::strcmp(disabled, "1") == 0) return;
            std::lock_guard<std::mutex> lock(m_blockDeltaCompactionLock);
            if (!m_blockDeltaCompactionRoutes.insert(routeID).second) return;
            if (!m_blockDeltaCompactionWorkerStarted || m_blockDeltaCompactionWorkerStopping ||
                m_blockDeltaCompactionQueue.size() >= kBlockDeltaCompactionQueueLimit)
            {
                m_blockDeltaCompactionRoutes.erase(routeID);
                m_blockDeltaDirectory->RecordCompactionJob(false);
                return;
            }
            const auto now = std::chrono::steady_clock::now();
            EnqueueBlockDeltaCompactionTask({routeID, 0, now, now});
            m_blockDeltaDirectory->RecordCompactionQueueDepth(m_blockDeltaCompactionQueue.size());
            m_blockDeltaDirectory->RecordCompactionJob(true);
            m_blockDeltaCompactionCV.notify_one();
        }

        bool ReclaimRetiredBlockDeltaBases()
        {
            // The manifest and empty tail have already been fsync'd by Checkpoint. Until then a
            // historical Publish record may still need an old base during recovery.
            const auto keys = m_blockDeltaDirectory->GetReclaimableBaseKeys();
            for (const auto key : keys)
            {
                const auto result = m_blockDeltaDirectory->ReclaimPhysicalBase(key, [this](SizeType base) {
                    const auto rc = db->Delete(base);
                    return rc == ErrorCode::Success || rc == ErrorCode::Key_NotFound;
                });
                if (result == BlockDeltaDirectory::ReclaimResult::Failed)
                {
                    m_blockDeltaDirectory->RecordReclaimResult(false);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Block-delta failed to reclaim retired base key=%d.\n", key);
                    return false;
                }
                if (result == BlockDeltaDirectory::ReclaimResult::Reclaimed)
                    m_blockDeltaDirectory->RecordReclaimResult(true);
            }
            return true;
        }

        void StartBlockDeltaCompactionWorker()
        {
            if (!IsBlockDeltaEnabled()) return;
            std::lock_guard<std::mutex> lock(m_blockDeltaCompactionLock);
            if (m_blockDeltaCompactionWorkerStarted) return;
            m_blockDeltaCompactionWorkerStarted = true;
            m_blockDeltaCompactionWorkerStopping = false;
            m_blockDeltaCompactionWorker = std::thread([this] { BlockDeltaCompactionWorkerLoop(); });
        }

        void EnqueueBlockDeltaCompactionTask(BlockDeltaCompactionTask task)
        {
            const auto position = std::upper_bound(
                m_blockDeltaCompactionQueue.begin(), m_blockDeltaCompactionQueue.end(), task.readyAt,
                [](const std::chrono::steady_clock::time_point& readyAt, const BlockDeltaCompactionTask& other) {
                    return readyAt < other.readyAt;
                });
            m_blockDeltaCompactionQueue.insert(position, std::move(task));
        }

        void StopBlockDeltaCompactionWorker()
        {
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaCompactionLock);
                if (!m_blockDeltaCompactionWorkerStarted) return;
                m_blockDeltaCompactionWorkerStopping = true;
                m_blockDeltaCompactionCV.notify_all();
            }
            if (m_blockDeltaCompactionWorker.joinable()) m_blockDeltaCompactionWorker.join();
            std::lock_guard<std::mutex> lock(m_blockDeltaCompactionLock);
            m_blockDeltaCompactionWorkerStarted = false;
            m_blockDeltaCompactionWorkerActive = false;
        }

        void BlockDeltaCompactionWorkerLoop()
        {
            ExtraWorkSpace workSpace;
            InitWorkSpace(&workSpace);
            std::unique_lock<std::mutex> lock(m_blockDeltaCompactionLock);
            while (true)
            {
                m_blockDeltaCompactionCV.wait(lock, [this] {
                    return m_blockDeltaCompactionWorkerStopping || !m_blockDeltaCompactionQueue.empty();
                });
                if (m_blockDeltaCompactionWorkerStopping) break;

                const auto readyAt = m_blockDeltaCompactionQueue.front().readyAt;
                if (readyAt > std::chrono::steady_clock::now())
                {
                    m_blockDeltaCompactionCV.wait_until(lock, readyAt);
                    continue;
                }

                auto task = m_blockDeltaCompactionQueue.front();
                m_blockDeltaCompactionQueue.pop_front();
                m_blockDeltaDirectory->RecordCompactionQueueDepth(m_blockDeltaCompactionQueue.size());
                m_blockDeltaCompactionWorkerActive = true;
                const auto executionBegin = std::chrono::steady_clock::now();
                const auto queueWaitUs = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                    executionBegin - task.queuedAt).count());
                lock.unlock();
                bool retryable = true;
                const ErrorCode result = CompactBlockDelta(task.routeID, &workSpace, &retryable, queueWaitUs);
                const auto executionUs = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - executionBegin).count());
                lock.lock();
                m_blockDeltaCompactionWorkerActive = false;
                m_blockDeltaDirectory->RecordCompactionTiming(queueWaitUs, executionUs);

                if (result == ErrorCode::Success)
                {
                    m_blockDeltaCompactionRoutes.erase(task.routeID);
                }
                else
                {
                    m_blockDeltaDirectory->RecordCompactionFailure();
                    if (result == ErrorCode::Fail && retryable && !m_blockDeltaCompactionWorkerStopping &&
                        task.attempts < kBlockDeltaCompactionMaxRetries)
                    {
                        ++task.attempts;
                        task.queuedAt = std::chrono::steady_clock::now();
                        task.readyAt = task.queuedAt +
                            std::chrono::milliseconds(kBlockDeltaCompactionRetryBaseMs << (task.attempts - 1));
                        EnqueueBlockDeltaCompactionTask(task);
                        m_blockDeltaDirectory->RecordCompactionQueueDepth(m_blockDeltaCompactionQueue.size());
                    }
                    else
                    {
                        m_blockDeltaCompactionRoutes.erase(task.routeID);
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "async_status_failure source=BlockDeltaCompactionWorker stage=CompactBlockDelta code=%d worker=block_delta_compaction_worker operation_id=%lld attempts=%u\n",
                                     static_cast<int>(result), static_cast<long long>(task.routeID), task.attempts);
                        m_asyncStatus = result;
                    }
                }
                m_blockDeltaCompactionCV.notify_all();
            }
            m_blockDeltaCompactionWorkerActive = false;
            m_blockDeltaCompactionCV.notify_all();
        }

        ErrorCode CompactBlockDelta(SizeType routeID, ExtraWorkSpace* workSpace, bool* retryable = nullptr,
                                    std::uint64_t queueWaitUs = 0, bool serializedFallback = false)
        {
            if (Gate47IStageHandshakeEnabled())
                m_blockDeltaCompactionStage.store(0, std::memory_order_release);
            const auto gate47GStage = [&](const char* stage, const BlockDeltaDirectory::CompactionPlan* plan = nullptr,
                                          std::uint64_t transactionID = 0) {
                if (Gate47IStageHandshakeEnabled())
                {
                    int completedStage = 0;
                    if (std::strcmp(stage, "prepare_compaction_entered") == 0) completedStage = 1;
                    else if (std::strcmp(stage, "plan_selected") == 0) completedStage = 2;
                    else if (std::strcmp(stage, "prepared_intent_durable") == 0) completedStage = 3;
                    else if (std::strcmp(stage, "reset_durable") == 0) completedStage = 4;
                    else if (std::strcmp(stage, "post_reset_barrier_entered") == 0) completedStage = 5;
                    if (completedStage != 0)
                        m_blockDeltaCompactionStage.store(completedStage, std::memory_order_release);
                }
                if (!Gate47GStageDiagnosticsEnabled()) return;
                std::cerr << "GATE47G_STAGE stage=" << stage << " route=" << routeID;
                if (plan != nullptr)
                    std::cerr << " first_sequence=" << plan->firstSequence
                              << " last_sequence=" << plan->lastSequence
                              << " record_count=" << plan->recordCount;
                if (transactionID != 0) std::cerr << " transaction_id=" << transactionID;
                std::cerr << std::endl;
            };
            if (!QueryRootWriteAdmissionOpen()) return ErrorCode::DiskIOFail;
            if (!QueryRootWriteAdmissionOpen()) return ErrorCode::DiskIOFail;
            if (retryable != nullptr) *retryable = true;
            auto snapshot = m_blockDeltaDirectory->AcquireSnapshot();
            const auto transactionID = ((snapshot.Epoch() + 1) << 32) ^
                m_nextSplitTransaction.fetch_add(1, std::memory_order_relaxed);
            if (const char* enabled = std::getenv("SPTAG_EPOCH_CORRELATION"); enabled != nullptr && std::strcmp(enabled, "1") == 0)
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "epoch_correlation,seq=%llu,op=compaction_capture,thread=%zu,source=compaction, batch=0,transaction=%llu,route=%lld,captured_epoch=%llu,old_epoch=%llu,new_epoch=%llu,result=prepared\n",
                             static_cast<unsigned long long>(m_epochCorrelationSequence.fetch_add(1) + 1),
                             std::hash<std::thread::id>{}(std::this_thread::get_id()),
                             static_cast<unsigned long long>(transactionID), static_cast<long long>(routeID),
                             static_cast<unsigned long long>(snapshot.Epoch()), static_cast<unsigned long long>(snapshot.Epoch()),
                             static_cast<unsigned long long>(snapshot.Epoch()));
            gate47GStage("prepare_compaction_entered");
            auto plan = m_blockDeltaDirectory->PrepareCompaction(snapshot, routeID);
            if (!plan.Valid()) return ErrorCode::Success;
            gate47GStage("plan_selected", &plan);
            // Test-only, default-off scheduling point. It is after the immutable plan capture,
            // before any compaction I/O, and deliberately before the topology lock.
            if (BlockDeltaCompactionPlanBarrierEnabled() &&
                m_blockDeltaCompactionPlanBarrierTickets.fetch_add(1, std::memory_order_relaxed) == 0)
            {
                m_blockDeltaCompactionPlanBarrierEntered.store(true, std::memory_order_release);
                while (BlockDeltaCompactionPlanBarrierEnabled()) std::this_thread::yield();
                m_blockDeltaCompactionPlanBarrierEntered.store(false, std::memory_order_release);
            }

            auto begin = std::chrono::steady_clock::now();
            const SizeType previousBaseKey = snapshot.BaseKey(routeID);
            std::string base;
            ErrorCode ret = db->Get(previousBaseKey, &base, MaxTimeout, &(workSpace->m_diskRequests));
            if (ret != ErrorCode::Success ||
                !m_checkSum.ValidateChecksum(base.data(), static_cast<int>(base.size()), *m_checkSums[previousBaseKey]))
                return ErrorCode::DiskIOFail;

            const std::uint64_t bytesRead = base.size() + plan.bytes;
            base.append(plan.payload);
            SizeType newBaseKey;
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaBaseVersionLock);
                newBaseKey = m_postingSizes.GetPostingNum();
                if (m_postingSizes.AddBatch(1) == ErrorCode::MemoryOverFlow ||
                    m_checkSums.AddBatch(1) == ErrorCode::MemoryOverFlow)
                    return ErrorCode::MemoryOverFlow;
            }
            if (!WriteBlockDeltaPrepare(routeID, plan.recordCount, newBaseKey)) return ErrorCode::DiskIOFail;
            if (HitBlockDeltaFailpoint("after_prepare")) return ErrorCode::DiskIOFail;
            if ((ret = db->StagePut(transactionID, newBaseKey, base, MaxTimeout,
                                    &workSpace->m_diskRequests)) != ErrorCode::Success)
                return ret;
            m_postingSizes.UpdateSize(newBaseKey, static_cast<int>(base.size() / m_vectorInfoSize));
            const auto newChecksum = m_checkSum.CalcChecksum(base.data(), static_cast<int>(base.size()));
            *m_checkSums[newBaseKey] = newChecksum;
            if (HitBlockDeltaFailpoint("after_put")) return ErrorCode::DiskIOFail;
            const auto prefix = QueryRootStoragePrefix();
            if (db->PrepareStagedPersistence(transactionID, prefix) != ErrorCode::Success)
                return ErrorCode::DiskIOFail;
            std::uint64_t artifactHash = 0;
            if (!db->GetStagedPersistenceHash(transactionID, prefix, artifactHash) || artifactHash == 0)
                return ErrorCode::DiskIOFail;
            // The expensive read and staged write above intentionally happen
            // without the topology mutex.  Before Reset makes that staged
            // base replay-authoritative, take the same mutex used by append
            // batches and Split, then prove that the plan's parent snapshot
            // is still live.  A stale candidate must be discarded, never
            // retagged with a newer epoch.
            std::lock_guard<std::recursive_mutex> topologyLock(m_blockDeltaTopologyMutationLock);
            const auto liveBeforeReset = m_blockDeltaDirectory->AcquireSnapshot();
            if (const char* enabled = std::getenv("SPTAG_EPOCH_CORRELATION"); enabled != nullptr && std::strcmp(enabled, "1") == 0)
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "epoch_correlation,seq=%llu,op=compaction_pre_reset_recheck,thread=%zu,source=compaction,batch=0,transaction=%llu,route=%lld,captured_epoch=%llu,old_epoch=%llu,new_epoch=%llu,result=%s\n",
                             static_cast<unsigned long long>(m_epochCorrelationSequence.fetch_add(1) + 1),
                             std::hash<std::thread::id>{}(std::this_thread::get_id()),
                             static_cast<unsigned long long>(transactionID), static_cast<long long>(routeID),
                             static_cast<unsigned long long>(snapshot.Epoch()), static_cast<unsigned long long>(snapshot.Epoch()),
                             static_cast<unsigned long long>(liveBeforeReset.Valid() ? liveBeforeReset.Epoch() : 0),
                             liveBeforeReset.Valid() && liveBeforeReset.Epoch() == snapshot.Epoch() ? "current" : "stale");
            if (!liveBeforeReset.Valid() || liveBeforeReset.Epoch() != snapshot.Epoch())
            {
                const auto rollback = db->RollbackStaged(transactionID);
                const auto retire = db->RetireStagedPersistence(transactionID, prefix);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Warning,
                             "compaction_candidate_rejected,reason=stale_parent_before_reset,route=%lld,transaction=%llu,captured_epoch=%llu,live_epoch=%llu,rollback_code=%d,retire_code=%d\n",
                             static_cast<long long>(routeID), static_cast<unsigned long long>(transactionID),
                             static_cast<unsigned long long>(snapshot.Epoch()),
                             static_cast<unsigned long long>(liveBeforeReset.Valid() ? liveBeforeReset.Epoch() : 0),
                             static_cast<int>(rollback), static_cast<int>(retire));
                // This branch is before Reset/CommitCompaction and no
                // QueryRoot candidate was installed.  It is safe for the
                // bounded worker retry policy to rebuild from a new snapshot.
                if (rollback == ErrorCode::Success && retire == ErrorCode::Success)
                {
                    // One bounded fallback keeps the topology mutex while it
                    // captures a *new* snapshot and prepares/commits it.  It
                    // never retags this obsolete candidate.  Append/Split
                    // use the same mutex, so the fallback has one completion
                    // opportunity; it performs synchronous FileIO only and
                    // does not wait for a worker or callback under the lock.
                    if (!serializedFallback)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                     "compaction_serialized_fallback,route=%lld,stale_transaction=%llu,live_epoch=%llu\n",
                                     static_cast<long long>(routeID), static_cast<unsigned long long>(transactionID),
                                     static_cast<unsigned long long>(liveBeforeReset.Epoch()));
                        return CompactBlockDelta(routeID, workSpace, retryable, queueWaitUs, true);
                    }
                    return ErrorCode::Fail;
                }
                // The staged artifact could not be fully disposed.  It is
                // not a safe rebuild outcome; leave it for recovery/fencing
                // rather than retrying a potentially mixed state.
                if (retryable != nullptr) *retryable = false;
                return ErrorCode::DiskIOFail;
            }
            // The prepared decision is durable before Reset.  Reset can affect
            // replay, but it cannot authorize visibility or activation by
            // itself; ManifestCommit remains that authority.
            gate44::DecisionLog decisionLog(m_opt->m_indexDirectory, nullptr);
            gate44::Error decisionError = gate44::Error::None;
            gate44::Intent preparedIntent{
                "compaction-" + std::to_string(transactionID),
                std::to_string(transactionID),
                std::to_string(artifactHash),
                static_cast<std::uint64_t>(plan.routeID),
                static_cast<std::uint64_t>(plan.firstSequence),
                static_cast<std::uint64_t>(plan.lastSequence),
                static_cast<std::uint64_t>(plan.recordCount)};
            if (!decisionLog.appendIntent(preparedIntent, &decisionError))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "compaction_failure stage=decision_prepared code=%d route=%lld transaction_id=%llu\n",
                             static_cast<int>(ErrorCode::DiskIOFail), static_cast<long long>(routeID),
                             static_cast<unsigned long long>(transactionID));
                return ErrorCode::DiskIOFail;
            }
            gate47GStage("prepared_intent_durable", &plan, transactionID);
            if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
                capture != nullptr && std::strcmp(capture, "1") == 0)
                std::cerr << "GATE46_SPDI_PREPARED_OK path=" << decisionLog.path()
                          << " decision_id=" << preparedIntent.id << std::endl;
            // Gate-47 crash-boundary capture: the intent has completed its
            // file and directory durability barriers, while Reset has not
            // been called.  This is deliberately process termination rather
            // than normal error unwinding or a synthetic state transition.
            if (const char* capture = std::getenv("SPTAG_GATE47_ABORT_AFTER_PREPARED");
                capture != nullptr && std::strcmp(capture, "1") == 0)
            {
                std::cerr << "GATE47_BOUNDARY_A prepared=durable reset=not_started route="
                          << routeID << " transaction_id=" << transactionID << std::endl;
                std::cerr.flush();
                std::_Exit(87);
            }
            // A Reset record makes the new base authoritative during replay. Retrying after this
            // point would publish the same prefix twice, so callers must surface the failure.
            if (retryable != nullptr) *retryable = false;
            gate47GStage("write_block_delta_reset_entered", &plan, transactionID);
            if (!WriteBlockDeltaReset(routeID, plan.recordCount, newBaseKey,
                                      static_cast<std::uint32_t>(base.size() / m_vectorInfoSize), newChecksum))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "compaction_failure stage=write_block_delta_reset code=%d route=%lld source=CompactBlockDelta previous_base_key=%lld new_base_key=%lld transaction_id=%llu\n",
                             static_cast<int>(ErrorCode::DiskIOFail), static_cast<long long>(routeID),
                             static_cast<long long>(previousBaseKey), static_cast<long long>(newBaseKey),
                             static_cast<unsigned long long>(transactionID));
                return ErrorCode::DiskIOFail;
            }
            gate47GStage("reset_durable", &plan, transactionID);
            if (const char* capture = std::getenv("SPTAG_GATE47_RESET_RECEIPT");
                capture != nullptr && std::strcmp(capture, "1") == 0)
            {
                std::cerr << "GATE47_RESET_DURABLE route=" << routeID
                          << " transaction_id=" << transactionID
                          << " first_sequence=" << plan.firstSequence
                          << " last_sequence=" << plan.lastSequence
                          << " record_count=" << plan.recordCount
                          << " staged_artifact_hash=" << artifactHash << std::endl;
            }
            if (HitBlockDeltaFailpoint("after_publish")) return ErrorCode::DiskIOFail;
            if (Gate47GPrecheckEnabled())
            {
                m_blockDeltaCompactionBarrierEntered.store(true, std::memory_order_release);
                gate47GStage("post_reset_barrier_entered", &plan, transactionID);
                std::cerr.flush();
                std::_Exit(92);
            }
            if (BlockDeltaCompactionBarrierEnabled() &&
                m_blockDeltaCompactionBarrierTickets.fetch_add(1, std::memory_order_relaxed) == 0)
            {
                m_blockDeltaCompactionBarrierEntered.store(true, std::memory_order_release);
                gate47GStage("post_reset_barrier_entered", &plan, transactionID);
                while (BlockDeltaCompactionBarrierEnabled()) std::this_thread::yield();
                m_blockDeltaCompactionBarrierEntered.store(false, std::memory_order_release);
            }
            if (!QueryRootWriteAdmissionOpen())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "compaction_failure stage=admission_before_commit code=%d route=%lld source=CompactBlockDelta previous_base_key=%lld new_base_key=%lld transaction_id=%llu\n",
                             static_cast<int>(ErrorCode::Fail), static_cast<long long>(routeID),
                             static_cast<long long>(previousBaseKey), static_cast<long long>(newBaseKey),
                             static_cast<unsigned long long>(transactionID));
                return ErrorCode::Fail;
            }
            const auto compactionOldEpoch = m_blockDeltaDirectory->AcquireSnapshot().Epoch();
            if (!m_blockDeltaDirectory->CommitCompaction(plan, newBaseKey, bytesRead, base.size()))
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "compaction_failure stage=commit_compaction code=%d route=%lld source=CompactBlockDelta previous_base_key=%lld new_base_key=%lld transaction_id=%llu\n",
                             static_cast<int>(ErrorCode::Fail), static_cast<long long>(routeID),
                             static_cast<long long>(previousBaseKey), static_cast<long long>(newBaseKey),
                             static_cast<unsigned long long>(transactionID));
                const char* capture = std::getenv("SPTAG_GATE34B_ABORT_AFTER_REJECT");
                if (capture != nullptr && std::strcmp(capture, "1") == 0)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "GATE34B_BOUNDARY_CAPTURE route=%lld transaction_id=%llu reset=durable reason=first_sequence_mismatch\n",
                                 static_cast<long long>(routeID), static_cast<unsigned long long>(transactionID));
                    std::_Exit(86);
                }
                return ErrorCode::Fail;
            }
            const auto compactionNewEpoch = m_blockDeltaDirectory->AcquireSnapshot().Epoch();
            if (const char* enabled = std::getenv("SPTAG_EPOCH_CORRELATION"); enabled != nullptr && std::strcmp(enabled, "1") == 0)
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                             "epoch_correlation,seq=%llu,op=compaction_publish,thread=%zu,source=compaction,batch=0,transaction=%llu,route=%lld,captured_epoch=%llu,old_epoch=%llu,new_epoch=%llu,result=success\n",
                             static_cast<unsigned long long>(m_epochCorrelationSequence.fetch_add(1) + 1),
                             std::hash<std::thread::id>{}(std::this_thread::get_id()),
                             static_cast<unsigned long long>(transactionID), static_cast<long long>(routeID),
                             static_cast<unsigned long long>(snapshot.Epoch()), static_cast<unsigned long long>(compactionOldEpoch),
                             static_cast<unsigned long long>(compactionNewEpoch));
            auto pending = std::make_unique<PendingCompactionCandidate>();
            pending->owner = std::this_thread::get_id();
            pending->identity.route = plan.routeID;
            pending->identity.firstSequence = plan.firstSequence;
            pending->identity.lastSequence = plan.lastSequence;
            pending->identity.recordCount = plan.recordCount;
            pending->identity.compactionTransaction = transactionID;
            pending->identity.stagedBaseKey = newBaseKey;
            pending->identity.stagedArtifactHash = artifactHash;
            pending->identity.intentReady = true;
            pending->identity.bindingReady = true;
            if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
                capture != nullptr && std::strcmp(capture, "1") == 0)
            {
                std::cerr << "GATE44_REAL_IDENTITY route=" << plan.routeID
                          << " first_sequence=" << plan.firstSequence
                          << " last_sequence=" << plan.lastSequence
                          << " record_count=" << plan.recordCount
                          << " compaction_transaction=" << transactionID
                          << " staged_base_key=" << newBaseKey
                          << " staged_artifact_hash=" << artifactHash
                          << " storage_transaction=" << transactionID
                          << " storage_artifact_hash=" << artifactHash
                          << " intent_ready=1 binding_ready=1\n";
            }
            pending->candidate.storageTransactionID = transactionID;
            pending->candidate.storageArtifactHash = artifactHash;
            pending->candidate.blockDelta = m_blockDeltaDirectory->AcquireSnapshot();
            pending->candidate.postingMetadata.emplace(routeID,
                QueryRootDirectory::PostingMetadata{newBaseKey,
                    static_cast<SizeType>(base.size() / m_vectorInfoSize), newChecksum});
            {
                std::lock_guard<std::mutex> lock(m_pendingSplitLock);
                if (m_pendingSplit != nullptr || m_pendingCompaction != nullptr)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "compaction_failure stage=pending_candidate_conflict code=%d route=%lld source=CompactBlockDelta pending_split=%d pending_compaction=%d previous_base_key=%lld new_base_key=%lld transaction_id=%llu\n",
                                 static_cast<int>(ErrorCode::Fail), static_cast<long long>(routeID),
                                 m_pendingSplit != nullptr ? 1 : 0, m_pendingCompaction != nullptr ? 1 : 0,
                                 static_cast<long long>(previousBaseKey), static_cast<long long>(newBaseKey),
                                 static_cast<unsigned long long>(transactionID));
                    return ErrorCode::Fail;
                }
                m_pendingCompaction = std::move(pending);
            }
            const bool committed = RebaseQueryRootAfterBlockDelta();
            {
                std::lock_guard<std::mutex> lock(m_pendingSplitLock);
                // Clear ownership on both outcomes.  A failed post-Reset
                // publication remains fenced by Index, but it must not leave
                // a stale pending candidate for a later worker to adopt.
                m_pendingCompaction.reset();
            }
            if (!committed) return ErrorCode::DiskIOFail;
            if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
                capture != nullptr && std::strcmp(capture, "1") == 0)
            {
                const auto roots = m_queryRoots.lock();
                const auto committed = roots == nullptr ? QueryRootDirectory::Snapshot{} : roots->AcquireSnapshot();
                std::cerr << "GATE44_REAL_BINDING root_version="
                          << (committed.Valid() ? committed.TopologyVersion() : 0)
                          << " compaction_transaction=" << transactionID
                          << " route=" << routeID
                          << " first_sequence=" << plan.firstSequence
                          << " last_sequence=" << plan.lastSequence
                          << " record_count=" << plan.recordCount
                          << " storage_transaction=" << transactionID
                          << " storage_artifact_hash=" << artifactHash << std::endl;
            }
            auto end = std::chrono::steady_clock::now();
            const auto durationUs = std::chrono::duration_cast<std::chrono::microseconds>(end - begin).count();
            const auto epoch = m_blockDeltaDirectory->AcquireSnapshot().Epoch();
            m_blockDeltaDirectory->RecordCompactionEvent({
                routeID,
                bytesRead,
                static_cast<std::uint64_t>(base.size()),
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(begin.time_since_epoch()).count()),
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(end.time_since_epoch()).count()),
                epoch,
                queueWaitUs});
            {
                std::lock_guard<std::mutex> lock(m_blockDeltaLogLock);
                const bool newFile = !fileexists(m_blockDeltaMetricsPath.c_str());
                std::ofstream metrics(m_blockDeltaMetricsPath, std::ios::app);
                if (newFile) metrics << "route_id,read_bytes,write_bytes,duration_us,epoch\n";
                metrics << routeID << ',' << bytesRead << ',' << base.size() << ',' << durationUs << ',' << epoch << '\n';
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                         "Block-delta compact route=%d read=%llu write=%llu duration_us=%lld epoch=%llu.\n",
                         routeID, static_cast<unsigned long long>(bytesRead),
                         static_cast<unsigned long long>(base.size()), static_cast<long long>(durationUs),
                         static_cast<unsigned long long>(epoch));
            return ErrorCode::Success;
        }

        int m_metaDataSize = 0;
        std::mutex m_queryRootCommitRequesterLock;
        std::function<bool(const std::vector<SizeType>&,
                           const std::shared_ptr<UpdateCommitBatchContext>&)> m_queryRootCommitRequester;
        std::function<bool()> m_queryRootWriteAdmission;
        
        int m_vectorInfoSize = 0;

        int m_postingSizeLimit = INT_MAX;

        int m_bufferSizeLimit = INT_MAX;

        std::chrono::microseconds m_hardLatencyLimit = std::chrono::microseconds(2000);

        int m_mergeThreshold = 10;
        static constexpr size_t kBlockDeltaAppendQueueLimit = 4096;
        static constexpr size_t kBlockDeltaCompactionQueueLimit = 256;
        static constexpr unsigned int kBlockDeltaCompactionMaxRetries = 3;
        static constexpr int kBlockDeltaCompactionRetryBaseMs = 10;
        ErrorCode m_asyncStatus = ErrorCode::Success;

	    COMMON::Dataset<std::uint64_t>* m_vectorTranslateMap;

        std::shared_ptr<SPDKThreadPool> m_splitThreadPool;
        std::shared_ptr<SPDKThreadPool> m_reassignThreadPool;
    };
} // namespace SPTAG
#endif // _SPTAG_SPANN_EXTRADYNAMICSEARCHER_H_
