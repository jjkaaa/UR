#include "Evidence984.h"
extern "C" void u1_reclaim_observer(int,int,unsigned long long,const char*) __attribute__((weak));
#include <functional>
#include <unordered_set>
// Copyright (c) Microsoft Corporation. All rights reserved.

#ifndef _SPTAG_SPANN_BLOCKDELTADIRECTORY_H_
#define _SPTAG_SPANN_BLOCKDELTADIRECTORY_H_

#include "ShortProbe.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "inc/Core/Common.h"

namespace SPTAG::SPANN
{
    class BlockDeltaDirectory
    {
    public:
        struct Record
        {
            SizeType vectorID;
            std::string payload;
        };

        struct RouteStats
        {
            std::uint64_t deltaBytes = 0;
            size_t deltaRecords = 0;
            std::uint64_t firstSequence = 0;
            std::uint64_t lastSequence = 0;
        };

        // A compaction can only retire the delta prefix captured by this plan.
        // Appends published while I/O is in progress remain visible after commit.
        struct CompactionPlan
        {
            SizeType routeID = -1;
            std::uint64_t firstSequence = 0;
            std::uint64_t lastSequence = 0;
            size_t recordCount = 0;
            std::uint64_t bytes = 0;
            std::uint64_t traceCandidateID = 0;
            std::string payload;

            bool Valid() const { return recordCount != 0; }
        };

        enum class TraceOp : std::uint64_t { Plan = 1, Append = 2, Commit = 3, Reject = 4, Install = 5 };
        struct TraceEvent
        {
            std::atomic<std::uint64_t> sequence{0};
            std::atomic<std::uint64_t> monotonicNs{0}, thread{0}, object{0}, candidate{0};
            std::atomic<std::uint64_t> op{0};
            std::atomic<std::int64_t> route{-1};
            std::atomic<std::uint64_t> epoch{0}, beforeFirst{0}, beforeLast{0}, beforeRecords{0};
            std::atomic<std::uint64_t> afterFirst{0}, afterLast{0}, afterRecords{0}, aux{0};
        };

        struct CheckpointRoute
        {
            SizeType routeID = -1;
            SizeType baseKey = -1;
            std::vector<Record> deltaRecords;
        };

        struct MaintenanceStats
        {
            std::uint64_t appendedBytes = 0;
            std::uint64_t locallyReadBytes = 0;
            std::uint64_t locallyWrittenBytes = 0;
            std::uint64_t localCompactions = 0;
            std::uint64_t epochSwitches = 0;
            std::uint64_t currentDeltaBytes = 0;
            std::uint64_t currentDeltaRecords = 0;
            std::uint64_t currentDeltaRoutes = 0;
            std::uint64_t compactionJobsQueued = 0;
            std::uint64_t compactionJobsRejected = 0;
            std::uint64_t compactionJobFailures = 0;
            std::uint64_t compactionAttempts = 0;
            std::uint64_t compactionQueueWaitUs = 0;
            std::uint64_t compactionExecutionUs = 0;
            std::uint64_t compactionQueueDepth = 0;
            std::uint64_t compactionQueuePeakDepth = 0;
            std::uint64_t reclaimCandidates = 0;
            std::uint64_t reclaimedBases = 0;
            std::uint64_t reclaimFailures = 0;
            std::uint64_t appendBatchesCommitted = 0;
            std::uint64_t appendBatchRecords = 0;
            std::uint64_t appendBatchPayloadBytes = 0;
            std::uint64_t appendBatchFsyncs = 0;
            std::uint64_t appendBatchFailures = 0;
            std::uint64_t appendBatchCapacityFallbacks = 0;
            std::uint64_t appendBatchProcessWriteBytes = 0;
        };

        struct CompactionEvent
        {
            SizeType routeID = -1;
            std::uint64_t bytesRead = 0;
            std::uint64_t bytesWritten = 0;
            std::uint64_t startNs = 0;
            std::uint64_t endNs = 0;
            std::uint64_t epoch = 0;
            std::uint64_t queueWaitUs = 0;
        };

        struct AppendBatchEvent
        {
            std::uint64_t batchID = 0;
            std::uint64_t firstRequestID = 0;
            std::uint64_t lastRequestID = 0;
            std::uint64_t records = 0;
            std::uint64_t payloadBytes = 0;
            std::uint64_t fsyncs = 0;
            std::uint64_t processWriteBytes = 0;
            bool committed = false;
        };

    private:
        static constexpr size_t kRootShardCount = 64;
        static constexpr size_t kNoShard = static_cast<size_t>(-1);

        struct DeltaBlock
        {
            std::vector<Record> records;
            std::uint64_t bytes = 0;
            std::uint64_t firstSequence = 0;
            std::uint64_t lastSequence = 0;
        };

        // One identity object is shared by EVERY immutable version referencing a base.
        // The registry and retired list hold weak references only: no permanent retention.
        struct PhysicalBaseIdentity { explicit PhysicalBaseIdentity(SizeType k) : key(k) {} SizeType key; };
        struct Shard
        {
            std::unordered_map<SizeType, std::shared_ptr<const DeltaBlock>> routes;
            std::unordered_map<SizeType, SizeType> baseVersions;
            std::unordered_map<SizeType, std::shared_ptr<const PhysicalBaseIdentity>> basePins;
        };

        // Published roots share immutable registration contents. Only insertion of
        // a previously unknown route detaches the registry, under m_writeLock.
        // Iterators are const: no caller can mutate a published registry through it.
        class RouteRegistry
        {
            using Map = std::unordered_map<SizeType, size_t>;
            std::shared_ptr<Map> m_entries = std::make_shared<Map>();
        public:
            size_t size() const { return m_entries->size(); }
            Map::const_iterator begin() const { return static_cast<const Map&>(*m_entries).begin(); }
            Map::const_iterator end() const { return static_cast<const Map&>(*m_entries).end(); }
            Map::const_iterator find(SizeType route) const { return static_cast<const Map&>(*m_entries).find(route); }
            void emplace(SizeType route, size_t shard)
            {
                if (!m_entries.unique()) m_entries = std::make_shared<Map>(*m_entries);
                m_entries->emplace(route, shard);
            }
        };

        // A RootState is the only query snapshot. Both the route mapping and every
        // query-observable shard it reaches are immutable once published.
        struct RootState
        {
            std::uint64_t epoch = 0;
            RouteRegistry routeToShard;
            std::vector<std::shared_ptr<const Shard>> shards;

            RootState()
            {
                shards.reserve(kRootShardCount);
                for (size_t i = 0; i < kRootShardCount; ++i) shards.emplace_back(std::make_shared<Shard>());
            }
        };

    public:
        class PhysicalReadLease
        {
            friend class BlockDeltaDirectory;

            struct State
            {
                BlockDeltaDirectory* owner;
                std::vector<SizeType> keys;
                State(BlockDeltaDirectory* p_owner, std::vector<SizeType> p_keys)
                    : owner(p_owner), keys(std::move(p_keys)) {}
                ~State() { if (owner != nullptr) owner->ReleasePhysicalReadLease(keys); }
            };
            std::shared_ptr<State> m_state;

            PhysicalReadLease(BlockDeltaDirectory* owner, std::vector<SizeType> keys)
                : m_state(std::make_shared<State>(owner, std::move(keys)))
            {
            }

        public:
            PhysicalReadLease() = default;
            PhysicalReadLease(const PhysicalReadLease&) = delete;
            PhysicalReadLease& operator=(const PhysicalReadLease&) = delete;

            PhysicalReadLease(PhysicalReadLease&&) noexcept = default;
            PhysicalReadLease& operator=(PhysicalReadLease&&) noexcept = default;
            ~PhysicalReadLease() = default;

            bool Valid() const { return m_state != nullptr; }
            std::shared_ptr<void> LifetimeToken() const { return m_state; }
            void Reset() { m_state.reset(); }
        };

        class Snapshot
        {
            friend class BlockDeltaDirectory;
            std::shared_ptr<const RootState> m_root;
            explicit Snapshot(std::shared_ptr<const RootState> root) : m_root(std::move(root)) {}

        public:
            Snapshot() = default;
            bool Valid() const { return m_root != nullptr; }
            std::uint64_t Epoch() const { return m_root == nullptr ? 0 : m_root->epoch; }
            const void* EvidenceIdentity() const { return m_root.get(); }
            SizeType BaseKey(SizeType routeID) const
            {
                if (m_root == nullptr) return routeID;
                const auto mapped = m_root->routeToShard.find(routeID);
                if (mapped == m_root->routeToShard.end()) return routeID;
                const auto found = m_root->shards[mapped->second]->baseVersions.find(routeID);
                const auto base = found == m_root->shards[mapped->second]->baseVersions.end() ? routeID : found->second;
                if (::u1_evidence_binding) ::u1_evidence_binding("storage_mapping",0,m_root.get(),m_root.get(),routeID,base);
                return base;
            }
        };

        // Encoding-only view over one immutable checkpoint route.  The view owns
        // the snapshot that reaches its records; it must never be replaced by a
        // borrowed Record/vector pointer in a commit path.
        class CheckpointRouteView
        {
            friend class BlockDeltaDirectory;

            Snapshot m_snapshot;
            const std::vector<Record>* m_deltaRecords = nullptr;

            CheckpointRouteView(Snapshot snapshot, SizeType route, SizeType base,
                                const std::vector<Record>* records)
                : routeID(route), baseKey(base), m_snapshot(std::move(snapshot)), m_deltaRecords(records)
            {
            }

        public:
            SizeType routeID = -1;
            SizeType baseKey = -1;

            CheckpointRouteView() = default;
            bool Valid() const { return m_snapshot.Valid() && routeID >= 0 && baseKey >= 0; }
            const std::vector<Record>& DeltaRecords() const
            {
                static const std::vector<Record> empty;
                return m_deltaRecords == nullptr ? empty : *m_deltaRecords;
            }
            // Test-only storage identity: it demonstrates that repeated views
            // reference immutable snapshot storage rather than owning a copy.
            const void* RecordStorageIdentityForTesting() const { return m_deltaRecords; }
        };

        BlockDeltaDirectory()
        {
            auto initial = std::make_shared<RootState>();
            std::atomic_store(&m_current, std::shared_ptr<const RootState>(initial));
            if (std::getenv("SPTAG_COMPACTION_TRACE") != nullptr)
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "compaction_trace_directory object=%p\n", this);
        }

        ~BlockDeltaDirectory()
        {
            if (std::getenv("SPTAG_COMPACTION_TRACE") != nullptr)
                DumpTrace();
        }

        Snapshot AcquireSnapshot() const { return Snapshot(std::atomic_load(&m_current)); }

        // Diagnostic-only export: reads the preallocated atomic ring and does not
        // acquire the business write lock or wait for any worker.
        void DumpTraceForTesting() const { DumpTrace(); }

        PhysicalReadLease AcquirePhysicalReadLease(std::vector<SizeType> keys)
        {
            keys.erase(std::remove_if(keys.begin(), keys.end(), [](SizeType key) { return key < 0; }), keys.end());
            std::sort(keys.begin(), keys.end());
            keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
            if (keys.empty()) return {};
            for (const auto key:keys) if (::u1_evidence_lease_stage) ::u1_evidence_lease_stage(key,"register_attempt_before_lock");
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            for (const auto key:keys) if (::u1_evidence_lease_stage) ::u1_evidence_lease_stage(key,"register_lock_acquired");
            // A registration that loses the retirement race must not resurrect an address.
            for (const auto key : keys) if (m_reclaimedBases.count(key) != 0) { if (::u1_evidence_lease_stage) ::u1_evidence_lease_stage(key,"register_rejected_deleted"); return {}; }
            for (const auto key : keys) ++m_physicalReadLeases[key];
            return PhysicalReadLease(this, std::move(keys));
        }

        size_t ActivePhysicalReadLeaseCountForTesting() const
        {
            std::shared_lock<std::shared_mutex> lock(m_writeLock);
            size_t count = 0;
            for (const auto& entry : m_physicalReadLeases) count += entry.second;
            return count;
        }

        bool AppendBatch(SizeType routeID, std::vector<Record> records)
        {
            if (records.empty()) return true;
            std::vector<std::pair<SizeType, std::vector<Record>>> batches;
            batches.emplace_back(routeID, std::move(records));
            return AppendBatches(std::move(batches));
        }

        // Publish all routes from one durable append batch in a single directory epoch.
        bool AppendBatches(std::vector<std::pair<SizeType, std::vector<Record>>> batches)
        {
            ShortProbe::Interval whole(300);
            if (batches.empty()) return true;
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            auto next = CloneCurrent();
            std::unordered_map<size_t, std::shared_ptr<Shard>> mutableShards;
            std::uint64_t appended = 0;
            size_t appendedRecords = 0;
            for (auto& batch : batches)
            {
                if (batch.second.empty()) continue;
                const auto routeID = batch.first;
                const auto shardIndex = EnsureRouteShard(*next, routeID);
                auto shard = MutableShard(*next, shardIndex, mutableShards);
                if (!EnsureBasePin(*shard, routeID, BaseKeyInShard(*shard, routeID))) return false;
                auto found = shard->routes.find(routeID);
                const auto beforeFirst = found == shard->routes.end() ? 0 : found->second->firstSequence;
                const auto beforeLast = found == shard->routes.end() ? 0 : found->second->lastSequence;
                const auto beforeRecords = found == shard->routes.end() ? 0 : found->second->records.size();
                auto delta = found == shard->routes.end() ? std::make_shared<DeltaBlock>()
                                                          : std::make_shared<DeltaBlock>(*found->second);
                if (delta->records.empty()) delta->firstSequence = m_nextSequence + appendedRecords;
                std::uint64_t routeBytes = 0;
                size_t routeRecords = 0;
                for (auto& record : batch.second)
                {
                    routeBytes += record.payload.size();
                    ++routeRecords;
                    delta->records.emplace_back(std::move(record));
                }
                appended += routeBytes;
                appendedRecords += routeRecords;
                delta->bytes += routeBytes;
                delta->lastSequence = m_nextSequence + appendedRecords - 1;
                shard->routes[routeID] = std::move(delta);
                const auto live = shard->routes[routeID];
                RecordTrace(TraceOp::Append, routeID, next->epoch, 0, beforeFirst, beforeLast, beforeRecords,
                            live->firstSequence, live->lastSequence, live->records.size(), batch.second.size());
            }
            if (appendedRecords == 0) return true;
            m_nextSequence += appendedRecords;
            m_stats.appendedBytes += appended;
            Publish(std::move(next));
            return true;
        }

        std::string ReadDeltaPayload(const Snapshot& snapshot, SizeType routeID) const
        {
            auto delta = Find(snapshot, routeID);
            if (delta == nullptr) return {};
            std::string payload;
            payload.reserve(delta->bytes);
            for (const auto& record : delta->records) payload += record.payload;
            return payload;
        }

        bool NeedsCompaction(const Snapshot& snapshot, SizeType routeID, std::uint64_t threshold) const
        {
            auto delta = Find(snapshot, routeID);
            return delta != nullptr && delta->bytes >= threshold;
        }

        CompactionPlan PrepareCompaction(const Snapshot& snapshot, SizeType routeID) const
        {
            const auto delta = Find(snapshot, routeID);
            return delta == nullptr ? CompactionPlan{} : PrepareCompactionPrefix(snapshot, routeID, delta->records.size());
        }

        CompactionPlan PrepareCompactionPrefix(const Snapshot& snapshot, SizeType routeID, size_t recordCount) const
        {
            auto delta = Find(snapshot, routeID);
            if (delta == nullptr || recordCount == 0 || recordCount > delta->records.size()) return {};

            CompactionPlan plan;
            plan.routeID = routeID;
            plan.firstSequence = delta->firstSequence;
            plan.lastSequence = delta->lastSequence;
            plan.recordCount = recordCount;
            plan.traceCandidateID = m_traceCandidateNext.fetch_add(1, std::memory_order_relaxed) + 1;
            RecordTrace(TraceOp::Plan, routeID, snapshot.Epoch(), plan.traceCandidateID, plan.firstSequence,
                        plan.lastSequence, plan.recordCount, plan.firstSequence, plan.lastSequence,
                        plan.recordCount, 0);
            plan.payload.reserve(delta->bytes);
            for (size_t i = 0; i < recordCount; ++i)
            {
                plan.bytes += delta->records[i].payload.size();
                plan.payload += delta->records[i].payload;
            }
            return plan;
        }

        bool CommitCompaction(const CompactionPlan& plan, SizeType newBaseKey, std::uint64_t bytesRead,
                              std::uint64_t bytesWritten, bool countMaintenance = true)
        {
            if (!plan.Valid())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "commit_compaction_rejected reason=invalid_plan logical_route=%lld new_base_key=%lld expected_record_count=%zu expected_first_sequence=%llu expected_last_sequence=%llu actual=unavailable\n",
                             static_cast<long long>(plan.routeID), static_cast<long long>(newBaseKey),
                             plan.recordCount, static_cast<unsigned long long>(plan.firstSequence),
                             static_cast<unsigned long long>(plan.lastSequence));
                return false;
            }
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            auto next = CloneCurrent();
            const auto shardIndex = FindRouteShard(*next, plan.routeID);
            if (shardIndex == kNoShard)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "commit_compaction_rejected reason=route_shard_missing logical_route=%lld shard_key=unavailable new_base_key=%lld expected_record_count=%zu expected_first_sequence=%llu expected_last_sequence=%llu\n",
                             static_cast<long long>(plan.routeID), static_cast<long long>(newBaseKey),
                             plan.recordCount, static_cast<unsigned long long>(plan.firstSequence),
                             static_cast<unsigned long long>(plan.lastSequence));
                return false;
            }
            std::unordered_map<size_t, std::shared_ptr<Shard>> mutableShards;
            auto shard = MutableShard(*next, shardIndex, mutableShards);
            auto found = shard->routes.find(plan.routeID);
            if (found == shard->routes.end())
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "commit_compaction_rejected reason=route_delta_missing logical_route=%lld shard_key=%zu new_base_key=%lld expected_record_count=%zu expected_first_sequence=%llu expected_last_sequence=%llu actual=unavailable\n",
                             static_cast<long long>(plan.routeID), shardIndex, static_cast<long long>(newBaseKey),
                             plan.recordCount, static_cast<unsigned long long>(plan.firstSequence),
                             static_cast<unsigned long long>(plan.lastSequence));
                return false;
            }
            const auto& current = found->second;
            RecordTrace(TraceOp::Commit, plan.routeID, next->epoch, plan.traceCandidateID,
                        current->firstSequence, current->lastSequence, current->records.size(),
                        current->firstSequence, current->lastSequence, current->records.size(), plan.firstSequence);
            if (current->records.size() < plan.recordCount)
            {
                RecordTrace(TraceOp::Reject, plan.routeID, next->epoch, plan.traceCandidateID,
                            current->firstSequence, current->lastSequence, current->records.size(),
                            current->firstSequence, current->lastSequence, current->records.size(), plan.recordCount);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "commit_compaction_rejected reason=record_count_too_small logical_route=%lld shard_key=%zu new_base_key=%lld expected_record_count=%zu actual_record_count=%zu expected_first_sequence=%llu actual_first_sequence=%llu expected_last_sequence=%llu actual_last_sequence=%llu\n",
                             static_cast<long long>(plan.routeID), shardIndex, static_cast<long long>(newBaseKey),
                             plan.recordCount, current->records.size(),
                             static_cast<unsigned long long>(plan.firstSequence),
                             static_cast<unsigned long long>(current->firstSequence),
                             static_cast<unsigned long long>(plan.lastSequence),
                             static_cast<unsigned long long>(current->lastSequence));
                lock.unlock();
                DumpTrace();
                return false;
            }
            if (current->firstSequence != plan.firstSequence)
            {
                RecordTrace(TraceOp::Reject, plan.routeID, next->epoch, plan.traceCandidateID,
                            current->firstSequence, current->lastSequence, current->records.size(),
                            current->firstSequence, current->lastSequence, current->records.size(), plan.firstSequence);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "commit_compaction_rejected reason=first_sequence_mismatch logical_route=%lld shard_key=%zu new_base_key=%lld expected_record_count=%zu actual_record_count=%zu expected_first_sequence=%llu actual_first_sequence=%llu expected_last_sequence=%llu actual_last_sequence=%llu\n",
                             static_cast<long long>(plan.routeID), shardIndex, static_cast<long long>(newBaseKey),
                             plan.recordCount, current->records.size(),
                             static_cast<unsigned long long>(plan.firstSequence),
                             static_cast<unsigned long long>(current->firstSequence),
                             static_cast<unsigned long long>(plan.lastSequence),
                             static_cast<unsigned long long>(current->lastSequence));
                lock.unlock();
                DumpTrace();
                return false;
            }
            if (current->lastSequence < plan.lastSequence)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "commit_compaction_rejected reason=last_sequence_too_small logical_route=%lld shard_key=%zu new_base_key=%lld expected_record_count=%zu actual_record_count=%zu expected_first_sequence=%llu actual_first_sequence=%llu expected_last_sequence=%llu actual_last_sequence=%llu\n",
                             static_cast<long long>(plan.routeID), shardIndex, static_cast<long long>(newBaseKey),
                             plan.recordCount, current->records.size(),
                             static_cast<unsigned long long>(plan.firstSequence),
                             static_cast<unsigned long long>(current->firstSequence),
                             static_cast<unsigned long long>(plan.lastSequence),
                             static_cast<unsigned long long>(current->lastSequence));
                return false;
            }

            const auto previousRoot = std::atomic_load(&m_current);
            const auto installBeforeFirst = current->firstSequence;
            const auto installBeforeLast = current->lastSequence;
            const auto installBeforeRecords = current->records.size();
            const auto previousBase = [&]() {
                const auto previousShard = previousRoot->shards[shardIndex];
                auto previous = previousShard->baseVersions.find(plan.routeID);
                return previous == previousShard->baseVersions.end() ? plan.routeID : previous->second;
            }();
            if (current->records.size() == plan.recordCount)
            {
                shard->routes.erase(found);
            }
            else
            {
                auto remaining = std::make_shared<DeltaBlock>();
                remaining->records.assign(current->records.begin() + plan.recordCount, current->records.end());
                remaining->bytes = current->bytes - plan.bytes;
                remaining->firstSequence = plan.lastSequence + 1;
                remaining->lastSequence = current->lastSequence;
                shard->routes[plan.routeID] = std::move(remaining);
            }
            const auto oldPin = shard->basePins.find(plan.routeID);
            if (oldPin == shard->basePins.end()) return false;
            const std::weak_ptr<const PhysicalBaseIdentity> retiredPin = oldPin->second;
            if (!EnsureBasePin(*shard, plan.routeID, newBaseKey)) return false;
            shard->baseVersions[plan.routeID] = newBaseKey;
            const auto installed = shard->routes.find(plan.routeID);
            RecordTrace(TraceOp::Install, plan.routeID, next->epoch, plan.traceCandidateID,
                        installBeforeFirst, installBeforeLast, installBeforeRecords,
                        installed == shard->routes.end() ? 0 : installed->second->firstSequence,
                        installed == shard->routes.end() ? 0 : installed->second->lastSequence,
                        installed == shard->routes.end() ? 0 : installed->second->records.size(), newBaseKey);
            if (previousBase != newBaseKey) m_retiredBases.push_back({retiredPin, previousBase});
            if (countMaintenance)
            {
                m_stats.locallyReadBytes += bytesRead;
                m_stats.locallyWrittenBytes += bytesWritten;
                ++m_stats.localCompactions;
            }
            Publish(std::move(next));
            return true;
        }

        bool CommitCompaction(const CompactionPlan& plan, std::uint64_t bytesRead, std::uint64_t bytesWritten,
                              bool countMaintenance = true)
        {
            return CommitCompaction(plan, plan.routeID, bytesRead, bytesWritten, countMaintenance);
        }

        // Compatibility helper for tests and recovery paths that intentionally
        // discard the entire snapshot-visible route delta.
        bool CommitCompaction(SizeType routeID, std::uint64_t bytesRead, std::uint64_t bytesWritten,
                              bool countMaintenance = true)
        {
            const auto plan = PrepareCompaction(AcquireSnapshot(), routeID);
            return !plan.Valid() || CommitCompaction(plan, bytesRead, bytesWritten, countMaintenance);
        }

        bool CommitCompactionPrefix(SizeType routeID, size_t recordCount, std::uint64_t bytesRead,
                                    std::uint64_t bytesWritten, bool countMaintenance = true)
        {
            const auto plan = PrepareCompactionPrefix(AcquireSnapshot(), routeID, recordCount);
            return plan.Valid() && CommitCompaction(plan, bytesRead, bytesWritten, countMaintenance);
        }

        RouteStats GetRouteStats(const Snapshot& snapshot, SizeType routeID) const
        {
            auto delta = Find(snapshot, routeID);
            return delta == nullptr ? RouteStats{} : RouteStats{delta->bytes, delta->records.size(), delta->firstSequence, delta->lastSequence};
        }

        MaintenanceStats GetMaintenanceStats() const
        {
            std::shared_lock<std::shared_mutex> lock(m_writeLock);
            auto stats = m_stats;
            const auto current = std::atomic_load(&m_current);
            for (const auto& shard : current->shards)
            {
                stats.currentDeltaRoutes += shard->routes.size();
                for (const auto& route : shard->routes)
                {
                    stats.currentDeltaBytes += route.second->bytes;
                    stats.currentDeltaRecords += route.second->records.size();
                }
            }
            return stats;
        }

        void RecordCompactionEvent(CompactionEvent event)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            m_compactionEvents.emplace_back(std::move(event));
        }

        std::vector<CompactionEvent> GetCompactionEvents() const
        {
            std::shared_lock<std::shared_mutex> lock(m_writeLock);
            return m_compactionEvents;
        }

        void RecordCompactionJob(bool queued, bool failed = false)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            if (queued) ++m_stats.compactionJobsQueued;
            else ++m_stats.compactionJobsRejected;
            if (failed) ++m_stats.compactionJobFailures;
        }

        void RecordCompactionFailure()
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            ++m_stats.compactionJobFailures;
        }

        void RecordCompactionTiming(std::uint64_t queueWaitUs, std::uint64_t executionUs)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            ++m_stats.compactionAttempts;
            m_stats.compactionQueueWaitUs += queueWaitUs;
            m_stats.compactionExecutionUs += executionUs;
        }

        void RecordCompactionQueueDepth(size_t depth)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            m_stats.compactionQueueDepth = depth;
            m_stats.compactionQueuePeakDepth = std::max(m_stats.compactionQueuePeakDepth,
                                                        static_cast<std::uint64_t>(depth));
        }

        std::vector<SizeType> GetReclaimableBaseKeys() const
        {
            std::shared_lock<std::shared_mutex> lock(m_writeLock);
            std::vector<SizeType> keys;
            for (const auto& retired : m_retiredBases)
            {
                const auto lease = m_physicalReadLeases.find(retired.baseKey);
                if (::u1_reclaim_observer) ::u1_reclaim_observer(retired.baseKey,!retired.base.expired(),
                    lease == m_physicalReadLeases.end() ? 0 : lease->second,"eligibility");
                const auto globalOwner = m_baseIdentities.find(retired.baseKey);
                if (retired.base.expired() &&
                    (globalOwner == m_baseIdentities.end() || globalOwner->second.expired()) &&
                    (lease == m_physicalReadLeases.end() || lease->second == 0))
                    keys.push_back(retired.baseKey);
            }
            return keys;
        }

        void AcknowledgeReclaimedBaseKey(SizeType baseKey)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            const auto owner = m_baseIdentities.find(baseKey);
            if (owner != m_baseIdentities.end() && !owner->second.expired()) return;
            auto it = m_retiredBases.begin();
            while (it != m_retiredBases.end())
            {
                const auto lease = m_physicalReadLeases.find(baseKey);
                if (it->baseKey == baseKey && it->base.expired() &&
                    (lease == m_physicalReadLeases.end() || lease->second == 0))
                {
                    m_reclaimedBases.insert(baseKey);
                    it = m_retiredBases.erase(it);
                }
                else ++it;
            }
        }

        enum class ReclaimResult { Protected, Reclaimed, Failed };
        struct ProtectionState { bool versionOwned; size_t readers; bool deleted; };
        ProtectionState InspectPhysicalProtection(SizeType key) const
        {
            std::shared_lock<std::shared_mutex> lock(m_writeLock);
            const auto owner = m_baseIdentities.find(key);
            const auto reader = m_physicalReadLeases.find(key);
            return {owner != m_baseIdentities.end() && !owner->second.expired(),
                    reader == m_physicalReadLeases.end() ? 0 : reader->second,
                    m_reclaimedBases.count(key) != 0};
        }
        ReclaimResult ReclaimPhysicalBase(SizeType key, const std::function<bool(SizeType)>& remove)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            const auto owner = m_baseIdentities.find(key);
            const auto reader = m_physicalReadLeases.find(key);
            if (::u1_reclaim_observer) ::u1_reclaim_observer(key,owner != m_baseIdentities.end() && !owner->second.expired(),
                reader == m_physicalReadLeases.end() ? 0 : reader->second,"delete_admission");
            if ((owner != m_baseIdentities.end() && !owner->second.expired()) ||
                (reader != m_physicalReadLeases.end() && reader->second != 0))
                return ReclaimResult::Protected;
            if (m_reclaimedBases.count(key)) return ReclaimResult::Reclaimed;
            if (!remove(key)) return ReclaimResult::Failed;
            if (::u1_evidence_lease_stage) ::u1_evidence_lease_stage(key,"remove_callback_succeeded_locked");
            m_reclaimedBases.insert(key); // same lock as registration: no check/delete/late-pin gap
            m_baseIdentities.erase(key);
            m_retiredBases.erase(std::remove_if(m_retiredBases.begin(),m_retiredBases.end(),
                [key](const RetiredBase& r){return r.baseKey == key;}),m_retiredBases.end());
            return ReclaimResult::Reclaimed;
        }

        void RecordReclaimResult(bool reclaimed)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            ++m_stats.reclaimCandidates;
            if (reclaimed) ++m_stats.reclaimedBases;
            else ++m_stats.reclaimFailures;
        }

        void RecordAppendBatch(AppendBatchEvent event)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            if (event.committed) ++m_stats.appendBatchesCommitted;
            else ++m_stats.appendBatchFailures;
            m_stats.appendBatchRecords += event.records;
            m_stats.appendBatchPayloadBytes += event.payloadBytes;
            m_stats.appendBatchFsyncs += event.fsyncs;
            m_stats.appendBatchProcessWriteBytes += event.processWriteBytes;
            m_appendBatchEvents.emplace_back(std::move(event));
        }

        void RecordAppendBatchCapacityFallback()
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            ++m_stats.appendBatchCapacityFallbacks;
        }

        std::vector<AppendBatchEvent> GetAppendBatchEvents() const
        {
            std::shared_lock<std::shared_mutex> lock(m_writeLock);
            return m_appendBatchEvents;
        }

        std::vector<SizeType> CollectReclaimableBaseKeys()
        {
            auto keys = GetReclaimableBaseKeys();
            for (const auto key : keys) AcknowledgeReclaimedBaseKey(key);
            return keys;
        }

        std::vector<CheckpointRoute> ExportCheckpoint(const Snapshot& snapshot) const
        {
            std::vector<CheckpointRoute> routes;
            if (!snapshot.m_root) return routes;
            routes.reserve(snapshot.m_root->routeToShard.size());
            for (const auto& mapping : snapshot.m_root->routeToShard)
            {
                const auto routeID = mapping.first;
                const auto& shard = snapshot.m_root->shards[mapping.second];
                const auto base = shard->baseVersions.find(routeID);
                const auto delta = shard->routes.find(routeID);
                CheckpointRoute route;
                route.routeID = routeID;
                route.baseKey = base == shard->baseVersions.end() ? routeID : base->second;
                if (delta != shard->routes.end()) route.deltaRecords = delta->second->records;
                routes.emplace_back(std::move(route));
            }
            return routes;
        }

        std::vector<CheckpointRoute> ExportCheckpoint(
            const Snapshot& snapshot, std::vector<SizeType> routeIDs) const
        {
            std::vector<CheckpointRoute> routes;
            if (!snapshot.m_root) return routes;
            std::sort(routeIDs.begin(), routeIDs.end());
            routeIDs.erase(std::unique(routeIDs.begin(), routeIDs.end()), routeIDs.end());
            routes.reserve(routeIDs.size());
            for (const auto routeID : routeIDs)
            {
                const auto shardIndex = FindRouteShard(*snapshot.m_root, routeID);
                if (routeID < 0 || shardIndex == kNoShard) return {};
                const auto& shard = snapshot.m_root->shards[shardIndex];
                const auto base = shard->baseVersions.find(routeID);
                const auto delta = shard->routes.find(routeID);
                CheckpointRoute route;
                route.routeID = routeID;
                route.baseKey = base == shard->baseVersions.end() ? routeID : base->second;
                if (delta != shard->routes.end()) route.deltaRecords = delta->second->records;
                routes.emplace_back(std::move(route));
            }
            return routes;
        }

        std::vector<CheckpointRouteView> ExportCheckpointView(
            const Snapshot& snapshot, std::vector<SizeType> routeIDs) const
        {
            std::vector<CheckpointRouteView> routes;
            if (!snapshot.m_root) return routes;
            std::sort(routeIDs.begin(), routeIDs.end());
            routeIDs.erase(std::unique(routeIDs.begin(), routeIDs.end()), routeIDs.end());
            routes.reserve(routeIDs.size());
            for (const auto routeID : routeIDs)
            {
                const auto shardIndex = FindRouteShard(*snapshot.m_root, routeID);
                if (routeID < 0 || shardIndex == kNoShard) return {};
                const auto& shard = snapshot.m_root->shards[shardIndex];
                const auto base = shard->baseVersions.find(routeID);
                const auto delta = shard->routes.find(routeID);
                routes.push_back(CheckpointRouteView(
                    snapshot, routeID, base == shard->baseVersions.end() ? routeID : base->second,
                    delta == shard->routes.end() ? nullptr : &delta->second->records));
            }
            return routes;
        }

        bool InstallCheckpoint(std::vector<CheckpointRoute> routes)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            auto next = std::make_shared<RootState>();
            std::unordered_map<size_t, std::shared_ptr<Shard>> mutableShards;
            for (auto& route : routes)
            {
                if (route.routeID < 0 || route.baseKey < 0) return false;
                const auto shardIndex = EnsureRouteShard(*next, route.routeID);
                auto shard = MutableShard(*next, shardIndex, mutableShards);
                if (!EnsureBasePin(*shard, route.routeID, route.baseKey)) return false;
                if (route.baseKey != route.routeID) shard->baseVersions[route.routeID] = route.baseKey;
                if (route.deltaRecords.empty()) continue;

                auto delta = std::make_shared<DeltaBlock>();
                delta->firstSequence = m_nextSequence;
                delta->records = std::move(route.deltaRecords);
                for (const auto& record : delta->records) delta->bytes += record.payload.size();
                m_nextSequence += delta->records.size();
                delta->lastSequence = m_nextSequence - 1;
                shard->routes[route.routeID] = std::move(delta);
            }
            Publish(std::move(next));
            return true;
        }

        // Split builds a complete storage topology before the QueryRoot manifest
        // commit. The candidate remains unreachable until PublishCandidate verifies
        // that its captured parent is still current.
        bool BuildCheckpointCandidate(std::vector<CheckpointRoute> routes, const Snapshot& parent,
                                      Snapshot& candidate) const
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            const auto current = std::atomic_load(&m_current);
            if (parent.m_root == nullptr || parent.m_root != current) return false;

            auto next = std::make_shared<RootState>();
            std::unordered_map<size_t, std::shared_ptr<Shard>> mutableShards;
            auto nextSequence = m_nextSequence;
            std::unordered_map<SizeType, bool> seenRoutes;
            for (auto& route : routes)
            {
                if (route.routeID < 0 || route.baseKey < 0 ||
                    !seenRoutes.emplace(route.routeID, true).second)
                    return false;
                const auto shardIndex = EnsureRouteShard(*next, route.routeID);
                auto shard = MutableShard(*next, shardIndex, mutableShards);
                if (!EnsureBasePin(*shard, route.routeID, route.baseKey)) return false;
                if (route.baseKey != route.routeID) shard->baseVersions[route.routeID] = route.baseKey;
                if (route.deltaRecords.empty()) continue;

                auto delta = std::make_shared<DeltaBlock>();
                delta->firstSequence = nextSequence;
                delta->records = std::move(route.deltaRecords);
                for (const auto& record : delta->records) delta->bytes += record.payload.size();
                nextSequence += delta->records.size();
                delta->lastSequence = nextSequence - 1;
                shard->routes[route.routeID] = std::move(delta);
            }
            next->epoch = current->epoch + 1;
            candidate = Snapshot(std::shared_ptr<const RootState>(std::move(next)));
            return true;
        }

        bool PublishCandidate(const Snapshot& parent, const Snapshot& candidate)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            const auto current = std::atomic_load(&m_current);
            if (parent.m_root == nullptr || candidate.m_root == nullptr || parent.m_root != current ||
                candidate.m_root->epoch != current->epoch + 1)
                return false;

            for (const auto& mapping : current->routeToShard)
            {
                const auto routeID = mapping.first;
                const auto& shard = current->shards[mapping.second];
                const auto oldBase = shard->baseVersions.find(routeID);
                const auto oldKey = oldBase == shard->baseVersions.end() ? routeID : oldBase->second;
                const auto newShardIndex = FindRouteShard(*candidate.m_root, routeID);
                SizeType newKey = -1;
                if (newShardIndex != kNoShard)
                {
                    const auto& newShard = candidate.m_root->shards[newShardIndex];
                    const auto newBase = newShard->baseVersions.find(routeID);
                    newKey = newBase == newShard->baseVersions.end() ? routeID : newBase->second;
                }
                if (newKey != oldKey)
                {
                    const auto pin = shard->basePins.find(routeID);
                    if (pin == shard->basePins.end()) return false;
                    m_retiredBases.push_back({pin->second, oldKey});
                }
            }

            std::uint64_t nextSequence = m_nextSequence;
            for (const auto& shard : candidate.m_root->shards)
                for (const auto& route : shard->routes)
                    nextSequence = std::max(nextSequence, route.second->lastSequence + 1);
            m_nextSequence = nextSequence;
            std::atomic_store(&m_current, candidate.m_root);
            ++m_stats.epochSwitches;
            return true;
        }

    private:
        std::shared_ptr<const RootState> m_current;
        mutable std::shared_mutex m_writeLock;
        MaintenanceStats m_stats;
        std::vector<CompactionEvent> m_compactionEvents;
        std::vector<AppendBatchEvent> m_appendBatchEvents;
        struct RetiredBase { std::weak_ptr<const PhysicalBaseIdentity> base; SizeType baseKey; };
        mutable std::unordered_map<SizeType, std::weak_ptr<const PhysicalBaseIdentity>> m_baseIdentities;
        std::unordered_set<SizeType> m_reclaimedBases;

        static SizeType BaseKeyInShard(const Shard& shard, SizeType route)
        {
            const auto base = shard.baseVersions.find(route);
            return base == shard.baseVersions.end() ? route : base->second;
        }
        // Caller holds m_writeLock exclusively, including candidate preparation.
        bool EnsureBasePin(Shard& shard, SizeType route, SizeType base) const
        {
            if (base < 0 || m_reclaimedBases.count(base)) return false;
            auto pin = m_baseIdentities[base].lock();
            if (!pin) { pin = std::make_shared<const PhysicalBaseIdentity>(base); m_baseIdentities[base] = pin; }
            shard.basePins[route] = std::move(pin);
            return true;
        }
        std::vector<RetiredBase> m_retiredBases;
        std::unordered_map<SizeType, size_t> m_physicalReadLeases;
        std::uint64_t m_nextSequence = 1;
        mutable std::array<TraceEvent, 512> m_trace{};
        mutable std::atomic<std::uint64_t> m_traceNext{0};
        mutable std::atomic<std::uint64_t> m_traceDropped{0};
        mutable std::atomic<std::uint64_t> m_traceCandidateNext{0};

        void RecordTrace(TraceOp op, SizeType route, std::uint64_t epoch, std::uint64_t candidate,
                         std::uint64_t beforeFirst, std::uint64_t beforeLast, std::uint64_t beforeRecords,
                         std::uint64_t afterFirst, std::uint64_t afterLast, std::uint64_t afterRecords,
                         std::uint64_t aux) const
        {
            if (std::getenv("SPTAG_COMPACTION_TRACE") == nullptr) return;
            const auto n = m_traceNext.fetch_add(1, std::memory_order_relaxed);
            auto& e = m_trace[n % m_trace.size()];
            if (n >= m_trace.size()) m_traceDropped.fetch_add(1, std::memory_order_relaxed);
            e.monotonicNs.store(static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count()), std::memory_order_relaxed);
            e.thread.store(static_cast<std::uint64_t>(std::hash<std::thread::id>{}(std::this_thread::get_id())),
                           std::memory_order_relaxed);
            e.object.store(reinterpret_cast<std::uintptr_t>(this), std::memory_order_relaxed);
            e.candidate.store(candidate, std::memory_order_relaxed);
            e.op.store(static_cast<std::uint64_t>(op), std::memory_order_relaxed);
            e.route.store(route, std::memory_order_relaxed);
            e.epoch.store(epoch, std::memory_order_relaxed);
            e.beforeFirst.store(beforeFirst, std::memory_order_relaxed); e.beforeLast.store(beforeLast, std::memory_order_relaxed);
            e.beforeRecords.store(beforeRecords, std::memory_order_relaxed); e.afterFirst.store(afterFirst, std::memory_order_relaxed);
            e.afterLast.store(afterLast, std::memory_order_relaxed); e.afterRecords.store(afterRecords, std::memory_order_relaxed);
            e.aux.store(aux, std::memory_order_relaxed);
            e.sequence.store(n + 1, std::memory_order_release);
        }
        void DumpTrace() const
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "compaction_trace next=%llu overwritten=%llu dir=%p\n",
                         static_cast<unsigned long long>(m_traceNext.load()),
                         static_cast<unsigned long long>(m_traceDropped.load()), this);
            for (const auto& e : m_trace) if (e.sequence.load(std::memory_order_acquire) != 0)
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "compaction_trace seq=%llu ns=%llu thread=%llu object=%llx op=%llu route=%lld candidate=%llu epoch=%llu before_first=%llu before_last=%llu before_records=%llu after_first=%llu after_last=%llu after_records=%llu aux=%llu\n",
                             static_cast<unsigned long long>(e.sequence.load()), static_cast<unsigned long long>(e.monotonicNs.load()),
                             static_cast<unsigned long long>(e.thread.load()), static_cast<unsigned long long>(e.object.load()),
                             static_cast<unsigned long long>(e.op.load()),
                             static_cast<long long>(e.route.load()), static_cast<unsigned long long>(e.candidate.load()),
                             static_cast<unsigned long long>(e.epoch.load()),
                             static_cast<unsigned long long>(e.beforeFirst.load()), static_cast<unsigned long long>(e.beforeLast.load()),
                             static_cast<unsigned long long>(e.beforeRecords.load()), static_cast<unsigned long long>(e.afterFirst.load()),
                             static_cast<unsigned long long>(e.afterLast.load()), static_cast<unsigned long long>(e.afterRecords.load()),
                             static_cast<unsigned long long>(e.aux.load()));
        }

        void ReleasePhysicalReadLease(const std::vector<SizeType>& keys)
        {
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            for (const auto key : keys)
            {
                const auto found = m_physicalReadLeases.find(key);
                if (found == m_physicalReadLeases.end()) continue;
                if (found->second > 1) --found->second;
                else m_physicalReadLeases.erase(found);
            }
        }

        std::shared_ptr<RootState> CloneCurrent() const
        {
            return [](const std::shared_ptr<const RootState>& cur){
                if(ShortProbe::enabled()) { size_t total=0,nonempty=0;for(const auto&s:cur->shards){total+=s->routes.size();nonempty+=!s->routes.empty();}ApiStageTrace::Value(400,cur->routeToShard.size());ApiStageTrace::Value(401,total);ApiStageTrace::Value(402,nonempty); }
                ShortProbe::Interval timing(301);return std::make_shared<RootState>(*cur);
            }(std::atomic_load(&m_current));
        }

        void Publish(std::shared_ptr<RootState> next)
        {
            next->epoch = std::atomic_load(&m_current)->epoch + 1;
            std::atomic_store(&m_current, std::shared_ptr<const RootState>(std::move(next)));
            ++m_stats.epochSwitches;
        }

        static size_t DefaultShard(SizeType routeID)
        {
            return static_cast<size_t>(static_cast<std::uint32_t>(routeID)) % kRootShardCount;
        }

        static size_t FindRouteShard(const RootState& root, SizeType routeID)
        {
            const auto found = root.routeToShard.find(routeID);
            return found == root.routeToShard.end() ? kNoShard : found->second;
        }

        static size_t EnsureRouteShard(RootState& root, SizeType routeID)
        {
            const auto found = root.routeToShard.find(routeID);
            if (found != root.routeToShard.end()) return found->second;
            const auto shard = DefaultShard(routeID);
            root.routeToShard.emplace(routeID, shard);
            return shard;
        }

        static std::shared_ptr<Shard> MutableShard(
            RootState& root, size_t shardIndex, std::unordered_map<size_t, std::shared_ptr<Shard>>& mutableShards)
        {
            const auto existing = mutableShards.find(shardIndex);
            if (existing != mutableShards.end()) return existing->second;
            if(ShortProbe::enabled()){ApiStageTrace::Value(405,shardIndex);ApiStageTrace::Value(406,root.shards[shardIndex]->routes.size());ApiStageTrace::Value(407,root.shards[shardIndex]->baseVersions.size());}
            auto shard = [&]{ShortProbe::Interval timing(302);return std::make_shared<Shard>(*root.shards[shardIndex]);}();
            root.shards[shardIndex] = shard;
            mutableShards.emplace(shardIndex, shard);
            return shard;
        }

        static const DeltaBlock* Find(const Snapshot& snapshot, SizeType routeID)
        {
            if (!snapshot.m_root) return nullptr;
            const auto shardIndex = FindRouteShard(*snapshot.m_root, routeID);
            if (shardIndex == kNoShard) return nullptr;
            const auto& shard = snapshot.m_root->shards[shardIndex];
            const auto found = shard->routes.find(routeID);
            return found == shard->routes.end() ? nullptr : found->second.get();
        }
    };

    extern "C" inline void SPTAG_BlockDeltaDirectory_DumpTrace(void* directory)
    {
        if (directory != nullptr)
            static_cast<BlockDeltaDirectory*>(directory)->DumpTraceForTesting();
    }
}

#endif
