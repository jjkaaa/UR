// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#ifndef _SPTAG_SPANN_UPDATECOMMITCOORDINATOR_H_
#define _SPTAG_SPANN_UPDATECOMMITCOORDINATOR_H_

#include "ApiStageTrace.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#ifdef SPTAG_COORDINATOR_OBSERVABILITY
#include <iostream>
#endif
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

extern "C" void u1_perf_batch_event(const void*,int,unsigned long long,int) __attribute__((weak));

namespace SPTAG::SPANN
{
    enum class UpdateCommitOutcome : std::uint8_t
    {
        DurableSuccess = 0,
        PendingRetryable = 1,
        AbortedRetryable = 2,
        RequestTooLarge = 3,
        RequestIDPayloadConflict = 4,
        QueueFull = 5,
        Cancelled = 6,
        Failed = 7,
        CommitUnknown = 8, // requires authoritative reopen; not an uncommitted/retryable decision
    };

    enum class UpdateBatchSealReason : std::uint8_t
    {
        None = 0,
        MaxUpdates = 1,
        MaxBytes = 2,
        MaxTouchedRoutes = 3,
        MaxWait = 4,
        Drain = 5,
        Shutdown = 6,
    };

    inline const char* UpdateBatchSealReasonName(UpdateBatchSealReason reason)
    {
        switch (reason)
        {
        case UpdateBatchSealReason::MaxUpdates: return "max_updates";
        case UpdateBatchSealReason::MaxBytes: return "max_bytes";
        case UpdateBatchSealReason::MaxTouchedRoutes: return "max_touched_routes";
        case UpdateBatchSealReason::MaxWait: return "max_wait";
        case UpdateBatchSealReason::Drain: return "drain";
        case UpdateBatchSealReason::Shutdown: return "shutdown";
        default: return "none";
        }
    }

    struct UpdateRequestDecisionEntry
    {
        std::uint64_t requestID = 0;
        std::uint64_t inputHash = 0;
        std::uint64_t updateCount = 0;
        std::uint64_t firstVID = 0;
        std::uint64_t lastVID = 0;

        bool operator==(const UpdateRequestDecisionEntry& other) const
        {
            return requestID == other.requestID && inputHash == other.inputHash &&
                   updateCount == other.updateCount && firstVID == other.firstVID &&
                   lastVID == other.lastVID;
        }
    };

    struct UpdateCommitBatchContext
    {
        std::uint64_t batchID = 0;
        std::uint64_t transactionID = 0;
        std::uint64_t updateCount = 0;
        std::uint64_t payloadBytes = 0;
        std::uint64_t touchedRoutes = 0;
        std::uint64_t requestTableHash = 0;
        std::size_t maxBatchUpdates = 0;
        std::size_t maxBatchBytes = 0;
        std::size_t maxTouchedRoutes = 0;
        std::uint64_t coordinatorQueueWaitUs = 0;
        std::chrono::steady_clock::time_point firstAcceptedAt{};
        UpdateBatchSealReason sealReason = UpdateBatchSealReason::None;
        std::vector<UpdateRequestDecisionEntry> requests;
    };

    inline std::uint64_t HashUpdateRequestDecisionTable(
        const std::vector<UpdateRequestDecisionEntry>& entries)
    {
        std::uint64_t hash = 1469598103934665603ULL;
        const auto add = [&hash](std::uint64_t value) {
            for (int byte = 0; byte < 8; ++byte)
            {
                hash ^= static_cast<std::uint8_t>(value >> (byte * 8));
                hash *= 1099511628211ULL;
            }
        };
        for (const auto& entry : entries)
        {
            add(entry.requestID); add(entry.inputHash); add(entry.updateCount);
            add(entry.firstVID); add(entry.lastVID);
        }
        return hash;
    }

    struct UpdateCommitResult
    {
        UpdateCommitOutcome outcome = UpdateCommitOutcome::Failed;
        std::uint64_t requestID = 0;
        std::uint64_t batchID = 0;
        std::uint64_t transactionID = 0;
        std::uint64_t rootVersion = 0;
        std::uint64_t firstVID = 0;
        std::uint64_t lastVID = 0;
        bool durable = false;
        bool published = false;
        UpdateBatchSealReason sealReason = UpdateBatchSealReason::None;
    };

    // A single-owner coordinator. Writers only enqueue immutable requests and
    // wait on shared futures; the worker is the sole batch executor.
    template <typename Payload>
    class UpdateCommitCoordinator
    {
        public:
        using Clock = std::chrono::steady_clock;
        using Future = std::shared_future<UpdateCommitResult>;

        struct Config
        {
            std::size_t maxBatchUpdates = 512;
            std::size_t maxBatchBytes = 64 * 1024 * 1024;
            std::size_t maxTouchedRoutes = 512;
            // Zero preserves exact-route-only accounting for standalone users.
            // Production SPANN sets this to ReplicaCount so admission and sealing
            // can use a safe route upper bound before exact routing is available.
            std::size_t maxRoutesPerUpdate = 0;
            std::chrono::microseconds maxWait{2000};
            std::size_t maxQueueRequests = 4096;
            std::size_t maxQueueUpdates = 4096;
            std::size_t maxQueueBytes = 256 * 1024 * 1024;
        };
        Config ConfigForTesting() const { return m_config; }

        struct Request
        {
            std::uint64_t requestID = 0;
            std::uint64_t inputHash = 0;
            std::size_t updateCount = 0;
            std::size_t payloadBytes = 0;
            std::vector<std::int64_t> touchedRoutes;
            Payload payload;
            Clock::time_point deadline = Clock::time_point::max();
        };

        struct BatchExecutionResult
        {
            UpdateCommitOutcome outcome = UpdateCommitOutcome::Failed;
            std::uint64_t rootVersion = 0;
            bool durable = false;
            bool published = false;
        };

        using Executor = std::function<BatchExecutionResult(
            const std::shared_ptr<UpdateCommitBatchContext>&,
            const std::vector<std::shared_ptr<const Request>>&) >;
        using Publisher = std::function<bool(UpdateCommitResult&)>;

        UpdateCommitCoordinator(Config config, Executor executor, std::uint64_t nextBatchID = 1,
                                Publisher publisher = {})
            : m_config(std::move(config)), m_executor(std::move(executor)),
              m_publisher(std::move(publisher)), m_nextBatchID(nextBatchID)
        {
            m_worker = std::thread([this] { WorkerLoop(); });
        }

        ~UpdateCommitCoordinator() { Shutdown(std::chrono::milliseconds(5000)); }

        UpdateCommitCoordinator(const UpdateCommitCoordinator&) = delete;
        UpdateCommitCoordinator& operator=(const UpdateCommitCoordinator&) = delete;

        Future Submit(Request request)
        {
            ApiStageTrace::Context observationContext(request.requestID);ApiStageTrace::Span observation(3);
            if (request.requestID == 0 || request.inputHash == 0 || request.updateCount == 0)
                return Ready(request.requestID, UpdateCommitOutcome::Failed);
            if (request.updateCount > m_config.maxBatchUpdates ||
                request.payloadBytes > m_config.maxBatchBytes)
                return Ready(request.requestID, UpdateCommitOutcome::RequestTooLarge);
            const auto routeUpperBound = RequestRouteUpperBound(request);
            if (routeUpperBound > m_config.maxTouchedRoutes)
            {
                m_earlyRouteCapRejections.fetch_add(1, std::memory_order_acq_rel);
#ifdef SPTAG_COORDINATOR_OBSERVABILITY
                std::cerr << "U1_EARLY_ROUTE_CAP_REJECTION,request=" << request.requestID
                          << ",updates=" << request.updateCount
                          << ",routes_upper_bound=" << routeUpperBound
                          << ",cap=" << m_config.maxTouchedRoutes << std::endl;
#endif
                return Ready(request.requestID, UpdateCommitOutcome::RequestTooLarge);
            }

            std::unique_lock<std::mutex> lock(m_lock);
            const auto existing = m_registry.find(request.requestID);
            if (existing != m_registry.end())
            {
                if (existing->second->request->inputHash != request.inputHash)
                    return Ready(request.requestID, UpdateCommitOutcome::RequestIDPayloadConflict);
                // A durable decision owns the request ID forever.  If its only
                // missing step is publication, retry that exact decision rather
                // than staging data or allocating VIDs again.
                if (existing->second->completed && existing->second->result.durable &&
                    !existing->second->result.published && m_publisher)
                {
                    auto entry = existing->second;
                    auto result = entry->result;
                    lock.unlock();
                    const bool published = m_publisher(result);
                    lock.lock();
                    if (published)
                    {
                        result.outcome = UpdateCommitOutcome::DurableSuccess;
                        result.durable = result.published = true;
                        entry->result = result;
                        return Ready(std::move(result));
                    }
                    return Ready(std::move(result));
                }
                // Before a durable decision, retryable/cancelled completion does
                // not consume the stable request ID.  Replace the completed
                // attempt with a new future for the same payload hash.
                if (existing->second->completed && !existing->second->result.durable &&
                    existing->second->result.outcome != UpdateCommitOutcome::DurableSuccess &&
                    existing->second->result.outcome != UpdateCommitOutcome::CommitUnknown)
                    m_registry.erase(existing);
                else
                    return existing->second->future;
            }
            if (!m_accepting || m_queue.size() >= m_config.maxQueueRequests ||
                request.updateCount > m_config.maxQueueUpdates - std::min(m_queueUpdates, m_config.maxQueueUpdates) ||
                request.payloadBytes > m_config.maxQueueBytes - std::min(m_queueBytes, m_config.maxQueueBytes))
                return Ready(request.requestID, UpdateCommitOutcome::QueueFull);

            auto entry = std::make_shared<Entry>();
            entry->request = std::make_shared<Request>(std::move(request));
            entry->acceptedAt = Clock::now();
            entry->future = entry->promise.get_future().share();
            m_registry.emplace(entry->request->requestID, entry);
            m_queue.emplace_back(entry);
            m_queueUpdates += entry->request->updateCount;
            m_queueBytes += entry->request->payloadBytes;
            m_cv.notify_one();
            return entry->future;
        }

        UpdateCommitResult Lookup(std::uint64_t requestID) const
        {
            std::lock_guard<std::mutex> lock(m_lock);
            const auto found = m_registry.find(requestID);
            if (found == m_registry.end()) return MakeResult(requestID, UpdateCommitOutcome::Failed);
            if (!found->second->completed)
                return MakeResult(requestID, UpdateCommitOutcome::PendingRetryable);
            return found->second->result;
        }

#ifdef SPTAG_COORDINATOR_OBSERVABILITY
        void ResetEarlyRouteCapRejectionCountForTesting()
        {
            m_earlyRouteCapRejections.store(0, std::memory_order_release);
        }

        std::uint64_t EarlyRouteCapRejectionCountForTesting() const
        {
            return m_earlyRouteCapRejections.load(std::memory_order_acquire);
        }
#endif

        std::uint64_t EarlyRouteCapRejectionCountForDiagnostics() const
        {
            return m_earlyRouteCapRejections.load(std::memory_order_acquire);
        }

        UpdateCommitResult Cancel(std::uint64_t requestID)
        {
            std::lock_guard<std::mutex> lock(m_lock);
            const auto found = m_registry.find(requestID);
            if (found == m_registry.end()) return MakeResult(requestID, UpdateCommitOutcome::Failed);
            auto& entry = found->second;
            if (entry->completed) return entry->result; // Durable always wins over cancel/timeout.
            if (entry->sealed) return MakeResult(requestID, UpdateCommitOutcome::PendingRetryable);
            const auto queued = std::find(m_queue.begin(), m_queue.end(), entry);
            if (queued == m_queue.end()) return MakeResult(requestID, UpdateCommitOutcome::PendingRetryable);
            m_queueUpdates -= entry->request->updateCount;
            m_queueBytes -= entry->request->payloadBytes;
            m_queue.erase(queued);
            CompleteLocked(entry, MakeResult(requestID, UpdateCommitOutcome::Cancelled));
            m_idle.notify_all();
            return entry->result;
        }

        UpdateCommitResult Timeout(std::uint64_t requestID)
        {
            std::lock_guard<std::mutex> lock(m_lock);
            const auto found = m_registry.find(requestID);
            if (found == m_registry.end()) return MakeResult(requestID, UpdateCommitOutcome::Failed);
            auto& entry = found->second;
            if (entry->completed) return entry->result; // A durable decision always wins.
            if (entry->sealed) return MakeResult(requestID, UpdateCommitOutcome::PendingRetryable);
            const auto queued = std::find(m_queue.begin(), m_queue.end(), entry);
            if (queued == m_queue.end()) return MakeResult(requestID, UpdateCommitOutcome::PendingRetryable);
            m_queueUpdates -= entry->request->updateCount;
            m_queueBytes -= entry->request->payloadBytes;
            m_queue.erase(queued);
            CompleteLocked(entry, MakeResult(requestID, UpdateCommitOutcome::AbortedRetryable));
            m_idle.notify_all();
            return entry->result;
        }

        bool Drain(std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(m_lock);
            m_draining = true;
            m_cv.notify_all();
            const bool done = m_idle.wait_for(lock, timeout, [this] {
                return m_queue.empty() && !m_active;
            });
            m_draining = false;
            return done;
        }

        bool PauseAndDrain(std::chrono::milliseconds timeout)
        {
            {
                std::lock_guard<std::mutex> lock(m_lock);
                m_accepting = false;
            }
            return Drain(timeout);
        }

        void Resume()
        {
            std::lock_guard<std::mutex> lock(m_lock);
            if (!m_stopping && !m_stopped) m_accepting = true;
        }

        void RestoreDurable(const std::vector<UpdateRequestDecisionEntry>& requests,
                            std::uint64_t batchID, std::uint64_t transactionID,
                            std::uint64_t rootVersion)
        {
            std::lock_guard<std::mutex> lock(m_lock);
            m_nextBatchID = std::max(m_nextBatchID, batchID + 1);
            for (const auto& request : requests)
            {
                if (request.requestID == 0 || request.inputHash == 0 ||
                    m_registry.find(request.requestID) != m_registry.end()) continue;
                auto entry = std::make_shared<Entry>();
                auto restored = std::make_shared<Request>();
                restored->requestID = request.requestID;
                restored->inputHash = request.inputHash;
                restored->updateCount = request.updateCount;
                entry->request = std::move(restored);
                entry->future = entry->promise.get_future().share();
                auto result = MakeResult(request.requestID, UpdateCommitOutcome::DurableSuccess);
                result.batchID = batchID;
                result.transactionID = transactionID;
                result.rootVersion = rootVersion;
                result.firstVID = request.firstVID;
                result.lastVID = request.lastVID;
                result.durable = result.published = true;
                CompleteLocked(entry, std::move(result));
                m_registry.emplace(request.requestID, std::move(entry));
            }
        }

        bool Shutdown(std::chrono::milliseconds timeout)
        {
            {
                std::lock_guard<std::mutex> lock(m_lock);
                if (m_stopped) return true;
                m_accepting = false;
                m_stopping = true;
                m_cv.notify_all();
            }
            const bool drained = Drain(timeout);
            if (m_worker.joinable()) m_worker.join();
            std::lock_guard<std::mutex> lock(m_lock);
            m_stopped = true;
            return drained;
        }

        std::size_t QueueSize() const
        {
            std::lock_guard<std::mutex> lock(m_lock);
            return m_queue.size();
        }

        static std::uint64_t HashRequestTable(const std::vector<UpdateRequestDecisionEntry>& entries)
        {
            return HashUpdateRequestDecisionTable(entries);
        }

    private:
        struct Entry
        {
            std::shared_ptr<const Request> request;
            Clock::time_point acceptedAt;
            std::promise<UpdateCommitResult> promise;
            Future future;
            bool sealed = false;
            bool completed = false;
            UpdateCommitResult result;
        };

        static std::size_t UniqueRouteCount(const std::vector<std::int64_t>& routes)
        {
            return std::set<std::int64_t>(routes.begin(), routes.end()).size();
        }

        static UpdateCommitResult MakeResult(std::uint64_t requestID, UpdateCommitOutcome outcome)
        {
            UpdateCommitResult result;
            result.requestID = requestID;
            result.outcome = outcome;
            return result;
        }

        static Future Ready(std::uint64_t requestID, UpdateCommitOutcome outcome)
        {
            std::promise<UpdateCommitResult> promise;
            promise.set_value(MakeResult(requestID, outcome));
            return promise.get_future().share();
        }

        static Future Ready(UpdateCommitResult result)
        {
            std::promise<UpdateCommitResult> promise;
            promise.set_value(std::move(result));
            return promise.get_future().share();
        }

        void CompleteLocked(const std::shared_ptr<Entry>& entry, UpdateCommitResult result)
        {
            if (entry->completed) return;
            entry->result = std::move(result);
            entry->completed = true;
            entry->promise.set_value(entry->result);
        }

        static std::size_t SaturatingAdd(std::size_t left, std::size_t right)
        {
            return left > (std::numeric_limits<std::size_t>::max)() - right
                ? (std::numeric_limits<std::size_t>::max)()
                : left + right;
        }

        std::size_t RequestEstimatedRouteCount(const Request& request) const
        {
            if (m_config.maxRoutesPerUpdate == 0) return 0;
            return request.updateCount >
                    (std::numeric_limits<std::size_t>::max)() / m_config.maxRoutesPerUpdate
                ? (std::numeric_limits<std::size_t>::max)()
                : request.updateCount * m_config.maxRoutesPerUpdate;
        }

        std::size_t RequestRouteUpperBound(const Request& request) const
        {
            return std::max(UniqueRouteCount(request.touchedRoutes),
                            RequestEstimatedRouteCount(request));
        }

        std::size_t EffectiveRouteCount(const std::set<std::int64_t>& routes,
                                        std::size_t estimatedRoutes) const
        {
            return std::max(routes.size(), estimatedRoutes);
        }

        bool WouldExceed(const std::vector<std::shared_ptr<Entry>>& batch,
                         std::size_t updates, std::size_t bytes,
                         std::size_t estimatedRoutes,
                         const std::set<std::int64_t>& routes,
                         const std::shared_ptr<Entry>& next) const
        {
            if (batch.empty()) return false;
            auto combinedRoutes = routes;
            combinedRoutes.insert(next->request->touchedRoutes.begin(), next->request->touchedRoutes.end());
            const auto combinedEstimate = SaturatingAdd(
                estimatedRoutes, RequestEstimatedRouteCount(*next->request));
            return updates + next->request->updateCount > m_config.maxBatchUpdates ||
                   bytes + next->request->payloadBytes > m_config.maxBatchBytes ||
                   EffectiveRouteCount(combinedRoutes, combinedEstimate) > m_config.maxTouchedRoutes;
        }

        void WorkerLoop()
        {
            std::unique_lock<std::mutex> lock(m_lock);
            while (true)
            {
                m_cv.wait(lock, [this] { return m_stopping || !m_queue.empty(); });
                if (m_queue.empty() && m_stopping) break;
                if (m_queue.empty()) continue;

                const auto firstAccepted = m_queue.front()->acceptedAt;
                const auto waitDeadline = firstAccepted + m_config.maxWait;
                std::vector<std::shared_ptr<Entry>> entries;
                std::size_t updates = 0, bytes = 0;
                std::size_t estimatedRoutes = 0;
                std::set<std::int64_t> routes;
                UpdateBatchSealReason seal = UpdateBatchSealReason::None;
                while (true)
                {
                    while (!m_queue.empty())
                    {
                        auto next = m_queue.front();
                        if (Clock::now() >= next->request->deadline)
                        {
                            m_queue.pop_front();
                            m_queueUpdates -= next->request->updateCount;
                            m_queueBytes -= next->request->payloadBytes;
                            CompleteLocked(next, MakeResult(next->request->requestID,
                                                           UpdateCommitOutcome::AbortedRetryable));
                            continue;
                        }
                        if (WouldExceed(entries, updates, bytes, estimatedRoutes, routes, next))
                        {
                            const auto combinedUpdates = updates + next->request->updateCount;
                            const auto combinedBytes = bytes + next->request->payloadBytes;
                            seal = combinedUpdates > m_config.maxBatchUpdates ? UpdateBatchSealReason::MaxUpdates :
                                   combinedBytes > m_config.maxBatchBytes ? UpdateBatchSealReason::MaxBytes :
                                   UpdateBatchSealReason::MaxTouchedRoutes;
                            break;
                        }
                        m_queue.pop_front();
                        m_queueUpdates -= next->request->updateCount;
                        m_queueBytes -= next->request->payloadBytes;
                        next->sealed = true;
                        updates += next->request->updateCount;
                        bytes += next->request->payloadBytes;
                        estimatedRoutes = SaturatingAdd(
                            estimatedRoutes, RequestEstimatedRouteCount(*next->request));
                        routes.insert(next->request->touchedRoutes.begin(), next->request->touchedRoutes.end());
                        entries.emplace_back(std::move(next));
                        if (updates == m_config.maxBatchUpdates) { seal = UpdateBatchSealReason::MaxUpdates; break; }
                        if (bytes == m_config.maxBatchBytes) { seal = UpdateBatchSealReason::MaxBytes; break; }
                        if (EffectiveRouteCount(routes, estimatedRoutes) == m_config.maxTouchedRoutes)
                        { seal = UpdateBatchSealReason::MaxTouchedRoutes; break; }
                    }
                    if (seal != UpdateBatchSealReason::None || m_draining || m_stopping || Clock::now() >= waitDeadline)
                    {
                        if (seal == UpdateBatchSealReason::None)
                            seal = m_stopping ? UpdateBatchSealReason::Shutdown :
                                   m_draining ? UpdateBatchSealReason::Drain : UpdateBatchSealReason::MaxWait;
                        break;
                    }
                    m_cv.wait_until(lock, waitDeadline);
                }
                if (entries.empty()) { m_idle.notify_all(); continue; }

                auto context = std::make_shared<UpdateCommitBatchContext>();
                context->batchID = m_nextBatchID++;
                context->transactionID = context->batchID;
                context->updateCount = updates;
                context->payloadBytes = bytes;
                context->touchedRoutes = EffectiveRouteCount(routes, estimatedRoutes);
                context->sealReason = seal;
                context->maxBatchUpdates = m_config.maxBatchUpdates;
                context->maxBatchBytes = m_config.maxBatchBytes;
                context->maxTouchedRoutes = m_config.maxTouchedRoutes;
                context->firstAcceptedAt = firstAccepted;
                context->coordinatorQueueWaitUs = static_cast<std::uint64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        Clock::now() - firstAccepted).count());
                std::vector<std::shared_ptr<const Request>> requests;
                requests.reserve(entries.size());
                for (const auto& entry : entries)
                {
                    requests.emplace_back(entry->request);
                    context->requests.push_back({entry->request->requestID, entry->request->inputHash,
                                                 entry->request->updateCount, 0, 0});
                }
                context->requestTableHash = HashRequestTable(context->requests);
                m_active = true;
                lock.unlock();
                if (::u1_perf_batch_event) ::u1_perf_batch_event(context.get(),0,
                    std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count(),-1);
                BatchExecutionResult execution;
                try { execution = m_executor(context, requests); }
                catch (...) { execution = {}; }
                if (::u1_perf_batch_event) ::u1_perf_batch_event(context.get(),1,
                    std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count(),static_cast<int>(execution.outcome));
                lock.lock();
                for (std::size_t index = 0; index < entries.size(); ++index)
                {
                    auto result = MakeResult(entries[index]->request->requestID, execution.outcome);
                    result.batchID = context->batchID;
                    result.transactionID = context->transactionID;
                    result.rootVersion = execution.rootVersion;
                    result.durable = execution.durable;
                    result.published = execution.published;
                    result.sealReason = context->sealReason;
                    if (index < context->requests.size())
                    {
                        result.firstVID = context->requests[index].firstVID;
                        result.lastVID = context->requests[index].lastVID;
                    }
                    // Scheme A never exposes success without both conditions.
                    if (result.outcome == UpdateCommitOutcome::DurableSuccess &&
                        (!result.durable || !result.published))
                        result.outcome = UpdateCommitOutcome::PendingRetryable;
                    CompleteLocked(entries[index], std::move(result));
                }
                m_active = false;
                m_idle.notify_all();
            }
            for (auto& entry : m_queue)
                CompleteLocked(entry, MakeResult(entry->request->requestID,
                                                  UpdateCommitOutcome::AbortedRetryable));
            m_queue.clear();
            m_queueUpdates = m_queueBytes = 0;
            m_idle.notify_all();
        }

        Config m_config;
        Executor m_executor;
        Publisher m_publisher;
        mutable std::mutex m_lock;
        std::condition_variable m_cv;
        std::condition_variable m_idle;
        std::deque<std::shared_ptr<Entry>> m_queue;
        std::map<std::uint64_t, std::shared_ptr<Entry>> m_registry;
        std::thread m_worker;
        std::uint64_t m_nextBatchID = 1;
        std::size_t m_queueUpdates = 0;
        std::size_t m_queueBytes = 0;
        bool m_accepting = true;
        bool m_active = false;
        bool m_draining = false;
        bool m_stopping = false;
        bool m_stopped = false;
        std::atomic<std::uint64_t> m_earlyRouteCapRejections{0};
    };
}

#endif
