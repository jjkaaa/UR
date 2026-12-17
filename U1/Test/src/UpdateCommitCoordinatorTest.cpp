#include "inc/Core/SPANN/UpdateCommitCoordinator.h"

#include <boost/test/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <thread>

using namespace SPTAG::SPANN;

BOOST_AUTO_TEST_SUITE(UpdateCommitCoordinatorTests)

BOOST_AUTO_TEST_CASE(BatchesRequestsAndPublishesExactlyOnce)
{
    using Coordinator = UpdateCommitCoordinator<std::vector<int>>;
    Coordinator::Config config;
    config.maxBatchUpdates = 5;
    config.maxBatchBytes = 1024;
    config.maxTouchedRoutes = 8;
    config.maxWait = std::chrono::milliseconds(100);
    std::atomic<int> executions{0};
    std::shared_ptr<UpdateCommitBatchContext> observed;
    Coordinator coordinator(config,
        [&executions, &observed](const std::shared_ptr<UpdateCommitBatchContext>& context,
                                 const std::vector<std::shared_ptr<const Coordinator::Request>>&) {
            ++executions;
            observed = context;
            return Coordinator::BatchExecutionResult{
                UpdateCommitOutcome::DurableSuccess, 44, true, true};
        });

    Coordinator::Request first;
    first.requestID = 1; first.inputHash = 11; first.updateCount = 3;
    first.payloadBytes = 12; first.payload = {1, 2, 3};
    Coordinator::Request second;
    second.requestID = 2; second.inputHash = 22; second.updateCount = 2;
    second.payloadBytes = 8; second.payload = {4, 5};
    auto firstFuture = coordinator.Submit(first);
    auto duplicateFuture = coordinator.Submit(first);
    BOOST_CHECK(duplicateFuture.valid());
    auto secondFuture = coordinator.Submit(second);
    const auto firstResult = firstFuture.get();
    const auto secondResult = secondFuture.get();
    BOOST_CHECK_EQUAL(static_cast<int>(firstResult.outcome), static_cast<int>(UpdateCommitOutcome::DurableSuccess));
    BOOST_CHECK_EQUAL(static_cast<int>(secondResult.outcome), static_cast<int>(UpdateCommitOutcome::DurableSuccess));
    BOOST_CHECK_EQUAL(firstResult.batchID, secondResult.batchID);
    BOOST_CHECK_EQUAL(firstResult.rootVersion, 44U);
    BOOST_CHECK_EQUAL(executions.load(), 1);
    BOOST_REQUIRE(observed != nullptr);
    BOOST_CHECK_EQUAL(observed->requests.size(), 2U);
    BOOST_CHECK_EQUAL(observed->updateCount, 5U);
    BOOST_CHECK_EQUAL(static_cast<int>(observed->sealReason), static_cast<int>(UpdateBatchSealReason::MaxUpdates));
}

BOOST_AUTO_TEST_CASE(RejectsOversizedAndConflictingRequests)
{
    using Coordinator = UpdateCommitCoordinator<std::vector<int>>;
    Coordinator::Config config;
    config.maxBatchUpdates = 512;
    config.maxBatchBytes = 1024;
    config.maxWait = std::chrono::milliseconds(5);
    Coordinator coordinator(config,
        [](const std::shared_ptr<UpdateCommitBatchContext>&,
           const std::vector<std::shared_ptr<const Coordinator::Request>>&) {
            return Coordinator::BatchExecutionResult{
                UpdateCommitOutcome::DurableSuccess, 1, true, true};
        });
    Coordinator::Request oversized;
    oversized.requestID = 7; oversized.inputHash = 77;
    oversized.updateCount = 4096; oversized.payloadBytes = 4096;
    BOOST_CHECK_EQUAL(static_cast<int>(coordinator.Submit(oversized).get().outcome),
                      static_cast<int>(UpdateCommitOutcome::RequestTooLarge));

    Coordinator::Request request;
    request.requestID = 8; request.inputHash = 88; request.updateCount = 1;
    request.payloadBytes = 4; request.payload = {1};
    auto durable = coordinator.Submit(request);
    const auto conflict = coordinator.Submit(Coordinator::Request{
        8, 89, 1, 4, {}, {2}, Coordinator::Clock::time_point::max()}).get();
    BOOST_CHECK_EQUAL(static_cast<int>(conflict.outcome),
                      static_cast<int>(UpdateCommitOutcome::RequestIDPayloadConflict));
    BOOST_CHECK_EQUAL(static_cast<int>(durable.get().outcome),
                      static_cast<int>(UpdateCommitOutcome::DurableSuccess));
}

BOOST_AUTO_TEST_CASE(CancelTimeoutPauseAndResumeAreBounded)
{
    using Coordinator = UpdateCommitCoordinator<std::vector<int>>;
    Coordinator::Config config;
    config.maxBatchUpdates = 1;
    config.maxWait = std::chrono::seconds(1);
    Coordinator coordinator(config,
        [](const std::shared_ptr<UpdateCommitBatchContext>&,
           const std::vector<std::shared_ptr<const Coordinator::Request>>&) {
            return Coordinator::BatchExecutionResult{
                UpdateCommitOutcome::DurableSuccess, 2, true, true};
        });
    Coordinator::Request cancelled;
    cancelled.requestID = 20; cancelled.inputHash = 20; cancelled.updateCount = 1;
    cancelled.payloadBytes = 4; cancelled.payload = {1};
    const auto cancelledFuture = coordinator.Submit(cancelled);
    BOOST_CHECK_EQUAL(static_cast<int>(coordinator.Cancel(20).outcome),
                      static_cast<int>(UpdateCommitOutcome::Cancelled));
    BOOST_CHECK_EQUAL(static_cast<int>(cancelledFuture.get().outcome),
                      static_cast<int>(UpdateCommitOutcome::Cancelled));

    Coordinator::Request expired;
    expired.requestID = 21; expired.inputHash = 21; expired.updateCount = 1;
    expired.payloadBytes = 4; expired.payload = {1};
    expired.deadline = Coordinator::Clock::now() - std::chrono::milliseconds(1);
    BOOST_CHECK_EQUAL(static_cast<int>(coordinator.Submit(expired).get().outcome),
                      static_cast<int>(UpdateCommitOutcome::AbortedRetryable));
    BOOST_CHECK(coordinator.PauseAndDrain(std::chrono::milliseconds(100)));
    coordinator.Resume();
}

BOOST_AUTO_TEST_CASE(ExactBatchBoundariesAdvanceOneRootPerBatch)
{
    using Coordinator = UpdateCommitCoordinator<std::vector<int>>;

    Coordinator::Config oneConfig;
    oneConfig.maxBatchUpdates = 1;
    oneConfig.maxBatchBytes = 1024;
    oneConfig.maxTouchedRoutes = 8;
    oneConfig.maxWait = std::chrono::milliseconds(100);
    std::atomic<std::uint64_t> oneExecutions{0};
    std::vector<std::shared_ptr<UpdateCommitBatchContext>> oneContexts;
    Coordinator oneCoordinator(oneConfig,
        [&oneExecutions, &oneContexts](const std::shared_ptr<UpdateCommitBatchContext>& context,
                                      const std::vector<std::shared_ptr<const Coordinator::Request>>&) {
            const auto execution = ++oneExecutions;
            oneContexts.push_back(context);
            return Coordinator::BatchExecutionResult{
                UpdateCommitOutcome::DurableSuccess, 100 + execution, true, true};
        });
    Coordinator::Request oneA;
    oneA.requestID = 101; oneA.inputHash = 1001; oneA.updateCount = 1;
    oneA.payloadBytes = 4; oneA.payload = {1};
    Coordinator::Request oneB = oneA;
    oneB.requestID = 102; oneB.inputHash = 1002; oneB.payload = {2};
    const auto oneResultA = oneCoordinator.Submit(oneA).get();
    const auto oneResultB = oneCoordinator.Submit(oneB).get();
    BOOST_CHECK_EQUAL(static_cast<int>(oneResultA.outcome),
                      static_cast<int>(UpdateCommitOutcome::DurableSuccess));
    BOOST_CHECK_EQUAL(static_cast<int>(oneResultB.outcome),
                      static_cast<int>(UpdateCommitOutcome::DurableSuccess));
    BOOST_CHECK_EQUAL(oneExecutions.load(), 2U);
    BOOST_REQUIRE_EQUAL(oneContexts.size(), 2U);
    BOOST_CHECK_EQUAL(oneContexts[0]->updateCount, 1U);
    BOOST_CHECK_EQUAL(oneContexts[1]->updateCount, 1U);
    BOOST_CHECK_EQUAL(oneResultB.batchID, oneResultA.batchID + 1);
    BOOST_CHECK_EQUAL(oneResultA.rootVersion, 101U);
    BOOST_CHECK_EQUAL(oneResultB.rootVersion, 102U);

    Coordinator::Config fullConfig;
    fullConfig.maxBatchUpdates = 512;
    fullConfig.maxBatchBytes = 4096;
    fullConfig.maxTouchedRoutes = 8;
    fullConfig.maxWait = std::chrono::milliseconds(100);
    std::atomic<std::uint64_t> fullExecutions{0};
    std::shared_ptr<UpdateCommitBatchContext> fullContext;
    Coordinator fullCoordinator(fullConfig,
        [&fullExecutions, &fullContext](const std::shared_ptr<UpdateCommitBatchContext>& context,
                                       const std::vector<std::shared_ptr<const Coordinator::Request>>&) {
            ++fullExecutions;
            fullContext = context;
            return Coordinator::BatchExecutionResult{
                UpdateCommitOutcome::DurableSuccess, 201, true, true};
        });
    Coordinator::Request full;
    full.requestID = 512; full.inputHash = 1512; full.updateCount = 512;
    full.payloadBytes = 2048; full.payload.assign(512, 7);
    const auto fullResult = fullCoordinator.Submit(full).get();
    BOOST_CHECK_EQUAL(static_cast<int>(fullResult.outcome),
                      static_cast<int>(UpdateCommitOutcome::DurableSuccess));
    BOOST_CHECK_EQUAL(fullExecutions.load(), 1U);
    BOOST_REQUIRE(fullContext != nullptr);
    BOOST_CHECK_EQUAL(fullContext->updateCount, 512U);
    BOOST_CHECK_EQUAL(fullResult.batchID, 1U);
    BOOST_CHECK_EQUAL(fullResult.rootVersion, 201U);
    BOOST_CHECK(fullResult.durable);
    BOOST_CHECK(fullResult.published);
}

BOOST_AUTO_TEST_CASE(OversizedByOneIsRejectedBeforeQueueAndRegistry)
{
    using Coordinator = UpdateCommitCoordinator<std::vector<int>>;
    Coordinator::Config config;
    config.maxBatchUpdates = 512;
    config.maxBatchBytes = 4096;
    config.maxTouchedRoutes = 8;
    config.maxWait = std::chrono::milliseconds(100);
    std::atomic<std::uint64_t> executions{0};
    std::shared_ptr<UpdateCommitBatchContext> observed;
    Coordinator coordinator(config,
        [&executions, &observed](const std::shared_ptr<UpdateCommitBatchContext>& context,
                                 const std::vector<std::shared_ptr<const Coordinator::Request>>&) {
            ++executions;
            observed = context;
            return Coordinator::BatchExecutionResult{
                UpdateCommitOutcome::DurableSuccess, 301, true, true};
        });

    Coordinator::Request oversized;
    oversized.requestID = 513; oversized.inputHash = 1513; oversized.updateCount = 513;
    oversized.payloadBytes = 2052; oversized.payload.assign(513, 8);
    const auto rejected = coordinator.Submit(oversized).get();
    BOOST_CHECK_EQUAL(static_cast<int>(rejected.outcome),
                      static_cast<int>(UpdateCommitOutcome::RequestTooLarge));
    BOOST_CHECK_EQUAL(executions.load(), 0U);
    BOOST_CHECK_EQUAL(coordinator.QueueSize(), 0U);

    Coordinator::Request legal;
    legal.requestID = oversized.requestID; legal.inputHash = 2513; legal.updateCount = 1;
    legal.payloadBytes = 4; legal.payload = {9};
    const auto accepted = coordinator.Submit(legal).get();
    BOOST_CHECK_EQUAL(static_cast<int>(accepted.outcome),
                      static_cast<int>(UpdateCommitOutcome::DurableSuccess));
    BOOST_CHECK_EQUAL(executions.load(), 1U);
    BOOST_REQUIRE(observed != nullptr);
    BOOST_CHECK_EQUAL(observed->updateCount, 1U);
    BOOST_CHECK_EQUAL(accepted.batchID, 1U);
    BOOST_CHECK_EQUAL(accepted.rootVersion, 301U);
}

BOOST_AUTO_TEST_SUITE_END()
