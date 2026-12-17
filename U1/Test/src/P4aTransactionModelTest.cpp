#include "inc/P4aTransactionModel.h"

#include <boost/test/unit_test.hpp>
#include <cstdlib>
#include <filesystem>
#include <string>

namespace
{
using SPTAG::P4a::ClientOutcome;
using SPTAG::P4a::Decision;
using SPTAG::P4a::State;
using SPTAG::P4a::TransactionModel;

std::filesystem::path ModelPath(const std::string& name)
{
    return std::filesystem::temp_directory_path() / ("sptag_p4a_" + name + ".log");
}

Decision MakeDecision(const std::string& request, const std::string& transaction,
                      std::uint64_t parentRoot, std::uint64_t candidateRoot)
{
    Decision d;
    d.requestID = request; d.batchID = "batch-" + request; d.transactionID = transaction;
    d.updateCount = 4; d.firstVID = 10; d.lastVID = 13; d.mainHighWater = 14;
    d.postingHighWater = 22; d.sampleCount = 14; d.mappingVersion = 7;
    d.visibilityVersion = 8; d.parentRoot = parentRoot; d.candidateRoot = candidateRoot;
    d.artifactHash = "hash-" + request;
    return d;
}
}

BOOST_AUTO_TEST_SUITE(P4aTransactionModel)

BOOST_AUTO_TEST_CASE(PersistentDecisionAndIdempotentRetry)
{
    const auto path = ModelPath("decision_model");
    std::error_code ec; std::filesystem::remove(path, ec);
    TransactionModel model(path);
    auto d = MakeDecision("r1", "tx1", 4, 5);
    BOOST_REQUIRE(model.Accept(d));
    BOOST_CHECK(model.Lookup("r1") == State::Pending);
    BOOST_REQUIRE(model.Commit("r1"));
    BOOST_CHECK(model.Lookup("r1") == State::Durable);
    BOOST_REQUIRE(model.Accept(d));
    BOOST_CHECK(model.Lookup("r1") == State::Durable);
    TransactionModel reopened(path);
    BOOST_REQUIRE(reopened.Reopen());
    Decision got;
    BOOST_CHECK(reopened.Lookup("r1", &got) == State::Durable);
    BOOST_CHECK_EQUAL(got.batchID, "batch-r1");
    BOOST_CHECK_EQUAL(got.candidateRoot, 5);
    std::filesystem::remove(path, ec);
}

BOOST_AUTO_TEST_CASE(FailpointsExposePendingAndAborted)
{
    const auto path = ModelPath("failpoint");
    std::error_code ec; std::filesystem::remove(path, ec);
    TransactionModel model(path);
    auto d = MakeDecision("r2", "tx2", 1, 2);
    setenv("SPTAG_P4A_FAILPOINT", "before_durable", 1);
    BOOST_REQUIRE(model.Accept(d));
    BOOST_CHECK(!model.Commit("r2"));
    BOOST_CHECK(model.Lookup("r2") == State::Pending);
    unsetenv("SPTAG_P4A_FAILPOINT");
    BOOST_REQUIRE(model.Abort("r2"));
    BOOST_CHECK(model.Lookup("r2") == State::Aborted);
    std::filesystem::remove(path, ec);
}

BOOST_AUTO_TEST_CASE(TenMigrationFailpointMatrixAndRecoveryOracles)
{
    struct Row { const char* stage; State state; std::uint64_t memoryRoot; std::uint64_t reopenRoot; };
    const Row rows[] = {
        {"before_data_stage", State::Unknown, 3, 3},
        {"after_data_stage", State::Pending, 3, 3},
        {"before_candidate_prepare", State::Unknown, 3, 3},
        {"after_candidate_prepare", State::Pending, 3, 3},
        {"before_durable_commit", State::Unknown, 3, 3},
        {"after_durable_commit", State::Durable, 3, 4},
        {"before_publish", State::Durable, 3, 4},
        {"after_publish", State::Durable, 4, 4},
        {"before_ack", State::Durable, 4, 4},
        {"after_ack", State::Durable, 4, 4},
    };
    for (const auto& row : rows)
    {
        const auto path = ModelPath(row.stage);
        std::error_code ec; std::filesystem::remove(path, ec);
        TransactionModel model(path);
        const auto observed = model.ExecuteAndObserve(MakeDecision("req", "tx", 3, 4), row.stage);
        TransactionModel reopened(path, 3);
        BOOST_REQUIRE(reopened.Reopen());
        Decision got;
        const State reopenedState = reopened.Lookup("req", &got);
        BOOST_CHECK(observed.recoveredState == row.state);
        BOOST_CHECK_EQUAL(observed.crashMemoryRoot, row.memoryRoot);
        BOOST_CHECK_EQUAL(observed.reopenRoot, row.reopenRoot);
        BOOST_CHECK_EQUAL(reopened.MemoryRoot(), row.reopenRoot);
        BOOST_CHECK(reopenedState == row.state);
        if (row.state != State::Unknown)
        {
            BOOST_CHECK_EQUAL(got.requestID, "req");
            BOOST_CHECK_EQUAL(got.batchID, "batch-req");
            BOOST_CHECK_EQUAL(got.transactionID, "tx");
            BOOST_CHECK_EQUAL(got.updateCount, 4);
            BOOST_CHECK_EQUAL(got.mainHighWater, 14);
            BOOST_CHECK_EQUAL(got.postingHighWater, 22);
            BOOST_CHECK_EQUAL(got.parentRoot, 3);
            BOOST_CHECK_EQUAL(got.candidateRoot, 4);
        }
        BOOST_TEST_MESSAGE(std::string("P4A_MATRIX,") + row.stage + ",state=" +
            (row.state == State::Unknown ? "unknown" : row.state == State::Pending ? "pending" : "durable") +
            ",crash_memory_root=" + std::to_string(observed.crashMemoryRoot) +
            ",reopen_root=" + std::to_string(observed.reopenRoot));
        std::filesystem::remove(path, ec);
    }
}

BOOST_AUTO_TEST_CASE(JournalReplayCrashIsAtomicAcrossThreeRecoveryCycles)
{
    const auto path = ModelPath("replay_crash");
    std::error_code ec; std::filesystem::remove(path, ec);
    TransactionModel seed(path);
    BOOST_REQUIRE(seed.Accept(MakeDecision("durable", "tx1", 1, 2)));
    BOOST_REQUIRE(seed.Commit("durable"));
    BOOST_REQUIRE(seed.Accept(MakeDecision("pending", "tx2", 2, 3)));

    TransactionModel recovered(path);
    BOOST_REQUIRE(recovered.Reopen());
    BOOST_CHECK_EQUAL(recovered.RegistrySize(), 2);
    BOOST_CHECK(recovered.Lookup("durable") == State::Durable);
    BOOST_CHECK(recovered.Lookup("pending") == State::Pending);
    for (std::size_t crashAfter = 1; crashAfter <= 3; ++crashAfter)
    {
        BOOST_CHECK(!recovered.Reopen(crashAfter));
        BOOST_CHECK_EQUAL(recovered.RegistrySize(), 2);
        BOOST_CHECK(recovered.Lookup("durable") == State::Durable);
        BOOST_CHECK(recovered.Lookup("pending") == State::Pending);
        BOOST_REQUIRE(recovered.Reopen());
        BOOST_CHECK_EQUAL(recovered.RegistrySize(), 2);
        BOOST_CHECK(recovered.Outcome("durable") == ClientOutcome::DurableSuccess);
        BOOST_CHECK(recovered.Outcome("pending") == ClientOutcome::PendingRetryable);
        BOOST_TEST_MESSAGE("P4A_REPLAY_CYCLE," + std::to_string(crashAfter) + ",registry=atomic,durable=success,pending=retryable");
    }
    std::filesystem::remove(path, ec);
}

BOOST_AUTO_TEST_CASE(ShutdownDrainCommitAndTimeoutAbandonAreQueryable)
{
    const auto path = ModelPath("shutdown_drain");
    std::error_code ec; std::filesystem::remove(path, ec);
    TransactionModel model(path);
    BOOST_REQUIRE(model.Accept(MakeDecision("drained", "tx1", 1, 2)));
    BOOST_CHECK(model.ShutdownDrain("drained", true) == ClientOutcome::DurableSuccess);
    BOOST_CHECK(model.Lookup("drained") == State::Durable);
    BOOST_REQUIRE(model.Accept(MakeDecision("abandoned", "tx2", 2, 3)));
    BOOST_CHECK(model.ShutdownDrain("abandoned", false) == ClientOutcome::AbortedRetryable);
    BOOST_CHECK(model.Lookup("abandoned") == State::Aborted);
    TransactionModel reopened(path);
    BOOST_REQUIRE(reopened.Reopen());
    Decision abandoned;
    BOOST_CHECK(reopened.Outcome("drained") == ClientOutcome::DurableSuccess);
    BOOST_CHECK(reopened.Outcome("abandoned") == ClientOutcome::AbortedRetryable);
    BOOST_CHECK(reopened.Lookup("abandoned", &abandoned) == State::Aborted);
    BOOST_CHECK_EQUAL(abandoned.ack, "drain_timeout_retryable");
    std::filesystem::remove(path, ec);
}

BOOST_AUTO_TEST_CASE(TimeoutCancelNeverMaskDurableCommit)
{
    const auto path = ModelPath("timeout_cancel");
    std::error_code ec; std::filesystem::remove(path, ec);
    TransactionModel model(path);
    BOOST_REQUIRE(model.Accept(MakeDecision("timeout", "tx1", 1, 2)));
    BOOST_CHECK(model.MarkPendingRetryable("timeout", "timeout") == ClientOutcome::PendingRetryable);
    BOOST_CHECK(model.Lookup("timeout") == State::Pending);
    Decision timedOut;
    BOOST_CHECK(model.Lookup("timeout", &timedOut) == State::Pending);
    BOOST_CHECK_EQUAL(timedOut.ack, "timeout_retryable");

    BOOST_REQUIRE(model.Accept(MakeDecision("cancel", "tx2", 2, 3)));
    BOOST_CHECK(model.MarkPendingRetryable("cancel", "cancel") == ClientOutcome::PendingRetryable);
    BOOST_CHECK(model.Lookup("cancel") == State::Pending);

    // Resolve earlier pending requests so the late-commit request can reach its
    // durable decision; the injected return failure models commit-before-reply.
    BOOST_REQUIRE(model.Abort("timeout"));
    BOOST_REQUIRE(model.Abort("cancel"));
    BOOST_REQUIRE(model.Accept(MakeDecision("late", "tx3", 3, 4)));
    setenv("SPTAG_P4A_FAILPOINT", "after_durable", 1);
    BOOST_CHECK(!model.Commit("late"));
    unsetenv("SPTAG_P4A_FAILPOINT");
    BOOST_CHECK(model.MarkPendingRetryable("late", "timeout") == ClientOutcome::DurableSuccess);
    BOOST_CHECK(model.Lookup("late") == State::Durable);
    TransactionModel reopened(path);
    BOOST_REQUIRE(reopened.Reopen());
    BOOST_CHECK(reopened.Outcome("timeout") == ClientOutcome::AbortedRetryable);
    BOOST_CHECK(reopened.Outcome("cancel") == ClientOutcome::AbortedRetryable);
    BOOST_CHECK(reopened.Outcome("late") == ClientOutcome::DurableSuccess);
    std::filesystem::remove(path, ec);
}

BOOST_AUTO_TEST_CASE(ConflictingWriterWaitIsBoundedAndIdentityStable)
{
    const auto path = ModelPath("conflicting_writer");
    std::error_code ec; std::filesystem::remove(path, ec);
    TransactionModel model(path);
    const auto first = MakeDecision("first", "tx1", 1, 2);
    const auto second = MakeDecision("second", "tx2", 2, 3);
    BOOST_REQUIRE(model.Accept(first));
    BOOST_REQUIRE(model.Accept(second));
    BOOST_CHECK(model.BoundedConflictWait("second") == ClientOutcome::PendingRetryable);
    BOOST_CHECK(model.Lookup("second") == State::Pending);
    BOOST_CHECK_EQUAL(model.MemoryRoot(), 1);
    BOOST_CHECK(!model.Commit("second"));
    Decision queued;
    BOOST_CHECK(model.Lookup("second", &queued) == State::Pending);
    BOOST_CHECK_EQUAL(queued.transactionID, "tx2");
    BOOST_CHECK_EQUAL(queued.ack, "conflict_timeout_retryable");
    BOOST_REQUIRE(model.Accept(second));
    BOOST_CHECK_EQUAL(model.RegistrySize(), 2);

    BOOST_REQUIRE(model.Commit("first"));
    BOOST_REQUIRE(model.Publish("first"));
    BOOST_REQUIRE(model.Commit("second"));
    BOOST_REQUIRE(model.Publish("second"));
    TransactionModel reopened(path);
    BOOST_REQUIRE(reopened.Reopen());
    BOOST_CHECK(reopened.Lookup("first") == State::Durable);
    BOOST_CHECK(reopened.Lookup("second") == State::Durable);
    BOOST_CHECK_EQUAL(reopened.MemoryRoot(), 3);
    std::filesystem::remove(path, ec);
}

BOOST_AUTO_TEST_SUITE_END()
