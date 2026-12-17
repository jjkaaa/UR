#include "inc/Core/Common/DistanceUtils.h"
#include "inc/Core/Common/SIMDUtils.h"
#include "inc/Quantizer/Training.h"
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
#include "../inc/AcceptanceResourceBudget.h"

#include <boost/test/unit_test.hpp>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <memory>
#include <filesystem>
#include <fstream>
#include <cstdlib>
#include "inc/Core/SPANN/DecisionSchema.h"
#include "inc/Core/SPANN/QueryRootManifest.h"
#include "inc/Core/SPANN/Index.h"

namespace SPTAG::SPANN {

class ReassignTestAdapter
{
public:
    class FailingBackend final : public Helper::KeyValueIO
    {
    public:
        std::atomic<unsigned> accesses{0};
        void ShutDown() override {}
        ErrorCode Get(SizeType, std::string*, const std::chrono::microseconds&, std::vector<Helper::AsyncReadRequest>*) override { ++accesses; return ErrorCode::Fail; }
        ErrorCode MultiGet(const std::vector<SizeType>&, std::vector<std::string>*, const std::chrono::microseconds&, std::vector<Helper::AsyncReadRequest>*) override { ++accesses; return ErrorCode::Fail; }
        ErrorCode Put(SizeType, const std::string&, const std::chrono::microseconds&, std::vector<Helper::AsyncReadRequest>*) override { ++accesses; return ErrorCode::Fail; }
        ErrorCode Merge(SizeType, const std::string&, const std::chrono::microseconds&, std::vector<Helper::AsyncReadRequest>*, std::function<bool(const void*, const int)>) override { ++accesses; return ErrorCode::Fail; }
        ErrorCode Delete(SizeType) override { ++accesses; return ErrorCode::Fail; }
    };

    template <typename T>
    static std::unique_ptr<ExtraDynamicSearcher<T>> Make(Options& options, std::shared_ptr<FailingBackend> backend,
                                                           COMMON::VersionLabel& versions)
    {
        auto searcher = std::unique_ptr<ExtraDynamicSearcher<T>>(
            new ExtraDynamicSearcher<T>(options, backend, typename ExtraDynamicSearcher<T>::InjectedBackendTag{}));
        searcher->m_versionMap = &versions;
        searcher->m_splitThreadPool = std::make_shared<typename ExtraDynamicSearcher<T>::SPDKThreadPool>();
        searcher->m_splitThreadPool->initSPDK(1, searcher.get());
        return searcher;
    }

    template <typename T>
    static bool Clear(const ExtraDynamicSearcher<T>& searcher)
    {
        return searcher.m_splitThreadPool != nullptr && searcher.m_splitThreadPool->allClear();
    }

    template <typename T>
    static ErrorCode Status(const ExtraDynamicSearcher<T>& searcher) { return searcher.m_asyncStatus; }

    template <typename T>
    static void RegisterWriterOwner(ExtraDynamicSearcher<T>& searcher, const std::shared_ptr<VectorIndex>& owner)
    {
        searcher.RegisterIndexOwner(owner);
    }

    template <typename T>
    static void SetLifecycleSeams(ExtraDynamicSearcher<T>& searcher,
                                  std::function<bool(std::vector<Edge>&, int&)> selection,
                                  std::function<ErrorCode()> append)
    {
        searcher.m_reassignTestSelection = std::move(selection);
        searcher.m_reassignTestAppend = std::move(append);
    }

    template <typename T>
    static void Stop(ExtraDynamicSearcher<T>& searcher) { searcher.m_splitThreadPool.reset(); }
};

} // namespace SPTAG::SPANN

BOOST_AUTO_TEST_SUITE(ReassignLifecycleTests)

BOOST_AUTO_TEST_CASE(ReassignAsyncStaleVersionExitsWithoutAppend)
{
    using namespace SPTAG;
    using Searcher = SPANN::ExtraDynamicSearcher<std::uint8_t>;
    SPANN::Options options;
    options.m_dim = 4;
    options.m_appendThreadNum = 1;
    options.m_ioThreads = 1;
    options.m_reassignK = 1;
    options.m_replicaCount = 1;

    COMMON::VersionLabel versions;
    versions.Initialize(1, 1, 1);
    versions.SetVersion(0, 2);

    auto backend = std::make_shared<SPANN::ReassignTestAdapter::FailingBackend>();
    auto searcher = SPANN::ReassignTestAdapter::Make<std::uint8_t>(options, backend, versions);
    auto owner = VectorIndex::CreateInstance(IndexAlgoType::BKT, GetEnumValueType<std::uint8_t>());
    BOOST_REQUIRE(owner != nullptr);

    auto payload = std::make_shared<std::string>(sizeof(SizeType) + sizeof(std::uint8_t) + options.m_dim, '\0');
    *reinterpret_cast<SizeType*>(payload->data()) = 0;
    (*payload)[sizeof(SizeType)] = 1; // stale: live version is 2

    std::mutex callbackLock;
    std::condition_variable callbackCV;
    bool callbackSeen = false;
    searcher->ReassignAsync(owner, payload, -1, [&] {
        std::lock_guard<std::mutex> lock(callbackLock);
        callbackSeen = true;
        callbackCV.notify_one();
    });

    std::unique_lock<std::mutex> lock(callbackLock);
    BOOST_REQUIRE(callbackCV.wait_for(lock, std::chrono::seconds(2), [&] { return callbackSeen; }));
    lock.unlock();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!SPANN::ReassignTestAdapter::Clear(*searcher) && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();

    BOOST_CHECK(SPANN::ReassignTestAdapter::Clear(*searcher));
    BOOST_CHECK_EQUAL(versions.GetVersion(0), 2);
    BOOST_CHECK(SPANN::ReassignTestAdapter::Status(*searcher) == ErrorCode::Success);
    BOOST_CHECK_EQUAL(backend->accesses.load(), 0U);
    SPANN::ReassignTestAdapter::Stop(*searcher);
}

BOOST_AUTO_TEST_CASE(ReassignAsyncValidVersionReachesAppendBoundary)
{
    using namespace SPTAG;
    SPANN::Options options;
    options.m_dim = 4;
    options.m_appendThreadNum = 1;
    options.m_ioThreads = 1;
    options.m_reassignK = 1;
    options.m_replicaCount = 1;
    COMMON::VersionLabel versions;
    versions.Initialize(1, 1, 1);
    versions.SetVersion(0, 3);
    auto backend = std::make_shared<SPANN::ReassignTestAdapter::FailingBackend>();
    auto searcher = SPANN::ReassignTestAdapter::Make<std::uint8_t>(options, backend, versions);
    auto owner = VectorIndex::CreateInstance(IndexAlgoType::BKT, GetEnumValueType<std::uint8_t>());
    BOOST_REQUIRE(owner != nullptr);
    std::atomic<unsigned> appendCalls{0};
    SPANN::ReassignTestAdapter::SetLifecycleSeams(*searcher,
        [](std::vector<SPTAG::Edge>& selections, int& replicas) {
            selections[0].node = 0;
            replicas = 1;
            return true;
        },
        [&] { ++appendCalls; return ErrorCode::Success; });
    auto payload = std::make_shared<std::string>(sizeof(SizeType) + sizeof(std::uint8_t) + options.m_dim, '\0');
    *reinterpret_cast<SizeType*>(payload->data()) = 0;
    (*payload)[sizeof(SizeType)] = 3;
    std::atomic<bool> callback{false};
    searcher->ReassignAsync(owner, payload, -1, [&] { callback.store(true); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while ((!callback.load() || !SPANN::ReassignTestAdapter::Clear(*searcher)) && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    BOOST_CHECK(callback.load());
    BOOST_CHECK(SPANN::ReassignTestAdapter::Clear(*searcher));
    BOOST_CHECK_EQUAL(versions.GetVersion(0), 4);
    BOOST_CHECK_EQUAL(appendCalls.load(), 1U);
    BOOST_CHECK(SPANN::ReassignTestAdapter::Status(*searcher) == ErrorCode::Success);
    BOOST_CHECK_EQUAL(backend->accesses.load(), 0U);
    SPANN::ReassignTestAdapter::Stop(*searcher);
}

BOOST_AUTO_TEST_CASE(ReassignAsyncAppendFailurePropagatesAsyncStatus)
{
    using namespace SPTAG;
    SPANN::Options options;
    options.m_dim = 4;
    options.m_appendThreadNum = 1;
    options.m_ioThreads = 1;
    options.m_reassignK = 1;
    options.m_replicaCount = 1;
    COMMON::VersionLabel versions;
    versions.Initialize(1, 1, 1);
    versions.SetVersion(0, 5);
    auto backend = std::make_shared<SPANN::ReassignTestAdapter::FailingBackend>();
    auto searcher = SPANN::ReassignTestAdapter::Make<std::uint8_t>(options, backend, versions);
    auto owner = VectorIndex::CreateInstance(IndexAlgoType::BKT, GetEnumValueType<std::uint8_t>());
    BOOST_REQUIRE(owner != nullptr);
    SPANN::ReassignTestAdapter::SetLifecycleSeams(*searcher,
        [](std::vector<SPTAG::Edge>& selections, int& replicas) {
            selections[0].node = 0;
            replicas = 1;
            return true;
        },
        [] { return ErrorCode::Fail; });
    auto payload = std::make_shared<std::string>(sizeof(SizeType) + sizeof(std::uint8_t) + options.m_dim, '\0');
    *reinterpret_cast<SizeType*>(payload->data()) = 0;
    (*payload)[sizeof(SizeType)] = 5;
    std::atomic<bool> callback{false};
    searcher->ReassignAsync(owner, payload, -1, [&] { callback.store(true); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while ((!callback.load() || !SPANN::ReassignTestAdapter::Clear(*searcher)) && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    BOOST_CHECK(callback.load());
    BOOST_CHECK(SPANN::ReassignTestAdapter::Clear(*searcher));
    BOOST_CHECK(SPANN::ReassignTestAdapter::Status(*searcher) == ErrorCode::Fail);
    SPANN::ReassignTestAdapter::Stop(*searcher);
}

BOOST_AUTO_TEST_CASE(ReassignAsyncMissingOwnerRejectsWithoutQueueing)
{
    using namespace SPTAG;
    SPANN::Options options;
    options.m_dim = 4; options.m_appendThreadNum = 1; options.m_ioThreads = 1;
    options.m_reassignK = 1; options.m_replicaCount = 1;
    COMMON::VersionLabel versions; versions.Initialize(1, 1, 1); versions.SetVersion(0, 2);
    auto backend = std::make_shared<SPANN::ReassignTestAdapter::FailingBackend>();
    auto searcher = SPANN::ReassignTestAdapter::Make<std::uint8_t>(options, backend, versions);
    auto payload = std::make_shared<std::string>(sizeof(SizeType) + sizeof(std::uint8_t) + options.m_dim, '\0');
    *reinterpret_cast<SizeType*>(payload->data()) = 0;
    (*payload)[sizeof(SizeType)] = 2;
    std::atomic<bool> callback{false};
    searcher->ReassignAsync(static_cast<VectorIndex*>(nullptr), payload, -1, [&] { callback.store(true); });
    BOOST_CHECK(!callback.load());
    BOOST_CHECK(SPANN::ReassignTestAdapter::Clear(*searcher));
    BOOST_CHECK(SPANN::ReassignTestAdapter::Status(*searcher) == ErrorCode::Undefined);
    SPANN::ReassignTestAdapter::Stop(*searcher);
}

BOOST_AUTO_TEST_CASE(ReassignAsyncOwnerSurvivesCallerRelease)
{
    using namespace SPTAG;
    SPANN::Options options; options.m_dim = 4; options.m_appendThreadNum = 1;
    options.m_ioThreads = 1; options.m_reassignK = 1; options.m_replicaCount = 1;
    COMMON::VersionLabel versions; versions.Initialize(1, 1, 1); versions.SetVersion(0, 2);
    auto backend = std::make_shared<SPANN::ReassignTestAdapter::FailingBackend>();
    auto searcher = SPANN::ReassignTestAdapter::Make<std::uint8_t>(options, backend, versions);
    auto owner = VectorIndex::CreateInstance(IndexAlgoType::BKT, GetEnumValueType<std::uint8_t>());
    BOOST_REQUIRE(owner != nullptr);
    std::weak_ptr<VectorIndex> observed = owner;
    auto payload = std::make_shared<std::string>(sizeof(SizeType) + sizeof(std::uint8_t) + options.m_dim, '\0');
    *reinterpret_cast<SizeType*>(payload->data()) = 0; (*payload)[sizeof(SizeType)] = 2;
    std::atomic<bool> done{false};
    searcher->ReassignAsync(owner, payload, -1, [&] { done.store(true); });
    owner.reset();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while ((!done.load() || !SPANN::ReassignTestAdapter::Clear(*searcher)) && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    BOOST_REQUIRE(done.load());
    BOOST_REQUIRE(SPANN::ReassignTestAdapter::Clear(*searcher));
    BOOST_CHECK(observed.expired());
    SPANN::ReassignTestAdapter::Stop(*searcher);
}

BOOST_AUTO_TEST_CASE(ReassignAsyncResolvedReplacementWriterQueuesWithRealOwner)
{
    using namespace SPTAG;
    SPANN::Options options; options.m_dim = 4; options.m_appendThreadNum = 1; options.m_ioThreads = 1;
    options.m_reassignK = 1; options.m_replicaCount = 1;
    COMMON::VersionLabel versions; versions.Initialize(1, 1, 1); versions.SetVersion(0, 2);
    auto backend = std::make_shared<SPANN::ReassignTestAdapter::FailingBackend>();
    auto searcher = SPANN::ReassignTestAdapter::Make<std::uint8_t>(options, backend, versions);
    auto replacementWriter = VectorIndex::CreateInstance(IndexAlgoType::BKT, GetEnumValueType<std::uint8_t>());
    BOOST_REQUIRE(replacementWriter != nullptr);
    std::weak_ptr<VectorIndex> observed = replacementWriter;
    SPANN::ReassignTestAdapter::RegisterWriterOwner(*searcher, replacementWriter);
    auto payload = std::make_shared<std::string>(sizeof(SizeType) + sizeof(std::uint8_t) + options.m_dim, '\0');
    *reinterpret_cast<SizeType*>(payload->data()) = 0; (*payload)[sizeof(SizeType)] = 2;
    std::atomic<bool> done{false};
    // This mirrors the COW post-Recover boundary: raw dispatch resolves the
    // final writer's registered shared owner and the job owns it thereafter.
    searcher->ReassignAsync(replacementWriter.get(), payload, -1, [&] { done.store(true); });
    replacementWriter.reset();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while ((!done.load() || !SPANN::ReassignTestAdapter::Clear(*searcher)) &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    BOOST_REQUIRE_MESSAGE(done.load(), "resolved replacement writer did not execute");
    BOOST_REQUIRE(SPANN::ReassignTestAdapter::Clear(*searcher));
    BOOST_CHECK(observed.expired());
    BOOST_CHECK(SPANN::ReassignTestAdapter::Status(*searcher) == ErrorCode::Success);
    SPANN::ReassignTestAdapter::Stop(*searcher);
}

BOOST_AUTO_TEST_CASE(ReassignAsyncWorkerReleasesLastOwnerWithBoundedShutdown)
{
    using namespace SPTAG;
    SPANN::Options options; options.m_dim = 4; options.m_appendThreadNum = 1; options.m_ioThreads = 1;
    options.m_reassignK = 1; options.m_replicaCount = 1;
    COMMON::VersionLabel versions; versions.Initialize(1, 1, 1); versions.SetVersion(0, 2);
    auto backend = std::make_shared<SPANN::ReassignTestAdapter::FailingBackend>();
    auto searcher = SPANN::ReassignTestAdapter::Make<std::uint8_t>(options, backend, versions);
    auto owner = VectorIndex::CreateInstance(IndexAlgoType::BKT, GetEnumValueType<std::uint8_t>());
    BOOST_REQUIRE(owner != nullptr);
    std::weak_ptr<VectorIndex> observed = owner;
    auto payload = std::make_shared<std::string>(sizeof(SizeType) + sizeof(std::uint8_t) + options.m_dim, '\0');
    *reinterpret_cast<SizeType*>(payload->data()) = 0; (*payload)[sizeof(SizeType)] = 2;
    std::atomic<bool> done{false}; std::atomic<bool> callbackOnWorker{false};
    const auto caller = std::this_thread::get_id();
    searcher->ReassignAsync(owner, payload, -1, [&] { callbackOnWorker.store(std::this_thread::get_id() != caller); done.store(true); });
    owner.reset();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    // The callback is invoked from ReassignAsyncJob::exec before the job object
    // is destroyed.  The job itself owns the final VectorIndex shared_ptr, so
    // callback completion alone is not the owner-release boundary.  Wait for
    // the worker to retire the job as well, without extending the timeout.
    while ((!done.load() || !SPANN::ReassignTestAdapter::Clear(*searcher)) &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    BOOST_REQUIRE_MESSAGE(done.load(), "worker did not finish before timeout");
    BOOST_CHECK(callbackOnWorker.load());
    BOOST_REQUIRE_MESSAGE(SPANN::ReassignTestAdapter::Clear(*searcher), "task remained after callback");
    BOOST_REQUIRE_MESSAGE(observed.expired(), "worker did not release final VectorIndex owner");
    SPANN::ReassignTestAdapter::Stop(*searcher);
}

BOOST_AUTO_TEST_CASE(AcceptanceResourceBudgetReservationsAreBounded)
{
    AcceptanceResourceBudget budget(100);
    BOOST_CHECK(budget.reserve(60));
    BOOST_CHECK(!budget.reserve(41));
    BOOST_CHECK_EQUAL(budget.used(), 60U);
    budget.release(20);
    BOOST_CHECK(budget.reserve(40));
    BOOST_CHECK_EQUAL(budget.used(), 80U);
    budget.release(80);
    BOOST_CHECK_EQUAL(budget.used(), 0U);
}

BOOST_AUTO_TEST_CASE(DecisionBudgetCategoriesShareOneTotal)
{
    auto total = std::make_shared<gate44::DecisionByteBudget>(100);
    gate44::DecisionByteBudget root(80, total), decision(80, total);
    BOOST_CHECK(root.reserve(60));
    BOOST_CHECK(!decision.reserve(41));
    BOOST_CHECK_EQUAL(total->used(), 60U);
    root.release(60);
    BOOST_CHECK(decision.reserve(80));
    decision.release(80);
    BOOST_CHECK_EQUAL(total->used(), 0U);
}


BOOST_AUTO_TEST_CASE(DecisionLogBudgetUsesRealTemporaryFile)
{
    const auto dir = std::filesystem::temp_directory_path() / "decision_budget_real_io";
    std::error_code ec; std::filesystem::remove_all(dir, ec);
    gate44::DecisionByteBudget budget(64);
    gate44::DecisionLog log(dir.string(), &budget);
    gate44::Intent intent; intent.id = "d"; intent.compactionTx = "t"; intent.artifact = "a";
    gate44::Error error = gate44::Error::None;
    BOOST_REQUIRE(log.appendIntent(intent, &error));
    BOOST_CHECK(std::filesystem::exists(log.path()));
    const auto size = std::filesystem::file_size(log.path());
    BOOST_CHECK_EQUAL(budget.used(), size);

    gate44::DecisionByteBudget tooSmall(size - 1);
    const auto dir2 = std::filesystem::temp_directory_path() / "decision_budget_reject";
    std::filesystem::remove_all(dir2, ec);
    gate44::DecisionLog rejected(dir2.string(), &tooSmall);
    error = gate44::Error::None;
    BOOST_CHECK(!rejected.appendIntent(intent, &error));
    BOOST_CHECK_EQUAL(static_cast<int>(error), static_cast<int>(gate44::Error::Io));
    BOOST_CHECK(!std::filesystem::exists(rejected.path()));
    std::filesystem::remove_all(dir, ec); std::filesystem::remove_all(dir2, ec);
}

BOOST_AUTO_TEST_CASE(DecisionLogRealIoFailuresRemainCharged)
{
    const auto base = std::filesystem::temp_directory_path() / "decision_budget_faults";
    std::error_code ec; std::filesystem::remove_all(base, ec);
    gate44::Intent intent; intent.id = "d"; intent.compactionTx = "t"; intent.artifact = "a";
    for (const char* fault : {"GATE44_DECISION_FAIL_WRITE", "GATE44_DECISION_FAIL_FSYNC", "GATE44_DECISION_FAIL_PARENTSYNC"}) {
        unsetenv("GATE44_DECISION_FAIL_WRITE"); unsetenv("GATE44_DECISION_FAIL_FSYNC"); unsetenv("GATE44_DECISION_FAIL_PARENTSYNC");
        setenv(fault, "1", 1);
        const auto dir = base / fault;
        gate44::DecisionByteBudget budget(4096); gate44::DecisionLog log(dir.string(), &budget);
        gate44::Error error = gate44::Error::None;
        BOOST_CHECK(!log.appendIntent(intent, &error));
        BOOST_CHECK_EQUAL(static_cast<int>(error), static_cast<int>(gate44::Error::Io));
        BOOST_CHECK_GT(budget.used(), 0U);
        BOOST_CHECK_GE(std::filesystem::exists(log.path()) ? std::filesystem::file_size(log.path()) : 0U, 0U);
    }
    unsetenv("GATE44_DECISION_FAIL_WRITE"); unsetenv("GATE44_DECISION_FAIL_FSYNC"); unsetenv("GATE44_DECISION_FAIL_PARENTSYNC");
    std::filesystem::remove_all(base, ec);
}

BOOST_AUTO_TEST_CASE(AcceptanceBudgetEntryContracts)
{
    using namespace SPTAG;
    std::shared_ptr<VectorIndex> loaded;
    BOOST_CHECK_EQUAL(static_cast<int>(VectorIndex::LoadIndex("/tmp/does_not_exist_budget_loader", loaded, nullptr)),
                      static_cast<int>(ErrorCode::Fail));
    auto object = VectorIndex::CreateInstance(IndexAlgoType::SPANN, GetEnumValueType<std::uint8_t>());
    BOOST_REQUIRE(object != nullptr);
    auto budget = std::make_shared<gate44::DecisionByteBudget>(128);
    auto* spann = dynamic_cast<SPANN::Index<std::uint8_t>*>(object.get());
    BOOST_REQUIRE(spann != nullptr);
    BOOST_CHECK(!spann->BindAcceptanceBudget(nullptr));
    BOOST_CHECK(spann->BindAcceptanceBudget(budget));
    auto replacement = std::make_shared<gate44::DecisionByteBudget>(256);
    BOOST_CHECK(!spann->BindAcceptanceBudget(replacement));
    BOOST_CHECK_EQUAL(budget->used(), 0U);
}

BOOST_AUTO_TEST_SUITE_END()
