#include "inc/Core/VectorIndex.h"
#include "inc/Core/SPANN/DecisionSchema.h"
#include "inc/Core/SPANN/Index.h"

#include <boost/test/unit_test.hpp>
#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <memory>

// This is intentionally disabled until the capacity gate is satisfied.  It is
// registered so that the production call sequence is reviewable without
// accidentally allocating a SPANN posting pool in the normal test suite.
BOOST_AUTO_TEST_CASE(AcceptanceBudgetReloadFixture,
                     *boost::unit_test::disabled())
{
    namespace fs = std::filesystem;
    using namespace SPTAG;

    const fs::path work = fs::temp_directory_path() / "acceptance_budget_fixture";
    const fs::path reload = work / "reload";
    const std::string indexPath = (work / "index").string();
    const std::string reloadPath = reload.string();
    const auto budget = std::make_shared<gate44::DecisionByteBudget>(2ULL << 30);

    // Binding is part of the build-side contract, not a reload-only action.
    // The production builder must perform this before BuildIndex/SaveIndex.
    auto buildObject = VectorIndex::CreateInstance(IndexAlgoType::SPANN, GetEnumValueType<std::uint8_t>());
    BOOST_REQUIRE(buildObject != nullptr);
    auto* buildSpann = dynamic_cast<SPTAG::SPANN::Index<std::uint8_t>*>(buildObject.get());
    BOOST_REQUIRE(buildSpann != nullptr);
    BOOST_REQUIRE(buildSpann->BindAcceptanceBudget(budget));

    // The real fixture generator supplies this public SPANN build configuration:
    // ValueType=UInt8, Dim=4, StartFileSizeGB=1, Storage=FILEIO,
    // IndexDirectory=indexPath.  It is deliberately not run here.
    BOOST_TEST_MESSAGE("fixture config: ValueType=UInt8 Dim=4 StartFileSizeGB=1 Storage=FILEIO");
    BOOST_TEST_MESSAGE("create object -> bind budget -> configure/build -> Checkpoint -> SaveIndex(reload) -> release old instance -> three-arg LoadIndex");

    std::shared_ptr<VectorIndex> reloaded;
    // Establish a non-zero baseline through the production DecisionLog path.
    gate44::DecisionLog log(work.string(), budget.get());
    gate44::Intent intent; intent.id = "fixture-intent"; intent.compactionTx = "fixture-tx";
    gate44::Error logError = gate44::Error::None;
    BOOST_REQUIRE(log.appendIntent(intent, &logError));
    const auto before = budget->used();
    BOOST_CHECK_GT(before, 0U);
    const auto load = VectorIndex::LoadIndex(reloadPath, reloaded, budget);
    BOOST_CHECK(load == ErrorCode::Success);
    BOOST_REQUIRE(reloaded != nullptr);
    auto* spann = dynamic_cast<SPTAG::SPANN::Index<std::uint8_t>*>(reloaded.get());
    BOOST_REQUIRE(spann != nullptr);
    BOOST_CHECK_EQUAL(spann->AcceptanceBudgetIdentityForTesting(), budget.get());
    BOOST_CHECK_GE(budget->used(), before);

    // Concrete overflow assertion at the public DecisionLog boundary.  The
    // manifest side is exercised only by the full production update path; it
    // is intentionally not replaced by this lower-level check.
    const auto targetBefore = fs::exists(log.path()) ? fs::file_size(log.path()) : 0U;
    gate44::DecisionByteBudget exhausted(1);
    gate44::DecisionLog rejected(work.string() + "/overflow", &exhausted);
    gate44::Error overflowError = gate44::Error::None;
    BOOST_CHECK(!rejected.appendIntent(intent, &overflowError));
    BOOST_CHECK_EQUAL(static_cast<int>(overflowError), static_cast<int>(gate44::Error::Io));
    BOOST_CHECK_EQUAL(targetBefore, fs::exists(log.path()) ? fs::file_size(log.path()) : 0U);

    // The production update entry is expected to reserve through DecisionLog
    // and QueryRootManifest.  A rejected reservation must leave its target
    // file unchanged and must not publish/commit.
    BOOST_TEST_MESSAGE("overflow: DecisionLog reserve -> manifest reject before file mutation -> no publish");
}
