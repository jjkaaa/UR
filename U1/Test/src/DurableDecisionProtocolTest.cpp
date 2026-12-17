#include "inc/Core/SPANN/DecisionSchema.h"
#include "inc/Core/SPANN/QueryRootManifest.h"

#include <boost/test/unit_test.hpp>
#include <filesystem>
#include <fstream>
#include <string>
#include <unistd.h>

namespace {
std::filesystem::path DecisionFixture(const char* name)
{
    const auto path = std::filesystem::temp_directory_path() /
        (std::string("sptag_gate46_") + name + "_" + std::to_string(::getpid()));
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    return path;
}
gate44::Intent Intent()
{
    return {"decision-91", "tx-91", "staged-hash-91", 17, 101, 108, 8};
}
gate44::Binding Binding()
{
    return {"decision-91", "tx-91", "storage-tx-91", "storage-hash-91", "candidate-hash-91", 42};
}
}

BOOST_AUTO_TEST_SUITE(DurableDecisionProtocolTests)

BOOST_AUTO_TEST_CASE(PreparedCommittedRoundTripAndIdentityLookup)
{
    const auto root = DecisionFixture("roundtrip");
    gate44::DecisionLog log(root.string());
    gate44::Error error = gate44::Error::None;
    const auto intent = Intent(); const auto binding = Binding();
    BOOST_REQUIRE(log.appendIntent(intent, &error));
    BOOST_CHECK(error == gate44::Error::None);
    BOOST_REQUIRE(log.appendBinding(binding, &error));
    gate44::Record prepared{}, committed{};
    BOOST_REQUIRE(log.find(intent.id, intent.compactionTx, &prepared, &committed, &error));
    BOOST_CHECK(prepared.kind == gate44::Kind::Intent);
    BOOST_CHECK_EQUAL(prepared.intent.artifact, intent.artifact);
    BOOST_CHECK(committed.kind == gate44::Kind::Binding);
    BOOST_CHECK_EQUAL(committed.binding.candidateArtifact, binding.candidateArtifact);
    std::error_code ec; std::filesystem::remove_all(root, ec);
}

BOOST_AUTO_TEST_CASE(RepeatedWritesAreIdempotentAndConflictIsRejected)
{
    const auto root = DecisionFixture("conflict");
    gate44::DecisionLog log(root.string()); gate44::Error error = gate44::Error::None;
    auto intent = Intent(); auto binding = Binding();
    BOOST_REQUIRE(log.appendIntent(intent, &error));
    BOOST_REQUIRE(log.appendIntent(intent, &error));
    BOOST_REQUIRE(log.appendBinding(binding, &error));
    BOOST_REQUIRE(log.appendBinding(binding, &error));
    binding.storageHash = "different-storage";
    BOOST_CHECK(!log.appendBinding(binding, &error));
    BOOST_CHECK(error == gate44::Error::Conflict);
    intent.count++;
    BOOST_CHECK(!log.appendIntent(intent, &error));
    BOOST_CHECK(error == gate44::Error::Conflict);
    std::error_code ec; std::filesystem::remove_all(root, ec);
}

BOOST_AUTO_TEST_CASE(AbsentAndCorruptAreNotLegacy)
{
    const auto root = DecisionFixture("absence");
    gate44::DecisionLog log(root.string()); gate44::Error error = gate44::Error::None;
    gate44::Record prepared{}, committed{};
    BOOST_CHECK(!log.find("decision-91", "tx-91", &prepared, &committed, &error));
    BOOST_CHECK(error == gate44::Error::Absent);
    std::filesystem::create_directories(std::filesystem::path(log.path()).parent_path());
    { std::ofstream f(log.path(), std::ios::binary); f << "SPDI\1bad"; }
    BOOST_CHECK(!log.find("decision-91", "tx-91", &prepared, &committed, &error));
    BOOST_CHECK(error == gate44::Error::Corrupt);
    std::error_code ec; std::filesystem::remove_all(root, ec);
}

BOOST_AUTO_TEST_CASE(BindingRequiresPreparedIdentity)
{
    const auto root = DecisionFixture("binding_requires_intent");
    gate44::DecisionLog log(root.string()); gate44::Error error = gate44::Error::None;
    BOOST_CHECK(!log.appendBinding(Binding(), &error));
    BOOST_CHECK(error == gate44::Error::Absent);
    std::error_code ec; std::filesystem::remove_all(root, ec);
}

BOOST_AUTO_TEST_CASE(RequestDecisionV4RoundTripsAndLegacyDescriptorRemainsReadable)
{
    using Manifest = SPTAG::SPANN::QueryRootManifest;
    const auto root = DecisionFixture("manifest_v4");
    const Manifest::Artifacts artifacts{"bkt", "routing", "translation", "posting", "block-delta", "visibility"};
    auto bootstrap = Manifest::Describe(1, 1, artifacts);
    Manifest manifest((root / "manifest").string());
    BOOST_REQUIRE(manifest.Initialize(bootstrap, artifacts));

    Manifest::Descriptor::RequestDecision decision;
    decision.requestID = 11; decision.batchID = 12; decision.transactionID = 13;
    decision.sampleCount = 1; decision.mappingVersion = 1; decision.visibilityVersion = 2;
    decision.storageTransactionID = 91; decision.storageArtifactHash = 92;
    decision.parentRootVersion = 1; decision.candidateRootVersion = 2;
    decision.compactionDecisionID = 71; decision.compactionTransactionID = 71;
    decision.compactionRouteID = 17; decision.compactionFirstSequence = 101;
    decision.compactionLastSequence = 108; decision.compactionRecordCount = 8;
    auto candidate = Manifest::Describe(2, 2, artifacts, 1, decision);
    candidate.requestDecision.artifactHash = Manifest::ArtifactSetHash(candidate);
    BOOST_REQUIRE(manifest.Prepare(candidate));
    BOOST_REQUIRE(manifest.Put(artifacts));
    BOOST_REQUIRE(manifest.ManifestPrepare());
    BOOST_REQUIRE(manifest.ManifestCommit());
    BOOST_REQUIRE(manifest.Publish());
    Manifest reopened((root / "manifest").string());
    Manifest::Descriptor recovered{};
    BOOST_REQUIRE(reopened.Recover(recovered));
    BOOST_CHECK_EQUAL(recovered.requestDecision.compactionDecisionID, 71U);
    BOOST_CHECK_EQUAL(recovered.requestDecision.compactionRouteID, 17U);
    BOOST_CHECK_EQUAL(recovered.requestDecision.compactionRecordCount, 8U);

    const auto legacyRoot = DecisionFixture("manifest_legacy");
    Manifest legacy((legacyRoot / "manifest").string());
    BOOST_REQUIRE(legacy.Initialize(bootstrap, artifacts));
    Manifest legacyReopened((legacyRoot / "manifest").string());
    BOOST_REQUIRE(legacyReopened.Recover(recovered));
    BOOST_CHECK_EQUAL(recovered.requestDecision.compactionDecisionID, 0U);
    std::error_code ec; std::filesystem::remove_all(root, ec); std::filesystem::remove_all(legacyRoot, ec);
}

BOOST_AUTO_TEST_SUITE_END()
