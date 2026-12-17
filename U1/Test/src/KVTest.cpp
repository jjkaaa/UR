// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#include "inc/Core/SPANN/ExtraFileController.h"
#include "inc/Core/SPANN/IExtraSearcher.h"
#include "inc/Test.h"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>

// enable rocksdb io_uring

#ifdef ROCKSDB
#include "inc/Core/SPANN/ExtraRocksDBController.h"
// extern "C" bool RocksDbIOUringEnable() { return true; }
#endif

#ifdef SPDK
#include "inc/Core/SPANN/ExtraSPDKController.h"
#endif

using namespace SPTAG;
using namespace SPTAG::SPANN;

void Search(std::shared_ptr<Helper::KeyValueIO> db, int internalResultNum, int totalSize, int times, bool debug,
            SPTAG::SPANN::ExtraWorkSpace &workspace)
{
    std::vector<SizeType> headIDs(internalResultNum, 0);

    std::vector<std::string> values;
    double latency = 0;
    for (int i = 0; i < times; i++)
    {
        values.clear();
        for (int j = 0; j < internalResultNum; j++)
            headIDs[j] = (j + i * internalResultNum) % totalSize;
        auto t1 = std::chrono::high_resolution_clock::now();
        db->MultiGet(headIDs, &values, MaxTimeout, &(workspace.m_diskRequests));
        auto t2 = std::chrono::high_resolution_clock::now();
        latency += std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count();

        if (debug)
        {
            for (int j = 0; j < internalResultNum; j++)
            {
                std::cout << values[j].substr(PageSize) << std::endl;
            }
        }
    }
    std::cout << "avg get time: " << (latency / (float)(times)) << "us" << std::endl;
}

void Test(std::string path, std::string type, bool debug = false)
{
    int internalResultNum = 64;
    int totalNum = 1024;
    int mergeIters = 3;
    std::shared_ptr<Helper::KeyValueIO> db;
    SPTAG::SPANN::ExtraWorkSpace workspace;
    SPTAG::SPANN::Options opt;
    auto idx = path.find_last_of(FolderSep);
    opt.m_indexDirectory = path.substr(0, idx);
    opt.m_ssdMappingFile = path.substr(idx + 1);
    workspace.Initialize(4096, 2, internalResultNum, 4 * PageSize, true, false);

    if (type == "RocksDB")
    {
#ifdef ROCKSDB
        db.reset(new RocksDBIO(path.c_str(), true));
#else
        {
            std::cerr << "RocksDB is not supported in this build." << std::endl;
            return;
        }
#endif
    }
    else if (type == "SPDK")
    {
#ifdef SPDK
        db.reset(new SPDKIO(opt));
#else
        {
            std::cerr << "SPDK is not supported in this build." << std::endl;
            return;
        }
#endif
    }
    else
    {
        db.reset(new FileIO(opt));
    }

    auto t1 = std::chrono::high_resolution_clock::now();
    for (int i = 0; i < totalNum; i++)
    {
        int len = std::to_string(i).length();
        std::string val(PageSize - len, '0');
        db->Put(i, val, MaxTimeout, &(workspace.m_diskRequests));
    }
    auto t2 = std::chrono::high_resolution_clock::now();
    std::cout << "avg put time: "
              << (std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count() / (float)(totalNum)) << "us"
              << std::endl;

    db->ForceCompaction();

    t1 = std::chrono::high_resolution_clock::now();
    for (int i = 0; i < totalNum; i++)
    {
        for (int j = 0; j < mergeIters; j++)
        {
            db->Merge(i, std::to_string(i), MaxTimeout, &(workspace.m_diskRequests),
                      [](const void* val, const int size) -> bool { return true; });
        }
    }
    t2 = std::chrono::high_resolution_clock::now();
    std::cout << "avg merge time: "
              << (std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count() /
                  (float)(totalNum * mergeIters))
              << "us" << std::endl;

    Search(db, internalResultNum, totalNum, 10, debug, workspace);

    db->ForceCompaction();
    db->ShutDown();

    // if (type == "RocksDB") {
    //     db.reset(new RocksDBIO(path.c_str(), true));
    //     Search(db, internalResultNum, totalNum, 10, debug);
    //     db->ForceCompaction();
    //     db->ShutDown();
    // }
}

BOOST_AUTO_TEST_SUITE(KVTest)

BOOST_AUTO_TEST_CASE(RocksDBTest)
{
    if (!direxists("tmp_rocksdb"))
        mkdir("tmp_rocksdb");
    Test(std::string("tmp_rocksdb") + FolderSep + "test", "RocksDB", false);
}

BOOST_AUTO_TEST_CASE(SPDKTest)
{
    if (!direxists("tmp_spdk"))
        mkdir("tmp_spdk");
    Test(std::string("tmp_spdk") + FolderSep + "test", "SPDK", false);
}

BOOST_AUTO_TEST_CASE(FileTest)
{
    if (!direxists("tmp_file"))
        mkdir("tmp_file");
    Test(std::string("tmp_file") + FolderSep + "test", "File", false);
}

BOOST_AUTO_TEST_CASE(FileBatchReadCapacityAccounting)
{
    constexpr int pagesPerPosting = 64;
    for (const int routeCapacity : {64, 65, 72})
    {
        ExtraWorkSpace workspace;
        workspace.Initialize(4096, 2, routeCapacity, pagesPerPosting * PageSize, true, false);
        BOOST_CHECK_EQUAL(workspace.m_pageBuffers.size(), static_cast<size_t>(routeCapacity));
        BOOST_CHECK_EQUAL(workspace.m_diskRequests.size(),
                          static_cast<size_t>(routeCapacity * pagesPerPosting));
    }

    // The observed batch[64:110] and batch[64:118] messages were emitted after
    // every non-empty request had completed. Padded workspace slots are not
    // pending I/O and must not turn a completed final batch into a timeout.
    BOOST_CHECK(SPTAG::Helper::BatchReadHasPendingRealRequests(64, 110));
    BOOST_CHECK(!SPTAG::Helper::BatchReadHasPendingRealRequests(110, 110));
    BOOST_CHECK(SPTAG::Helper::BatchReadHasPendingRealRequests(64, 118));
    BOOST_CHECK(!SPTAG::Helper::BatchReadHasPendingRealRequests(118, 118));
}

BOOST_AUTO_TEST_CASE(ThreadPoolImmediateShutdown)
{
    int completedShutdowns = 0;
    for (int iteration = 0; iteration < 256; ++iteration)
    {
        auto pool = std::make_unique<SPTAG::Helper::ThreadPool>();
        pool->init(3);
        pool.reset();
        ++completedShutdowns;
    }
    BOOST_CHECK_EQUAL(completedShutdowns, 256);
}

BOOST_AUTO_TEST_CASE(FileStagedMappingTransaction)
{
    const std::string path = "tmp_file_staged_mapping";
    std::filesystem::remove_all(path);
    std::filesystem::create_directories(path);
    Options options;
    options.m_indexDirectory = path;
    options.m_ssdMappingFile = "mapping";
    const std::string value = "split-child-posting";

    {
        std::shared_ptr<Helper::KeyValueIO> db(new FileIO(options));
        BOOST_REQUIRE(db->Available());
        std::string read;
        ExtraWorkSpace workspace;
        workspace.Initialize(4096, 2, 64, 4 * PageSize, true, false);
        BOOST_REQUIRE(db->StagePut(101, 17, value, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_CHECK(db->Get(17, &read, MaxTimeout, &workspace.m_diskRequests) != ErrorCode::Success);
        BOOST_REQUIRE(db->RollbackStaged(101) == ErrorCode::Success);
        BOOST_CHECK(db->Get(17, &read, MaxTimeout, &workspace.m_diskRequests) != ErrorCode::Success);

        BOOST_REQUIRE(db->StagePut(102, 17, value, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_REQUIRE(db->CommitStaged(102) == ErrorCode::Success);
        BOOST_REQUIRE(db->Get(17, &read, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_CHECK_EQUAL(read, value);
        BOOST_REQUIRE(db->Checkpoint(path) == ErrorCode::Success);
        db->ShutDown();
    }
    {
        std::shared_ptr<Helper::KeyValueIO> db(new FileIO(options));
        std::string read;
        ExtraWorkSpace workspace;
        workspace.Initialize(4096, 2, 64, 4 * PageSize, true, false);
        BOOST_REQUIRE(db->Get(17, &read, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_CHECK_EQUAL(read, value);
        db->ShutDown();
    }
    std::filesystem::remove_all(path);
}

BOOST_AUTO_TEST_CASE(FileStagedMappingPersistence)
{
    const std::string path = "tmp_file_staged_persistence";
    std::filesystem::remove_all(path);
    std::filesystem::create_directories(path);
    Options options;
    options.m_indexDirectory = path;
    options.m_ssdMappingFile = "mapping";
    const std::string value = "durable-split-child-posting";

    {
        std::shared_ptr<Helper::KeyValueIO> db(new FileIO(options));
        ExtraWorkSpace workspace;
        workspace.Initialize(4096, 2, 64, 4 * PageSize, true, false);
        BOOST_REQUIRE(db->StagePut(201, 23, value, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_REQUIRE(db->PrepareStagedPersistence(201, path) == ErrorCode::Success);
        std::string read;
        BOOST_CHECK(db->Get(23, &read, MaxTimeout, &workspace.m_diskRequests) != ErrorCode::Success);
        db->ShutDown();
    }
    {
        // A staging artifact by itself is not recovery authority and cannot make
        // a child route visible before a committed QueryRoot names it.
        std::shared_ptr<Helper::KeyValueIO> db(new FileIO(options));
        ExtraWorkSpace workspace;
        workspace.Initialize(4096, 2, 64, 4 * PageSize, true, false);
        std::string read;
        BOOST_CHECK(db->Get(23, &read, MaxTimeout, &workspace.m_diskRequests) != ErrorCode::Success);
        BOOST_REQUIRE(db->RestoreStagedPersistence(201, path) == ErrorCode::Success);
        BOOST_CHECK(db->Get(23, &read, MaxTimeout, &workspace.m_diskRequests) != ErrorCode::Success);
        // This call models the post-manifest-commit recovery path. Activation
        // checkpoints the live mapping and retains a hash-bound activation receipt.
        BOOST_REQUIRE(db->ActivateStagedPersistence(201, path) == ErrorCode::Success);
        BOOST_REQUIRE(db->Get(23, &read, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_CHECK_EQUAL(read, value);
        BOOST_CHECK(std::filesystem::exists(path + FolderSep + ".split_staging" + FolderSep + "201.mapping"));
        db->ShutDown();
    }
    {
        std::shared_ptr<Helper::KeyValueIO> db(new FileIO(options));
        ExtraWorkSpace workspace;
        workspace.Initialize(4096, 2, 64, 4 * PageSize, true, false);
        std::string read;
        BOOST_REQUIRE(db->Get(23, &read, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_CHECK_EQUAL(read, value);
        // QueryRoot recovery may repeat activation after the live mapping was
        // checkpointed. The retained artifact makes that operation idempotent.
        BOOST_REQUIRE(db->ActivateStagedPersistence(201, path) == ErrorCode::Success);
        BOOST_REQUIRE(db->Get(23, &read, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_CHECK_EQUAL(read, value);

        BOOST_REQUIRE(db->StagePut(202, 24, value, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_REQUIRE(db->PrepareStagedPersistence(202, path) == ErrorCode::Success);

        // Gate-47L: a receipt that is not the selected storage transaction has
        // no durable discarded authority in SPDI v1.  Calling the real reclaim
        // API must retain both its bytes and the allocation-state persistence;
        // it may not release blocks, checkpoint, or unlink the mapping.
        const std::string preparedArtifact = path + FolderSep + ".split_staging" + FolderSep + "202.mapping";
        const std::string blockPool = path + FolderSep + "mapping_postings_blockpool";
        const auto readBytes = [](const std::string& file) {
            std::ifstream input(file, std::ios::binary);
            return std::string((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
        };
        const auto artifactBefore = readBytes(preparedArtifact);
        const auto blockPoolBefore = readBytes(blockPool);
        BOOST_REQUIRE(!artifactBefore.empty());
        BOOST_REQUIRE(!blockPoolBefore.empty());
        BOOST_REQUIRE(db->ReclaimOrphanedStagedPersistence(201, path) == ErrorCode::Success);
        BOOST_CHECK(std::filesystem::exists(preparedArtifact));
        BOOST_CHECK_EQUAL(readBytes(preparedArtifact), artifactBefore);
        BOOST_CHECK_EQUAL(readBytes(blockPool), blockPoolBefore);
        BOOST_REQUIRE(db->Get(23, &read, MaxTimeout, &workspace.m_diskRequests) == ErrorCode::Success);
        BOOST_CHECK_EQUAL(read, value);
        db->ShutDown();
    }
    {
        const std::string artifact = path + FolderSep + ".split_staging" + FolderSep + "202.mapping";
        std::fstream file(artifact, std::ios::binary | std::ios::in | std::ios::out);
        BOOST_REQUIRE(file.good());
        file.seekp(8);
        file.put('x');
        file.flush();
    }
    {
        std::shared_ptr<Helper::KeyValueIO> db(new FileIO(options));
        ExtraWorkSpace workspace;
        workspace.Initialize(4096, 2, 64, 4 * PageSize, true, false);
        std::string read;
        BOOST_CHECK(db->RestoreStagedPersistence(202, path) != ErrorCode::Success);
        BOOST_CHECK(db->Get(24, &read, MaxTimeout, &workspace.m_diskRequests) != ErrorCode::Success);
        db->ShutDown();
    }
    std::filesystem::remove_all(path);
}

BOOST_AUTO_TEST_SUITE_END()
