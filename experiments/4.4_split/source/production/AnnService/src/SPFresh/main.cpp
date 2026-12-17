// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#include <cstdlib>
#include <iostream>
#include <fstream>
#include <string>

#include "inc/Core/Common.h"
#include "inc/Core/Common/TruthSet.h"
#include "inc/Core/SPANN/Index.h"
#include "inc/Core/VectorIndex.h"
#include "inc/Helper/SimpleIniReader.h"
#include "inc/Helper/StringConvert.h"
#include "inc/Helper/VectorSetReader.h"

#include "inc/SPFresh/SPFresh.h"

using namespace SPTAG;

namespace
{
    struct ProcessIO
    {
        std::uint64_t readBytes = 0;
        std::uint64_t writeBytes = 0;
    };

    ProcessIO ReadProcessIO()
    {
        ProcessIO result;
        std::ifstream input("/proc/self/io");
        std::string key;
        std::uint64_t value = 0;
        while (input >> key >> value)
        {
            if (key == "read_bytes:") result.readBytes = value;
            else if (key == "write_bytes:") result.writeBytes = value;
        }
        return result;
    }
}

// switch between exe and static library by _$(OutputType)
#ifdef _exe

int main(int argc, char *argv[])
{
    if (argc < 2)
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "spfresh storePath\n");
        exit(-1);
    }

    if (argc == 3 && std::string(argv[2]) == "--reopen-only")
    {
        std::shared_ptr<VectorIndex> index;
        auto ret = index->LoadIndex(argv[1], index);
        if (ret != ErrorCode::Success)
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to reopen index.\n");
            return 1;
        }
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Reopen-only validation succeeded.\n");
        return 0;
    }
    if (argc == 4 && std::string(argv[2]) == "--search-only")
    {
        return SSDServing::SPFresh::SearchOnlyTest(argv[1], argv[3]);
    }

    const char* terminalOnly = std::getenv("SPTAG_GATE69_TERMINAL_ONLY");
    if (terminalOnly != nullptr && std::string(terminalOnly) == "1")
    {
        const char* truth = std::getenv("SPTAG_GATE69_TERMINAL_TRUTH");
        if (truth == nullptr || truth[0] == '\0')
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                         "SPTAG_GATE69_TERMINAL_ONLY requires SPTAG_GATE69_TERMINAL_TRUTH.\n");
            return 2;
        }
        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                     "GATE69_TERMINAL_ONLY_ACTIVE truth=%s\n", truth);
        return SSDServing::SPFresh::SearchOnlyTest(argv[1], truth, true);
    }

    const auto ioBefore = ReadProcessIO();
    auto ret = SSDServing::SPFresh::UpdateTest(argv[1]);
    if (std::getenv("SPTAG_SCALE_UPDATE_PROGRESS_INTERVAL") != nullptr)
    {
        const auto ioAfter = ReadProcessIO();
        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                     "U1_SCALE_PROCESS_IO,read_bytes=%llu,write_bytes=%llu\n",
                     static_cast<unsigned long long>(ioAfter.readBytes - ioBefore.readBytes),
                     static_cast<unsigned long long>(ioAfter.writeBytes - ioBefore.writeBytes));
    }
    return ret;
}

#endif
