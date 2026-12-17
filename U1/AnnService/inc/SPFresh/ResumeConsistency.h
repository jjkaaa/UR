// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#ifndef _SPTAG_SPFRESH_RESUMECONSISTENCY_H_
#define _SPTAG_SPFRESH_RESUMECONSISTENCY_H_

#include "inc/Core/SPANN/QueryRootManifest.h"

#include <atomic>
#include <cstdint>
#include <fstream>
#include <functional>
#include <string>

namespace SPTAG::SSDServing::SPFresh
{
    struct ResumeConsistencyIOResult
    {
        bool readSucceeded = false;
        bool repairTriggered = false;
        bool repairWriteSucceeded = false;
        bool postRepairReadSucceeded = false;
        std::uint64_t beforeSourceB = 0;
        std::uint64_t beforeSourceC = 0;
        std::uint64_t afterSourceB = 0;
        std::uint64_t afterSourceC = 0;
        SPANN::ResumeConsistencyResult before;
        SPANN::ResumeConsistencyResult after;
    };

    inline std::atomic<std::uint64_t>& ResumeConsistencyRepairCounter()
    {
        static std::atomic<std::uint64_t> counter{0};
        return counter;
    }

    inline void ResetResumeConsistencyRepairCount()
    {
        ResumeConsistencyRepairCounter().store(0, std::memory_order_release);
    }

    inline std::uint64_t GetResumeConsistencyRepairCount()
    {
        return ResumeConsistencyRepairCounter().load(std::memory_order_acquire);
    }

    inline bool ReadResumeSegmentCompleted(const std::string& path, std::uint64_t& completed)
    {
        std::ifstream state(path);
        if (!state.good()) return false;
        std::string line;
        while (std::getline(state, line))
        {
            if (line.rfind("completed=", 0) != 0) continue;
            char* end = nullptr;
            const auto parsed = std::strtoull(line.c_str() + 10, &end, 10);
            if (end == line.c_str() + 10 || *end != '\0') return false;
            completed = parsed;
            return true;
        }
        return false;
    }

    inline bool ReadResumeMappingValidRecords(const std::string& path, std::uint64_t& records)
    {
        std::ifstream mapping(path);
        std::string header;
        if (!std::getline(mapping, header) || header != "source_id\tvector_id") return false;
        records = 0;
        std::int64_t sourceID = -1;
        std::int64_t vectorID = -1;
        while (mapping >> sourceID >> vectorID)
        {
            if (sourceID < 0 || vectorID < 0) return false;
            ++records;
        }
        mapping >> std::ws;
        return mapping.eof();
    }

    inline ResumeConsistencyIOResult CheckAndRepairResumeConsistency(
        const std::function<std::uint64_t()>& queryRootSampleCount,
        const std::string& segmentStatePath,
        const std::string& mappingPath,
        const std::function<bool(std::uint64_t)>& writeSegmentState)
    {
        ResumeConsistencyIOResult result;
        std::uint64_t sourceB = 0;
        std::uint64_t sourceC = 0;
        const auto sourceA = queryRootSampleCount();
        result.readSucceeded = ReadResumeSegmentCompleted(segmentStatePath, sourceB) &&
                               ReadResumeMappingValidRecords(mappingPath, sourceC);
        if (!result.readSucceeded) return result;

        result.beforeSourceB = sourceB;
        result.beforeSourceC = sourceC;
        result.before = SPANN::EvaluateResumeConsistency(sourceA, sourceB, sourceC);
        result.after = result.before;
        if (result.before.status == SPANN::ResumeConsistencyResult::Status::AuthorityUnavailable)
            return result;
        if (!result.before.repairNeeded)
        {
            result.postRepairReadSucceeded = true;
            return result;
        }

        result.repairTriggered = true;
        result.repairWriteSucceeded = writeSegmentState(result.before.authoritative);
        if (!result.repairWriteSucceeded) return result;
        ResumeConsistencyRepairCounter().fetch_add(1, std::memory_order_acq_rel);

        const auto verifiedA = queryRootSampleCount();
        std::uint64_t verifiedB = 0;
        std::uint64_t verifiedC = 0;
        result.postRepairReadSucceeded = ReadResumeSegmentCompleted(segmentStatePath, verifiedB) &&
                                         ReadResumeMappingValidRecords(mappingPath, verifiedC);
        if (!result.postRepairReadSucceeded) return result;
        result.afterSourceB = verifiedB;
        result.afterSourceC = verifiedC;
        result.after = SPANN::EvaluateResumeConsistency(verifiedA, verifiedB, verifiedC);
        return result;
    }
}

#endif
