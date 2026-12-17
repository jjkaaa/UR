// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#include "inc/Core/Common.h"
#include "inc/Core/Common/TruthSet.h"
#include "inc/Core/SPANN/Index.h"
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
#include "inc/Core/VectorIndex.h"
#include "inc/SPFresh/ResumeConsistency.h"
#include "inc/Helper/SimpleIniReader.h"
#include "inc/Helper/StringConvert.h"
#include "inc/Helper/VectorSetReader.h"
#include <cstdlib>
#include <cstring>
#include <future>
#include <mutex>
#include <condition_variable>
#include <deque>

#include <iomanip>
#include <iostream>
#include <fstream>
#include <sstream>
#include <unistd.h>

using namespace SPTAG;

namespace SPTAG {
	namespace SSDServing {
        namespace SPFresh {

            typedef std::chrono::steady_clock SteadClock;

            struct ScaleInsertMeasurement
            {
                uint64_t plannedUs = 0;
                uint64_t callBeginUs = 0;
                uint64_t returnUs = 0;
                int64_t sourceId = -1;
                int64_t assignedId = -1;
                int status = 0;
            };

            double getMsInterval(std::chrono::steady_clock::time_point start, std::chrono::steady_clock::time_point end) {
                return (std::chrono::duration_cast<std::chrono::microseconds>(end - start).count() * 1.0) / 1000.0;
            }

            double getSecInterval(std::chrono::steady_clock::time_point start, std::chrono::steady_clock::time_point end) {
                return (std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count() * 1.0) / 1000.0;
            }

            double getMinInterval(std::chrono::steady_clock::time_point start, std::chrono::steady_clock::time_point end) {
                return (std::chrono::duration_cast<std::chrono::seconds>(end - start).count() * 1.0) / 60.0;
            }

            /// Clock class
            class StopWSPFresh {
            private:
                std::chrono::steady_clock::time_point time_begin;
            public:
                StopWSPFresh() {
                    time_begin = std::chrono::steady_clock::now();
                }

                double getElapsedMs() {
                    std::chrono::steady_clock::time_point time_end = std::chrono::steady_clock::now();
                    return getMsInterval(time_begin, time_end);
                }

                double getElapsedSec() {
                    std::chrono::steady_clock::time_point time_end = std::chrono::steady_clock::now();
                    return getSecInterval(time_begin, time_end);
                }
                    
                double getElapsedMin() {
                    std::chrono::steady_clock::time_point time_end = std::chrono::steady_clock::now();
                    return getMinInterval(time_begin, time_end);
                }

                void reset() {
                    time_begin = std::chrono::steady_clock::now();
                }
            };

            template <typename ValueType>
            void OutputResult(const std::string& p_output, std::vector<QueryResult>& p_results, int p_resultNum)
            {
                if (!p_output.empty())
                {
                    auto ptr = f_createIO();
                    if (ptr == nullptr || !ptr->Initialize(p_output.c_str(), std::ios::binary | std::ios::out)) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed create file: %s\n", p_output.c_str());
                        exit(1);
                    }
                    int32_t i32Val = static_cast<int32_t>(p_results.size());
                    if (ptr->WriteBinary(sizeof(i32Val), reinterpret_cast<char*>(&i32Val)) != sizeof(i32Val)) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to write result file!\n");
                        exit(1);
                    }
                    i32Val = p_resultNum;
                    if (ptr->WriteBinary(sizeof(i32Val), reinterpret_cast<char*>(&i32Val)) != sizeof(i32Val)) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to write result file!\n");
                        exit(1);
                    }

                    float fVal = 0;
                    for (size_t i = 0; i < p_results.size(); ++i)
                    {
                        for (int j = 0; j < p_resultNum; ++j)
                        {
                            i32Val = p_results[i].GetResult(j)->VID;
                            if (ptr->WriteBinary(sizeof(i32Val), reinterpret_cast<char*>(&i32Val)) != sizeof(i32Val)) {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to write result file!\n");
                                exit(1);
                            }

                            fVal = p_results[i].GetResult(j)->Dist;
                            if (ptr->WriteBinary(sizeof(fVal), reinterpret_cast<char*>(&fVal)) != sizeof(fVal)) {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to write result file!\n");
                                exit(1);
                            }
                        }
                    }
                }
            }

            void ShowMemoryStatus(std::shared_ptr<SPTAG::VectorSet> vectorSet, double second)
            {
                int tSize = 0, resident = 0, share = 0;
                std::ifstream buffer("/proc/self/statm");
                buffer >> tSize >> resident >> share;
                buffer.close();
#ifndef _MSC_VER
                long page_size_kb = sysconf(_SC_PAGE_SIZE) / 1024; // in case x86-64 is configured to use 2MB pages
#else
                SYSTEM_INFO sysInfo;
                GetSystemInfo(&sysInfo);
                long page_size_kb = sysInfo.dwPageSize / 1024;
#endif
                long rss = resident * page_size_kb;
                long vector_size;
                if (vectorSet != nullptr)
                    vector_size = vectorSet->PerVectorDataSize() * (vectorSet->Count() / 1024);
                else 
                    vector_size = 0;
                long vector_size_mb = vector_size / 1024;

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"Current time: %.0lf. RSS : %ld MB, Vector Set Size : %ld MB, True Size: %ld MB\n", second, rss / 1024, vector_size_mb, rss / 1024 - vector_size_mb);
            }

            template<typename T, typename V>
            void PrintPercentiles(const std::vector<V>& p_values, std::function<T(const V&)> p_get, const char* p_format, bool reverse=false)
            {
                double sum = 0;
                std::vector<T> collects;
                collects.reserve(p_values.size());
                for (const auto& v : p_values)
                {
                    T tmp = p_get(v);
                    sum += tmp;
                    collects.push_back(tmp);
                }
                if (reverse) {
                    std::sort(collects.begin(), collects.end(), std::greater<T>());
                }
                else {
                    std::sort(collects.begin(), collects.end());
                }
                if (reverse) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Avg\t50tiles\t90tiles\t95tiles\t99tiles\t99.9tiles\tMin\n");
                }
                else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Avg\t50tiles\t90tiles\t95tiles\t99tiles\t99.9tiles\tMax\n");
                }

                std::string formatStr("%.3lf");
                for (int i = 1; i < 7; ++i)
                {
                    formatStr += '\t';
                    formatStr += p_format;
                }

                formatStr += '\n';

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                    formatStr.c_str(),
                    sum / collects.size(),
                    collects[static_cast<size_t>(collects.size() * 0.50)],
                    collects[static_cast<size_t>(collects.size() * 0.90)],
                    collects[static_cast<size_t>(collects.size() * 0.95)],
                    collects[static_cast<size_t>(collects.size() * 0.99)],
                    collects[static_cast<size_t>(collects.size() * 0.999)],
                    collects[static_cast<size_t>(collects.size() - 1)]);
            }

            inline bool Gate69ExternalScoringEnabled()
            {
                const char* value = std::getenv("SPTAG_GATE69_EXTERNAL_SCORING");
                return value != nullptr && std::string(value) == "1";
            }

            template <typename T>
            static float CalculateRecallSPFresh(VectorIndex* index, std::vector<QueryResult>& results, const std::vector<std::set<SizeType>>& truth, int K, int truthK, std::shared_ptr<SPTAG::VectorSet> querySet, std::shared_ptr<SPTAG::VectorSet> vectorSet, SizeType NumQuerys, std::ofstream* log = nullptr, bool debug = false)
            {
                if (index == nullptr || querySet == nullptr || K <= 0 || truthK <= 0 || NumQuerys <= 0 ||
                    static_cast<size_t>(NumQuerys) > results.size() ||
                    static_cast<size_t>(NumQuerys) > truth.size() || NumQuerys > querySet->Count())
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Recall input validation failed: queries=%d results=%llu truth=%llu query_vectors=%d K=%d truthK=%d.\n",
                                 static_cast<int>(NumQuerys), static_cast<unsigned long long>(results.size()),
                                 static_cast<unsigned long long>(truth.size()), querySet == nullptr ? -1 : querySet->Count(),
                                 K, truthK);
                    return std::numeric_limits<float>::quiet_NaN();
                }
                if (vectorSet != nullptr)
                {
                    for (SizeType query = 0; query < NumQuerys; ++query)
                    {
                        for (const SizeType id : truth[query])
                        {
                            if (id < 0 || id >= vectorSet->Count())
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                             "Recall vector range validation failed: query=%d truth_id=%d vector_count=%d.\n",
                                             static_cast<int>(query), static_cast<int>(id), vectorSet->Count());
                                return std::numeric_limits<float>::quiet_NaN();
                            }
                        }
                    }
                }
                float meanrecall = 0, minrecall = MaxDist, maxrecall = 0, stdrecall = 0;
                std::vector<float> thisrecall(NumQuerys, 0);
                std::unique_ptr<bool[]> visited(new bool[K]);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start Calculating Recall\n");
                for (SizeType i = 0; i < NumQuerys; i++)
                {
                    memset(visited.get(), 0, K * sizeof(bool));
                    for (SizeType id : truth[i])
                    {
                        for (int j = 0; j < K; j++)
                        {
                            if (visited[j] || results[i].GetResult(j)->VID < 0) continue;
                            if (results[i].GetResult(j)->VID == id)
                            {
                                thisrecall[i] += 1;
                                visited[j] = true;
                                break;
                            } else if (vectorSet != nullptr) {
                                float dist = results[i].GetResult(j)->Dist;
                                float truthDist = COMMON::DistanceUtils::ComputeDistance((const T*)querySet->GetVector(i), (const T*)vectorSet->GetVector(id), vectorSet->Dimension(), index->GetDistCalcMethod());
                                if (index->GetDistCalcMethod() == SPTAG::DistCalcMethod::Cosine && fabs(dist - truthDist) < Epsilon) {
                                    thisrecall[i] += 1;
                                    visited[j] = true;
                                    break;
                                }
                                else if (index->GetDistCalcMethod() == SPTAG::DistCalcMethod::L2 && fabs(dist - truthDist) < Epsilon * (dist + Epsilon)) {
                                    thisrecall[i] += 1;
                                    visited[j] = true;
                                    break;
                                }
                            }
                        }
                    }
                    thisrecall[i] /= truthK;
                    meanrecall += thisrecall[i];
                    if (thisrecall[i] < minrecall) minrecall = thisrecall[i];
                    if (thisrecall[i] > maxrecall) maxrecall = thisrecall[i];

                    if (debug) {
                        std::string ll("recall:" + std::to_string(thisrecall[i]) + "\ngroundtruth:");
                        std::vector<NodeDistPair> truthvec;
                        for (SizeType id : truth[i]) {
                            float truthDist = 0.0;
                            if (vectorSet != nullptr) {
                                truthDist = COMMON::DistanceUtils::ComputeDistance((const T*)querySet->GetVector(i), (const T*)vectorSet->GetVector(id), querySet->Dimension(), index->GetDistCalcMethod());
                            }
                            truthvec.emplace_back(id, truthDist);
                        }
                        std::sort(truthvec.begin(), truthvec.end());
                        for (int j = 0; j < truthvec.size(); j++)
                            ll += std::to_string(truthvec[j].node) + "@" + std::to_string(truthvec[j].distance) + ",";
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "%s\n", ll.c_str());
                        ll = "ann:";
                        for (int j = 0; j < K; j++)
                            ll += std::to_string(results[i].GetResult(j)->VID) + "@" + std::to_string(results[i].GetResult(j)->Dist) + ",";
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "%s\n", ll.c_str());
                    }
                }
                meanrecall /= NumQuerys;
                for (SizeType i = 0; i < NumQuerys; i++)
                {
                    stdrecall += (thisrecall[i] - meanrecall) * (thisrecall[i] - meanrecall);
                }
                stdrecall = std::sqrt(stdrecall / NumQuerys);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "stdrecall: %.6lf, maxrecall: %.2lf, minrecall: %.2lf\n", stdrecall, maxrecall, minrecall);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nRecall Distribution:\n");
                PrintPercentiles<float, float>(thisrecall,
                    [](const float recall) -> float
                    {
                        return recall;
                    },
                    "%.3lf", true);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recall%d@%d: %f\n", K, truthK, meanrecall);
                
                if (log) (*log) << meanrecall << " " << stdrecall << " " << minrecall << " " << maxrecall << std::endl;
                return meanrecall;
            }

            template <typename ValueType>
            bool WriteRecallDiagnostics(const char* path,
                                        const std::vector<QueryResult>& results,
                                        const std::vector<std::set<SizeType>>& truth,
                                        const std::vector<SPANN::SearchStats>& stats,
                                        int resultNum)
            {
                std::ofstream output(path, std::ios::out | std::ios::trunc);
                if (!output)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Failed to create recall diagnostics: %s\n", path);
                    return false;
                }
                output << "record\tquery\trank\tvid\tdistance\thead_id\troute_id\ttranslated_vid"
                          "\tadmitted\troute_valid\twithin_limit\tunique_center_rank\tduplicate_center"
                          "\tbase_key\tbase_bytes\tdelta_bytes\tdirectory_epoch\tvalues\n";
                output << std::setprecision(9);
                const size_t queryCount = std::min(results.size(), truth.size());
                for (size_t query = 0; query < queryCount; ++query)
                {
                    int rank = 0;
                    for (const auto vid : truth[query])
                        output << "truth\t" << query << '\t' << rank++ << '\t' << vid
                               << "\t\t\t\t\t\t\t\t\t\t\t\t\t\t\n";
                    for (int resultRank = 0; resultRank < resultNum; ++resultRank)
                    {
                        const auto* result = results[query].GetResult(resultRank);
                        output << "result\t" << query << '\t' << resultRank << '\t' << result->VID
                               << '\t' << result->Dist << "\t\t\t\t\t\t\t\t\t\t\t\t\t\n";
                    }
                    if (query >= stats.size()) continue;
                    const auto& queryStats = stats[query];
                    output << "snapshot\t" << query << "\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t"
                           << queryStats.m_queryRootStorageEpoch << '\t'
                           << queryStats.m_queryRootTopologyVersion << ','
                           << queryStats.m_queryRootHeadGeneration << ','
                           << queryStats.m_queryRootVisibilityHash << '\n';
                    for (const auto& candidate : queryStats.m_headCandidates)
                    {
                        output << "head\t" << query << '\t' << candidate.rank << "\t\t"
                               << candidate.distance << '\t' << candidate.headID << '\t'
                               << candidate.routeID << '\t' << candidate.translatedVID << '\t'
                               << candidate.admitted << '\t' << candidate.routeValid << '\t'
                               << candidate.withinDistanceLimit << '\t' << candidate.uniqueCenterRank
                               << '\t' << candidate.duplicateCenter << "\t\t\t\t\t\n";
                    }
                    for (const auto& access : queryStats.m_postingAccesses)
                    {
                        auto writeAccess = [&](const char* record, const auto& values)
                        {
                            output << record << '\t' << query << "\t\t\t\t\t" << access.routeID
                                   << "\t\t\t\t\t\t\t" << access.baseKey << '\t'
                                   << access.baseBytes << '\t' << access.deltaBytes << '\t'
                                   << access.directoryEpoch << '\t';
                            for (size_t index = 0; index < values.size(); ++index)
                            {
                                if (index != 0) output << ',';
                                output << values[index];
                            }
                            output << '\n';
                        };
                        writeAccess("posting", access.physicalPageIDs);
                        writeAccess("base_scanned", access.baseScannedVIDs);
                        writeAccess("base_deleted", access.baseDeletedVIDs);
                        writeAccess("base_deduplicated", access.baseDeduplicatedVIDs);
                        writeAccess("base_topk_admitted", access.baseTopKAdmittedVIDs);
                        writeAccess("delta_scanned", access.deltaScannedVIDs);
                        writeAccess("delta_deleted", access.deltaDeletedVIDs);
                        writeAccess("delta_deduplicated", access.deltaDeduplicatedVIDs);
                        writeAccess("delta_topk_admitted", access.deltaTopKAdmittedVIDs);
                    }
                }
                output.flush();
                const bool success = output.good();
                output.close();
                return success;
            }

            inline std::map<int, std::pair<int, int>> Gate59Targets()
            {
                std::map<int, std::pair<int, int>> targets;
                const char* raw = std::getenv("SPTAG_RECALL_MEMBERSHIP_TARGETS");
                if (raw == nullptr) return targets;
                std::stringstream input(raw);
                std::string token;
                while (std::getline(input, token, ',')) {
                    const auto colon = token.find(':');
                    const auto at = token.find('@');
                    if (colon == std::string::npos || at == std::string::npos || colon > at) continue;
                    const int source = std::atoi(token.substr(0, colon).c_str());
                    const int vid = std::atoi(token.substr(colon + 1, at - colon - 1).c_str());
                    const int query = std::atoi(token.substr(at + 1).c_str());
                    targets[vid] = {source, query};
                }
                return targets;
            }

            template <typename ValueType>
            void WriteGate59QueryEvents(const char* path, const std::vector<QueryResult>& results,
                                         const std::vector<SPANN::SearchStats>& stats)
            {
                const auto targets = Gate59Targets();
                std::ofstream output(path, std::ios::out | std::ios::trunc);
                if (!output) { SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to create Gate59 events: %s\n", path); return; }
                output << "query_id\tsource_id\ttarget_vid\tsnapshot_id\troot_id\troute_id\troute_selected\thead_id\tposting_id\tmembership_status\tstage\tevent\tobserved_vid\tobserved_source\tdistance\tselected\n";
                for (const auto& target : targets) {
                    const int targetVID = target.first, source = target.second.first, query = target.second.second;
                    if (query < 0 || static_cast<size_t>(query) >= stats.size()) continue;
                    const auto& ss = stats[query];
                    const auto emit = [&](SizeType route, bool routeSelected, SizeType head, SizeType posting,
                                          const char* stage, const char* event, SizeType observed, float distance, bool selected) {
                        output << query << '\t' << source << '\t' << targetVID << '\t'
                               << ss.m_queryRootStorageEpoch << '\t' << ss.m_queryRootTopologyVersion << '\t'
                               << route << '\t' << (routeSelected ? 1 : 0) << '\t' << head << '\t' << posting
                               << "\tRESOLVED\t" << stage << '\t' << event << '\t' << observed << "\t\t"
                               << distance << '\t' << (selected ? 1 : 0) << '\n';
                    };
                    emit(-1, false, -1, -1, "snapshot", "snapshot_open", -1, 0, false);
                    for (const auto& head : ss.m_headCandidates) {
                        emit(head.routeID, head.admitted, head.headID, -1, "route", "route_candidate", -1, head.distance, head.admitted);
                        if (head.admitted) emit(head.routeID, true, head.headID, -1, "route", "route_selected", -1, head.distance, true);
                    }
                    for (const auto& access : ss.m_postingAccesses) {
                        emit(access.routeID, true, -1, access.baseKey, "posting", "posting_entered", -1, 0, true);
                        const auto scanned = [&](const auto& values, const char* stage) {
                            if (std::find(values.begin(), values.end(), targetVID) != values.end())
                                emit(access.routeID, true, -1, access.baseKey, stage, "record_decoded", targetVID, 0, true);
                        };
                        scanned(access.baseScannedVIDs, "base"); scanned(access.deltaScannedVIDs, "delta");
                        const auto admitted = [&](const auto& values, const char* stage) {
                            if (std::find(values.begin(), values.end(), targetVID) != values.end())
                                emit(access.routeID, true, -1, access.baseKey, stage, "candidate_admitted", targetVID, 0, true);
                        };
                        admitted(access.baseTopKAdmittedVIDs, "base"); admitted(access.deltaTopKAdmittedVIDs, "delta");
                    }
                    if (static_cast<size_t>(query) < results.size()) for (int rank = 0; rank < results[query].GetResultNum(); ++rank) {
                        const auto* result = results[query].GetResult(rank);
                        if (result->VID == targetVID) emit(-1, false, -1, -1, "result", "returned", result->VID, result->Dist, true);
                    }
                }
            }

            template <typename ValueType>
            double SearchSequential(SPANN::Index<ValueType>* p_index,
                int p_numThreads,
                std::vector<QueryResult>& p_results,
                std::vector<SPANN::SearchStats>& p_stats,
                int p_maxQueryCount, int p_internalResultNum,
                std::atomic_size_t* p_queryErrors = nullptr,
                std::atomic_size_t* p_checksumFailures = nullptr,
                std::vector<uint64_t>* p_startUs = nullptr,
                std::vector<uint64_t>* p_endUs = nullptr,
                std::vector<int>* p_statuses = nullptr)
            {
                int numQueries = min(static_cast<int>(p_results.size()), p_maxQueryCount);

                std::atomic_size_t queriesSent(0);

                std::vector<std::thread> threads;

                StopWSPFresh sw;

                auto func = [&]()
                {
                    StopWSPFresh threadws;
                    size_t index = 0;
                    while (true)
                    {
                        index = queriesSent.fetch_add(1);
                        if (index < numQueries)
                        {
                            p_stats[index].m_checksumFailure = false;
                            const auto absoluteStart = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(SteadClock::now().time_since_epoch()).count());
                            double startTime = threadws.getElapsedMs();
                            const auto headStatus = p_index->GetMemoryIndex()->SearchIndex(p_results[index]);
                            double endTime = threadws.getElapsedMs();

                            p_stats[index].m_totalLatency = endTime - startTime;

                            const auto diskStatus = headStatus == ErrorCode::Success
                                ? p_index->SearchDiskIndex(p_results[index], &(p_stats[index]))
                                : headStatus;
                            double exEndTime = threadws.getElapsedMs();
                            const auto absoluteEnd = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(SteadClock::now().time_since_epoch()).count());
                            if (p_startUs != nullptr) (*p_startUs)[index] = absoluteStart;
                            if (p_endUs != nullptr) (*p_endUs)[index] = absoluteEnd;
                            if (p_statuses != nullptr) (*p_statuses)[index] = static_cast<int>(diskStatus);

                            if (diskStatus != ErrorCode::Success && p_queryErrors != nullptr)
                                p_queryErrors->fetch_add(1, std::memory_order_relaxed);
                            if (p_stats[index].m_checksumFailure && p_checksumFailures != nullptr)
                                p_checksumFailures->fetch_add(1, std::memory_order_relaxed);

                            p_stats[index].m_exLatency = exEndTime - endTime;
                            p_stats[index].m_totalLatency = p_stats[index].m_totalSearchLatency = exEndTime - startTime;
                        }
                        else
                        {
                            return;
                        }
                    }
                };
                for (int i = 0; i < p_numThreads; i++) { threads.emplace_back(func); }
                for (auto& thread : threads) { thread.join(); }

                auto sendingCost = sw.getElapsedSec();

                return numQueries / sendingCost;
            }

            template <typename ValueType>
            void PrintStats(std::vector<SPANN::SearchStats>& stats)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nEx Elements Count:\n");
                PrintPercentiles<double, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> double
                    {
                        return ss.m_totalListElementsCount;
                    },
                    "%.3lf");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nHead Latency Distribution:\n");
                PrintPercentiles<double, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> double
                    {
                        return ss.m_totalSearchLatency - ss.m_exLatency;
                    },
                    "%.3lf");
                
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nSetup Latency Distribution:\n");
                PrintPercentiles<double, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> double
                    {
                        return ss.m_exSetUpLatency;
                    },
                    "%.3lf");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nComp Latency Distribution:\n");
                PrintPercentiles<double, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> double
                    {
                        return ss.m_compLatency;
                    },
                    "%.3lf");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nSPDK Latency Distribution:\n");
                PrintPercentiles<double, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> double
                    {
                        return ss.m_diskReadLatency;
                    },
                    "%.3lf");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nEx Latency Distribution:\n");
                PrintPercentiles<double, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> double
                    {
                        return ss.m_exLatency;
                    },
                    "%.3lf");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nTotal Latency Distribution:\n");
                PrintPercentiles<double, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> double
                    {
                        return ss.m_totalSearchLatency;
                    },
                    "%.3lf");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nTotal Disk Page Access Distribution(KB):\n");
                PrintPercentiles<int, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> int
                    {
                        return ss.m_diskAccessCount;
                    },
                    "%4d");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nTotal Disk IO Distribution:\n");
                PrintPercentiles<int, SPANN::SearchStats>(stats,
                    [](const SPANN::SearchStats& ss) -> int
                    {
                        return ss.m_diskIOCount;
                    },
                    "%4d");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\n");
            }

            void ResetStats(std::vector<SPANN::SearchStats>& totalStats) 
            {
                for (int i = 0; i < totalStats.size(); i++)
                {
                    totalStats[i].m_totalListElementsCount = 0;
                    totalStats[i].m_exLatency = 0;
                    totalStats[i].m_totalSearchLatency = 0;
                    totalStats[i].m_diskAccessCount = 0;
                    totalStats[i].m_diskIOCount = 0;
                    totalStats[i].m_compLatency = 0;
                    totalStats[i].m_diskReadLatency = 0;
                    totalStats[i].m_exSetUpLatency = 0;
                }
            }

            void AddStats(std::vector<SPANN::SearchStats>& totalStats, std::vector<SPANN::SearchStats>& addedStats)
            {
                for (int i = 0; i < totalStats.size(); i++)
                {
                    totalStats[i].m_totalListElementsCount += addedStats[i].m_totalListElementsCount;
                    totalStats[i].m_exLatency += addedStats[i].m_exLatency;
                    totalStats[i].m_totalSearchLatency += addedStats[i].m_totalSearchLatency;
                    totalStats[i].m_diskAccessCount += addedStats[i].m_diskAccessCount;
                    totalStats[i].m_diskIOCount += addedStats[i].m_diskIOCount;
                    totalStats[i].m_compLatency += addedStats[i].m_compLatency;
                    totalStats[i].m_diskReadLatency += addedStats[i].m_diskReadLatency;
                    totalStats[i].m_exSetUpLatency += addedStats[i].m_exSetUpLatency;
                }
            }

            void AvgStats(std::vector<SPANN::SearchStats>& totalStats, int avgStatsNum)
            {
                for (int i = 0; i < totalStats.size(); i++)
                {
                    totalStats[i].m_totalListElementsCount /= avgStatsNum;
                    totalStats[i].m_exLatency /= avgStatsNum;
                    totalStats[i].m_totalSearchLatency /= avgStatsNum;
                    totalStats[i].m_diskAccessCount /= avgStatsNum;
                    totalStats[i].m_diskIOCount /= avgStatsNum;
                    totalStats[i].m_compLatency /= avgStatsNum;
                    totalStats[i].m_diskReadLatency /= avgStatsNum;
                    totalStats[i].m_exSetUpLatency /= avgStatsNum;
                }
            }

            std::string convertFloatToString(const float value, const int precision = 0)
            {
                std::stringstream stream{};
                stream<<std::fixed<<std::setprecision(precision)<<value;
                return stream.str();
            }

            std::string GetTruthFileName(std::string& truthFilePrefix, int vectorCount)
            {
                std::string fileName(truthFilePrefix);
                fileName += "-";
                if (vectorCount < 1000)
                {
                    fileName += std::to_string(vectorCount);
                } 
                else if (vectorCount < 1000000)
                {
                    fileName += std::to_string(vectorCount/1000);
                    fileName += "k";
                }
                else if (vectorCount < 1000000000)
                {
                    if (vectorCount % 1000000 == 0) {
                        fileName += std::to_string(vectorCount/1000000);
                        fileName += "M";
                    } 
                    else 
                    {
                        float vectorCountM = ((float)vectorCount)/1000000;
                        fileName += convertFloatToString(vectorCountM, 2);
                        fileName += "M";
                    }
                }
                else
                {
                    fileName += std::to_string(vectorCount/1000000000);
                    fileName += "B";
                }
                return fileName;
            }

            std::shared_ptr<VectorSet>  LoadVectorSet(SPANN::Options& p_opts, int numThreads)
            {
                std::shared_ptr<VectorSet> vectorSet;
                if (p_opts.m_loadAllVectors) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start loading VectorSet...\n");
                    if (!p_opts.m_fullVectorPath.empty() && fileexists(p_opts.m_fullVectorPath.c_str())) {
                        std::shared_ptr<Helper::ReaderOptions> vectorOptions(new Helper::ReaderOptions(p_opts.m_valueType, p_opts.m_dim, p_opts.m_vectorType, p_opts.m_vectorDelimiter));
                        auto vectorReader = Helper::VectorSetReader::CreateInstance(vectorOptions);
                        if (ErrorCode::Success == vectorReader->LoadFile(p_opts.m_fullVectorPath))
                        {
                            vectorSet = vectorReader->GetVectorSet();
                            if (p_opts.m_distCalcMethod == DistCalcMethod::Cosine) vectorSet->Normalize(numThreads);
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "\nLoad VectorSet(%d,%d).\n", vectorSet->Count(), vectorSet->Dimension());
                        }
                    }
                } else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Reduce memory usage\n");
                }
                return vectorSet;
            }

            std::shared_ptr<VectorSet>  LoadUpdateVectors(SPANN::Options& p_opts, std::vector<SizeType>& insertSet, SizeType updateSize)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Load Update Vectors\n");
                auto ptr = f_createIO();
                if (ptr == nullptr || !ptr->Initialize(p_opts.m_fullVectorPath.c_str(), std::ios::binary | std::ios::in)) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to read file %s.\n", p_opts.m_fullVectorPath.c_str());
                    throw std::runtime_error("Failed read file");
                }

                SizeType row;
                DimensionType col;
                if (ptr->ReadBinary(sizeof(SizeType), (char*)&row) != sizeof(SizeType)) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to read VectorSet!\n");
                    throw std::runtime_error("Failed read file");
                }
                if (ptr->ReadBinary(sizeof(DimensionType), (char*)&col) != sizeof(DimensionType)) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to read VectorSet!\n");
                    throw std::runtime_error("Failed read file");
                }

                std::uint64_t totalRecordVectorBytes = ((std::uint64_t)GetValueTypeSize(p_opts.m_valueType)) * updateSize * col;
                ByteArray vectorSet;
                if (totalRecordVectorBytes > 0) {
                    vectorSet = ByteArray::Alloc(totalRecordVectorBytes);
                    char* vecBuf = reinterpret_cast<char*>(vectorSet.Data());
                    std::uint64_t readSize = ((std::uint64_t)GetValueTypeSize(p_opts.m_valueType)) * col;
                    for (int i = 0; i < updateSize; i++) {
                        std::uint64_t offset = ((std::uint64_t)GetValueTypeSize(p_opts.m_valueType)) * insertSet[i] * col + sizeof(SizeType) + sizeof(DimensionType);
                        if (ptr->ReadBinary(readSize, vecBuf + i*readSize, offset) != readSize) {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to read VectorSet!\n");
                            throw std::runtime_error("Failed read file");
                        }
                    }
                }
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Load Vector(%d,%d)\n",updateSize, col);
                return std::make_shared<BasicVectorSet>(vectorSet,
                                                        p_opts.m_valueType,
                                                        col,
                                                        updateSize);

            }

            std::shared_ptr<VectorSet> LoadQuerySet(SPANN::Options& p_opts)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start loading QuerySet...\n");
                std::shared_ptr<Helper::ReaderOptions> queryOptions(new Helper::ReaderOptions(p_opts.m_valueType, p_opts.m_dim, p_opts.m_queryType, p_opts.m_queryDelimiter));
                auto queryReader = Helper::VectorSetReader::CreateInstance(queryOptions);
                if (ErrorCode::Success != queryReader->LoadFile(p_opts.m_queryPath))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to read query file.\n");
                    exit(1);
                }
                return queryReader->GetVectorSet();
            }

            void LoadTruth(SPANN::Options& p_opts, std::vector<std::set<SizeType>>& truth, int numQueries, std::string truthfilename, int truthK)
            {
                auto ptr = f_createIO();
                if (p_opts.m_update) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start loading TruthFile...: %s\n", truthfilename.c_str());
                    
                    if (ptr == nullptr || !ptr->Initialize(truthfilename.c_str(), std::ios::in | std::ios::binary)) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed open truth file: %s\n", truthfilename.c_str());
                        exit(1);
                    }
                } else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start loading TruthFile...: %s\n", p_opts.m_truthPath.c_str());
                    
                    if (ptr == nullptr || !ptr->Initialize(p_opts.m_truthPath.c_str(), std::ios::in | std::ios::binary)) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed open truth file: %s\n", truthfilename.c_str());
                        exit(1);
                    }
                }
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "K: %d, TruthResultNum: %d\n", p_opts.m_resultNum, p_opts.m_truthResultNum);    
                COMMON::TruthSet::LoadTruth(ptr, truth, numQueries, p_opts.m_truthResultNum, p_opts.m_resultNum, p_opts.m_truthType);
                char tmp[4];
                if (ptr->ReadBinary(4, tmp) == 4) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Truth number is larger than query number(%d)!\n", numQueries);
                }
            }

            template <typename ValueType>
            bool StableSearch(SPANN::Index<ValueType>* p_index,
                int numThreads,
                std::shared_ptr<SPTAG::VectorSet> querySet,
                std::shared_ptr<SPTAG::VectorSet> vectorSet,
                int avgStatsNum,
                int queryCountLimit,
                int internalResultNum,
                std::string& truthFileName,
                SPANN::Options& p_opts,
                double second = 0,
                bool showStatus = true,
                bool terminalStage = false)
            {
                if (avgStatsNum == 0) return true;
                int numQueries = querySet->Count();

                std::vector<QueryResult> results(numQueries, QueryResult(NULL, internalResultNum, false));

                if (showStatus) SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Searching: numThread: %d, numQueries: %d, searchTimes: %d.\n", numThreads, numQueries, avgStatsNum);
                std::vector<SPANN::SearchStats> stats(numQueries);
                const char* recallDiagnosticsPath = std::getenv("SPTAG_RECALL_DIAGNOSTICS_PATH");
                if (recallDiagnosticsPath != nullptr && recallDiagnosticsPath[0] != '\0')
                {
                    for (auto& queryStats : stats)
                    {
                        queryStats.m_collectHeadCandidates = true;
                        queryStats.m_collectPostingAccesses = true;
                    }
                }
                std::vector<SPANN::SearchStats> TotalStats(numQueries);
                ResetStats(TotalStats);
                double totalQPS = 0;
                std::atomic_size_t queryErrors{0};
                std::atomic_size_t checksumFailures{0};
                std::vector<double> queryLatencies;
                const char* eventPath = std::getenv("SPTAG_QUERY_EVENTS_PATH");
                std::ofstream eventOut;
                if (eventPath && eventPath[0]) { eventOut.open(eventPath); eventOut << "run_id\tside\tquery_seq\tquery_id\tworker_id\tstart_us\tend_us\tstatus\n"; }
                queryLatencies.reserve(static_cast<size_t>(avgStatsNum) *
                                       static_cast<size_t>(std::min(numQueries, queryCountLimit)));
                int warmupReps = std::getenv("GATE58_WARMUP_REPETITIONS") ? std::max(0, std::atoi(std::getenv("GATE58_WARMUP_REPETITIONS"))) : 0;
                auto measureStart = std::chrono::steady_clock::time_point{};
                auto measureEnd = std::chrono::steady_clock::time_point{};
                for (int i = 0; i < avgStatsNum; i++)
                {
                    if (i == warmupReps) measureStart = std::chrono::steady_clock::now();
                    for (int j = 0; j < numQueries; ++j)
                    {
                        results[j].SetTarget(reinterpret_cast<ValueType*>(querySet->GetVector(j)));
                        results[j].Reset();
                    }
                    std::vector<uint64_t> starts(static_cast<size_t>(numQueries)), ends(static_cast<size_t>(numQueries));
                    std::vector<int> statuses(static_cast<size_t>(numQueries), static_cast<int>(ErrorCode::Undefined));
                    totalQPS += SearchSequential(p_index, numThreads, results, stats, queryCountLimit,
                                                 internalResultNum, &queryErrors, &checksumFailures, &starts, &ends, &statuses);
                    const int queried = std::min(numQueries, queryCountLimit);
                    for (int query = 0; query < queried; ++query)
                        queryLatencies.push_back(stats[query].m_totalSearchLatency);
                    if (eventOut && i >= warmupReps) for (int query = 0; query < queried; ++query) eventOut << "measured\tB\t" << ((i-warmupReps)*queried+query) << "\t" << query << "\t0\t" << starts[query] << "\t" << ends[query] << "\t" << statuses[query] << "\n";
                    //PrintStats<ValueType>(stats);
                    AddStats(TotalStats, stats);
                    if (i + 1 == avgStatsNum) measureEnd = std::chrono::steady_clock::now();
                }
                if (showStatus) SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Current time: %.0lf, Searching Times: %d, AvgQPS: %.2lf.\n", second, avgStatsNum, totalQPS/avgStatsNum);

                AvgStats(TotalStats, avgStatsNum);

                if (showStatus && !queryLatencies.empty())
                {
                    size_t sortSkip = std::min(queryLatencies.size(), static_cast<size_t>(warmupReps) * static_cast<size_t>(std::min(numQueries, queryCountLimit)));
                    std::sort(queryLatencies.begin() + sortSkip, queryLatencies.end());
                    size_t skipForStats = std::min(queryLatencies.size(), static_cast<size_t>(warmupReps) * static_cast<size_t>(std::min(numQueries, queryCountLimit)));
                    const auto percentile = [&](double fraction) {
                        const size_t n = queryLatencies.size() - skipForStats;
                        const size_t index = skipForStats + std::min(n - 1, static_cast<size_t>(fraction * static_cast<double>(n)));
                        return queryLatencies[index];
                    };
                    size_t skip = skipForStats;
                    auto measured = queryLatencies.size() - skip;
                    double measureSec = measureStart.time_since_epoch().count() ? std::chrono::duration<double>(measureEnd - measureStart).count() : 0.0;
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                        "U1_QUERY_TELEMETRY,qps=%.3lf,queries=%llu,p50_ms=%.3lf,p95_ms=%.3lf,p99_ms=%.3lf,max_ms=%.3lf,query_errors=%llu,checksum_failures=%llu\n",
                        measureSec > 0 ? measured / measureSec : totalQPS / avgStatsNum,
                        static_cast<unsigned long long>(measured),
                        percentile(0.50), percentile(0.95), percentile(0.99), queryLatencies.back(),
                        static_cast<unsigned long long>(queryErrors.load()),
                        static_cast<unsigned long long>(checksumFailures.load()));
                }

                if (showStatus) PrintStats<ValueType>(TotalStats);

                if (p_opts.m_calTruth)
                {
                    if (p_opts.m_searchResult.empty()) {
                        std::vector<std::set<SizeType>> truth;
                        int K = p_opts.m_resultNum;
                        int truthK = p_opts.m_resultNum;
                        if (terminalStage && Gate69ExternalScoringEnabled())
                        {
                            if (recallDiagnosticsPath == nullptr || recallDiagnosticsPath[0] == '\0')
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                             "Gate-69 external terminal scoring requires SPTAG_RECALL_DIAGNOSTICS_PATH.\n");
                                return false;
                            }
                            if (queryErrors.load() != 0 || checksumFailures.load() != 0)
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                             "Gate-69 terminal query failed: query_errors=%llu checksum_failures=%llu.\n",
                                             static_cast<unsigned long long>(queryErrors.load()),
                                             static_cast<unsigned long long>(checksumFailures.load()));
                                return false;
                            }
                            truth.resize(static_cast<size_t>(numQueries));
                            if (!WriteRecallDiagnostics<ValueType>(recallDiagnosticsPath, results, truth, stats, K))
                                return false;
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                         "terminal_quality=EXTERNAL_PENDING results=%llu queries=%d K=%d\n",
                                         static_cast<unsigned long long>(results.size()) * static_cast<unsigned long long>(K),
                                         numQueries, K);
                        }
                        else
                        {
                            // float MRR, recall;
                            LoadTruth(p_opts, truth, numQueries, truthFileName, truthK);
                            if (recallDiagnosticsPath != nullptr && recallDiagnosticsPath[0] != '\0' &&
                                !WriteRecallDiagnostics<ValueType>(recallDiagnosticsPath, results, truth, stats, K))
                                return false;
                            const float recall = CalculateRecallSPFresh<ValueType>((p_index->GetMemoryIndex()).get(), results, truth, K, truthK, querySet, vectorSet, numQueries);
                            if (!std::isfinite(recall)) return false;
                        }
                        if (const char* eventPath = std::getenv("SPTAG_RECALL_MEMBERSHIP_EVENTS_PATH"); eventPath != nullptr && eventPath[0] != '\0')
                            WriteGate59QueryEvents<ValueType>(eventPath, results, stats);
                        // recall = COMMON::TruthSet::CalculateRecall<ValueType>((p_index->GetMemoryIndex()).get(), results, truth, K, truthK, querySet, vectorSet, numQueries, nullptr, false, &MRR);
                        // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recall%d@%d: %f MRR@%d: %f\n", truthK, K, recall, K, MRR);
                    } else {
                        OutputResult<ValueType>(p_opts.m_searchResult + std::to_string(second), results, p_opts.m_resultNum);
                    }
                }
                return true;
            }

            void LoadUpdateMapping(std::string fileName, std::vector<SizeType>& reverseIndices)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading %s\n", fileName.c_str());

                int vectorNum;

                auto ptr = f_createIO();
                if (ptr == nullptr || !ptr->Initialize(fileName.c_str(), std::ios::in | std::ios::binary)) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed open trace file: %s\n", fileName.c_str());
                    exit(1);
                }
                
                if (ptr->ReadBinary(4, (char *)&vectorNum) != 4) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "vector Size Error!\n");
                }

                reverseIndices.clear();
                reverseIndices.resize(vectorNum);

                if (ptr->ReadBinary(vectorNum * 4, (char*)reverseIndices.data()) != vectorNum * 4) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "update mapping Error!\n");
                    exit(1);
                }
            }

            void LoadUpdateTrace(std::string fileName, SizeType& updateSize, std::vector<SizeType>& insertSet, std::vector<SizeType>& deleteSet)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading %s\n", fileName.c_str());

                auto ptr = f_createIO();
                if (ptr == nullptr || !ptr->Initialize(fileName.c_str(), std::ios::in | std::ios::binary)) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed open trace file: %s\n", fileName.c_str());
                    exit(1);
                }

                int tempSize;

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading Size\n");
                
                if (ptr->ReadBinary(4, (char *)&tempSize) != 4) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Update Size Error!\n");
                }

                updateSize = tempSize;

                deleteSet.clear();
                deleteSet.resize(updateSize);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading deleteSet\n");

                if (ptr->ReadBinary(updateSize * 4, (char*)deleteSet.data()) != updateSize * 4) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Delete Set Error!\n");
                    exit(1);
                }

                insertSet.clear();
                insertSet.resize(updateSize);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading insertSet\n");

                if (ptr->ReadBinary(updateSize * 4, (char*)insertSet.data()) != updateSize * 4) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Insert Set Error!\n");
                    exit(1);
                }
            }

            void LoadUpdateTraceStressTest(std::string fileName, SizeType& updateSize, std::vector<SizeType>& insertSet)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading %s\n", fileName.c_str());

                auto ptr = f_createIO();
                if (ptr == nullptr || !ptr->Initialize(fileName.c_str(), std::ios::in | std::ios::binary)) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed open trace file: %s\n", fileName.c_str());
                    exit(1);
                }

                int tempSize;

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading Size\n");
                
                if (ptr->ReadBinary(4, (char *)&tempSize) != 4) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Update Size Error!\n");
                }

                updateSize = tempSize;

                insertSet.clear();
                insertSet.resize(updateSize);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Loading insertSet\n");

                if (ptr->ReadBinary(updateSize * 4, (char*)insertSet.data()) != updateSize * 4) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Insert Set Error!\n");
                    exit(1);
                }
            }

            template <typename ValueType>
            void InsertVectorsBySet(SPANN::Index<ValueType>* p_index, 
                int insertThreads, 
                std::shared_ptr<SPTAG::VectorSet> vectorSet, 
                std::vector<SizeType>& insertSet,
                std::vector<SizeType>& mapping,
                int updateSize,
                SPANN::Options& p_opts,
                std::vector<ScaleInsertMeasurement>* scaleInsertEvents = nullptr,
                uint64_t plannedStartUs = 0,
                const std::string& scaleInsertEventsPath = std::string())
            {
                StopWSPFresh sw;
                const auto progressStart = std::chrono::high_resolution_clock::now();
                size_t progressInterval = 0;
                const bool scaleAppendOnly = [] {
                    const char* configured = std::getenv("SPTAG_SCALE_APPEND_ONLY");
                    return configured != nullptr && std::strcmp(configured, "1") == 0;
                }();
                if (const char* configured = std::getenv("SPTAG_SCALE_UPDATE_PROGRESS_INTERVAL"))
                {
                    char* end = nullptr;
                    const auto parsed = std::strtoull(configured, &end, 10);
                    if (end != configured && *end == '\0') progressInterval = static_cast<size_t>(parsed);
                }
                const auto environmentSize = [](const char* name) {
                    const char* configured = std::getenv(name);
                    if (configured == nullptr || configured[0] == '\0') return size_t{0};
                    char* end = nullptr;
                    const auto parsed = std::strtoull(configured, &end, 10);
                    if (end == configured || *end != '\0' || parsed > std::numeric_limits<size_t>::max())
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Invalid scale integer %s=%s.\n", name, configured);
                        std::exit(1);
                    }
                    return static_cast<size_t>(parsed);
                };
                const size_t checkpointInterval = environmentSize("SPTAG_SCALE_CHECKPOINT_INTERVAL");
                const size_t measurementInterval = environmentSize("SPTAG_SCALE_MEASUREMENT_INTERVAL");
                const size_t resumeCompleted = environmentSize("SPTAG_SCALE_RESUME_COMPLETED");
                const size_t stopAfterSegments = environmentSize("SPTAG_SCALE_STOP_AFTER_SEGMENTS");
                const size_t fixedBatchUpdates = environmentSize("SPTAG_P1_FIXED_BATCH_UPDATES");
                const size_t fixedTouchedRoutes = environmentSize("SPTAG_P1_FIXED_MAX_TOUCHED_ROUTES");
                if (scaleInsertEvents != nullptr &&
                    (!scaleAppendOnly || insertThreads != 1 || fixedBatchUpdates != 0 ||
                     scaleInsertEvents->size() != static_cast<size_t>(updateSize) || scaleInsertEventsPath.empty()))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Per-request campaign update measurement requires append-only, one insert thread, no fixed batch, and a complete event buffer.\n");
                    std::exit(1);
                }
                std::atomic<uint64_t> nextPlannedInsertUs{plannedStartUs};
                const char* gate68SchedulePath = std::getenv("SPTAG_GATE68_ARRIVAL_SCHEDULE");
                const char* gate68EventPath = std::getenv("SPTAG_GATE68_UPDATE_EVENTS");
                const size_t gate68QueueCapacity = environmentSize("SPTAG_GATE68_QUEUE_CAPACITY");
                const bool gate68Enabled = gate68SchedulePath != nullptr && gate68SchedulePath[0] != '\0';
                if (gate68Enabled && (gate68EventPath == nullptr || gate68EventPath[0] == '\0' ||
                                      gate68QueueCapacity == 0 || fixedBatchUpdates == 0))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Gate-68 requires schedule, event path, nonzero FIFO capacity, and fixed batch.\n");
                    std::exit(1);
                }
                if (fixedBatchUpdates != 0 && !scaleAppendOnly)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "P1 fixed-batch probe requires SPTAG_SCALE_APPEND_ONLY=1.\n");
                    std::exit(1);
                }
                if ((fixedBatchUpdates == 0) != (fixedTouchedRoutes == 0))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Fixed batch and touched-route caps must be configured together.\n");
                    std::exit(1);
                }
                if (fixedBatchUpdates != 0)
                {
                    p_opts.m_updateCoordinatorMaxBatchUpdates = static_cast<int>(fixedBatchUpdates);
                    p_opts.m_updateCoordinatorMaxTouchedRoutes = static_cast<int>(fixedTouchedRoutes);
                    const auto config = p_index->UpdateCoordinatorConfigForTesting();
                    if (config.maxBatchUpdates != fixedBatchUpdates || config.maxTouchedRoutes != fixedTouchedRoutes)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fixed coordinator configuration readback mismatch.\n");
                        std::exit(1);
                    }
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                 "GATE55_COORDINATOR_CONFIG request_updates=%llu max_batch_updates=%llu max_touched_routes=%llu replicas=%d readonly_view=%s\n",
                                 static_cast<unsigned long long>(fixedBatchUpdates),
                                 static_cast<unsigned long long>(config.maxBatchUpdates),
                                 static_cast<unsigned long long>(config.maxTouchedRoutes), p_opts.m_replicaCount,
                                 std::getenv("SPTAG_QUERY_ROOT_CODEC_READ_VIEW") ? std::getenv("SPTAG_QUERY_ROOT_CODEC_READ_VIEW") : "0");
                }
                if ((checkpointInterval != 0 || resumeCompleted != 0 || stopAfterSegments != 0) && !scaleAppendOnly)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Scale segmentation requires SPTAG_SCALE_APPEND_ONLY=1.\n");
                    std::exit(1);
                }
                if (resumeCompleted > static_cast<size_t>(updateSize))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Scale resume offset %llu exceeds update size %d.\n",
                                 static_cast<unsigned long long>(resumeCompleted), updateSize);
                    std::exit(1);
                }
                if (scaleAppendOnly)
                {
                    const auto expectedSamples = static_cast<SizeType>(p_opts.m_endVectorNum - updateSize) +
                                                 static_cast<SizeType>(resumeCompleted);
                    if (expectedSamples < 0 || p_index->GetNumSamples() != expectedSamples)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Scale resume sample mismatch: actual=%d,expected=%d,resume=%llu.\n",
                                     p_index->GetNumSamples(), expectedSamples,
                                     static_cast<unsigned long long>(resumeCompleted));
                        std::exit(1);
                    }
                }

                const char* mappingPath = std::getenv("SPTAG_SCALE_ID_MAP_PATH");
                const char* segmentStatePath = std::getenv("SPTAG_SCALE_SEGMENT_STATE_PATH");
                const char* controlPlaneTelemetryPath = std::getenv("SPTAG_CONTROL_PLANE_TELEMETRY_PATH");
                const char* counterSnapshotPath = std::getenv("SPTAG_SCALE_COUNTER_SNAPSHOT_PATH");
                const auto writeControlPlaneTelemetry = [&]() {
                    if (controlPlaneTelemetryPath == nullptr || controlPlaneTelemetryPath[0] == '\0') return true;
                    return p_index->WriteControlPlaneTelemetry();
                };
                const auto writeCounterSnapshot = [&](const char* stage) {
                    if (counterSnapshotPath == nullptr || counterSnapshotPath[0] == '\0') return true;
                    const std::string temporary = std::string(counterSnapshotPath) + ".tmp";
                    std::ofstream output(temporary, std::ios::out | std::ios::trunc);
                    if (!output.good()) return false;
                    // Cumulative process-local production counters; no reset or sampling window.
                    output << "schema=u1-scale-production-counters-v1\n"
                           << "pid=" << static_cast<unsigned long long>(::getpid()) << '\n'
                           << "stage=" << stage << '\n'
                           << "range=cumulative_process_lifetime\n"
                           << "replay_invocation=" << SPANN::ExtraDynamicSearcher<ValueType>::GetBlockDeltaReplayInvocationCount() << '\n'
                           << "late_guard_checks=" << SPANN::ExtraDynamicSearcher<ValueType>::GetCoordinatorLateRouteCapCheckCount() << '\n'
                           << "late_rejection=" << SPANN::ExtraDynamicSearcher<ValueType>::GetCoordinatorLateRouteCapRejectionCount() << '\n'
                           << "early_rejection=" << p_index->GetEarlyRouteCapRejectionCountForDiagnostics() << '\n';
                    output.flush();
                    output.close();
                    return output.good() && std::rename(temporary.c_str(), counterSnapshotPath) == 0;
                };
                const auto writeMappingSnapshot = [&](size_t completed) {
                    if (mappingPath == nullptr || mappingPath[0] == '\0') return true;
                    const std::string temporary = std::string(mappingPath) + ".tmp";
                    std::ofstream output(temporary, std::ios::out | std::ios::trunc);
                    if (!output.good()) return false;
                    output << "source_id\tvector_id\n";
                    for (size_t index = 0; index < completed; ++index)
                    {
                        const auto sourceID = insertSet[index];
                        output << sourceID << '\t' << mapping[sourceID] << '\n';
                    }
                    output.flush();
                    output.close();
                    return output.good() && std::rename(temporary.c_str(), mappingPath) == 0;
                };
                const auto writeSegmentState = [&](size_t segment, size_t completed,
                                                   ErrorCode checkpointStatus) {
                    if (segmentStatePath == nullptr || segmentStatePath[0] == '\0') return true;
                    const std::string temporary = std::string(segmentStatePath) + ".tmp";
                    std::ofstream output(temporary, std::ios::out | std::ios::trunc);
                    if (!output.good()) return false;
                    output << "schema=u1-scale-segment-state-v1\n"
                           << "segment=" << segment << '\n'
                           << "completed=" << completed << '\n'
                           << "total=" << updateSize << '\n'
                           << "checkpoint_status=" << static_cast<int>(checkpointStatus) << '\n'
                           << "root=" << p_index->GetQueryRootTopologyVersion() << '\n';
                    output.flush();
                    output.close();
                    return output.good() && std::rename(temporary.c_str(), segmentStatePath) == 0;
                };

                if (resumeCompleted != 0)
                {
                    if (mappingPath == nullptr || mappingPath[0] == '\0')
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Scale resume requires SPTAG_SCALE_ID_MAP_PATH.\n");
                        std::exit(1);
                    }
                    std::ifstream input(mappingPath);
                    std::string header;
                    if (!std::getline(input, header) || header != "source_id\tvector_id")
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Invalid scale resume mapping header at %s.\n", mappingPath);
                        std::exit(1);
                    }
                    for (size_t index = 0; index < resumeCompleted; ++index)
                    {
                        SizeType sourceID = -1, vectorID = -1;
                        if (!(input >> sourceID >> vectorID) || sourceID != insertSet[index] ||
                            sourceID < 0 || static_cast<size_t>(sourceID) >= mapping.size() || vectorID < 0)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "Invalid scale resume mapping record %llu at %s.\n",
                                         static_cast<unsigned long long>(index), mappingPath);
                            std::exit(1);
                        }
                        mapping[sourceID] = vectorID;
                    }
                    input.close();
                    if (segmentStatePath == nullptr || segmentStatePath[0] == '\0')
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Scale resume consistency requires SPTAG_SCALE_SEGMENT_STATE_PATH.\n");
                        std::exit(1);
                    }
                    const auto resumeIO = CheckAndRepairResumeConsistency(
                        [&]() { return static_cast<std::uint64_t>(p_index->GetNumSamples()); },
                        segmentStatePath,
                        mappingPath,
                        [&](std::uint64_t corrected) {
                            return writeSegmentState(
                                static_cast<size_t>(corrected) /
                                    (checkpointInterval == 0 ? 1 : checkpointInterval),
                                static_cast<size_t>(corrected), ErrorCode::Success);
                        });
                    if (!resumeIO.readSucceeded)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Cannot read scale resume consistency sources.\n");
                        std::exit(1);
                    }
                    if (resumeIO.before.status ==
                        SPANN::ResumeConsistencyResult::Status::AuthorityUnavailable)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "U1_SCALE_RESUME_AUTHORITY_UNAVAILABLE,sourceA_queryroot=0,sourceB_segment=%llu,sourceC_mapping=%llu,action=abort_without_repair.\n",
                                     static_cast<unsigned long long>(resumeIO.beforeSourceB),
                                     static_cast<unsigned long long>(resumeIO.beforeSourceC));
                        std::exit(1);
                    }
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                 "U1_SCALE_RESUME_CONSISTENCY,sourceA_queryroot=%llu,sourceB_segment=%lld,sourceC_mapping=%lld,segment_delta=%lld,mapping_delta=%lld,action=%s.\n",
                                 static_cast<unsigned long long>(resumeIO.before.authoritative),
                                 static_cast<long long>(resumeIO.beforeSourceB),
                                 static_cast<long long>(resumeIO.beforeSourceC),
                                 static_cast<long long>(resumeIO.before.segmentDelta),
                                 static_cast<long long>(resumeIO.before.mappingDelta),
                                 resumeIO.repairTriggered ? "repair_runner_state" : "verified");
                    if (resumeIO.repairTriggered)
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "U1_SCALE_RESUME_REPAIR,sourceA_queryroot=%llu,corrected=%llu,repair_count=%llu.\n",
                                     static_cast<unsigned long long>(resumeIO.before.authoritative),
                                     static_cast<unsigned long long>(resumeIO.before.authoritative),
                                     static_cast<unsigned long long>(GetResumeConsistencyRepairCount()));
                    if (!resumeIO.repairWriteSucceeded && resumeIO.repairTriggered)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Cannot repair scale segment state at %s.\n", segmentStatePath);
                        std::exit(1);
                    }
                    if (!resumeIO.postRepairReadSucceeded || !resumeIO.after.consistent)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "U1_SCALE_RESUME_CONSISTENCY,sourceA_queryroot=%llu,segment_delta=%lld,mapping_delta=%lld,action=repair_verification_failed.\n",
                                     static_cast<unsigned long long>(resumeIO.after.authoritative),
                                     static_cast<long long>(resumeIO.after.segmentDelta),
                                     static_cast<long long>(resumeIO.after.mappingDelta));
                        std::exit(1);
                    }
                    if (resumeIO.repairTriggered)
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "U1_SCALE_RESUME_CONSISTENCY,sourceA_queryroot=%llu,sourceB_segment=%llu,sourceC_mapping=%llu,segment_delta=%lld,mapping_delta=%lld,action=repair_verified.\n",
                                     static_cast<unsigned long long>(resumeIO.after.authoritative),
                                     static_cast<unsigned long long>(resumeIO.afterSourceB),
                                     static_cast<unsigned long long>(resumeIO.afterSourceC),
                                     static_cast<long long>(resumeIO.after.segmentDelta),
                                     static_cast<long long>(resumeIO.after.mappingDelta));
                }

                if (!writeCounterSnapshot("update_start"))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot publish scale counter snapshot at %s.\n", counterSnapshotPath);
                    std::exit(1);
                }

                std::vector<double> latency_vector(static_cast<size_t>(updateSize) - resumeCompleted);
                std::atomic_size_t vectorsSent(resumeCompleted);
                std::atomic_size_t vectorsCompleted(resumeCompleted);
                std::atomic_size_t insertErrors(0);
                std::atomic<int> firstInsertError(static_cast<int>(ErrorCode::Success));

                const auto runSegment = [&](size_t segmentBegin, size_t segmentEnd)
                {
                    if (gate68Enabled)
                    {
                        if (segmentBegin != 0 || segmentEnd != static_cast<size_t>(updateSize))
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "Gate-68 requires one schedule covering one complete update segment.\n");
                            std::exit(1);
                        }
                        struct Gate68Event { size_t request; SizeType source; uint64_t planned, enqueue, submit, ack; size_t batch; int status; uint64_t blocked; };
                        std::ifstream schedule(gate68SchedulePath);
                        std::string header, line;
                        if (!std::getline(schedule, header) || header != "request_id\tsource_id\tplanned_offset_us")
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Invalid Gate-68 schedule header.\n");
                            std::exit(1);
                        }
                        std::vector<Gate68Event> events(static_cast<size_t>(updateSize));
                        std::vector<size_t> plannedIndexes;
                        plannedIndexes.reserve(events.size());
                        size_t request = 0; SizeType source = -1; uint64_t offset = 0;
                        while (std::getline(schedule, line))
                        {
                            std::istringstream row(line);
                            std::string a, b, c;
                            if (!std::getline(row, a, '\t') || !std::getline(row, b, '\t') || !std::getline(row, c, '\t') ||
                                request >= events.size() || std::stoull(a) != request ||
                                std::stoll(b) != insertSet[request] || std::stoull(c) < offset)
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Invalid Gate-68 schedule record.\n");
                                std::exit(1);
                            }
                            source = static_cast<SizeType>(std::stoll(b)); offset = std::stoull(c);
                            events[request] = {request, source, offset, 0, 0, 0, 0, 0, 0};
                            plannedIndexes.push_back(request++);
                        }
                        if (request != events.size()) { SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Gate-68 schedule count mismatch.\n"); std::exit(1); }
                        std::deque<size_t> fifo; std::mutex fifoMutex; std::condition_variable notEmpty, notFull;
                        bool producerDone = false;
                        const uint64_t epoch = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(SteadClock::now().time_since_epoch()).count());
                        std::thread producer([&]() {
                            for (const auto index : plannedIndexes)
                            {
                                const auto target = SteadClock::time_point(std::chrono::microseconds(epoch + events[index].planned));
                                std::this_thread::sleep_until(target);
                                const auto blockStart = SteadClock::now();
                                std::unique_lock<std::mutex> lock(fifoMutex);
                                notFull.wait(lock, [&]() { return fifo.size() < gate68QueueCapacity; });
                                const auto queued = SteadClock::now();
                                events[index].planned += epoch;
                                events[index].enqueue = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(queued.time_since_epoch()).count());
                                events[index].blocked = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(queued - blockStart).count());
                                fifo.push_back(index); lock.unlock(); notEmpty.notify_one();
                            }
                            { std::lock_guard<std::mutex> lock(fifoMutex); producerDone = true; }
                            notEmpty.notify_all();
                        });
                        size_t batchID = 0;
                        while (true)
                        {
                            std::vector<size_t> group;
                            { std::unique_lock<std::mutex> lock(fifoMutex);
                              notEmpty.wait(lock, [&]() { return producerDone || !fifo.empty(); });
                              if (fifo.empty() && producerDone) break;
                              notEmpty.wait(lock, [&]() { return producerDone || fifo.size() >= fixedBatchUpdates; });
                              const size_t take = producerDone ? std::min(fixedBatchUpdates, fifo.size()) : fixedBatchUpdates;
                              for (size_t n = 0; n < take; ++n) { group.push_back(fifo.front()); fifo.pop_front(); }
                            }
                            notFull.notify_all(); ++batchID;
                            const auto submit = SteadClock::now();
                            std::vector<ValueType> batch(group.size() * static_cast<size_t>(p_opts.m_dim));
                            for (size_t n = 0; n < group.size(); ++n)
                            {
                                const auto* vector = reinterpret_cast<const ValueType*>(p_opts.m_loadAllVectors
                                    ? vectorSet->GetVector(insertSet[group[n]]) : vectorSet->GetVector(group[n]));
                                std::memcpy(batch.data() + n * static_cast<size_t>(p_opts.m_dim), vector,
                                            sizeof(ValueType) * static_cast<size_t>(p_opts.m_dim));
                                events[group[n]].batch = batchID;
                                events[group[n]].submit = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(submit.time_since_epoch()).count());
                            }
                            std::vector<SizeType> assigned(group.size());
                            const auto status = p_index->AddIndexSPFresh(batch.data(), static_cast<SizeType>(group.size()), p_opts.m_dim, assigned.data());
                            const auto ack = SteadClock::now(); const auto ackUs = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(ack.time_since_epoch()).count());
                            for (size_t n = 0; n < group.size(); ++n)
                            {
                                events[group[n]].ack = ackUs; events[group[n]].status = static_cast<int>(status);
                                latency_vector[group[n] - resumeCompleted] = static_cast<double>(ackUs - events[group[n]].planned);
                                if (status == ErrorCode::Success) mapping[insertSet[group[n]]] = assigned[n];
                            }
                            if (status != ErrorCode::Success) { insertErrors.fetch_add(1); firstInsertError.store(static_cast<int>(status)); }
                        }
                        producer.join();
                        const std::string temporary = std::string(gate68EventPath) + ".tmp";
                        std::ofstream output(temporary, std::ios::out | std::ios::trunc);
                        output << "request_id\tsource_id\tplanned_arrival_monotonic_us\tactual_enqueue_monotonic_us\tqueue_block_us\tbatch_id\tsubmit_monotonic_us\tack_monotonic_us\tstatus\n";
                        for (const auto& e : events) output << e.request << '\t' << e.source << '\t' << e.planned << '\t' << e.enqueue << '\t' << e.blocked << '\t' << e.batch << '\t' << e.submit << '\t' << e.ack << '\t' << e.status << '\n';
                        output.close();
                        if (!output.good() || std::rename(temporary.c_str(), gate68EventPath) != 0) { SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot publish Gate-68 events.\n"); std::exit(1); }
                        vectorsSent.store(segmentEnd); vectorsCompleted.store(segmentEnd);
                        return;
                    }
                    vectorsSent.store(segmentBegin, std::memory_order_release);
                    auto func = [&]()
                    {
                        while (true)
                        {
                            const size_t requested = fixedBatchUpdates == 0 ? 1 : fixedBatchUpdates;
                            const size_t index = vectorsSent.fetch_add(requested);
                            if (index >= segmentEnd) return;
                            const size_t count = std::min(requested, segmentEnd - index);
                            if ((index & ((1 << 8) - 1)) == 0 && p_opts.m_showUpdateProgress)
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Insert: Sent %.2lf%%...\n", index * 100.0 / updateSize);
                            }
                            // std::vector<char> meta;
                            // std::vector<std::uint64_t> metaoffset;
                            // std::string a = std::to_string(insertSet[index]);
                            // metaoffset.push_back((std::uint64_t)meta.size());
                            // for (size_t j = 0; j < a.length(); j++)
                            //     meta.push_back(a[j]);
                            // metaoffset.push_back((std::uint64_t)meta.size());
                            // std::shared_ptr<SPTAG::MetadataSet> metaset(new SPTAG::MemMetadataSet(
                            //     SPTAG::ByteArray((std::uint8_t*)meta.data(), meta.size() * sizeof(char), false),
                            //     SPTAG::ByteArray((std::uint8_t*)metaoffset.data(), metaoffset.size() * sizeof(std::uint64_t), false),
                            //     1));
                            if (p_opts.m_stressTest && !scaleAppendOnly)
                                p_index->DeleteIndex(mapping[insertSet[index]]);
                            auto insertBegin = std::chrono::high_resolution_clock::now();
                            const auto callBeginUs = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                SteadClock::now().time_since_epoch()).count());
                            const auto plannedUs = scaleInsertEvents == nullptr
                                ? 0 : nextPlannedInsertUs.load(std::memory_order_acquire);
                            ErrorCode insertStatus;
                            std::vector<SizeType> assigned(count);
                            if (count == 1)
                            {
                                insertStatus = p_opts.m_loadAllVectors
                                    ? p_index->AddIndexSPFresh(vectorSet->GetVector(insertSet[index]), 1, p_opts.m_dim,
                                                              assigned.data())
                                    : p_index->AddIndexSPFresh(vectorSet->GetVector(index), 1, p_opts.m_dim,
                                                              assigned.data());
                            }
                            else
                            {
                                std::vector<ValueType> batch(count * static_cast<size_t>(p_opts.m_dim));
                                for (size_t offset = 0; offset < count; ++offset)
                                {
                                    const auto* source = reinterpret_cast<const ValueType*>(p_opts.m_loadAllVectors
                                        ? vectorSet->GetVector(insertSet[index + offset])
                                        : vectorSet->GetVector(index + offset));
                                    std::memcpy(batch.data() + offset * static_cast<size_t>(p_opts.m_dim), source,
                                                sizeof(ValueType) * static_cast<size_t>(p_opts.m_dim));
                                }
                                insertStatus = p_index->AddIndexSPFresh(batch.data(), static_cast<SizeType>(count),
                                                                        p_opts.m_dim, assigned.data());
                            }
                            auto insertEnd = std::chrono::high_resolution_clock::now();
                            const auto returnUs = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                SteadClock::now().time_since_epoch()).count());
                            if (scaleInsertEvents != nullptr)
                            {
                                for (size_t offset = 0; offset < count; ++offset)
                                {
                                    (*scaleInsertEvents)[index + offset] = {
                                        plannedUs, callBeginUs, returnUs,
                                        static_cast<int64_t>(insertSet[index + offset]),
                                        static_cast<int64_t>(assigned[offset]), static_cast<int>(insertStatus)};
                                }
                                nextPlannedInsertUs.store(returnUs, std::memory_order_release);
                            }
                            const auto groupLatency = std::chrono::duration_cast<std::chrono::microseconds>(
                                insertEnd - insertBegin).count();
                            for (size_t offset = 0; offset < count; ++offset)
                            {
                                latency_vector[index + offset - resumeCompleted] =
                                    static_cast<double>(groupLatency) / count;
                                if (insertStatus == ErrorCode::Success)
                                    mapping[insertSet[index + offset]] = assigned[offset];
                            }
                            if (insertStatus != ErrorCode::Success)
                            {
                                insertErrors.fetch_add(1);
                                int expected = static_cast<int>(ErrorCode::Success);
                                firstInsertError.compare_exchange_strong(expected, static_cast<int>(insertStatus));
                            }
                            const auto completed = vectorsCompleted.fetch_add(count) + count;
                            if (progressInterval != 0 &&
                                (completed % progressInterval == 0 || completed == static_cast<size_t>(updateSize)))
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                             "U1_SCALE_UPDATE_PROGRESS,completed=%llu,total=%d,status=%d,root=%llu,elapsed_ms=%llu\n",
                                             static_cast<unsigned long long>(completed), updateSize,
                                             static_cast<int>(insertStatus),
                                             static_cast<unsigned long long>(p_index->GetQueryRootTopologyVersion()),
                                             static_cast<unsigned long long>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                                 insertEnd - progressStart).count()));
                            }
                        }
                    };
                    std::vector<std::thread> threads;
                    for (int thread = 0; thread < insertThreads; ++thread) threads.emplace_back(func);
                    for (auto& thread : threads) thread.join();
                };

                const size_t effectiveInterval = measurementInterval != 0 ? measurementInterval :
                    (checkpointInterval == 0 ? static_cast<size_t>(updateSize) : checkpointInterval);
                size_t segment = resumeCompleted / effectiveInterval;
                size_t segmentsRun = 0;
                for (size_t begin = resumeCompleted; begin < static_cast<size_t>(updateSize); )
                {
                    const size_t end = std::min(begin + effectiveInterval, static_cast<size_t>(updateSize));
                    runSegment(begin, end);
                    if (scaleAppendOnly)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "U1_SCALE_SEGMENT_INDEX_STATS,segment=%llu,start=%llu,completed=%llu.\n",
                                     static_cast<unsigned long long>(segment + 1),
                                     static_cast<unsigned long long>(begin),
                                     static_cast<unsigned long long>(end));
                        p_index->GetIndexStat(static_cast<int>(end - begin), true, true);
                    }
                    if (insertErrors.load() != 0)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Scale segment append failed: segment=%llu,errors=%llu,first_status=%d.\n",
                                     static_cast<unsigned long long>(segment + 1),
                                     static_cast<unsigned long long>(insertErrors.load()),
                                     firstInsertError.load());
                        std::exit(1);
                    }
                    if (!writeMappingSnapshot(end))
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Cannot atomically publish scale ID map at %s.\n",
                                     mappingPath == nullptr ? "" : mappingPath);
                        std::exit(1);
                    }
                    ErrorCode checkpointStatus = ErrorCode::Success;
                    if (checkpointInterval != 0 && end % checkpointInterval == 0)
                        checkpointStatus = p_index->Checkpoint();
                    if (!writeControlPlaneTelemetry())
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Cannot publish control-plane telemetry at %s.\n",
                                     controlPlaneTelemetryPath == nullptr ? "" : controlPlaneTelemetryPath);
                        std::exit(1);
                    }
                    if (!writeSegmentState(segment + 1, end, checkpointStatus))
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Cannot atomically publish scale segment state at %s.\n",
                                     segmentStatePath == nullptr ? "" : segmentStatePath);
                        std::exit(1);
                    }
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                 "U1_SCALE_SEGMENT_CHECKPOINT,segment=%llu,start=%llu,completed=%llu,total=%d,status=%d,root=%llu,elapsed_ms=%llu\n",
                                 static_cast<unsigned long long>(segment + 1),
                                 static_cast<unsigned long long>(begin),
                                 static_cast<unsigned long long>(end), updateSize,
                                 static_cast<int>(checkpointStatus),
                                 static_cast<unsigned long long>(p_index->GetQueryRootTopologyVersion()),
                                 static_cast<unsigned long long>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::high_resolution_clock::now() - progressStart).count()));
                    if (checkpointStatus != ErrorCode::Success) std::exit(1);
                    ++segmentsRun;
                    if (stopAfterSegments != 0 && segmentsRun == stopAfterSegments)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "U1_SCALE_CONTROLLED_STOP,segment=%llu,segments_run=%llu,completed=%llu.\n",
                                     static_cast<unsigned long long>(segment + 1),
                                     static_cast<unsigned long long>(segmentsRun),
                                     static_cast<unsigned long long>(end));
                        std::exit(75);
                    }
                    begin = end;
                    ++segment;
                }

                if (scaleInsertEvents != nullptr)
                {
                    std::ofstream output(scaleInsertEventsPath, std::ios::out | std::ios::trunc);
                    if (!output.good())
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Cannot create per-request update events: %s\n", scaleInsertEventsPath.c_str());
                        std::exit(1);
                    }
                    output << "request_id\tsource_id\tplanned_arrival_monotonic_us\tactual_call_begin_monotonic_us\treturn_monotonic_us\tcall_latency_us\tassigned_vector_id\tstatus\n";
                    for (size_t request = 0; request < scaleInsertEvents->size(); ++request)
                    {
                        const auto& event = (*scaleInsertEvents)[request];
                        if (event.callBeginUs == 0 || event.returnUs < event.callBeginUs || event.sourceId != insertSet[request])
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "Incomplete per-request update measurement at ordinal %llu.\n",
                                         static_cast<unsigned long long>(request));
                            std::exit(1);
                        }
                        output << request << '\t' << event.sourceId << '\t' << event.plannedUs << '\t'
                               << event.callBeginUs << '\t' << event.returnUs << '\t'
                               << (event.returnUs - event.callBeginUs) << '\t' << event.assignedId << '\t'
                               << event.status << '\n';
                    }
                    output.flush();
                    output.close();
                    if (!output.good())
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Cannot finish per-request update events: %s\n", scaleInsertEventsPath.c_str());
                        std::exit(1);
                    }
                }

                if (scaleAppendOnly)
                {
                    if (!writeMappingSnapshot(updateSize))
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Cannot finish scale ID map at %s.\n",
                                     mappingPath == nullptr ? "" : mappingPath);
                        std::exit(1);
                    }
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                 "U1_SCALE_ID_MAP,path=%s,records=%d\n",
                                 mappingPath == nullptr ? "" : mappingPath, updateSize);
                }

                double sendingCost = sw.getElapsedSec();
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                "Insert: Finish sending in %.3lf seconds, sending throughput is %.2lf , insertion count %u.\n",
                sendingCost,
                updateSize / sendingCost,
                static_cast<uint32_t>(updateSize));

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"Insert: During Update\n");

                while(!p_index->AllFinished())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                }
                if (!writeCounterSnapshot("update_drained_after_final_checkpoint"))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot publish final scale counter snapshot at %s.\n", counterSnapshotPath);
                    std::exit(1);
                }
                double syncingCost = sw.getElapsedSec();
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                "Insert: Finish syncing in %.3lf seconds, actuall throughput is %.2lf, insertion count %u.\n",
                syncingCost,
                updateSize / syncingCost,
                static_cast<uint32_t>(updateSize));
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Insert Latency Distribution:\n");
                if (!latency_vector.empty())
                    PrintPercentiles<double, double>(latency_vector,
                        [](const double& ss) -> double
                        {
                            return ss;
                        },
                        "%.3lf");
            }

            template <typename ValueType>
            void DeleteVectorsBySet(SPANN::Index<ValueType>* p_index, 
                int deleteThreads, 
                std::shared_ptr<SPTAG::VectorSet> vectorSet,
                std::vector<SizeType>& deleteSet,
                std::vector<SizeType>& mapping,
                int updateSize,
                SPANN::Options& p_opts,
                int batch)
            {
                int avgQPS = p_opts.m_deleteQPS / deleteThreads;
                if (p_opts.m_deleteQPS == -1) avgQPS = -1;
                std::vector<double> latency_vector(updateSize);
                std::vector<std::thread> threads;
                StopWSPFresh sw;
                std::atomic_size_t vectorsSent(0);
                auto func = [&]()
                {
                    int deleteCount = 0;
                    while (true)
                    {
                        deleteCount++;
                        size_t index = 0;
                        index = vectorsSent.fetch_add(1);
                        if (index < updateSize)
                        {
                            if ((index & ((1 << 8) - 1)) == 0 && p_opts.m_showUpdateProgress)
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Delete: Sent %.2lf%%...\n", index * 100.0 / updateSize);
                            }
                            auto deleteBegin = std::chrono::high_resolution_clock::now();
                            p_index->DeleteIndex(mapping[deleteSet[index]]);
                            // p_index->DeleteIndex(vectorSet->GetVector(deleteSet[index]), deleteSet[index]);
                            // std::vector<char> meta;
                            // std::string a = std::to_string(deleteSet[index]);
                            // for (size_t j = 0; j < a.length(); j++)
                            //     meta.push_back(a[j]);
                            // ByteArray metarr = SPTAG::ByteArray((std::uint8_t*)meta.data(), meta.size() * sizeof(char), false);

                            // if (p_index->VectorIndex::DeleteIndex(metarr) == ErrorCode::VectorNotFound) {
                            //     SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"VID meta no found: %d\n", deleteSet[index]);
                            //     exit(1);
                            // }

                            auto deleteEnd = std::chrono::high_resolution_clock::now();
                            latency_vector[index] = std::chrono::duration_cast<std::chrono::microseconds>(deleteEnd - deleteBegin).count();
                            if (avgQPS != -1 && deleteCount == avgQPS) {
                                std::this_thread::sleep_for(std::chrono::seconds(1));
                                deleteCount = 0;
                            }
                        }
                        else
                        {
                            return;
                        }
                    }
                };
                for (int j = 0; j < deleteThreads; j++) { threads.emplace_back(func); }
                for (auto& thread : threads) { thread.join(); }
                double sendingCost = sw.getElapsedSec();
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                "Delete: Finish sending in %.3lf seconds, sending throughput is %.2lf , deletion count %u.\n",
                sendingCost,
                updateSize / sendingCost,
                static_cast<uint32_t>(updateSize));
            }
            
            template <typename ValueType>
            bool SteadyStateSPFresh(SPANN::Index<ValueType>* p_index)
            {
                SPANN::Options& p_opts = *(p_index->GetOptions());
                int days = p_opts.m_days;
                if (days == 0)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Need to input update days\n");
                    exit(1);
                }
                StopWSPFresh sw;

                int numThreads = p_opts.m_searchThreadNum;
                int internalResultNum = p_opts.m_searchInternalResultNum;
                int searchTimes = p_opts.m_searchTimes;

                size_t queryEveryUpdates = 0;
                if (const char* configured = std::getenv("SPTAG_SCALE_QUERY_EVERY_UPDATES"))
                {
                    char* end = nullptr;
                    const auto parsed = std::strtoull(configured, &end, 10);
                    if (end == configured || *end != '\0' || parsed == 0 ||
                        parsed > std::numeric_limits<size_t>::max())
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Invalid SPTAG_SCALE_QUERY_EVERY_UPDATES=%s.\n", configured);
                        std::exit(1);
                    }
                    queryEveryUpdates = static_cast<size_t>(parsed);
                }

                auto vectorSet = LoadVectorSet(p_opts, numThreads);

                auto querySet = LoadQuerySet(p_opts);

                int curCount = p_index->GetNumSamples();

                bool calTruthOrigin = p_opts.m_calTruth;

                p_index->ForceCompaction();

                p_index->GetDBStat();

                if (!p_opts.m_onlySearchFinalBatch) {
                    if (p_opts.m_maxInternalResultNum != -1) 
                    {
                        for (int iterInternalResultNum = p_opts.m_minInternalResultNum; iterInternalResultNum <= p_opts.m_maxInternalResultNum; iterInternalResultNum += p_opts.m_stepInternalResultNum) 
                        {
                            StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, iterInternalResultNum, p_opts.m_truthPath, p_opts, sw.getElapsedSec());
                        }
                    }
                    else 
                    {
                        StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, internalResultNum, p_opts.m_truthPath, p_opts, sw.getElapsedSec());
                    }
                }
                // exit(1);

                ShowMemoryStatus(vectorSet, sw.getElapsedSec());
                p_index->GetDBStat();

                int insertThreads = p_opts.m_insertThreadNum;

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Updating: numThread: %d, total days: %d.\n", insertThreads, days);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start updating...\n");

                int updateSize;
                std::vector<SizeType> insertSet;
                std::vector<SizeType> deleteSet;
                std::vector<SizeType> mapping;
                if (p_opts.m_endVectorNum == -1) p_opts.m_endVectorNum = curCount;
                mapping.resize(p_opts.m_endVectorNum);
                for (int i = 0; i < p_opts.m_endVectorNum; i++) {
                    mapping[i] = i;
                }

                // Campaign-owned continuous-query observation is disabled unless a
                // destination is supplied. It uses the existing online search API,
                // keeps its records in memory, and writes only after the final
                // scheduled checkpoint has drained in-flight queries.
                const char* continuousQueryLog = std::getenv("SPTAG_CONTINUOUS_QUERY_LOG");
                const bool continuousQueryEnabled = continuousQueryLog != nullptr && continuousQueryLog[0] != '\0';
                const char* configuredInsertEventsPath = std::getenv("SPTAG_SCALE_INSERT_EVENTS_PATH");
                const std::string scaleInsertEventsPath = configuredInsertEventsPath == nullptr ? "" : configuredInsertEventsPath;
                if (!scaleInsertEventsPath.empty())
                {
                    const char* appendOnly = std::getenv("SPTAG_SCALE_APPEND_ONLY");
                    const char* configuredBatch = std::getenv("SPTAG_P1_FIXED_BATCH_UPDATES");
                    if (scaleInsertEventsPath.front() != '/' || insertThreads != 1 || appendOnly == nullptr ||
                        std::strcmp(appendOnly, "1") != 0 ||
                        (configuredBatch != nullptr && configuredBatch[0] != '\0' && std::strcmp(configuredBatch, "0") != 0) ||
                        ::access(scaleInsertEventsPath.c_str(), F_OK) == 0)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Per-request update measurement requires a new absolute path, append-only mode, one insert thread, and no fixed batch.\n");
                        std::exit(1);
                    }
                }
                const char* gate73PhaseLog = std::getenv("SPTAG_GATE73_QUERY_PHASES");
                const bool gate73PhaseEnabled = gate73PhaseLog != nullptr && gate73PhaseLog[0] != '\0';
                const char* gate74PostingLog = std::getenv("SPTAG_GATE74_POSTING_PHASES");
                const bool gate74PostingEnabled = gate74PostingLog != nullptr && gate74PostingLog[0] != '\0';
                if (gate73PhaseEnabled && !continuousQueryEnabled)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Gate-73 query phases require SPTAG_CONTINUOUS_QUERY_LOG.\n");
                    std::exit(1);
                }
                if (gate74PostingEnabled && (!continuousQueryEnabled || !gate73PhaseEnabled))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Gate-74 posting phases require continuous query and Gate-73 phase destinations.\n");
                    std::exit(1);
                }
                size_t continuousQueryThreads = 0;
                size_t continuousQueryMaxRecords = 0;
                if (continuousQueryEnabled)
                {
                    const char* configuredThreads = std::getenv("SPTAG_CONTINUOUS_QUERY_THREADS");
                    char* end = nullptr;
                    const auto parsed = configuredThreads == nullptr ? 1 : std::strtoull(configuredThreads, &end, 10);
                    if ((configuredThreads != nullptr && (end == configuredThreads || *end != '\0')) || parsed != 1)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Continuous-query observation requires exactly one query thread.\n");
                        std::exit(1);
                    }
                    continuousQueryThreads = static_cast<size_t>(parsed);
                    const char* configuredLimit = std::getenv("SPTAG_CONTINUOUS_QUERY_MAX_RECORDS");
                    if (configuredLimit != nullptr && configuredLimit[0] != '\0')
                    {
                        char* limitEnd = nullptr;
                        const auto limit = std::strtoull(configuredLimit, &limitEnd, 10);
                        if (limitEnd == configuredLimit || *limitEnd != '\0' || limit == 0 ||
                            limit > std::numeric_limits<size_t>::max())
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "Invalid SPTAG_CONTINUOUS_QUERY_MAX_RECORDS=%s.\n", configuredLimit);
                            std::exit(1);
                        }
                        continuousQueryMaxRecords = static_cast<size_t>(limit);
                    }
                }
                struct ContinuousQueryRecord
                {
                    uint64_t sequence;
                    uint64_t startUs;
                    uint64_t headEndUs;
                    uint64_t workspaceAcquireBeginUs;
                    uint64_t workspaceAcquiredUs;
                    uint64_t endUs;
                    int queryIndex;
                    int status;
                    bool checksumFailure;
                    bool workspaceReused;
                    uint64_t postWorkspaceBeginUs;
                    uint64_t extraSearchBeginUs;
                    uint64_t readCallBeginUs;
                    uint64_t readCallEndUs;
                    uint64_t validationEndUs;
                    uint64_t scanBeginUs;
                    uint64_t scanEndUs;
                    uint64_t postWorkspaceEndUs;
                    uint64_t readRequestCount;
                    uint64_t readBytes;
                    uint64_t postingCount;
                    uint64_t distanceCount;
                };
                struct ContinuousTimelineEvent
                {
                    const char* kind;
                    int segment;
                    uint64_t startUs;
                    uint64_t endUs;
                    int status;
                };
                const auto monotonicUs = []() -> uint64_t {
                    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                        SteadClock::now().time_since_epoch()).count());
                };
                std::mutex continuousQueryMutex;
                std::vector<ContinuousQueryRecord> continuousQueryRecords;
                std::vector<ContinuousTimelineEvent> continuousTimeline;
                std::atomic_bool continuousQueryStop{false};
                std::atomic_bool continuousQueryLimitReached{false};
                std::atomic_bool continuousQueryReady{false};
                std::atomic_uint64_t continuousQueryReadyAtUs{0};
                std::atomic_size_t continuousQuerySequence{0};
                std::vector<std::thread> continuousQueryWorkers;
                const auto recordContinuousEvent = [&](const char* kind, int segment,
                                                       uint64_t startUs, uint64_t endUs, int status) {
                    if (!continuousQueryEnabled) return;
                    std::lock_guard<std::mutex> lock(continuousQueryMutex);
                    continuousTimeline.push_back({kind, segment, startUs, endUs, status});
                };
                const auto flushContinuousQueryRecords = [&]() {
                    if (!continuousQueryEnabled) return;
                    std::lock_guard<std::mutex> lock(continuousQueryMutex);
                    std::sort(continuousQueryRecords.begin(), continuousQueryRecords.end(),
                              [](const ContinuousQueryRecord& left, const ContinuousQueryRecord& right) {
                                  return left.sequence < right.sequence;
                              });
                    std::ofstream output(continuousQueryLog, std::ios::out | std::ios::trunc);
                    if (!output.good())
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Failed to write continuous-query record file: %s\n", continuousQueryLog);
                        std::exit(1);
                    }
                    const char* configuredRunId = std::getenv("SPTAG_CONTINUOUS_QUERY_RUN_ID");
                    const std::string runId = configuredRunId != nullptr && configuredRunId[0] != '\0'
                        ? configuredRunId : "";
                    uint64_t planStartUs = 0;
                    const char* updateEventsPath = std::getenv("SPTAG_GATE68_UPDATE_EVENTS");
                    if ((updateEventsPath == nullptr || updateEventsPath[0] == '\0') &&
                        !scaleInsertEventsPath.empty())
                        updateEventsPath = scaleInsertEventsPath.c_str();
                    if (updateEventsPath != nullptr && updateEventsPath[0] != '\0')
                    {
                        std::ifstream events(updateEventsPath);
                        std::string header, first;
                        if (std::getline(events, header) &&
                            header.find("planned_arrival_monotonic_us") != std::string::npos &&
                            std::getline(events, first))
                        {
                            const auto tab = first.find('\t');
                            const auto next = tab == std::string::npos ? std::string::npos : first.find('\t', tab + 1);
                            const auto end = next == std::string::npos ? std::string::npos : first.find('\t', next + 1);
                            if (next != std::string::npos)
                                planStartUs = std::stoull(first.substr(next + 1, end - next - 1));
                        }
                    }
                    const char* requirePlan = std::getenv("SPTAG_CONTINUOUS_QUERY_REQUIRE_PLAN_START");
                    const bool planRequired = requirePlan != nullptr && std::strcmp(requirePlan, "1") == 0;
                    if (planRequired && planStartUs == 0)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Continuous-query plan start was required but was not recorded.\n");
                        std::exit(1);
                    }
                    // The historical first nine columns remain unchanged.  Appended fields
                    // make each row self-describing without per-query I/O or added locks.
                    output << "type\tsequence\tsegment\tstart_monotonic_us\tend_monotonic_us\tlatency_us\tquery_index\tstatus\tchecksum_failure"
                           << "\trun_id\tclock_type\ttime_unit\tplan_start_monotonic_us\n";
                    for (const auto& event : continuousTimeline)
                        output << event.kind << "\t0\t" << event.segment << "\t" << event.startUs << "\t"
                               << event.endUs << "\t" << (event.endUs - event.startUs) << "\t-1\t"
                               << event.status << "\t0\t" << runId << "\tsteady_clock\tus\t"
                               << planStartUs << "\n";
                    for (const auto& record : continuousQueryRecords)
                        output << "query\t" << record.sequence << "\t-1\t" << record.startUs << "\t"
                               << record.endUs << "\t" << (record.endUs - record.startUs) << "\t"
                               << record.queryIndex << "\t" << record.status << "\t"
                               << (record.checksumFailure ? 1 : 0) << "\t" << runId
                               << "\tsteady_clock\tus\t" << planStartUs << "\n";
                    output.close();
                    if (!output.good())
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Failed to close continuous-query record file: %s\n", continuousQueryLog);
                        std::exit(1);
                    }
                    if (gate73PhaseEnabled)
                    {
                        std::ofstream phases(gate73PhaseLog, std::ios::out | std::ios::trunc);
                        if (!phases.good())
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "Failed to write Gate-73 phase file: %s\n", gate73PhaseLog);
                            std::exit(1);
                        }
                        phases << "query_id\tstart_monotonic_us\thead_end_monotonic_us\tworkspace_acquire_begin_monotonic_us\tworkspace_acquired_monotonic_us\tend_monotonic_us\thead_us\tpre_workspace_us\tworkspace_acquire_us\tpost_workspace_us\tworkspace_reused\tstatus\tchecksum_failure\n";
                        size_t orderErrors = 0;
                        size_t queryErrors = 0;
                        for (const auto& record : continuousQueryRecords)
                        {
                            const bool ordered = record.startUs <= record.headEndUs &&
                                record.headEndUs <= record.workspaceAcquireBeginUs &&
                                record.workspaceAcquireBeginUs <= record.workspaceAcquiredUs &&
                                record.workspaceAcquiredUs <= record.endUs;
                            if (!ordered) ++orderErrors;
                            if (record.status != static_cast<int>(ErrorCode::Success) || record.checksumFailure)
                                ++queryErrors;
                            phases << record.sequence << '\t' << record.startUs << '\t' << record.headEndUs << '\t'
                                   << record.workspaceAcquireBeginUs << '\t' << record.workspaceAcquiredUs << '\t'
                                   << record.endUs << '\t' << (record.headEndUs - record.startUs) << '\t'
                                   << (record.workspaceAcquireBeginUs - record.headEndUs) << '\t'
                                   << (record.workspaceAcquiredUs - record.workspaceAcquireBeginUs) << '\t'
                                   << (record.endUs - record.workspaceAcquiredUs) << '\t'
                                   << (record.workspaceReused ? 1 : 0) << '\t' << record.status << '\t'
                                   << (record.checksumFailure ? 1 : 0) << '\n';
                        }
                        phases.close();
                        if (!phases.good() || orderErrors != 0 || queryErrors != 0)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "GATE73_QUERY_PHASES_FAILED records=%llu order_errors=%llu query_errors=%llu\n",
                                         static_cast<unsigned long long>(continuousQueryRecords.size()),
                                         static_cast<unsigned long long>(orderErrors),
                                         static_cast<unsigned long long>(queryErrors));
                            std::exit(1);
                        }
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "GATE73_QUERY_PHASES_COMPLETE records=%llu order_errors=0 query_errors=0\n",
                                     static_cast<unsigned long long>(continuousQueryRecords.size()));
                    }
                    if (gate74PostingEnabled)
                    {
                        std::ofstream phases(gate74PostingLog, std::ios::out | std::ios::trunc);
                        if (!phases.good())
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "Failed to write Gate-74 posting phase file: %s\n", gate74PostingLog);
                            std::exit(1);
                        }
                        phases << "query_id\tworkspace_acquired_monotonic_us\tpost_workspace_begin_monotonic_us\textra_search_begin_monotonic_us\tread_call_begin_monotonic_us\tread_call_end_monotonic_us\tvalidation_end_monotonic_us\tscan_begin_monotonic_us\tscan_end_monotonic_us\tpost_workspace_end_monotonic_us\tquery_end_monotonic_us\tpost_workspace_us\troute_setup_us\tread_call_us\tvalidation_us\tfused_scan_us\tpost_scan_other_us\tread_requests\tread_bytes\tposting_count\tdistance_count\tstatus\tchecksum_failure\n";
                        size_t orderErrors = 0;
                        size_t queryErrors = 0;
                        for (const auto& record : continuousQueryRecords)
                        {
                            const bool ordered = record.workspaceAcquiredUs <= record.postWorkspaceBeginUs &&
                                record.postWorkspaceBeginUs <= record.extraSearchBeginUs &&
                                record.extraSearchBeginUs <= record.readCallBeginUs &&
                                record.readCallBeginUs <= record.readCallEndUs &&
                                record.readCallEndUs <= record.validationEndUs &&
                                record.validationEndUs <= record.scanBeginUs &&
                                record.scanBeginUs <= record.scanEndUs &&
                                record.scanEndUs <= record.postWorkspaceEndUs &&
                                record.postWorkspaceEndUs <= record.endUs;
                            if (!ordered) ++orderErrors;
                            if (record.status != static_cast<int>(ErrorCode::Success) || record.checksumFailure)
                                ++queryErrors;
                            const auto postWorkspaceUs = record.postWorkspaceEndUs - record.workspaceAcquiredUs;
                            const auto routeSetupUs = record.readCallBeginUs - record.extraSearchBeginUs;
                            const auto readCallUs = record.readCallEndUs - record.readCallBeginUs;
                            const auto validationUs = record.validationEndUs - record.readCallEndUs;
                            const auto fusedScanUs = record.scanEndUs - record.scanBeginUs;
                            const auto postScanOtherUs = record.postWorkspaceEndUs - record.scanEndUs;
                            phases << record.sequence << '\t' << record.workspaceAcquiredUs << '\t'
                                   << record.postWorkspaceBeginUs << '\t' << record.extraSearchBeginUs << '\t'
                                   << record.readCallBeginUs << '\t' << record.readCallEndUs << '\t'
                                   << record.validationEndUs << '\t' << record.scanBeginUs << '\t'
                                   << record.scanEndUs << '\t' << record.postWorkspaceEndUs << '\t'
                                   << record.endUs << '\t' << postWorkspaceUs << '\t' << routeSetupUs << '\t'
                                   << readCallUs << '\t' << validationUs << '\t' << fusedScanUs << '\t'
                                   << postScanOtherUs << '\t' << record.readRequestCount << '\t'
                                   << record.readBytes << '\t' << record.postingCount << '\t'
                                   << record.distanceCount << '\t' << record.status << '\t'
                                   << (record.checksumFailure ? 1 : 0) << '\n';
                        }
                        phases.close();
                        if (!phases.good() || orderErrors != 0 || queryErrors != 0)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "GATE74_POSTING_PHASES_FAILED records=%llu order_errors=%llu query_errors=%llu\n",
                                         static_cast<unsigned long long>(continuousQueryRecords.size()),
                                         static_cast<unsigned long long>(orderErrors),
                                         static_cast<unsigned long long>(queryErrors));
                            std::exit(1);
                        }
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "GATE74_POSTING_PHASES_COMPLETE records=%llu order_errors=0 query_errors=0\n",
                                     static_cast<unsigned long long>(continuousQueryRecords.size()));
                    }
                };
                if (continuousQueryEnabled)
                {
                    if (p_opts.m_searchDuringUpdate)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Continuous-query observation requires SearchDuringUpdate=false.\n");
                        std::exit(1);
                    }
                    const int continuousQueryCount = std::min(querySet->Count(), p_opts.m_queryCountLimit);
                    if (continuousQueryCount <= 0)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "No query vectors available for continuous query observation.\n");
                        std::exit(1);
                    }
                    const auto initialQueryReserve = static_cast<size_t>(continuousQueryCount) * 8;
                    continuousQueryRecords.reserve(continuousQueryMaxRecords == 0
                        ? initialQueryReserve : std::min(continuousQueryMaxRecords, initialQueryReserve));
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                 "U1_CONTINUOUS_QUERY_CONFIG,threads=%llu,queries=%d,max_records=%llu\n",
                                 static_cast<unsigned long long>(continuousQueryThreads), continuousQueryCount,
                                 static_cast<unsigned long long>(continuousQueryMaxRecords));
                    if (gate73PhaseEnabled)
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "GATE73_QUERY_PHASES_ACTIVE path=%s buffer=preallocated\n", gate73PhaseLog);
                    if (gate74PostingEnabled)
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "GATE74_POSTING_PHASES_ACTIVE path=%s buffer=preallocated\n", gate74PostingLog);
                    for (size_t worker = 0; worker < continuousQueryThreads; ++worker)
                    {
                        continuousQueryWorkers.emplace_back([&, worker]() {
                            while (!continuousQueryStop.load(std::memory_order_acquire))
                            {
                                const auto sequence = continuousQuerySequence.fetch_add(1, std::memory_order_relaxed);
                                if (continuousQueryMaxRecords != 0 && sequence >= continuousQueryMaxRecords)
                                {
                                    continuousQueryLimitReached.store(true, std::memory_order_release);
                                    continuousQueryStop.store(true, std::memory_order_release);
                                    break;
                                }
                                const int queryIndex = static_cast<int>(sequence % static_cast<size_t>(continuousQueryCount));
                                QueryResult result(NULL, internalResultNum, false);
                                result.SetTarget(reinterpret_cast<ValueType*>(querySet->GetVector(queryIndex)));
                                result.Reset();
                                SPANN::SearchStats stats;
                                stats.m_checksumFailure = false;
                                stats.m_collectGate73Phases = gate73PhaseEnabled;
                                stats.m_collectGate74PostingPhases = gate74PostingEnabled;
                                const auto startUs = monotonicUs();
                                if (sequence == 0)
                                {
                                    continuousQueryReadyAtUs.store(startUs, std::memory_order_release);
                                    continuousQueryReady.store(true, std::memory_order_release);
                                }
                                const auto headStatus = p_index->GetMemoryIndex()->SearchIndex(result);
                                const auto headEndUs = monotonicUs();
                                const auto diskStatus = headStatus == ErrorCode::Success
                                    ? p_index->SearchDiskIndex(result, &stats) : headStatus;
                                const auto endUs = monotonicUs();
                                std::lock_guard<std::mutex> lock(continuousQueryMutex);
                                continuousQueryRecords.push_back({static_cast<uint64_t>(sequence), startUs, headEndUs,
                                                                 stats.m_gate73WorkspaceAcquireBeginUs,
                                                                 stats.m_gate73WorkspaceAcquiredUs, endUs, queryIndex,
                                                                 static_cast<int>(diskStatus), stats.m_checksumFailure,
                                                                 stats.m_gate73WorkspaceReused,
                                                                 stats.m_gate74PostWorkspaceBeginUs,
                                                                 stats.m_gate74ExtraSearchBeginUs,
                                                                 stats.m_gate74ReadCallBeginUs,
                                                                 stats.m_gate74ReadCallEndUs,
                                                                 stats.m_gate74ValidationEndUs,
                                                                 stats.m_gate74ScanBeginUs,
                                                                 stats.m_gate74ScanEndUs,
                                                                 stats.m_gate74PostWorkspaceEndUs,
                                                                 stats.m_gate74ReadRequestCount,
                                                                 stats.m_gate74ReadBytes,
                                                                 stats.m_gate74PostingCount,
                                                                 stats.m_gate74DistanceCount});
                            }
                        });
                    }
                }

                if (continuousQueryEnabled)
                {
                    const auto readyDeadline = SteadClock::now() + std::chrono::seconds(30);
                    while (!continuousQueryReady.load(std::memory_order_acquire) && SteadClock::now() < readyDeadline)
                        std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    if (!continuousQueryReady.load(std::memory_order_acquire))
                    {
                        const auto stopStartUs = monotonicUs();
                        continuousQueryStop.store(true, std::memory_order_release);
                        const auto stopEndUs = monotonicUs();
                        recordContinuousEvent("query_stop", 0, stopStartUs, stopEndUs, 1);
                        const auto joinStartUs = monotonicUs();
                        for (auto& worker : continuousQueryWorkers) if (worker.joinable()) worker.join();
                        const auto joinEndUs = monotonicUs();
                        recordContinuousEvent("query_worker_join", 0, joinStartUs, joinEndUs, 1);
                        flushContinuousQueryRecords();
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Continuous-query worker did not begin its first request within 30 seconds.\n");
                        std::exit(1);
                    }
                    const auto readyUs = continuousQueryReadyAtUs.load(std::memory_order_acquire);
                    recordContinuousEvent("query_worker_ready", 0, readyUs, readyUs, 0);
                }
                
                for (int i = 0; i < days; i++)
                {   

                    std::string traceFileName = p_opts.m_updateFilePrefix + std::to_string(i);
                    if (!p_opts.m_stressTest) LoadUpdateTrace(traceFileName, updateSize, insertSet, deleteSet);
                    else LoadUpdateTraceStressTest(traceFileName, updateSize, insertSet);
                    // Source IDs in the frozen trace are drawn from the full
                    // source universe, which can exceed the smoke endpoint
                    // (900K + 10K).  Grow the diagnostic mapping before any
                    // source-indexed write; otherwise a bounded smoke mapping
                    // corrupts vector IDs and makes final truth remapping fail.
                    if (!insertSet.empty()) {
                        const auto maxSource = *std::max_element(insertSet.begin(), insertSet.end());
                        if (maxSource >= 0 && static_cast<size_t>(maxSource) >= mapping.size()) {
                            const auto oldSize = mapping.size();
                            mapping.resize(static_cast<size_t>(maxSource) + 1);
                            for (size_t source = oldSize; source < mapping.size(); ++source)
                                mapping[source] = static_cast<SizeType>(source);
                        }
                    }
                    if (!p_opts.m_loadAllVectors) {
                        vectorSet = LoadUpdateVectors(p_opts, insertSet, updateSize);
                    }
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Updating day: %d: numThread: %d, updateSize: %d,total days: %d.\n", i, insertThreads, updateSize, days);

                    int sampleSize = updateSize / p_opts.m_sampling;

                    int nextSamplePoint = sampleSize + updateSize * i;

                    const char* queryTelemetry = std::getenv("SPTAG_QUERY_TELEMETRY");
                    const bool queryTelemetryEnabled = queryTelemetry != nullptr && queryTelemetry[0] != '\0' &&
                                                       std::strcmp(queryTelemetry, "0") != 0;
                    bool showStatus = queryTelemetryEnabled;
                    size_t nextProportionalQueryAt = queryEveryUpdates;

                    const auto updateStartUs = monotonicUs();
                    recordContinuousEvent("update_plan_start", i + 1, updateStartUs, updateStartUs, 0);
                    std::future<void> delete_future;
                    if (!p_opts.m_stressTest) {
                        delete_future =
                            std::async(std::launch::async, DeleteVectorsBySet<ValueType>, p_index,
                                    1, vectorSet, std::ref(deleteSet), std::ref(mapping), updateSize, std::ref(p_opts), i);
                    }

                    std::future_status delete_status;

                    std::vector<ScaleInsertMeasurement> scaleInsertEvents;
                    if (!scaleInsertEventsPath.empty()) scaleInsertEvents.resize(static_cast<size_t>(updateSize));
                    std::future<void> insert_future =
                        std::async(std::launch::async, InsertVectorsBySet<ValueType>, p_index,
                                insertThreads, vectorSet, std::ref(insertSet), std::ref(mapping), updateSize, std::ref(p_opts),
                                scaleInsertEventsPath.empty() ? nullptr : &scaleInsertEvents,
                                updateStartUs, scaleInsertEventsPath);

                    std::future_status insert_status;

                    std::string tempFileName;
                    p_opts.m_calTruth = false;
                    const auto runProportionalQueries = [&]() {
                        if (!p_opts.m_searchDuringUpdate || queryEveryUpdates == 0) return;
                        const auto currentSamples = p_index->GetNumSamples();
                        const size_t completed = currentSamples <= curCount ? 0 :
                            std::min(static_cast<size_t>(currentSamples - curCount),
                                     static_cast<size_t>(updateSize));
                        while (nextProportionalQueryAt <= completed)
                        {
                            StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes,
                                         p_opts.m_queryCountLimit, internalResultNum, tempFileName,
                                         p_opts, sw.getElapsedSec(), queryTelemetryEnabled);
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                "U1_SCALE_QUERY_SCHEDULE,completed_updates=%llu,query_count=%d,every_updates=%llu\n",
                                static_cast<unsigned long long>(nextProportionalQueryAt),
                                std::min(querySet->Count(), p_opts.m_queryCountLimit),
                                static_cast<unsigned long long>(queryEveryUpdates));
                            nextProportionalQueryAt += queryEveryUpdates;
                        }
                    };
                    do {
                        insert_status = queryEveryUpdates == 0
                            ? insert_future.wait_for(std::chrono::seconds(2))
                            : insert_future.wait_for(std::chrono::milliseconds(20));
                        if (!p_opts.m_stressTest) delete_status = queryEveryUpdates == 0
                            ? delete_future.wait_for(std::chrono::seconds(2))
                            : delete_future.wait_for(std::chrono::milliseconds(20));
                        else delete_status = std::future_status::ready;
                        runProportionalQueries();
                        if (insert_status == std::future_status::timeout || delete_status == std::future_status::timeout) {
                            if (p_index->GetNumDeleted() >= nextSamplePoint) {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Samppling Size: %d\n", nextSamplePoint);
                                showStatus = true;
                                nextSamplePoint += sampleSize;
                                ShowMemoryStatus(vectorSet, sw.getElapsedSec());
                                p_index->GetIndexStat(-1, false, false);
                            } else {
                                showStatus = false;
                            }
                            p_index->GetDBStat();
                            if(p_opts.m_searchDuringUpdate && queryEveryUpdates == 0)
                                StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes,
                                             p_opts.m_queryCountLimit, internalResultNum, tempFileName,
                                             p_opts, sw.getElapsedSec(), showStatus);
                            p_index->GetDBStat();
                        }
                    } while (insert_status != std::future_status::ready || delete_status != std::future_status::ready);
                    runProportionalQueries();
                    recordContinuousEvent("update", i + 1, updateStartUs, monotonicUs(), 0);

                    curCount += updateSize;

                    p_index->GetIndexStat(updateSize, true, true);
                    p_index->GetDBStat();

                    ShowMemoryStatus(vectorSet, sw.getElapsedSec());

                    std::string truthFileName;

                    if (!p_opts.m_stressTest || !p_opts.m_truthFilePrefix.empty())
                        truthFileName = p_opts.m_truthFilePrefix + std::to_string(i);
                    else
                        truthFileName = p_opts.m_truthPath;

                    const auto checkpointStartUs = monotonicUs();
                    const auto finalCheckpointStatus = p_index->Checkpoint();
                    const auto checkpointEndUs = monotonicUs();
                    recordContinuousEvent("checkpoint", i + 1, checkpointStartUs, checkpointEndUs,
                                          static_cast<int>(finalCheckpointStatus));
                    if (finalCheckpointStatus != ErrorCode::Success)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "Final update checkpoint failed with status %d.\n",
                                     static_cast<int>(finalCheckpointStatus));
                        std::exit(1);
                    }

                    if (continuousQueryEnabled && days - 1 == i)
                    {
                        const auto stopStartUs = monotonicUs();
                        continuousQueryStop.store(true, std::memory_order_release);
                        const auto stopEndUs = monotonicUs();
                        recordContinuousEvent("query_stop", 0, stopStartUs, stopEndUs, 0);
                        const auto joinStartUs = monotonicUs();
                        for (auto& worker : continuousQueryWorkers) worker.join();
                        const auto joinEndUs = monotonicUs();
                        recordContinuousEvent("query_worker_join", 0, joinStartUs, joinEndUs, 0);
                        flushContinuousQueryRecords();
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "U1_CONTINUOUS_QUERY_COMPLETE,records=%llu,limit_reached=%d\n",
                                     static_cast<unsigned long long>(continuousQueryRecords.size()),
                                     continuousQueryLimitReached.load(std::memory_order_acquire) ? 1 : 0);
                        if (continuousQueryLimitReached.load(std::memory_order_acquire))
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "Continuous-query record limit reached; campaign stage fails after preserving bounded output.\n");
                            std::exit(1);
                        }
                    }

                    p_opts.m_calTruth = calTruthOrigin;
                    if (p_opts.m_onlySearchFinalBatch && days - 1 != i) continue;
                    p_index->StopMerge();
                    if (p_opts.m_maxInternalResultNum != -1) 
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Latency & Recall Tradeoff\n");
                        for (int iterInternalResultNum = p_opts.m_minInternalResultNum; iterInternalResultNum <= p_opts.m_maxInternalResultNum; iterInternalResultNum += p_opts.m_stepInternalResultNum) 
                        {
                            if (!StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, iterInternalResultNum, truthFileName, p_opts, sw.getElapsedSec(), true, days - 1 == i))
                            {
                                p_index->OpenMerge();
                                return false;
                            }
                        }
                    }
                    else 
                    {
                        if (!StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, internalResultNum, truthFileName, p_opts, sw.getElapsedSec(), true, days - 1 == i))
                        {
                            p_index->OpenMerge();
                            return false;
                        }
                    }
                    p_index->OpenMerge();
                }
                return true;
            }

            template <typename ValueType>
            void InsertVectors(SPANN::Index<ValueType>* p_index, 
                int insertThreads, 
                std::shared_ptr<SPTAG::VectorSet> vectorSet, 
                int curCount, 
                int step,
                SPANN::Options& p_opts)
            {
                StopWSPFresh sw;
                std::vector<std::thread> threads;

                std::atomic_size_t vectorsSent(0);
                std::vector<double> latency_vector(step);

                auto func = [&]()
                {
                    size_t index = 0;
                    while (true)
                    {
                        index = vectorsSent.fetch_add(1);
                        if (index < step)
                        {
                            if ((index & ((1 << 14) - 1)) == 0)
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Sent %.2lf%%...\n", index * 100.0 / step);
                            }
                            auto insertBegin = std::chrono::high_resolution_clock::now();
                            p_index->AddIndex(vectorSet->GetVector((SizeType)(index + curCount)), 1, p_opts.m_dim, nullptr);
                            auto insertEnd = std::chrono::high_resolution_clock::now();
                            latency_vector[index] = std::chrono::duration_cast<std::chrono::microseconds>(insertEnd - insertBegin).count();
                        }
                        else
                        {
                            return;
                        }
                    }
                };
                for (int j = 0; j < insertThreads; j++) { threads.emplace_back(func); }
                for (auto& thread : threads) { thread.join(); }

                double sendingCost = sw.getElapsedSec();
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                "Finish sending in %.3lf seconds, sending throughput is %.2lf , insertion count %u.\n",
                sendingCost,
                step/ sendingCost,
                static_cast<uint32_t>(step));

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,"During Update\n");

                while(!p_index->AllFinished())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                }
                double syncingCost = sw.getElapsedSec();
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                "Finish syncing in %.3lf seconds, actuall throughput is %.2lf, insertion count %u.\n",
                syncingCost,
                step / syncingCost,
                static_cast<uint32_t>(step));
                PrintPercentiles<double, double>(latency_vector,
                [](const double& ss) -> double
                {
                    return ss;
                },
                "%.3lf");
            }

            template <typename ValueType>
            void UpdateSPFresh(SPANN::Index<ValueType>* p_index)
            {
                SPANN::Options& p_opts = *(p_index->GetOptions());
                int step = p_opts.m_step;
                if (step == 0)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Incremental Test Error, Need to set step.\n");
                    exit(1);
                }
                StopWSPFresh sw;

                int numThreads = p_opts.m_searchThreadNum;
                int internalResultNum = p_opts.m_searchInternalResultNum;
                int searchTimes = p_opts.m_searchTimes;

                auto vectorSet = LoadVectorSet(p_opts, numThreads);

                auto querySet = LoadQuerySet(p_opts);

                int curCount = p_index->GetNumSamples();
                int insertCount = vectorSet->Count() - curCount;

                bool calTruthOrigin = p_opts.m_calTruth;

                if (p_opts.m_endVectorNum != -1)
                {
                    insertCount = p_opts.m_endVectorNum - curCount;
                }

                p_index->ForceCompaction();

                p_index->GetDBStat();

                if (!p_opts.m_onlySearchFinalBatch) {
                    if (p_opts.m_maxInternalResultNum != -1) 
                    {
                        for (int iterInternalResultNum = p_opts.m_minInternalResultNum; iterInternalResultNum <= p_opts.m_maxInternalResultNum; iterInternalResultNum += p_opts.m_stepInternalResultNum) 
                        {
                            StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, iterInternalResultNum, p_opts.m_truthPath, p_opts, sw.getElapsedSec());
                        }
                    }
                    else 
                    {
                        StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, internalResultNum, p_opts.m_truthPath, p_opts, sw.getElapsedSec());
                    }
                }

                ShowMemoryStatus(vectorSet, sw.getElapsedSec());
                p_index->GetDBStat();

                int batch;
                if (step == 0) {
                    batch = 0;
                } else {
                    batch = insertCount / step;
                }
                
                int finishedInsert = 0;
                int insertThreads = p_opts.m_insertThreadNum;

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Updating: numThread: %d, step: %d, insertCount: %d, totalBatch: %d.\n", insertThreads, step, insertCount, batch);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Start updating...\n");
                for (int i = 0; i < 1; i++)
                {   
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Updating Batch %d: numThread: %d, step: %d.\n", i, insertThreads, step);

                    std::future<void> insert_future =
                        std::async(std::launch::async, InsertVectors<ValueType>, p_index,
                                insertThreads, vectorSet, curCount, step, std::ref(p_opts));

                    std::future_status insert_status;

                    std::string tempFileName;
                    p_opts.m_calTruth = false;
                    do {
                        insert_status = insert_future.wait_for(std::chrono::seconds(3));
                        if (insert_status == std::future_status::timeout) {
                            ShowMemoryStatus(vectorSet, sw.getElapsedSec());
                            p_index->GetIndexStat(-1, false, false);
                            p_index->GetDBStat();
                            if(p_opts.m_searchDuringUpdate) StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, internalResultNum, tempFileName, p_opts, sw.getElapsedSec());
                        }
                    }while (insert_status != std::future_status::ready);

                    curCount += step;
                    finishedInsert += step;
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Total Vector num %d \n", curCount);

                    p_index->GetIndexStat(finishedInsert, true, true);

                    ShowMemoryStatus(vectorSet, sw.getElapsedSec());

                    std::string truthFileName = p_opts.m_truthFilePrefix + std::to_string(i);

                    p_opts.m_calTruth = calTruthOrigin;
                    if (p_opts.m_onlySearchFinalBatch && batch - 1 != i) continue;
                    // p_index->ForceGC();
                    // p_index->ForceCompaction();
                    p_index->StopMerge();
                    if (p_opts.m_maxInternalResultNum != -1) 
                    {
                        for (int iterInternalResultNum = p_opts.m_minInternalResultNum; iterInternalResultNum <= p_opts.m_maxInternalResultNum; iterInternalResultNum += p_opts.m_stepInternalResultNum) 
                        {
                            StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, iterInternalResultNum, truthFileName, p_opts, sw.getElapsedSec());
                        }
                    }
                    else 
                    {
                        StableSearch(p_index, numThreads, querySet, vectorSet, searchTimes, p_opts.m_queryCountLimit, internalResultNum, truthFileName, p_opts, sw.getElapsedSec());
                    }
                    p_index->OpenMerge();
                }
            }

            int UpdateTest(const char* storePath) {

                std::shared_ptr<VectorIndex> index;

                if (index->LoadIndex(storePath, index) != ErrorCode::Success) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to load index.\n");
                    return 1;
                }

                SPANN::Options* opts = nullptr;

            #define DefineVectorValueType(Name, Type) \
                if (index->GetVectorValueType() == VectorValueType::Name) { \
                    opts = ((SPANN::Index<Type>*)index.get())->GetOptions(); \
                } \

            #include "inc/Core/DefinitionList.h"
            #undef DefineVectorValueType

            #define DefineVectorValueType(Name, Type) \
                if (opts->m_valueType == VectorValueType::Name) { \
                    if (opts->m_steadyState) { if (!SteadyStateSPFresh((SPANN::Index<Type>*)(index.get()))) return 1; } \
                    else UpdateSPFresh((SPANN::Index<Type>*)(index.get())); \
                } \

            #include "inc/Core/DefinitionList.h"
            #undef DefineVectorValueType

                return 0;
            }

            int SearchOnlyTest(const char* storePath, const char* truthPath, bool terminalStage = false) {
                const bool readOnly = [] { const char* value = std::getenv("SPTAG_SEARCH_ONLY_READ_ONLY"); return value != nullptr && std::string(value) == "1"; }();
                if (readOnly) SPTAGLIB_LOG(Helper::LogLevel::LL_Status, "READ_ONLY_POLICY_ACTIVE=1\nREAD_ONLY_POLICY_PHASE=before_indexloader\n");
                std::shared_ptr<VectorIndex> index;
                const char* recovery = std::getenv("SPTAG_SEARCH_ONLY_RECOVERY_DIR");
                if (readOnly && recovery != nullptr && recovery[0] != '\0') setenv("SPTAG_SEARCH_ONLY_RECOVERY_PHASE", "1", 1);
                const auto loadStatus = index->LoadIndex(storePath, index);
                if (readOnly && recovery != nullptr && recovery[0] != '\0') unsetenv("SPTAG_SEARCH_ONLY_RECOVERY_PHASE");
                if (loadStatus != ErrorCode::Success) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to load index.\n");
                    return 1;
                }

                SPANN::Options* opts = nullptr;
#define DefineVectorValueType(Name, Type) \
                if (index->GetVectorValueType() == VectorValueType::Name) { \
                    opts = ((SPANN::Index<Type>*)index.get())->GetOptions(); \
                }
#include "inc/Core/DefinitionList.h"
#undef DefineVectorValueType
                if (opts == nullptr) return 1;
                if (const char* t = std::getenv("GATE58_SEARCH_THREADS")) opts->m_searchThreadNum = std::max(1, std::atoi(t));
                if (const char* r = std::getenv("GATE58_SEARCH_REPETITIONS")) opts->m_searchTimes = std::max(1, std::atoi(r));
                // Gate-61's bounded route-budget diagnostic.  It is opt-in and
                // affects only this SearchOnlyTest process after LoadIndex.
                if (const char* budget = std::getenv("SPTAG_GATE61_SEARCH_INTERNAL_RESULT_NUM")) {
                    const int parsed = std::atoi(budget);
                    if (parsed <= 0) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Invalid Gate61 search budget: %s\n", budget);
                        return 1;
                    }
                    opts->m_searchInternalResultNum = parsed;
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status, "GATE61_SEARCH_INTERNAL_RESULT_NUM=%d\n", parsed);
                }

                const char* diagnosticsPath = std::getenv("SPTAG_RECALL_DIAGNOSTICS_PATH");
                if (diagnosticsPath != nullptr && diagnosticsPath[0] != '\0') {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                 "U1_QUERY_DIAGNOSTICS_ENABLED path=%s\n", diagnosticsPath);
                }

                opts->m_calTruth = true;
                if (const char* membershipPath = std::getenv("SPTAG_RECALL_MEMBERSHIP_PATH"); membershipPath != nullptr && membershipPath[0] != '\0') {
                    const auto targets = Gate59Targets();
                    std::set<SizeType> vids;
                    for (const auto& target : targets) vids.emplace(target.first);
                    std::vector<SPANN::TargetMembershipRecord> records;
                    SPANN::TargetMembershipCoverage coverage;
                    ErrorCode status = ErrorCode::Undefined;
#define DefineVectorValueType(Name, Type) \
                    if (opts->m_valueType == VectorValueType::Name) status = ((SPANN::Index<Type>*)(index.get()))->ResolveTargetMembership(vids, records, coverage);
#include "inc/Core/DefinitionList.h"
#undef DefineVectorValueType
                    std::ofstream output(membershipPath, std::ios::out | std::ios::trunc);
                    output << "source_id\ttarget_vid\troute_id\tphysical_base_key\tstorage\tvisible\tvector_hash\thead_ids\tmembership_status\treason\n";
                    for (const auto& record : records) {
                        const auto found = targets.find(record.targetVID);
                        output << (found == targets.end() ? -1 : found->second.first) << '\t' << record.targetVID << '\t'
                               << record.routeID << '\t' << record.physicalBaseKey << '\t'
                               << (record.inBase ? "base" : "delta") << '\t' << (record.visible ? 1 : 0) << '\t'
                               << record.vectorHash << '\t';
                        for (size_t i = 0; i < record.headIDs.size(); ++i) { if (i) output << ','; output << record.headIDs[i]; }
                        output << "\t" << (status == ErrorCode::Success ? "COMPLETE" : "UNAVAILABLE")
                               << '\t' << coverage.reason << '\n';
                    }
                    if (records.empty()) for (const auto& target : targets)
                        output << target.second.first << '\t' << target.first << "\t-1\t-1\t\t\t\t\t"
                               << (status == ErrorCode::Success ? "COMPLETE" : "UNAVAILABLE") << '\t' << coverage.reason << '\n';
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                 "GATE59_MEMBERSHIP status=%d planned_routes=%llu completed_routes=%llu base_records=%llu delta_records=%llu reason=%s\n",
                                 static_cast<int>(status), static_cast<unsigned long long>(coverage.plannedRoutes),
                                 static_cast<unsigned long long>(coverage.completedRoutes), static_cast<unsigned long long>(coverage.decodedBaseRecords),
                                 static_cast<unsigned long long>(coverage.decodedDeltaRecords), coverage.reason.c_str());
                }
                auto querySet = LoadQuerySet(*opts);
                auto vectorSet = LoadVectorSet(*opts, opts->m_searchThreadNum);
                const char* gate68LatencyPath = std::getenv("SPTAG_GATE68_LATENCY_PATH");
                const char* gate73AcceptancePath = std::getenv("SPTAG_GATE73_QUERY_PHASES");
                const bool gate73AcceptanceEnabled = gate73AcceptancePath != nullptr && gate73AcceptancePath[0] != '\0';
                const char* gate74AcceptancePath = std::getenv("SPTAG_GATE74_POSTING_PHASES");
                const bool gate74AcceptanceEnabled = gate74AcceptancePath != nullptr && gate74AcceptancePath[0] != '\0';
                const char* gate74AcceptanceResultsPath = std::getenv("SPTAG_GATE74_ACCEPTANCE_RESULTS");
                const bool gate74AcceptanceResultsEnabled = gate74AcceptanceResultsPath != nullptr && gate74AcceptanceResultsPath[0] != '\0';
                if (gate74AcceptanceEnabled && !gate73AcceptanceEnabled)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "Gate-74 posting phases require Gate-73 phase destination in search-only acceptance.\n");
                    return 1;
                }
                if ((gate68LatencyPath != nullptr && gate68LatencyPath[0] != '\0') || gate73AcceptanceEnabled || gate74AcceptanceEnabled)
                {
                    const int warmupPasses = [] { const char* v = std::getenv("SPTAG_GATE68_WARMUP_PASSES"); return v ? std::atoi(v) : 0; }();
                    const int measurePasses = [] { const char* v = std::getenv("SPTAG_GATE68_MEASURE_PASSES"); return v ? std::atoi(v) : 0; }();
                    const int queryCount = std::min(querySet->Count(), opts->m_queryCountLimit);
                    if (warmupPasses < 0 || measurePasses <= 0 || queryCount != 100)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Invalid Gate-68 timing configuration.\n"); return 1;
                    }
                    struct Gate68Latency {
                        int pass, query;
                        uint64_t start, headEnd, workspaceAcquireBegin, workspaceAcquired, end;
                        int status;
                        bool workspaceReused;
                        uint64_t postWorkspaceBegin, extraSearchBegin, readCallBegin, readCallEnd;
                        uint64_t validationEnd, scanBegin, scanEnd, postWorkspaceEnd;
                        uint64_t readRequests, readBytes, postingCount, distanceCount;
                    };
                    struct Gate74AcceptanceResult {
                        int pass;
                        int query;
                        int rank;
                        SizeType vid;
                        float distance;
                    };
                    std::vector<Gate68Latency> records; records.reserve(static_cast<size_t>(measurePasses) * queryCount);
                    std::vector<Gate74AcceptanceResult> gate74Results;
                    if (gate74AcceptanceEnabled || gate74AcceptanceResultsEnabled)
                        gate74Results.reserve(static_cast<size_t>(measurePasses) * queryCount * opts->m_resultNum);
                    const auto nowUs = [] { return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(SteadClock::now().time_since_epoch()).count()); };
                    uint64_t firstMeasured = 0, lastMeasured = 0; size_t errors = 0;
                    for (int pass = 0; pass < warmupPasses + measurePasses; ++pass)
                    for (int query = 0; query < queryCount; ++query)
                    {
                        ErrorCode status = ErrorCode::Undefined; uint64_t start = 0, end = 0;
#define DefineVectorValueType(Name, Type) \
                        if (opts->m_valueType == VectorValueType::Name) { \
                            QueryResult result(NULL, opts->m_searchInternalResultNum, false); \
                            result.SetTarget(reinterpret_cast<Type*>(querySet->GetVector(query))); result.Reset(); \
                            SPANN::SearchStats stats; stats.m_checksumFailure = false; start = nowUs(); \
                            stats.m_collectGate73Phases = gate73AcceptanceEnabled; \
                            stats.m_collectGate74PostingPhases = gate74AcceptanceEnabled; \
                            const auto headStatus = ((SPANN::Index<Type>*)(index.get()))->GetMemoryIndex()->SearchIndex(result); \
                            const auto headEnd = nowUs(); \
                            status = headStatus == ErrorCode::Success ? ((SPANN::Index<Type>*)(index.get()))->SearchDiskIndex(result, &stats) : headStatus; \
                            end = nowUs(); \
                            if ((gate74AcceptanceEnabled || gate74AcceptanceResultsEnabled) && pass >= warmupPasses && status == ErrorCode::Success) for (int rank = 0; rank < opts->m_resultNum; ++rank) { const auto* item = result.GetResult(rank); gate74Results.push_back({pass - warmupPasses, query, rank, item->VID, item->Dist}); } \
                            if (pass >= warmupPasses) records.push_back({pass - warmupPasses, query, start, headEnd, stats.m_gate73WorkspaceAcquireBeginUs, stats.m_gate73WorkspaceAcquiredUs, end, static_cast<int>(status), stats.m_gate73WorkspaceReused, stats.m_gate74PostWorkspaceBeginUs, stats.m_gate74ExtraSearchBeginUs, stats.m_gate74ReadCallBeginUs, stats.m_gate74ReadCallEndUs, stats.m_gate74ValidationEndUs, stats.m_gate74ScanBeginUs, stats.m_gate74ScanEndUs, stats.m_gate74PostWorkspaceEndUs, stats.m_gate74ReadRequestCount, stats.m_gate74ReadBytes, stats.m_gate74PostingCount, stats.m_gate74DistanceCount}); \
                        }
#include "inc/Core/DefinitionList.h"
#undef DefineVectorValueType
                        if (pass >= warmupPasses) { if (firstMeasured == 0) firstMeasured = start; lastMeasured = end; if (status != ErrorCode::Success) ++errors; }
                    }
                    const std::string latencyPath = gate68LatencyPath != nullptr && gate68LatencyPath[0] != '\0'
                        ? gate68LatencyPath : std::string(gate73AcceptancePath) + ".latency.tsv";
                    const std::string temporary = latencyPath + ".tmp";
                    std::ofstream output(temporary, std::ios::out | std::ios::trunc);
                    output << "phase\tpass\tquery_id\tstart_monotonic_us\tend_monotonic_us\tduration_us\tstatus\n";
                    for (const auto& r : records) output << "measured\t" << r.pass << '\t' << r.query << '\t' << r.start << '\t' << r.end << '\t' << (r.end-r.start) << '\t' << r.status << '\n';
                    output.close(); if (!output.good() || std::rename(temporary.c_str(), latencyPath.c_str()) != 0) return 1;
                    if (gate73AcceptanceEnabled)
                    {
                        std::ofstream phases(gate73AcceptancePath, std::ios::out | std::ios::trunc);
                        phases << "query_id\tstart_monotonic_us\thead_end_monotonic_us\tworkspace_acquire_begin_monotonic_us\tworkspace_acquired_monotonic_us\tend_monotonic_us\thead_us\tpre_workspace_us\tworkspace_acquire_us\tpost_workspace_us\tworkspace_reused\tstatus\n";
                        size_t orderErrors = 0;
                        for (const auto& r : records)
                        {
                            const bool ordered = r.start <= r.headEnd && r.headEnd <= r.workspaceAcquireBegin &&
                                r.workspaceAcquireBegin <= r.workspaceAcquired && r.workspaceAcquired <= r.end;
                            if (!ordered) ++orderErrors;
                            phases << r.query << '\t' << r.start << '\t' << r.headEnd << '\t'
                                   << r.workspaceAcquireBegin << '\t' << r.workspaceAcquired << '\t' << r.end << '\t'
                                   << (r.headEnd - r.start) << '\t' << (r.workspaceAcquireBegin - r.headEnd) << '\t'
                                   << (r.workspaceAcquired - r.workspaceAcquireBegin) << '\t'
                                   << (r.end - r.workspaceAcquired) << '\t' << (r.workspaceReused ? 1 : 0) << '\t'
                                   << r.status << '\n';
                        }
                        phases.close();
                        if (!phases.good() || orderErrors != 0 || errors != 0)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "GATE73_QUERY_PHASES_FAILED records=%llu order_errors=%llu query_errors=%llu\n",
                                         static_cast<unsigned long long>(records.size()),
                                         static_cast<unsigned long long>(orderErrors),
                                         static_cast<unsigned long long>(errors));
                            return 1;
                        }
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "GATE73_QUERY_PHASES_COMPLETE records=%llu order_errors=0 query_errors=0 mode=search_only_acceptance\n",
                                     static_cast<unsigned long long>(records.size()));
                    }
                    if (gate74AcceptanceEnabled)
                    {
                        std::ofstream phases(gate74AcceptancePath, std::ios::out | std::ios::trunc);
                        phases << "query_id\tworkspace_acquired_monotonic_us\tpost_workspace_begin_monotonic_us\textra_search_begin_monotonic_us\tread_call_begin_monotonic_us\tread_call_end_monotonic_us\tvalidation_end_monotonic_us\tscan_begin_monotonic_us\tscan_end_monotonic_us\tpost_workspace_end_monotonic_us\tquery_end_monotonic_us\tpost_workspace_us\troute_setup_us\tread_call_us\tvalidation_us\tfused_scan_us\tpost_scan_other_us\tread_requests\tread_bytes\tposting_count\tdistance_count\tstatus\n";
                        size_t orderErrors = 0;
                        for (const auto& r : records)
                        {
                            const bool ordered = r.workspaceAcquired <= r.postWorkspaceBegin && r.postWorkspaceBegin <= r.extraSearchBegin &&
                                r.extraSearchBegin <= r.readCallBegin && r.readCallBegin <= r.readCallEnd && r.readCallEnd <= r.validationEnd &&
                                r.validationEnd <= r.scanBegin && r.scanBegin <= r.scanEnd && r.scanEnd <= r.postWorkspaceEnd && r.postWorkspaceEnd <= r.end;
                            if (!ordered) ++orderErrors;
                            phases << r.query << '\t' << r.workspaceAcquired << '\t' << r.postWorkspaceBegin << '\t' << r.extraSearchBegin << '\t'
                                   << r.readCallBegin << '\t' << r.readCallEnd << '\t' << r.validationEnd << '\t' << r.scanBegin << '\t'
                                   << r.scanEnd << '\t' << r.postWorkspaceEnd << '\t' << r.end << '\t'
                                   << (r.postWorkspaceEnd-r.workspaceAcquired) << '\t' << (r.readCallBegin-r.extraSearchBegin) << '\t'
                                   << (r.readCallEnd-r.readCallBegin) << '\t' << (r.validationEnd-r.readCallEnd) << '\t'
                                   << (r.scanEnd-r.scanBegin) << '\t' << (r.postWorkspaceEnd-r.scanEnd) << '\t'
                                   << r.readRequests << '\t' << r.readBytes << '\t' << r.postingCount << '\t' << r.distanceCount << '\t' << r.status << '\n';
                        }
                        phases.close();
                        if (!phases.good() || orderErrors != 0 || errors != 0)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "GATE74_POSTING_PHASES_FAILED records=%llu order_errors=%llu query_errors=%llu mode=search_only_acceptance\n",
                                         static_cast<unsigned long long>(records.size()), static_cast<unsigned long long>(orderErrors), static_cast<unsigned long long>(errors));
                            return 1;
                        }
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                                     "GATE74_POSTING_PHASES_COMPLETE records=%llu order_errors=0 query_errors=0 mode=search_only_acceptance\n",
                                     static_cast<unsigned long long>(records.size()));
                        const std::string resultsPath = gate74AcceptanceResultsEnabled
                            ? std::string(gate74AcceptanceResultsPath)
                            : std::string(gate74AcceptancePath) + ".results.tsv";
                        std::ofstream resultsOutput(resultsPath, std::ios::out | std::ios::trunc);
                        if (!resultsOutput.good() || gate74Results.size() != static_cast<size_t>(measurePasses) * queryCount * opts->m_resultNum)
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                         "GATE74_POSTING_RESULTS_FAILED expected=%llu actual=%llu path=%s\n",
                                         static_cast<unsigned long long>(static_cast<size_t>(measurePasses) * queryCount * opts->m_resultNum),
                                         static_cast<unsigned long long>(gate74Results.size()), resultsPath.c_str());
                            return 1;
                        }
                        resultsOutput << "pass\tquery_id\trank\tvid\tdistance\n" << std::setprecision(9);
                        for (const auto& result : gate74Results)
                        {
                            if (result.vid < 0 || !std::isfinite(result.distance))
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "GATE74_POSTING_RESULTS_INVALID query=%d rank=%d\n", result.query, result.rank);
                                return 1;
                            }
                            resultsOutput << result.pass << '\t' << result.query << '\t' << result.rank << '\t'
                                          << result.vid << '\t' << result.distance << '\n';
                        }
                        resultsOutput.close();
                        if (!resultsOutput.good()) return 1;
                    }
                    else if (gate74AcceptanceResultsEnabled)
                    {
                        std::ofstream resultsOutput(gate74AcceptanceResultsPath, std::ios::out | std::ios::trunc);
                        if (!resultsOutput.good() || gate74Results.size() != static_cast<size_t>(measurePasses) * queryCount * opts->m_resultNum) return 1;
                        resultsOutput << "pass\tquery_id\trank\tvid\tdistance\n" << std::setprecision(9);
                        for (const auto& result : gate74Results)
                        {
                            if (result.vid < 0 || !std::isfinite(result.distance)) return 1;
                            resultsOutput << result.pass << '\t' << result.query << '\t' << result.rank << '\t'
                                          << result.vid << '\t' << result.distance << '\n';
                        }
                        resultsOutput.close();
                        if (!resultsOutput.good()) return 1;
                    }
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status, "GATE68_LATENCY_COMPLETE,warmup=%d,measured=%llu,errors=%llu,wall_us=%llu\n", warmupPasses, static_cast<unsigned long long>(records.size()), static_cast<unsigned long long>(errors), static_cast<unsigned long long>(lastMeasured-firstMeasured));
                    return errors == 0 ? 0 : 1;
                }
                std::string truthFile(truthPath);
#define DefineVectorValueType(Name, Type) \
                if (opts->m_valueType == VectorValueType::Name) { \
                    if (!StableSearch((SPANN::Index<Type>*)(index.get()), opts->m_searchThreadNum, querySet, vectorSet, \
                                 opts->m_searchTimes, opts->m_queryCountLimit, opts->m_searchInternalResultNum, \
                                 truthFile, *opts, 0.0, true, terminalStage)) return 1; \
                }
#include "inc/Core/DefinitionList.h"
#undef DefineVectorValueType
                return 0;
            }
        }
    }
}
