// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#ifndef _SPTAG_SPANN_CONTROLPLANETELEMETRY_H_
#define _SPTAG_SPANN_CONTROLPLANETELEMETRY_H_

#include "ApiStageTrace.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_set>
#include <vector>

namespace SPTAG::SPANN
{
    // P0 profiling is opt-in. Disabled execution performs one cached pointer check
    // per instrumented operation and takes no clocks, locks, allocations, or I/O.
    class ControlPlaneTelemetry
    {
    public:
        enum class Kind : std::uint8_t { Append = 1, Checkpoint = 2 };

        struct Record
        {
            Kind kind = Kind::Append;
            bool success = false;
            std::uint64_t sequence = 0;
            std::uint64_t batchID = 0;
            std::uint64_t rootVersion = 0;
            std::uint64_t taskCount = 0;
            std::uint64_t updateCount = 0;
            std::uint64_t recordCount = 0;
            std::uint64_t touchedRoutes = 0;
            std::uint64_t queueWaitUs = 0;
            std::uint64_t totalUs = 0;
            std::uint64_t profilerSetupUs = 0;
            std::uint64_t blockDeltaUs = 0;
            std::uint64_t rootDispatchUs = 0;
            std::uint64_t rootCommitUs = 0;
            // Schema v2 root-commit phase accounting.  These are deliberately
            // non-overlapping direct children of CommitAndPublishQueryRoot;
            // unavailable producer-side phases are not synthesized here.
            std::uint64_t rootCommitStartMonotonicUs = 0;
            std::uint64_t rootCommitEndMonotonicUs = 0;
            std::uint64_t rootCommitLockWaitUs = 0;
            std::uint64_t candidateConstructionUs = 0;
            std::uint64_t dataLockWaitUs = 0;
            std::uint64_t manifestPrepareUs = 0;
            std::uint64_t manifestCommitUs = 0;
            std::uint64_t manifestPublishUs = 0;
            std::uint64_t storageCommitUs = 0;
            std::uint64_t directoryPublishUs = 0;
            // Schema v3: direct, non-owning diagnostics inside QueryRootDirectory::Publish.
            std::uint64_t directoryPublishLockWaitUs = 0;
            std::uint64_t directoryPublishValidationUs = 0;
            // Schema v4: source-tagged validation and staging decomposition.
            // RootState destruction is deliberately unavailable: an observer that
            // retained or timed it would perturb the lifetime under measurement.
            std::uint64_t publishValidationRouteLoopUs = 0;
            std::uint64_t publishValidationRouteEntries = 0;
            std::uint64_t stagingValidationRouteLoopUs = 0;
            std::uint64_t stagingValidationRouteEntries = 0;
            std::uint64_t stagingInitializeRecoveredUs = 0;
            std::uint64_t stagingRequestDecisionUs = 0;
            std::uint64_t previousOldOwnerClass = 0; // 0 empty, 1 single, 2 multiple
            std::uint64_t previousRootDestructorAvailable = 0;
            // MakeRoot+atomic install remains the existing publishInstallUs
            // combined interval: splitting expression evaluation would change
            // candidate lifetime. Local cleanup is intentionally unavailable.
            std::uint64_t rootCommitAdmissionSnapshotUs = 0;
            std::uint64_t rootCommitStagingDecisionUs = 0;
            std::uint64_t rootCommitPostPublishUs = 0;
            std::uint64_t ackUs = 0;
            // Earliest task enqueue (RequestAccepted in the fixed-batch probe)
            // through completion publication to the waiting caller.
            std::uint64_t durableLatencyUs = 0;
            std::uint64_t visibilityCopyUs = 0;
            std::uint64_t metadataCopyUs = 0;
            std::uint64_t populateUs = 0;
            std::uint64_t routeExportUs = 0;
            std::uint64_t codecHashUs = 0;
            // Gate-51 opt-in decomposition of the existing codecHashUs interval.
            // A zero subphase is meaningful only when codecBreakdownMeasured is 1.
            std::uint64_t codecBreakdownMeasured = 0;
            std::uint64_t codecPreparationUs = 0;
            std::uint64_t codecBktUs = 0;
            std::uint64_t codecOtherComponentsUs = 0;
            std::uint64_t codecBlockDeltaUs = 0;
            std::uint64_t codecVisibilityUs = 0;
            std::uint64_t codecDescriptorHashUs = 0;
            std::uint64_t codecPreparationCalls = 0;
            std::uint64_t codecBktCalls = 0;
            std::uint64_t codecOtherComponentsCalls = 0;
            std::uint64_t codecBlockDeltaCalls = 0;
            std::uint64_t codecVisibilityCalls = 0;
            std::uint64_t codecDescriptorHashCalls = 0;
            std::uint64_t codecBktInputBytes = 0;
            std::uint64_t codecBktOutputBytes = 0;
            std::uint64_t codecOtherInputElements = 0;
            std::uint64_t codecOtherOutputBytes = 0;
            std::uint64_t codecBlockDeltaInputRoutes = 0;
            std::uint64_t codecBlockDeltaParentRoutes = 0;
            std::uint64_t codecBlockDeltaOutputBytes = 0;
            std::uint64_t codecVisibilityInputElements = 0;
            std::uint64_t codecVisibilityParentElements = 0;
            std::uint64_t codecVisibilityOutputBytes = 0;
            std::uint64_t codecDescriptorInputBytes = 0;
            std::uint64_t codecRoutingReused = 0;
            std::uint64_t codecTranslationReused = 0;
            std::uint64_t codecPostingReused = 0;
            std::uint64_t codecBlockDeltaIncremental = 0;
            std::uint64_t codecVisibilityIncremental = 0;
            std::uint64_t codecStagingExportUs = 0, codecStagingExportRoutingUs = 0, codecStagingExportTranslationUs = 0;
            std::uint64_t codecStagingExportPostingUs = 0, codecStagingExportVisibilityUs = 0;
            std::uint64_t codecStagingExportRoutingElements = 0, codecStagingExportTranslationElements = 0;
            std::uint64_t codecStagingExportPostingElements = 0, codecStagingExportVisibilityElements = 0;
            std::uint64_t codecParentExportUs = 0, codecParentExportRoutingUs = 0, codecParentExportTranslationUs = 0;
            std::uint64_t codecParentExportPostingUs = 0, codecParentExportVisibilityUs = 0;
            std::uint64_t codecParentExportRoutingElements = 0, codecParentExportTranslationElements = 0;
            std::uint64_t codecParentExportPostingElements = 0, codecParentExportVisibilityElements = 0;
            std::uint64_t validationUs = 0;
            std::uint64_t artifactWriteUs = 0;
            std::uint64_t journalWriteUs = 0;
            std::uint64_t fileFsyncUs = 0;
            std::uint64_t directoryFsyncUs = 0;
            std::uint64_t manifestBarrierUs = 0;
            std::uint64_t publishAckUs = 0;
            // Opt-in growth diagnostics. These distinguish synchronous publish
            // work, without retaining a QueryRoot or changing its lifetime.
            std::uint64_t publishPreviousReplaceUs = 0;
            std::uint64_t publishInstallUs = 0;
            std::uint64_t candidateExportUs = 0;
            std::uint64_t candidateHeadRoutingItems = 0;
            std::uint64_t candidateTranslationItems = 0;
            std::uint64_t candidatePostingMetadataItems = 0;
            std::uint64_t candidateVisibilityItems = 0;
            std::uint64_t populateHeadRoutingItems = 0;
            std::uint64_t populatePostingMetadataItems = 0;
            std::uint64_t routeExportCandidateRoutes = 0;
            std::uint64_t routeExportParentRoutes = 0;
            std::uint64_t routeExportCandidateRecords = 0;
            std::uint64_t routeExportParentRecords = 0;
            std::uint64_t routeExportCandidatePayloadBytes = 0;
            std::uint64_t routeExportParentPayloadBytes = 0;
            std::uint64_t checkpointUs = 0;
            std::uint64_t reclaimUs = 0;
            std::uint64_t artifactBytes = 0;
            std::uint64_t artifactFiles = 0;
            std::uint64_t journalBytes = 0;
            std::uint64_t journalRecords = 0;
            std::uint64_t fileFsyncCalls = 0;
            std::uint64_t directoryFsyncCalls = 0;
            std::uint64_t coordinatorRequests = 0;
            std::uint64_t coordinatorPayloadBytes = 0;
            std::uint64_t coordinatorSealReason = 0;
            std::uint64_t coordinatorFillPpm = 0;
            std::uint64_t coordinatorBackpressure = 0;
            std::uint64_t clientLatencyUs = 0;
        };

        using Clock = std::chrono::steady_clock;
        using TimePoint = Clock::time_point;

        class PhaseScope
        {
        public:
            explicit PhaseScope(std::uint64_t Record::*field) : m_field(field), m_start(Start()) {}
            ~PhaseScope() { Add(m_field, m_start); }

            PhaseScope(const PhaseScope&) = delete;
            PhaseScope& operator=(const PhaseScope&) = delete;

        private:
            std::uint64_t Record::*m_field;
            TimePoint m_start;
        };

        class Scope
        {
        public:
            Scope(Kind kind, std::uint64_t batchID = 0)
            {
                if (!Enabled()) return;
                m_record = std::make_unique<Record>();
                m_record->kind = kind;
                m_record->batchID = batchID;
                m_start = Clock::now();
                m_parent = s_active;
                s_active = m_record.get();
            }

            ~Scope()
            {
                if (m_record == nullptr) return;
                m_record->totalUs = ElapsedUs(m_start);
                s_active = m_parent;
                Instance().Commit(std::move(*m_record));
            }

            Record* Get() const { return m_record.get(); }
            void Success(bool value = true) { if (m_record != nullptr) m_record->success = value; }

        private:
            std::unique_ptr<Record> m_record;
            Record* m_parent = nullptr;
            TimePoint m_start{};
        };

        static bool Enabled()
        {
            const int override = s_enabledForTesting.load(std::memory_order_relaxed);
            if (override >= 0) return override != 0;
            static const bool enabled = [] {
                const char* path = std::getenv("SPTAG_CONTROL_PLANE_TELEMETRY_PATH");
                return path != nullptr && path[0] != '\0';
            }();
            return enabled;
        }

        // Disabled is clock-free and avoids the per-record export walks.
        static bool GrowthDiagnosticsEnabled()
        {
            if (!Enabled()) return false;
            const int override = s_growthDiagnosticsForTesting.load(std::memory_order_relaxed);
            if (override >= 0) return override != 0;
            static const bool enabled = [] {
                const char* value = std::getenv("SPTAG_CONTROL_PLANE_GROWTH_DIAGNOSTICS");
                return value != nullptr && std::strcmp(value, "1") == 0;
            }();
            return enabled;
        }

        static void SetEnabledForTesting(bool enabled)
        {
            s_enabledForTesting.store(enabled ? 1 : 0, std::memory_order_relaxed);
        }

        static void SetGrowthDiagnosticsForTesting(bool enabled)
        {
            s_growthDiagnosticsForTesting.store(enabled ? 1 : 0, std::memory_order_relaxed);
        }

        static bool CodecBreakdownEnabled()
        {
            if (!Enabled()) return false;
            const int override = s_codecBreakdownForTesting.load(std::memory_order_relaxed);
            if (override >= 0) return override != 0;
            static const bool enabled = [] {
                const char* value = std::getenv("SPTAG_CONTROL_PLANE_CODEC_BREAKDOWN");
                return value != nullptr && std::strcmp(value, "1") == 0;
            }();
            return enabled;
        }

        static void SetCodecBreakdownForTesting(bool enabled)
        {
            s_codecBreakdownForTesting.store(enabled ? 1 : 0, std::memory_order_relaxed);
        }

        static void ResetGrowthDiagnosticsForTesting()
        {
            s_growthDiagnosticsForTesting.store(-1, std::memory_order_relaxed);
        }

        static Record* Active() { return s_active; }
        static TimePoint Start() { return Active() == nullptr ? TimePoint{} : Clock::now(); }
        static TimePoint StartGrowthDiagnostics()
        {
            return Active() != nullptr && GrowthDiagnosticsEnabled() ? Clock::now() : TimePoint{};
        }
        static std::uint64_t ElapsedUs(TimePoint start)
        {
            return start == TimePoint{} ? 0 : static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count());
        }

        static std::uint64_t MonotonicUs()
        {
            return static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(Clock::now().time_since_epoch()).count());
        }

        static void Add(std::uint64_t Record::*field, TimePoint start)
        {
            if (auto* record = Active()) record->*field += ElapsedUs(start);
            if(ApiStageTrace::Enabled() && start != TimePoint{}) {
                uint32_t code=0;
            if(field == &Record::rootCommitLockWaitUs) code=100;
            if(field == &Record::candidateConstructionUs) code=101;
            if(field == &Record::dataLockWaitUs) code=102;
            if(field == &Record::manifestPrepareUs) code=103;
            if(field == &Record::manifestCommitUs) code=104;
            if(field == &Record::manifestPublishUs) code=105;
            if(field == &Record::storageCommitUs) code=106;
            if(field == &Record::directoryPublishUs) code=107;
            if(field == &Record::directoryPublishLockWaitUs) code=108;
            if(field == &Record::directoryPublishValidationUs) code=109;
            if(field == &Record::stagingInitializeRecoveredUs) code=110;
            if(field == &Record::stagingRequestDecisionUs) code=111;
            if(field == &Record::rootCommitAdmissionSnapshotUs) code=112;
            if(field == &Record::rootCommitStagingDecisionUs) code=113;
            if(field == &Record::rootCommitPostPublishUs) code=114;
            if(field == &Record::visibilityCopyUs) code=115;
            if(field == &Record::metadataCopyUs) code=116;
            if(field == &Record::populateUs) code=117;
            if(field == &Record::routeExportUs) code=118;
            if(field == &Record::codecHashUs) code=119;
            if(field == &Record::validationUs) code=120;
            if(field == &Record::artifactWriteUs) code=121;
            if(field == &Record::journalWriteUs) code=122;
            if(field == &Record::fileFsyncUs) code=123;
            if(field == &Record::directoryFsyncUs) code=124;
            if(field == &Record::ackUs) code=125;
            if(field == &Record::profilerSetupUs) code=126;
            if(field == &Record::blockDeltaUs) code=127;
            if(field == &Record::rootDispatchUs) code=128;
            if(field == &Record::rootCommitUs) code=129;
            if(field == &Record::publishValidationRouteLoopUs) code=130;
            if(field == &Record::stagingValidationRouteLoopUs) code=131;
            if(field == &Record::publishPreviousReplaceUs) code=132;
            if(field == &Record::publishInstallUs) code=133;
            if(field == &Record::candidateExportUs) code=134;
            if(field == &Record::checkpointUs) code=135;
            if(field == &Record::reclaimUs) code=136;
                if(code) ApiStageTrace::Interval(code, std::chrono::duration_cast<std::chrono::nanoseconds>(start.time_since_epoch()).count(),ApiStageTrace::Now());
            }
        }

        static bool WriteConfigured()
        {
            const char* path = std::getenv("SPTAG_CONTROL_PLANE_TELEMETRY_PATH");
            return path != nullptr && path[0] != '\0' && Instance().Write(path);
        }

        static size_t RecordCount()
        {
            std::lock_guard<std::mutex> lock(Instance().m_lock);
            return Instance().m_records.size();
        }

        static std::vector<Record> RecordsForTesting()
        {
            std::lock_guard<std::mutex> lock(Instance().m_lock);
            return Instance().m_records;
        }

    private:
        static ControlPlaneTelemetry& Instance()
        {
            static ControlPlaneTelemetry telemetry;
            return telemetry;
        }

        void Commit(Record record)
        {
            if(ApiStageTrace::Enabled()) {
                ApiStageTrace::Value(200,static_cast<unsigned>(record.kind),record.success?0:1);
                ApiStageTrace::Value(206,record.taskCount);ApiStageTrace::Value(207,record.updateCount);
                ApiStageTrace::Value(208,record.recordCount);ApiStageTrace::Value(209,record.artifactBytes);
                ApiStageTrace::Value(210,record.fileFsyncCalls);ApiStageTrace::Value(211,record.directoryFsyncCalls);
                ApiStageTrace::Value(212,record.rootVersion);ApiStageTrace::Value(216,record.batchID);
                ApiStageTrace::Value(220,record.queueWaitUs);
                ApiStageTrace::Value(221,record.codecVisibilityInputElements);ApiStageTrace::Value(222,record.codecBlockDeltaInputRoutes);
                ApiStageTrace::Value(223,record.codecPreparationUs);ApiStageTrace::Value(224,record.codecOtherComponentsUs);
                ApiStageTrace::Value(225,record.codecBlockDeltaUs);ApiStageTrace::Value(226,record.codecVisibilityUs);ApiStageTrace::Value(227,record.codecDescriptorHashUs);
                return;
            }
            std::lock_guard<std::mutex> lock(m_lock);
            record.sequence = ++m_sequence;
            if(m_records.size()>=16384) return; // legacy-only buffer; diagnostic stream never uses it
            m_records.emplace_back(std::move(record));
        }

        bool Write(const std::string& path)
        {
            std::vector<Record> records;
            {
                std::lock_guard<std::mutex> lock(m_lock);
                records = m_records;
            }
            const std::string temporary = path + ".tmp";
            std::ofstream output(temporary, std::ios::out | std::ios::trunc);
            if (!output.good()) return false;
            output << "sequence\tkind\tsuccess\tbatch_id\troot_version\ttasks\tupdates\trecords\ttouched_routes"
                      "\tqueue_wait_us\ttotal_us\tprofiler_setup_us\tblock_delta_us\troot_dispatch_us\troot_commit_us\tack_us\tdurable_latency_us"
                      "\troot_commit_start_monotonic_us\troot_commit_end_monotonic_us\troot_commit_lock_wait_us"
                      "\tcandidate_construction_us\tdata_lock_wait_us\tmanifest_prepare_us\tmanifest_commit_us"
                      "\tmanifest_publish_us\tstorage_commit_us\tdirectory_publish_us"
                      "\tdirectory_publish_lock_wait_us\tdirectory_publish_validation_us"
                      "\tpublish_validation_route_loop_us\tpublish_validation_route_entries"
                      "\tstaging_validation_route_loop_us\tstaging_validation_route_entries"
                      "\tstaging_initialize_recovered_us\tstaging_request_decision_us"
                      "\tprevious_old_owner_class\tprevious_root_destructor_available"
                      "\troot_commit_admission_snapshot_us\troot_commit_staging_decision_us\troot_commit_post_publish_us"
                      "\tvisibility_copy_us\tmetadata_copy_us\tpopulate_us"
                      "\troute_export_us\tcodec_hash_us\tcodec_breakdown_measured\tcodec_preparation_us"
                      "\tcodec_bkt_us\tcodec_other_components_us\tcodec_block_delta_us\tcodec_visibility_us\tcodec_descriptor_hash_us"
                      "\tcodec_preparation_calls\tcodec_bkt_calls\tcodec_other_components_calls\tcodec_block_delta_calls\tcodec_visibility_calls\tcodec_descriptor_hash_calls"
                      "\tcodec_bkt_input_bytes\tcodec_bkt_output_bytes\tcodec_other_input_elements\tcodec_other_output_bytes"
                      "\tcodec_block_delta_input_routes\tcodec_block_delta_parent_routes\tcodec_block_delta_output_bytes"
                      "\tcodec_visibility_input_elements\tcodec_visibility_parent_elements\tcodec_visibility_output_bytes\tcodec_descriptor_input_bytes"
                      "\tcodec_routing_reused\tcodec_translation_reused\tcodec_posting_reused\tcodec_block_delta_incremental\tcodec_visibility_incremental"
                      "\tcodec_staging_export_us\tcodec_staging_export_routing_us\tcodec_staging_export_translation_us\tcodec_staging_export_posting_us\tcodec_staging_export_visibility_us"
                      "\tcodec_staging_export_routing_elements\tcodec_staging_export_translation_elements\tcodec_staging_export_posting_elements\tcodec_staging_export_visibility_elements"
                      "\tcodec_parent_export_us\tcodec_parent_export_routing_us\tcodec_parent_export_translation_us\tcodec_parent_export_posting_us\tcodec_parent_export_visibility_us"
                      "\tcodec_parent_export_routing_elements\tcodec_parent_export_translation_elements\tcodec_parent_export_posting_elements\tcodec_parent_export_visibility_elements"
                      "\tvalidation_us\tartifact_write_us\tjournal_write_us"
                      "\tfile_fsync_us\tdirectory_fsync_us\tmanifest_barrier_us\tpublish_ack_us\tcheckpoint_us"
                      "\tpublish_previous_replace_us\tpublish_install_us\tcandidate_export_us"
                      "\tcandidate_head_routing_items\tcandidate_translation_items\tcandidate_posting_metadata_items"
                      "\tcandidate_visibility_items\tpopulate_head_routing_items\tpopulate_posting_metadata_items"
                      "\troute_export_candidate_routes\troute_export_parent_routes\troute_export_candidate_records"
                      "\troute_export_parent_records\troute_export_candidate_payload_bytes\troute_export_parent_payload_bytes"
                      "\treclaim_us\tartifact_bytes\tartifact_files\tjournal_bytes\tjournal_records"
                      "\tfile_fsync_calls\tdirectory_fsync_calls"
                      "\tcoordinator_requests\tcoordinator_payload_bytes\tcoordinator_seal_reason"
                      "\tcoordinator_fill_ppm\tcoordinator_backpressure\tclient_latency_us\n";
            for (const auto& r : records)
                output << r.sequence << '\t' << static_cast<unsigned int>(r.kind) << '\t' << (r.success ? 1 : 0)
                       << '\t' << r.batchID << '\t' << r.rootVersion << '\t' << r.taskCount << '\t' << r.updateCount
                       << '\t' << r.recordCount << '\t' << r.touchedRoutes << '\t' << r.queueWaitUs << '\t' << r.totalUs
                       << '\t' << r.profilerSetupUs << '\t' << r.blockDeltaUs << '\t' << r.rootDispatchUs
                       << '\t' << r.rootCommitUs << '\t' << r.ackUs << '\t' << r.durableLatencyUs
                       << '\t' << r.rootCommitStartMonotonicUs << '\t' << r.rootCommitEndMonotonicUs
                       << '\t' << r.rootCommitLockWaitUs << '\t' << r.candidateConstructionUs
                       << '\t' << r.dataLockWaitUs << '\t' << r.manifestPrepareUs << '\t' << r.manifestCommitUs
                       << '\t' << r.manifestPublishUs << '\t' << r.storageCommitUs << '\t' << r.directoryPublishUs
                       << '\t' << r.directoryPublishLockWaitUs << '\t' << r.directoryPublishValidationUs
                       << '\t' << r.publishValidationRouteLoopUs << '\t' << r.publishValidationRouteEntries
                       << '\t' << r.stagingValidationRouteLoopUs << '\t' << r.stagingValidationRouteEntries
                       << '\t' << r.stagingInitializeRecoveredUs << '\t' << r.stagingRequestDecisionUs
                       << '\t' << r.previousOldOwnerClass << '\t' << r.previousRootDestructorAvailable
                       << '\t' << r.rootCommitAdmissionSnapshotUs << '\t' << r.rootCommitStagingDecisionUs
                       << '\t' << r.rootCommitPostPublishUs
                       << '\t' << r.visibilityCopyUs << '\t' << r.metadataCopyUs << '\t' << r.populateUs
                       << '\t' << r.routeExportUs << '\t' << r.codecHashUs << '\t' << r.codecBreakdownMeasured
                       << '\t' << r.codecPreparationUs << '\t' << r.codecBktUs << '\t' << r.codecOtherComponentsUs
                       << '\t' << r.codecBlockDeltaUs << '\t' << r.codecVisibilityUs << '\t' << r.codecDescriptorHashUs
                       << '\t' << r.codecPreparationCalls << '\t' << r.codecBktCalls << '\t' << r.codecOtherComponentsCalls
                       << '\t' << r.codecBlockDeltaCalls << '\t' << r.codecVisibilityCalls << '\t' << r.codecDescriptorHashCalls
                       << '\t' << r.codecBktInputBytes << '\t' << r.codecBktOutputBytes
                       << '\t' << r.codecOtherInputElements << '\t' << r.codecOtherOutputBytes
                       << '\t' << r.codecBlockDeltaInputRoutes << '\t' << r.codecBlockDeltaParentRoutes
                       << '\t' << r.codecBlockDeltaOutputBytes << '\t' << r.codecVisibilityInputElements
                       << '\t' << r.codecVisibilityParentElements << '\t' << r.codecVisibilityOutputBytes
                       << '\t' << r.codecDescriptorInputBytes << '\t' << r.codecRoutingReused
                       << '\t' << r.codecTranslationReused << '\t' << r.codecPostingReused
                       << '\t' << r.codecBlockDeltaIncremental << '\t' << r.codecVisibilityIncremental
                       << '\t' << r.codecStagingExportUs << '\t' << r.codecStagingExportRoutingUs
                       << '\t' << r.codecStagingExportTranslationUs << '\t' << r.codecStagingExportPostingUs
                       << '\t' << r.codecStagingExportVisibilityUs << '\t' << r.codecStagingExportRoutingElements
                       << '\t' << r.codecStagingExportTranslationElements << '\t' << r.codecStagingExportPostingElements
                       << '\t' << r.codecStagingExportVisibilityElements << '\t' << r.codecParentExportUs
                       << '\t' << r.codecParentExportRoutingUs << '\t' << r.codecParentExportTranslationUs
                       << '\t' << r.codecParentExportPostingUs << '\t' << r.codecParentExportVisibilityUs
                       << '\t' << r.codecParentExportRoutingElements << '\t' << r.codecParentExportTranslationElements
                       << '\t' << r.codecParentExportPostingElements << '\t' << r.codecParentExportVisibilityElements
                       << '\t' << r.validationUs
                       << '\t' << r.artifactWriteUs << '\t' << r.journalWriteUs << '\t' << r.fileFsyncUs
                       << '\t' << r.directoryFsyncUs << '\t' << r.manifestBarrierUs << '\t' << r.publishAckUs
                       << '\t' << r.checkpointUs << '\t' << r.publishPreviousReplaceUs << '\t' << r.publishInstallUs
                       << '\t' << r.candidateExportUs << '\t' << r.candidateHeadRoutingItems
                       << '\t' << r.candidateTranslationItems << '\t' << r.candidatePostingMetadataItems
                       << '\t' << r.candidateVisibilityItems << '\t' << r.populateHeadRoutingItems
                       << '\t' << r.populatePostingMetadataItems << '\t' << r.routeExportCandidateRoutes
                       << '\t' << r.routeExportParentRoutes << '\t' << r.routeExportCandidateRecords
                       << '\t' << r.routeExportParentRecords << '\t' << r.routeExportCandidatePayloadBytes
                       << '\t' << r.routeExportParentPayloadBytes << '\t' << r.reclaimUs << '\t' << r.artifactBytes
                       << '\t' << r.artifactFiles << '\t' << r.journalBytes << '\t' << r.journalRecords
                       << '\t' << r.fileFsyncCalls << '\t' << r.directoryFsyncCalls
                       << '\t' << r.coordinatorRequests << '\t' << r.coordinatorPayloadBytes
                       << '\t' << r.coordinatorSealReason << '\t' << r.coordinatorFillPpm
                       << '\t' << r.coordinatorBackpressure << '\t' << r.clientLatencyUs << '\n';
            output.flush();
            output.close();
            return output.good() && std::rename(temporary.c_str(), path.c_str()) == 0;
        }

        inline static thread_local Record* s_active = nullptr;
        inline static std::atomic<int> s_enabledForTesting{-1};
        inline static std::atomic<int> s_growthDiagnosticsForTesting{-1};
        inline static std::atomic<int> s_codecBreakdownForTesting{-1};
        std::mutex m_lock;
        std::uint64_t m_sequence = 0;
        std::vector<Record> m_records;
    };
}

#endif
