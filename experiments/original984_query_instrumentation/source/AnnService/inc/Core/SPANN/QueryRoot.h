// Copyright (c) Microsoft Corporation. All rights reserved.

#ifndef _SPTAG_SPANN_QUERYROOT_H_
#define _SPTAG_SPANN_QUERYROOT_H_

#include "ShortProbe.h"
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <iterator>
#include <thread>
#include <utility>
#include <vector>
#ifdef SPTAG_COORDINATOR_OBSERVABILITY
#include <iostream>
#endif
#include <functional>
#include <chrono>
#include <cstdlib>

#include "BKTQueryState.h"
#include "BKTWriterState.h"
#include "BlockDeltaDirectory.h"
#include "ControlPlaneTelemetry.h"
#include "MetadataState.h"
#include "inc/Core/VectorIndex.h"

namespace SPTAG::SPANN
{
    // QueryRoot is the future split publication unit. Its contents are immutable after
    // Publish(), so a query can retain exactly one root while traversing head routing,
    // translation, posting metadata, and block-delta physical generations.
    class QueryRootDirectory
    {
        enum class ValidationSource : std::uint8_t { Other, Publish, InitializeRecovered };
    public:
        struct PostingMetadata
        {
            SizeType physicalBaseKey = -1;
            SizeType vectorCount = 0;
            std::uint8_t checksum = 0;
        };

        struct Candidate
        {
            std::uint64_t topologyVersion = 0;
            std::uint64_t headGeneration = 0;
            std::shared_ptr<const VectorIndex> headIndex;
            std::shared_ptr<const BKTQueryState> bktQueryState;
            std::shared_ptr<const BKTWriterState> bktWriterState;
            std::shared_ptr<const MetadataState> metadataState;
            std::unordered_map<SizeType, SizeType> headRouting;
            std::vector<std::uint64_t> translation;
            std::unordered_map<SizeType, PostingMetadata> postingMetadata;
            std::uint64_t storageTransactionID = 0;
            std::uint64_t storageArtifactHash = 0;
            BlockDeltaDirectory::Snapshot blockDelta;
            std::vector<std::uint8_t> versionVisibility;
            // Immutable component tokens, assigned when the candidate is built.
            std::uint64_t bktGeneration = 0, routingGeneration = 0, translationGeneration = 0;
            std::uint64_t postingMetaGeneration = 0, blockDeltaGeneration = 0, visibilityGeneration = 0;
            // Optional gate-44 identity handoff; does not affect root semantics.
            std::uint64_t compactionTransactionID = 0;
            SizeType compactionRouteID = -1;
            std::uint64_t compactionFirstSequence = 0, compactionLastSequence = 0;
            size_t compactionRecordCount = 0;
        };

    private:
        struct RootState
        {
            ShortProbe::Death death; // first declared: destroyed after every owning member
            ~RootState(){if(ShortProbe::enabled()){death.root=topologyVersion;death.ptr=reinterpret_cast<uintptr_t>(this);death.begin=ApiStageTrace::Now();}}
            std::uint64_t topologyVersion = 0;
            std::uint64_t headGeneration = 0;
            std::shared_ptr<const VectorIndex> headIndex;
            std::shared_ptr<const BKTQueryState> bktQueryState;
            std::shared_ptr<const BKTWriterState> bktWriterState;
            std::shared_ptr<const MetadataState> metadataState;
            std::shared_ptr<const std::unordered_map<SizeType, SizeType>> headRouting;
            std::shared_ptr<const std::vector<std::uint64_t>> translation;
            std::shared_ptr<const std::unordered_map<SizeType, PostingMetadata>> postingMetadata;
            std::uint64_t storageTransactionID = 0;
            std::uint64_t storageArtifactHash = 0;
            BlockDeltaDirectory::Snapshot blockDelta;
            std::shared_ptr<const std::vector<std::uint8_t>> versionVisibility;
            // Generation tokens are carried by the component-owning root object;
            // queries must report these tokens from the object they dereference.
            std::uint64_t bktGeneration = 0, routingGeneration = 0, translationGeneration = 0;
            std::uint64_t postingMetaGeneration = 0, blockDeltaGeneration = 0, visibilityGeneration = 0;
        };

    public:
        class Snapshot
        {
            friend class QueryRootDirectory;
            ShortProbe::Release release{373};
            std::shared_ptr<const RootState> m_root;
            explicit Snapshot(std::shared_ptr<const RootState> root) : m_root(std::move(root)) {if(ShortProbe::enabled()&&m_root)ShortProbe::owner(375,m_root.get(),m_root->topologyVersion,m_root.use_count());}

        public:
            // Codec-only read view: retaining this value retains the immutable
            // RootState; no mutable container reference is exposed.
            class CodecReadView
            {
                friend class Snapshot;
                ShortProbe::Release release{374};
                std::shared_ptr<const RootState> m_root;
                explicit CodecReadView(std::shared_ptr<const RootState> root) : m_root(std::move(root)) {if(ShortProbe::enabled()&&m_root)ShortProbe::owner(363,m_root.get(),m_root->topologyVersion,m_root.use_count());}
            public:
                CodecReadView(const CodecReadView&o):m_root(o.m_root){if(ShortProbe::enabled()&&m_root)ShortProbe::owner(460,m_root.get(),m_root->topologyVersion,m_root.use_count());}
                CodecReadView(CodecReadView&&o) noexcept:m_root(std::move(o.m_root)){if(ShortProbe::enabled()&&m_root)ShortProbe::owner(463,m_root.get(),m_root->topologyVersion,m_root.use_count());}
                CodecReadView&operator=(const CodecReadView&o){if(ShortProbe::enabled()&&m_root)ShortProbe::owner(466,m_root.get(),m_root->topologyVersion,m_root.use_count());m_root=o.m_root;if(ShortProbe::enabled()&&m_root)ShortProbe::owner(469,m_root.get(),m_root->topologyVersion,m_root.use_count());return *this;}
                CodecReadView&operator=(CodecReadView&&o) noexcept{if(ShortProbe::enabled()&&m_root)ShortProbe::owner(472,m_root.get(),m_root->topologyVersion,m_root.use_count());m_root=std::move(o.m_root);if(ShortProbe::enabled()&&m_root)ShortProbe::owner(475,m_root.get(),m_root->topologyVersion,m_root.use_count());return *this;}
                ~CodecReadView(){if(ShortProbe::enabled()&&m_root){ShortProbe::owner(366,m_root.get(),m_root->topologyVersion,m_root.use_count());release.begin=ApiStageTrace::Now();}}
                bool Valid() const { return m_root != nullptr; }
                std::uint64_t TopologyVersion() const { return m_root == nullptr ? 0 : m_root->topologyVersion; }
                std::uint64_t HeadGeneration() const { return m_root == nullptr ? 0 : m_root->headGeneration; }
                const std::unordered_map<SizeType, SizeType>& Routing() const { return *m_root->headRouting; }
                const std::vector<std::uint64_t>& Translation() const { return *m_root->translation; }
                const std::unordered_map<SizeType, PostingMetadata>& Posting() const { return *m_root->postingMetadata; }
                const std::vector<std::uint8_t>& Visibility() const { return *m_root->versionVisibility; }
                std::shared_ptr<const BKTQueryState> BKTState() const { return m_root == nullptr ? nullptr : m_root->bktQueryState; }
                std::shared_ptr<const BKTWriterState> BKTWriter() const { return m_root == nullptr ? nullptr : m_root->bktWriterState; }
                std::shared_ptr<const MetadataState> Metadata() const { return m_root == nullptr ? nullptr : m_root->metadataState; }
                std::uint64_t StorageTransactionID() const { return m_root == nullptr ? 0 : m_root->storageTransactionID; }
                std::uint64_t StorageArtifactHash() const { return m_root == nullptr ? 0 : m_root->storageArtifactHash; }
            };

            CodecReadView CodecView() const { return CodecReadView(m_root); }
            // Optional, caller-owned diagnostics for one detached export. Null
            // preserves the existing clock-free export behavior.
            struct ExportCandidateMetrics
            {
                std::uint64_t totalUs = 0, routingUs = 0, translationUs = 0, postingUs = 0, visibilityUs = 0;
                std::uint64_t routingElements = 0, translationElements = 0, postingElements = 0, visibilityElements = 0;
                bool visibilityCopied = false;
            };
            Snapshot() = default;
            Snapshot(const Snapshot&o):m_root(o.m_root){if(ShortProbe::enabled()&&m_root)ShortProbe::owner(430,m_root.get(),m_root->topologyVersion,m_root.use_count());}
            Snapshot(Snapshot&&o) noexcept:m_root(std::move(o.m_root)){if(ShortProbe::enabled()&&m_root)ShortProbe::owner(433,m_root.get(),m_root->topologyVersion,m_root.use_count());}
            Snapshot&operator=(const Snapshot&o){if(ShortProbe::enabled()&&m_root)ShortProbe::owner(436,m_root.get(),m_root->topologyVersion,m_root.use_count());m_root=o.m_root;if(ShortProbe::enabled()&&m_root)ShortProbe::owner(439,m_root.get(),m_root->topologyVersion,m_root.use_count());return *this;}
            Snapshot&operator=(Snapshot&&o) noexcept{if(ShortProbe::enabled()&&m_root)ShortProbe::owner(442,m_root.get(),m_root->topologyVersion,m_root.use_count());m_root=std::move(o.m_root);if(ShortProbe::enabled()&&m_root)ShortProbe::owner(445,m_root.get(),m_root->topologyVersion,m_root.use_count());return *this;}
            ~Snapshot(){if(ShortProbe::enabled()&&m_root){ShortProbe::owner(360,m_root.get(),m_root->topologyVersion,m_root.use_count());release.begin=ApiStageTrace::Now();}}
            bool Valid() const { return m_root != nullptr; }
            const void* EvidenceObject(int layer) const {
                if (!m_root) return nullptr;
                switch(layer){case 0:return m_root.get();case 1:return m_root->bktQueryState&&m_root->bktQueryState->Valid()?m_root->bktQueryState->Evaluator().get():m_root->headIndex.get();case 2:return m_root->headRouting.get();case 3:return m_root->translation.get();case 4:return m_root->postingMetadata.get();case 5:return m_root->blockDelta.EvidenceIdentity();case 6:return m_root->versionVisibility.get();default:return nullptr;}
            }

            std::uint64_t TopologyVersion() const { return m_root == nullptr ? 0 : m_root->topologyVersion; }
            std::uint64_t HeadGeneration() const { return m_root == nullptr ? 0 : m_root->headGeneration; }
            std::uint64_t BKTGeneration() const { return m_root == nullptr ? 0 : m_root->bktGeneration; }
            std::uint64_t RoutingGeneration() const { return m_root == nullptr ? 0 : m_root->routingGeneration; }
            std::uint64_t TranslationGeneration() const { return m_root == nullptr ? 0 : m_root->translationGeneration; }
            std::uint64_t PostingMetadataGeneration() const { return m_root == nullptr ? 0 : m_root->postingMetaGeneration; }
            std::uint64_t BlockDeltaGeneration() const { return m_root == nullptr ? 0 : m_root->blockDeltaGeneration; }
            std::uint64_t VisibilityGeneration() const { return m_root == nullptr ? 0 : m_root->visibilityGeneration; }
            std::shared_ptr<const VectorIndex> HeadIndex() const { return m_root == nullptr ? nullptr : m_root->headIndex; }
            std::shared_ptr<const BKTQueryState> BKTState() const
            {
                return m_root == nullptr ? nullptr : m_root->bktQueryState;
            }
            std::shared_ptr<const BKTWriterState> BKTWriter() const
            {
                return m_root == nullptr ? nullptr : m_root->bktWriterState;
            }
            std::shared_ptr<const MetadataState> Metadata() const
            {
                return m_root == nullptr ? nullptr : m_root->metadataState;
            }
            const BlockDeltaDirectory::Snapshot& BlockDelta() const
            {
                static const BlockDeltaDirectory::Snapshot empty;
                return m_root == nullptr ? empty : m_root->blockDelta;
            }
            SizeType RouteForHead(SizeType headID) const
            {
                if (m_root == nullptr) return -1;
                if (::u1_evidence_binding) ::u1_evidence_binding("routing",TopologyVersion(),m_root.get(),m_root->headRouting.get(),headID,-1);
                const auto found = m_root->headRouting->find(headID);
                return found == m_root->headRouting->end() ? -1 : found->second;
            }
            SizeType PhysicalBaseKey(SizeType routeID) const
            {
                if (m_root == nullptr) return -1;
                const auto found = m_root->postingMetadata->find(routeID);
                return found == m_root->postingMetadata->end() ? -1 : found->second.physicalBaseKey;
            }
            std::uint64_t Translate(SizeType headID) const
            {
                if (m_root == nullptr || headID < 0 || static_cast<size_t>(headID) >= m_root->translation->size()) return MaxSize;
                const auto value=(*m_root->translation)[headID];
                if (::u1_evidence_binding) ::u1_evidence_binding("translation",TopologyVersion(),m_root.get(),m_root->translation.get(),headID,value);
                return value;
            }
            bool HasRoute(SizeType routeID) const
            {
                return m_root != nullptr && m_root->postingMetadata->find(routeID) != m_root->postingMetadata->end();
            }
            const PostingMetadata* Metadata(SizeType routeID) const
            {
                if (m_root == nullptr) return nullptr;
                const auto found = m_root->postingMetadata->find(routeID);
                if (::u1_evidence_binding) ::u1_evidence_binding("posting_metadata",TopologyVersion(),m_root.get(),m_root->postingMetadata.get(),routeID,found==m_root->postingMetadata->end()?-1:found->second.physicalBaseKey);
                return found == m_root->postingMetadata->end() ? nullptr : &found->second;
            }
            std::uint64_t StorageTransactionID() const { return m_root == nullptr ? 0 : m_root->storageTransactionID; }
            std::uint64_t StorageArtifactHash() const { return m_root == nullptr ? 0 : m_root->storageArtifactHash; }
            bool Deleted(SizeType vectorID) const
            {
                if (m_root && ::u1_evidence_binding) ::u1_evidence_binding("visibility",TopologyVersion(),m_root.get(),m_root->versionVisibility.get(),vectorID,-1);
                return m_root == nullptr || vectorID < 0 || static_cast<size_t>(vectorID) >= m_root->versionVisibility->size() ||
                       (*m_root->versionVisibility)[vectorID] == 0xfe;
            }
            std::uint64_t VisibilityHash() const
            {
                if (m_root == nullptr) return 0;
                std::uint64_t hash = 1469598103934665603ULL;
                for (const auto value : *m_root->versionVisibility)
                {
                    hash ^= value;
                    hash *= 1099511628211ULL;
                }
                return hash;
            }
            SizeType VisibilityCount() const
            {
                return m_root == nullptr ? 0 : static_cast<SizeType>(m_root->versionVisibility->size());
            }
            size_t HeadCount() const { return m_root == nullptr ? 0 : m_root->headRouting->size(); }
            size_t RouteCount() const { return m_root == nullptr ? 0 : m_root->postingMetadata->size(); }
            size_t PhysicalBaseCount() const
            {
                if (m_root == nullptr) return 0;
                std::unordered_set<SizeType> keys;
                keys.reserve(m_root->postingMetadata->size());
                for (const auto& posting : *m_root->postingMetadata)
                    keys.emplace(posting.second.physicalBaseKey);
                return keys.size();
            }
            size_t NonIdentityPhysicalBaseCount() const
            {
                if (m_root == nullptr) return 0;
                size_t count = 0;
                for (const auto& posting : *m_root->postingMetadata)
                    if (posting.first != posting.second.physicalBaseKey) ++count;
                return count;
            }
            Candidate ExportCandidate(ExportCandidateMetrics* metrics = nullptr) const
            {
                return ExportCandidateImpl(true, metrics);
            }

            // CommitAndPublishQueryRoot always rebuilds visibility from the
            // authoritative version map before validation.  Avoid copying the
            // old immutable visibility only to discard it in that path.  The
            // general ExportCandidate() contract remains a complete, detached
            // snapshot for recovery, codec, and split callers.
            Candidate ExportCandidateForCommitVisibilityRebuild() const
            {
                return ExportCandidateImpl(false, nullptr);
            }

        private:
            Candidate ExportCandidateImpl(bool copyVisibility, ExportCandidateMetrics* metrics) const
            {
                const auto begin = metrics == nullptr ? std::chrono::steady_clock::time_point{} : std::chrono::steady_clock::now();
                const auto elapsed = [](std::chrono::steady_clock::time_point start) {
                    return start == std::chrono::steady_clock::time_point{} ? 0ULL : static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count());
                };
                Candidate candidate;
                if (m_root == nullptr) return candidate;
                candidate.topologyVersion = m_root->topologyVersion;
                candidate.headGeneration = m_root->headGeneration;
                candidate.headIndex = m_root->headIndex;
                candidate.bktQueryState = m_root->bktQueryState;
                candidate.bktWriterState = m_root->bktWriterState;
                candidate.metadataState = m_root->metadataState;
                auto phase = metrics == nullptr ? std::chrono::steady_clock::time_point{} : std::chrono::steady_clock::now();
                candidate.headRouting = *m_root->headRouting;
                if (metrics != nullptr) { metrics->routingUs = elapsed(phase); metrics->routingElements = m_root->headRouting->size(); }
                phase = metrics == nullptr ? std::chrono::steady_clock::time_point{} : std::chrono::steady_clock::now();
                candidate.translation = *m_root->translation;
                if (metrics != nullptr) { metrics->translationUs = elapsed(phase); metrics->translationElements = m_root->translation->size(); }
                phase = metrics == nullptr ? std::chrono::steady_clock::time_point{} : std::chrono::steady_clock::now();
                candidate.postingMetadata = *m_root->postingMetadata;
                if (metrics != nullptr) { metrics->postingUs = elapsed(phase); metrics->postingElements = m_root->postingMetadata->size(); }
                candidate.storageTransactionID = m_root->storageTransactionID;
                candidate.storageArtifactHash = m_root->storageArtifactHash;
                candidate.blockDelta = m_root->blockDelta;
                if (copyVisibility)
                {
                    phase = metrics == nullptr ? std::chrono::steady_clock::time_point{} : std::chrono::steady_clock::now();
                    candidate.versionVisibility = *m_root->versionVisibility;
                    if (metrics != nullptr) { metrics->visibilityUs = elapsed(phase); metrics->visibilityElements = m_root->versionVisibility->size(); metrics->visibilityCopied = true; }
                }
                candidate.bktGeneration = m_root->bktGeneration;
                candidate.routingGeneration = m_root->routingGeneration;
                candidate.translationGeneration = m_root->translationGeneration;
                candidate.postingMetaGeneration = m_root->postingMetaGeneration;
                candidate.blockDeltaGeneration = m_root->blockDeltaGeneration;
                candidate.visibilityGeneration = m_root->visibilityGeneration;
                if (metrics != nullptr) metrics->totalUs = elapsed(begin);
                return candidate;
            }
        };

        QueryRootDirectory() = default;

        bool Initialize(Candidate candidate)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (std::atomic_load(&m_current) != nullptr || !Validate(candidate, 0)) return false;
            std::atomic_store(&m_current, MakeRoot(std::move(candidate)));
            return true;
        }

        bool Publish(Candidate candidate)
        {
            ShortProbe::Tail tail;
            const auto lockWaitStart = ControlPlaneTelemetry::Start();
            std::lock_guard<std::mutex> lock(m_writeLock);
            ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::directoryPublishLockWaitUs,
                                       lockWaitStart);
            const auto validationStart = ControlPlaneTelemetry::Start();
            const auto current = std::atomic_load(&m_current);
            if (current == nullptr || !Validate(candidate, current->topologyVersion, ValidationSource::Publish)) return false;
            ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::directoryPublishValidationUs,
                                       validationStart);
            // Do not retain current or m_previous for diagnostics: this assignment
            // performs the synchronous decrement, including member destruction if
            // it is the last reference in this thread.
            const auto previousReplaceStart = ControlPlaneTelemetry::StartGrowthDiagnostics();
            if (auto* telemetry = ControlPlaneTelemetry::Active(); telemetry != nullptr)
            {
                const auto owners = m_previous.use_count();
                telemetry->previousOldOwnerClass = owners == 0 ? 0 : (owners == 1 ? 1 : 2);
                telemetry->previousRootDestructorAvailable = 0;
            }
            if(ShortProbe::enabled()&&m_previous)ShortProbe::owner(369,m_previous.get(),m_previous->topologyVersion,m_previous.use_count());
            {ShortProbe::Interval release(308);m_previous = current;}
            ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::publishPreviousReplaceUs,
                                       previousReplaceStart);
            const auto installStart = ControlPlaneTelemetry::StartGrowthDiagnostics();
            auto next=[&]{ShortProbe::Interval make(309);return MakeRoot(std::move(candidate));}();
            if(ShortProbe::enabled()&&next)ShortProbe::owner(480,next.get(),next->topologyVersion,next.use_count());
            {ShortProbe::Interval install(310);std::atomic_store(&m_current,std::move(next));}
            if(ShortProbe::enabled())tail.start=ApiStageTrace::Now();
            ControlPlaneTelemetry::Add(&ControlPlaneTelemetry::Record::publishInstallUs, installStart);
            return true;
        }

        // Recovery installs an already validated committed root without inventing a
        // predecessor in this process. The caller owns manifest verification.
        bool InitializeRecovered(Candidate candidate)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            if (std::atomic_load(&m_current) != nullptr || candidate.topologyVersion == 0 ||
                !Validate(candidate, candidate.topologyVersion - 1, ValidationSource::InitializeRecovered))
                return false;
            std::atomic_store(&m_current, MakeRoot(std::move(candidate)));
            return true;
        }

        Snapshot AcquireSnapshot() const { return Snapshot(std::atomic_load(&m_current)); }

        // Deliberately non-atomic componentwise publication for the same-binary
        // commit-cost ablation. Each intermediate root is memory-only and may mix
        // generations; production atomic publication never calls this method.
        bool PublishComponentwiseForTesting(const Candidate& candidate,
                                            const std::function<void(const Snapshot&)>& afterStep = {})
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            const auto current = std::atomic_load(&m_current);
            if (current == nullptr) return false;
            m_previous = current;
            auto step = [&](const Candidate& value) {
                std::atomic_store(&m_current, MakeRoot(value));
                if (afterStep) afterStep(AcquireSnapshot());
                if (const char* gap = std::getenv("SPTAG_QUERY_ROOT_TEST_PUBLISH_GAP_US"))
                {
                    const auto us = std::strtol(gap, nullptr, 10);
                    if (us > 0) std::this_thread::sleep_for(std::chrono::microseconds(us));
                }
                std::this_thread::yield();
            };
            Candidate first = candidate;
            first.topologyVersion = current->topologyVersion;
            first.headGeneration = candidate.headGeneration;
            first.headIndex = candidate.headIndex;
            first.bktQueryState = candidate.bktQueryState;
            first.bktWriterState = candidate.bktWriterState;
            first.metadataState = current->metadataState;
            first.headRouting = candidate.headRouting;
            first.translation = candidate.translation;
            first.postingMetadata = *current->postingMetadata;
            first.blockDelta = current->blockDelta;
            first.versionVisibility = *current->versionVisibility;
            first.bktGeneration = candidate.bktGeneration;
            first.routingGeneration = candidate.routingGeneration;
            first.translationGeneration = candidate.translationGeneration;
            first.postingMetaGeneration = current->postingMetaGeneration;
            first.blockDeltaGeneration = current->blockDeltaGeneration;
            first.visibilityGeneration = current->visibilityGeneration;
            step(first);
            Candidate second = first;
            second.postingMetadata = candidate.postingMetadata;
            second.blockDelta = candidate.blockDelta;
            second.storageTransactionID = candidate.storageTransactionID;
            second.storageArtifactHash = candidate.storageArtifactHash;
            second.postingMetaGeneration = candidate.postingMetaGeneration;
            second.blockDeltaGeneration = candidate.blockDeltaGeneration;
            step(second);
            Candidate final = candidate;
            step(final);
            return true;
        }

        // Test-only fault injection: return an in-memory snapshot whose posting
        // metadata is deliberately detached from the BlockDelta snapshot. It is
        // never published or persisted and must only be called by a test hook.
        Snapshot AcquireMixedTopologySnapshotForTesting() const
        {
            const auto current = std::atomic_load(&m_current);
            if (current == nullptr) return Snapshot{};
            auto mixed = std::make_shared<RootState>(*current);
            const auto previous = m_previous;
            if (previous != nullptr)
            {
                mixed->postingMetadata = previous->postingMetadata;
                mixed->postingMetaGeneration = previous->postingMetaGeneration;
                mixed->blockDelta = previous->blockDelta;
                mixed->blockDeltaGeneration = previous->blockDeltaGeneration;
            }
            return Snapshot(std::move(mixed));
        }

        // Used by append/compaction after their directory publish. This preserves the
        // current immutable head/translation generations while atomically rebasing their
        // storage view onto the newly published block-delta snapshot.
        bool RebaseBlockDelta(BlockDeltaDirectory::Snapshot snapshot,
                              std::unordered_map<SizeType, PostingMetadata> metadataUpdates = {},
                              std::vector<std::uint8_t> versionVisibility = {})
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            const auto current = std::atomic_load(&m_current);
            if (current == nullptr || !snapshot.Valid()) return false;
            Candidate candidate;
            candidate.topologyVersion = current->topologyVersion + 1;
            candidate.headGeneration = current->headGeneration;
            candidate.headIndex = current->headIndex;
            candidate.bktQueryState = current->bktQueryState;
            candidate.bktWriterState = current->bktWriterState;
            candidate.metadataState = current->metadataState;
            candidate.headRouting = *current->headRouting;
            candidate.translation = *current->translation;
            candidate.postingMetadata = *current->postingMetadata;
            candidate.storageTransactionID = current->storageTransactionID;
            candidate.storageArtifactHash = current->storageArtifactHash;
            for (auto& update : metadataUpdates) candidate.postingMetadata[update.first] = update.second;
            candidate.blockDelta = std::move(snapshot);
            candidate.versionVisibility = versionVisibility.empty() ? *current->versionVisibility : std::move(versionVisibility);
            if (!Validate(candidate, current->topologyVersion)) return false;
            m_previous = current;
            std::atomic_store(&m_current, MakeRoot(std::move(candidate)));
            return true;
        }

        bool RebaseVersionVisibility(std::vector<std::uint8_t> versionVisibility)
        {
            std::lock_guard<std::mutex> lock(m_writeLock);
            const auto current = std::atomic_load(&m_current);
            if (current == nullptr || versionVisibility.empty()) return false;
            Candidate candidate;
            candidate.topologyVersion = current->topologyVersion + 1;
            candidate.headGeneration = current->headGeneration;
            candidate.headIndex = current->headIndex;
            candidate.bktQueryState = current->bktQueryState;
            candidate.bktWriterState = current->bktWriterState;
            candidate.metadataState = current->metadataState;
            candidate.headRouting = *current->headRouting;
            candidate.translation = *current->translation;
            candidate.postingMetadata = *current->postingMetadata;
            candidate.storageTransactionID = current->storageTransactionID;
            candidate.storageArtifactHash = current->storageArtifactHash;
            candidate.blockDelta = current->blockDelta;
            candidate.versionVisibility = std::move(versionVisibility);
            if (!Validate(candidate, current->topologyVersion)) return false;
            m_previous = current;
            std::atomic_store(&m_current, MakeRoot(std::move(candidate)));
            return true;
        }

    private:
        static bool Validate(const Candidate& candidate, std::uint64_t previousVersion,
                             ValidationSource source = ValidationSource::Other)
        {
            const auto fail = [&](const char* reason) {
#ifdef SPTAG_COORDINATOR_OBSERVABILITY
                std::cerr << "U1_VALIDATE_FAILURE,reason=" << reason
                          << ",candidate_root=" << candidate.topologyVersion
                          << ",previous_root=" << previousVersion
                          << ",metadata_count=" << (candidate.metadataState == nullptr ? 0 : candidate.metadataState->Count())
                          << ",visibility_count=" << candidate.versionVisibility.size() << std::endl;
#else
                (void)reason;
#endif
                return false;
            };
            if (!candidate.blockDelta.Valid()) return fail("block_delta_invalid");
            if (candidate.topologyVersion != previousVersion + 1) return fail("topology_version");
            if (candidate.headGeneration == 0) return fail("head_generation");
            if (candidate.headRouting.empty()) return fail("head_routing_empty");
            if (candidate.versionVisibility.empty()) return fail("visibility_empty");
            if ((candidate.storageTransactionID == 0) != (candidate.storageArtifactHash == 0)) return fail("storage_transaction_pair");
            if (candidate.metadataState != nullptr &&
                !candidate.metadataState->Valid()) return fail("metadata_invalid");
            if (candidate.metadataState != nullptr &&
                candidate.metadataState->Count() != static_cast<SizeType>(candidate.versionVisibility.size())) return fail("metadata_visibility_count");
            std::unordered_set<SizeType> routes;
            const auto routeLoopStart = ControlPlaneTelemetry::Start();
            std::uint64_t routeEntries = 0;
            for (const auto& mapping : candidate.headRouting)
            {
                ++routeEntries;
                if (mapping.first < 0 || mapping.second < 0 || !routes.emplace(mapping.second).second) return fail("route_mapping_duplicate");
                const auto metadata = candidate.postingMetadata.find(mapping.second);
                if (metadata == candidate.postingMetadata.end()) return fail("route_metadata_missing");
                if (metadata->second.physicalBaseKey != candidate.blockDelta.BaseKey(mapping.second)) return fail("route_physical_base");
                if (static_cast<size_t>(mapping.first) >= candidate.translation.size()) return fail("translation_range");
            }
            if (auto* telemetry = ControlPlaneTelemetry::Active(); telemetry != nullptr)
            {
                if (source == ValidationSource::Publish)
                {
                    telemetry->publishValidationRouteLoopUs += ControlPlaneTelemetry::ElapsedUs(routeLoopStart);
                    telemetry->publishValidationRouteEntries += routeEntries;
                }
                else if (source == ValidationSource::InitializeRecovered)
                {
                    telemetry->stagingValidationRouteLoopUs += ControlPlaneTelemetry::ElapsedUs(routeLoopStart);
                    telemetry->stagingValidationRouteEntries += routeEntries;
                }
            }
            return true;
        }

        static std::shared_ptr<const RootState> MakeRoot(Candidate candidate)
        {
            auto root = std::make_shared<RootState>();
            root->topologyVersion = candidate.topologyVersion;
            root->headGeneration = candidate.headGeneration;
            root->headIndex = std::move(candidate.headIndex);
            root->bktQueryState = std::move(candidate.bktQueryState);
            root->bktWriterState = std::move(candidate.bktWriterState);
            root->metadataState = std::move(candidate.metadataState);
            root->headRouting = std::make_shared<const std::unordered_map<SizeType, SizeType>>(std::move(candidate.headRouting));
            root->translation = std::make_shared<const std::vector<std::uint64_t>>(std::move(candidate.translation));
            root->postingMetadata = std::make_shared<const std::unordered_map<SizeType, PostingMetadata>>(std::move(candidate.postingMetadata));
            root->storageTransactionID = candidate.storageTransactionID;
            root->storageArtifactHash = candidate.storageArtifactHash;
            root->blockDelta = std::move(candidate.blockDelta);
            root->versionVisibility = std::make_shared<const std::vector<std::uint8_t>>(std::move(candidate.versionVisibility));
            // Tokens travel with the immutable component references. They must not be
            // reconstructed from a snapshot header on the query/read path.
            const auto generation = candidate.topologyVersion;
            root->bktGeneration = candidate.bktGeneration == 0 ? generation : candidate.bktGeneration;
            root->routingGeneration = candidate.routingGeneration == 0 ? generation : candidate.routingGeneration;
            root->translationGeneration = candidate.translationGeneration == 0 ? generation : candidate.translationGeneration;
            root->postingMetaGeneration = candidate.postingMetaGeneration == 0 ? generation : candidate.postingMetaGeneration;
            root->blockDeltaGeneration = candidate.blockDeltaGeneration == 0 ? generation : candidate.blockDeltaGeneration;
            root->visibilityGeneration = candidate.visibilityGeneration == 0 ? generation : candidate.visibilityGeneration;
            return root;
        }

        mutable std::mutex m_writeLock;
        std::shared_ptr<const RootState> m_current;
        std::shared_ptr<const RootState> m_previous;
    };
}

#endif
