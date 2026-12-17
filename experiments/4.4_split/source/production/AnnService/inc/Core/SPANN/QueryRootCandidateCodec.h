// Copyright (c) Microsoft Corporation. All rights reserved.

#ifndef _SPTAG_SPANN_QUERYROOTCANDIDATECODEC_H_
#define _SPTAG_SPANN_QUERYROOTCANDIDATECODEC_H_

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cstdint>
#include <iostream>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "QueryRoot.h"
#include "QueryRootManifest.h"

namespace SPTAG::SPANN
{
    // Versioned candidate encoding for the complete query-visible root. The manifest
    // owns durability and publication; this codec owns type-aware cross-validation.
    class QueryRootCandidateCodec
    {
    public:
        // Optional, caller-owned diagnostic output.  Null is the production
        // default and takes no clocks; populated fields describe only one
        // EncodeIncremental invocation.
        struct IncrementalEncodeMetrics
        {
            std::uint64_t preparationUs = 0, bktUs = 0, otherComponentsUs = 0;
            std::uint64_t blockDeltaUs = 0, visibilityUs = 0, descriptorHashUs = 0;
            std::uint64_t preparationCalls = 0, bktCalls = 0, otherComponentsCalls = 0;
            std::uint64_t blockDeltaCalls = 0, visibilityCalls = 0, descriptorHashCalls = 0;
            std::uint64_t bktInputBytes = 0, bktOutputBytes = 0;
            std::uint64_t otherInputElements = 0, otherOutputBytes = 0;
            std::uint64_t blockDeltaInputRoutes = 0, blockDeltaParentRoutes = 0, blockDeltaOutputBytes = 0;
            std::uint64_t visibilityInputElements = 0, visibilityParentElements = 0, visibilityOutputBytes = 0;
            std::uint64_t descriptorInputBytes = 0;
            QueryRootDirectory::Snapshot::ExportCandidateMetrics stagingExport;
            QueryRootDirectory::Snapshot::ExportCandidateMetrics parentExport;
            bool routingReused = false, translationReused = false, postingReused = false;
            bool blockDeltaIncremental = false, visibilityIncremental = false;
        };

        struct ArtifactReferences
        {
            std::string bktDirectory;
            std::string bktWriterDirectory;
            std::string metadataDirectory;
        };

        static bool Encode(const QueryRootDirectory::Snapshot& root, const BlockDeltaDirectory& blockDelta,
                           std::uint64_t parentRootVersion, QueryRootManifest::Descriptor& descriptor,
                           QueryRootManifest::Artifacts& artifacts)
        {
            if (!root.Valid() || root.BKTState() == nullptr || !root.BKTState()->Valid() ||
                root.TopologyVersion() == 0 || root.HeadGeneration() == 0)
                return false;
            return Encode(root, blockDelta.ExportCheckpoint(root.BlockDelta()), root.BlockDelta().Epoch(),
                          parentRootVersion, descriptor, artifacts);
        }

        static bool Encode(const QueryRootDirectory::Snapshot& root,
                           const std::vector<BlockDeltaDirectory::CheckpointRoute>& checkpoint, std::uint64_t epoch,
                           std::uint64_t parentRootVersion, QueryRootManifest::Descriptor& descriptor,
                           QueryRootManifest::Artifacts& artifacts)
        {
            if (!root.Valid() || root.BKTState() == nullptr || !root.BKTState()->Valid() ||
                root.TopologyVersion() == 0 || root.HeadGeneration() == 0)
                return false;
            const auto candidate = root.ExportCandidate();
            artifacts.bkt = EncodeBKT(*root.BKTState(), candidate.bktWriterState.get());
            artifacts.routing = EncodeRouting(candidate, parentRootVersion);
            artifacts.translation = EncodeTranslation(candidate.translation);
            artifacts.posting = EncodePosting(candidate.postingMetadata, candidate.storageTransactionID, candidate.storageArtifactHash);
            artifacts.blockDelta = EncodeBlockDelta(checkpoint, epoch);
            artifacts.visibility = EncodeVisibility(candidate.versionVisibility, candidate.metadataState.get());
            descriptor = QueryRootManifest::Describe(root.TopologyVersion(), root.HeadGeneration(), artifacts, parentRootVersion);
            return ValidateDescriptor(descriptor, artifacts);
        }

        static bool EncodeIncremental(
            const QueryRootDirectory::Snapshot& root,
            const std::vector<BlockDeltaDirectory::CheckpointRoute>& checkpoint,
            std::uint64_t epoch, std::uint64_t parentRootVersion,
            const QueryRootDirectory::Snapshot& parentRoot,
            const std::vector<BlockDeltaDirectory::CheckpointRoute>& parentCheckpoint,
            const std::string& parentRootDirectory,
            const QueryRootManifest::Descriptor& parentDescriptor,
            bool forceFull, QueryRootManifest::Descriptor& descriptor,
            QueryRootManifest::Artifacts& artifacts)
        {
            if (!root.Valid() || root.BKTState() == nullptr || !root.BKTState()->Valid() ||
                root.TopologyVersion() == 0 || root.HeadGeneration() == 0 || !parentRoot.Valid() ||
                parentRoot.TopologyVersion() != parentRootVersion || parentRootDirectory.empty() ||
                parentDescriptor.rootVersion != parentRootVersion)
                return false;
            const auto candidate = root.ExportCandidate();
            const auto parentCandidate = parentRoot.ExportCandidate();
            artifacts.bkt = EncodeBKT(*root.BKTState(), candidate.bktWriterState.get());
            artifacts.routing = !forceFull && candidate.headRouting == parentCandidate.headRouting
                ? EncodeRoutingReference(candidate, parentRootVersion, parentRootDirectory + "/routing",
                                         parentDescriptor.routingHash)
                : EncodeRouting(candidate, parentRootVersion);
            artifacts.translation = !forceFull && candidate.translation == parentCandidate.translation
                ? EncodeComponentReference(parentRootDirectory + "/translation", parentDescriptor.translationHash)
                : EncodeTranslation(candidate.translation);
            artifacts.posting = !forceFull && SamePosting(candidate, parentCandidate)
                ? EncodeComponentReference(parentRootDirectory + "/posting", parentDescriptor.postingHash)
                : EncodePosting(candidate.postingMetadata, candidate.storageTransactionID,
                                candidate.storageArtifactHash);
            artifacts.blockDelta = forceFull
                ? EncodeBlockDelta(checkpoint, epoch)
                : EncodeBlockDeltaIncremental(checkpoint, epoch, parentCheckpoint,
                                              parentRootDirectory + "/block_delta",
                                              parentDescriptor.blockDeltaHash);
            artifacts.visibility = !forceFull && IsPrefix(parentCandidate.versionVisibility,
                                                           candidate.versionVisibility)
                ? EncodeVisibilityIncremental(candidate.versionVisibility, parentCandidate.versionVisibility.size(),
                                              candidate.metadataState.get(), parentRootDirectory + "/visibility",
                                              parentDescriptor.visibilityHash)
                : EncodeVisibility(candidate.versionVisibility, candidate.metadataState.get());
            descriptor = QueryRootManifest::Describe(root.TopologyVersion(), root.HeadGeneration(), artifacts,
                                                     parentRootVersion);
            return ValidateDescriptor(descriptor, artifacts) && ValidateBlockDeltaEncoding(artifacts.blockDelta);
        }

        // The append fast path needs only read access while comparing/encoding
        // changed routes.  CheckpointRouteView owns its immutable snapshot and
        // EncodeBlockDeltaIncremental copies bytes into artifacts before return.
        static bool EncodeIncremental(
            const QueryRootDirectory::Snapshot& root,
            const std::vector<BlockDeltaDirectory::CheckpointRouteView>& checkpoint,
            std::uint64_t epoch, std::uint64_t parentRootVersion,
            const QueryRootDirectory::Snapshot& parentRoot,
            const std::vector<BlockDeltaDirectory::CheckpointRouteView>& parentCheckpoint,
            const std::string& parentRootDirectory,
            const QueryRootManifest::Descriptor& parentDescriptor,
            bool forceFull, QueryRootManifest::Descriptor& descriptor,
            QueryRootManifest::Artifacts& artifacts,
            IncrementalEncodeMetrics* metrics = nullptr)
        {
            if (forceFull || !root.Valid() || root.BKTState() == nullptr || !root.BKTState()->Valid() ||
                root.TopologyVersion() == 0 || root.HeadGeneration() == 0 || !parentRoot.Valid() ||
                parentRoot.TopologyVersion() != parentRootVersion || parentRootDirectory.empty() ||
                parentDescriptor.rootVersion != parentRootVersion)
                return false;
            using CodecClock = std::chrono::steady_clock;
            const auto start = [metrics] { return metrics == nullptr ? CodecClock::time_point{} : CodecClock::now(); };
            const auto elapsed = [](CodecClock::time_point begin) {
                return begin == CodecClock::time_point{} ? 0ULL : static_cast<std::uint64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(CodecClock::now() - begin).count());
            };
            auto phase = start();
            const auto candidate = root.ExportCandidate(metrics == nullptr ? nullptr : &metrics->stagingExport);
            const auto parentCandidate = parentRoot.ExportCandidate(metrics == nullptr ? nullptr : &metrics->parentExport);
            if (metrics != nullptr) { metrics->preparationUs = elapsed(phase); metrics->preparationCalls = 1; }
            phase = start();
            artifacts.bkt = EncodeBKT(*root.BKTState(), candidate.bktWriterState.get());
            if (metrics != nullptr)
            {
                metrics->bktUs = elapsed(phase); metrics->bktCalls = 1;
                metrics->bktInputBytes = root.BKTState()->Directory().size() +
                    (candidate.bktWriterState == nullptr ? 0 : candidate.bktWriterState->Directory().size());
                metrics->bktOutputBytes = artifacts.bkt.size();
            }
            phase = start();
            const bool routingReused = candidate.headRouting == parentCandidate.headRouting;
            const bool translationReused = candidate.translation == parentCandidate.translation;
            const bool postingReused = SamePosting(candidate, parentCandidate);
            artifacts.routing = routingReused
                ? EncodeRoutingReference(candidate, parentRootVersion, parentRootDirectory + "/routing",
                                         parentDescriptor.routingHash)
                : EncodeRouting(candidate, parentRootVersion);
            artifacts.translation = translationReused
                ? EncodeComponentReference(parentRootDirectory + "/translation", parentDescriptor.translationHash)
                : EncodeTranslation(candidate.translation);
            artifacts.posting = postingReused
                ? EncodeComponentReference(parentRootDirectory + "/posting", parentDescriptor.postingHash)
                : EncodePosting(candidate.postingMetadata, candidate.storageTransactionID,
                                candidate.storageArtifactHash);
            if (metrics != nullptr)
            {
                metrics->otherComponentsUs = elapsed(phase); metrics->otherComponentsCalls = 3;
                metrics->otherInputElements = candidate.headRouting.size() + candidate.translation.size() +
                    candidate.postingMetadata.size();
                metrics->otherOutputBytes = artifacts.routing.size() + artifacts.translation.size() + artifacts.posting.size();
                metrics->routingReused = routingReused; metrics->translationReused = translationReused;
                metrics->postingReused = postingReused;
            }
            phase = start();
            artifacts.blockDelta = EncodeBlockDeltaIncremental(checkpoint, epoch, parentCheckpoint,
                                                                parentRootDirectory + "/block_delta",
                                                                parentDescriptor.blockDeltaHash);
            if (metrics != nullptr)
            {
                metrics->blockDeltaUs = elapsed(phase); metrics->blockDeltaCalls = 1;
                metrics->blockDeltaInputRoutes = checkpoint.size(); metrics->blockDeltaParentRoutes = parentCheckpoint.size();
                metrics->blockDeltaOutputBytes = artifacts.blockDelta.size(); metrics->blockDeltaIncremental = true;
            }
            phase = start();
            const bool visibilityIncremental = IsPrefix(parentCandidate.versionVisibility, candidate.versionVisibility);
            artifacts.visibility = visibilityIncremental
                ? EncodeVisibilityIncremental(candidate.versionVisibility, parentCandidate.versionVisibility.size(),
                                              candidate.metadataState.get(), parentRootDirectory + "/visibility",
                                              parentDescriptor.visibilityHash)
                : EncodeVisibility(candidate.versionVisibility, candidate.metadataState.get());
            if (metrics != nullptr)
            {
                metrics->visibilityUs = elapsed(phase); metrics->visibilityCalls = 1;
                metrics->visibilityInputElements = candidate.versionVisibility.size();
                metrics->visibilityParentElements = parentCandidate.versionVisibility.size();
                metrics->visibilityOutputBytes = artifacts.visibility.size();
                metrics->visibilityIncremental = visibilityIncremental;
            }
            phase = start();
            descriptor = QueryRootManifest::Describe(root.TopologyVersion(), root.HeadGeneration(), artifacts,
                                                     parentRootVersion);
            const bool valid = ValidateDescriptor(descriptor, artifacts) && ValidateBlockDeltaEncoding(artifacts.blockDelta);
            if (metrics != nullptr)
            {
                metrics->descriptorHashUs = elapsed(phase); metrics->descriptorHashCalls = 1;
                metrics->descriptorInputBytes = artifacts.bkt.size() + artifacts.routing.size() + artifacts.translation.size() +
                    artifacts.posting.size() + artifacts.blockDelta.size() + artifacts.visibility.size();
            }
            return valid;
        }

        // Codec-only variant of the append fast path.  Unlike the detached
        // Candidate overload above, its inputs retain their immutable RootState
        // snapshots and expose only the containers this encoder reads.  Keep the
        // detached overload as the reference/default contract for all other
        // callers.
        static bool EncodeIncrementalReadOnly(
            const QueryRootDirectory::Snapshot::CodecReadView& root,
            const std::vector<BlockDeltaDirectory::CheckpointRouteView>& checkpoint,
            std::uint64_t epoch, std::uint64_t parentRootVersion,
            const QueryRootDirectory::Snapshot::CodecReadView& parentRoot,
            const std::vector<BlockDeltaDirectory::CheckpointRouteView>& parentCheckpoint,
            const std::string& parentRootDirectory,
            const QueryRootManifest::Descriptor& parentDescriptor,
            bool forceFull, QueryRootManifest::Descriptor& descriptor,
            QueryRootManifest::Artifacts& artifacts,
            IncrementalEncodeMetrics* metrics = nullptr)
        {
            if (forceFull || !root.Valid() || root.BKTState() == nullptr || !root.BKTState()->Valid() ||
                root.TopologyVersion() == 0 || root.HeadGeneration() == 0 || !parentRoot.Valid() ||
                parentRoot.TopologyVersion() != parentRootVersion || parentRootDirectory.empty() ||
                parentDescriptor.rootVersion != parentRootVersion)
                return false;
            using CodecClock = std::chrono::steady_clock;
            const auto start = [metrics] { return metrics == nullptr ? CodecClock::time_point{} : CodecClock::now(); };
            const auto elapsed = [](CodecClock::time_point begin) {
                return begin == CodecClock::time_point{} ? 0ULL : static_cast<std::uint64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(CodecClock::now() - begin).count());
            };
            auto phase = start();
            // Views already own their snapshots; this records only their cheap
            // construction/retention cost, never treats preparation as zero.
            if (metrics != nullptr) { metrics->preparationUs = elapsed(phase); metrics->preparationCalls = 1; }
            phase = start();
            const auto writer = root.BKTWriter();
            artifacts.bkt = EncodeBKT(*root.BKTState(), writer.get());
            if (metrics != nullptr)
            {
                metrics->bktUs = elapsed(phase); metrics->bktCalls = 1;
                metrics->bktInputBytes = root.BKTState()->Directory().size() +
                    (writer == nullptr ? 0 : writer->Directory().size());
                metrics->bktOutputBytes = artifacts.bkt.size();
            }
            phase = start();
            const bool routingReused = root.Routing() == parentRoot.Routing();
            const bool translationReused = root.Translation() == parentRoot.Translation();
            const bool postingReused = SamePosting(root.Posting(), root.StorageTransactionID(), root.StorageArtifactHash(),
                                                   parentRoot.Posting(), parentRoot.StorageTransactionID(), parentRoot.StorageArtifactHash());
            artifacts.routing = routingReused
                ? EncodeRoutingReference(root.TopologyVersion(), root.HeadGeneration(), parentRootVersion,
                                         parentRootDirectory + "/routing", parentDescriptor.routingHash)
                : EncodeRouting(root.Routing(), root.TopologyVersion(), root.HeadGeneration(), parentRootVersion);
            artifacts.translation = translationReused
                ? EncodeComponentReference(parentRootDirectory + "/translation", parentDescriptor.translationHash)
                : EncodeTranslation(root.Translation());
            artifacts.posting = postingReused
                ? EncodeComponentReference(parentRootDirectory + "/posting", parentDescriptor.postingHash)
                : EncodePosting(root.Posting(), root.StorageTransactionID(), root.StorageArtifactHash());
            if (metrics != nullptr)
            {
                metrics->otherComponentsUs = elapsed(phase); metrics->otherComponentsCalls = 3;
                metrics->otherInputElements = root.Routing().size() + root.Translation().size() + root.Posting().size();
                metrics->otherOutputBytes = artifacts.routing.size() + artifacts.translation.size() + artifacts.posting.size();
                metrics->routingReused = routingReused; metrics->translationReused = translationReused;
                metrics->postingReused = postingReused;
            }
            phase = start();
            artifacts.blockDelta = EncodeBlockDeltaIncremental(checkpoint, epoch, parentCheckpoint,
                                                                parentRootDirectory + "/block_delta",
                                                                parentDescriptor.blockDeltaHash);
            if (metrics != nullptr)
            {
                metrics->blockDeltaUs = elapsed(phase); metrics->blockDeltaCalls = 1;
                metrics->blockDeltaInputRoutes = checkpoint.size(); metrics->blockDeltaParentRoutes = parentCheckpoint.size();
                metrics->blockDeltaOutputBytes = artifacts.blockDelta.size(); metrics->blockDeltaIncremental = true;
            }
            phase = start();
            const bool visibilityIncremental = IsPrefix(parentRoot.Visibility(), root.Visibility());
            const auto metadata = root.Metadata();
            artifacts.visibility = visibilityIncremental
                ? EncodeVisibilityIncremental(root.Visibility(), parentRoot.Visibility().size(), metadata.get(),
                                              parentRootDirectory + "/visibility", parentDescriptor.visibilityHash)
                : EncodeVisibility(root.Visibility(), metadata.get());
            if (metrics != nullptr)
            {
                metrics->visibilityUs = elapsed(phase); metrics->visibilityCalls = 1;
                metrics->visibilityInputElements = root.Visibility().size();
                metrics->visibilityParentElements = parentRoot.Visibility().size();
                metrics->visibilityOutputBytes = artifacts.visibility.size();
                metrics->visibilityIncremental = visibilityIncremental;
            }
            phase = start();
            descriptor = QueryRootManifest::Describe(root.TopologyVersion(), root.HeadGeneration(), artifacts,
                                                     parentRootVersion);
            const bool valid = ValidateDescriptor(descriptor, artifacts) && ValidateBlockDeltaEncoding(artifacts.blockDelta);
            if (metrics != nullptr)
            {
                metrics->descriptorHashUs = elapsed(phase); metrics->descriptorHashCalls = 1;
                metrics->descriptorInputBytes = artifacts.bkt.size() + artifacts.routing.size() + artifacts.translation.size() +
                    artifacts.posting.size() + artifacts.blockDelta.size() + artifacts.visibility.size();
            }
            return valid;
        }

        static bool Decode(const QueryRootManifest::Descriptor& descriptor, const QueryRootManifest::Artifacts& artifacts,
                           BlockDeltaDirectory& blockDelta, QueryRootDirectory::Candidate& candidate,
                           const std::string& relocatedIndexDirectory = {})
        {
            if (!ValidateDescriptor(descriptor, artifacts)) { std::cerr << "QueryRoot codec: descriptor mismatch\n"; return false; }
            std::uint64_t rootVersion = 0, parentVersion = 0, headGeneration = 0;
            if (!DecodeRouting(artifacts.routing, rootVersion, parentVersion, headGeneration, candidate.headRouting) ||
                rootVersion != descriptor.rootVersion || parentVersion != descriptor.parentRootVersion ||
                headGeneration != descriptor.bktGeneration ||
                !DecodeTranslation(artifacts.translation, candidate.translation) ||
                !DecodePosting(artifacts.posting, candidate.postingMetadata, candidate.storageTransactionID, candidate.storageArtifactHash))
                { std::cerr << "QueryRoot codec: component decode mismatch\n"; return false; }
            std::string metadataDirectory;
            std::uint64_t metadataHash = 0;
            if (!DecodeVisibility(artifacts.visibility, candidate.versionVisibility, metadataDirectory, metadataHash))
                { std::cerr << "QueryRoot codec: visibility decode mismatch\n"; return false; }
            if (!metadataDirectory.empty())
            {
                metadataDirectory = RelocatedArtifactDirectory(metadataDirectory, relocatedIndexDirectory,
                                                               "query_root_metadata");
                auto metadata = std::make_shared<MetadataState>();
                if (!metadata->Recover(metadataDirectory) || metadata->ArtifactHash() != metadataHash ||
                    metadata->Count() != static_cast<SizeType>(candidate.versionVisibility.size()))
                    return false;
                candidate.metadataState = std::move(metadata);
            }
            std::string bktDirectory, writerDirectory;
            std::uint64_t bktHash = 0, writerHash = 0;
            if (!DecodeBKT(artifacts.bkt, bktDirectory, bktHash, writerDirectory, writerHash)) { std::cerr << "QueryRoot codec: BKT reference decode failed\n"; return false; }
            const auto originalBktDirectory = bktDirectory;
            bktDirectory = RelocatedArtifactDirectory(bktDirectory, relocatedIndexDirectory, "query_root_bkt");
            if (!writerDirectory.empty())
            {
                writerDirectory = SameArtifactDirectory(writerDirectory, originalBktDirectory)
                    ? bktDirectory
                    : RelocatedArtifactDirectory(writerDirectory, relocatedIndexDirectory,
                                                 "query_root_bkt_writer");
            }
            auto bkt = std::make_shared<BKTQueryState>();
            if (!bkt->Recover(bktDirectory) || bkt->ArtifactHash() != bktHash) { std::cerr << "QueryRoot codec: BKT recovery/hash failed\n"; return false; }
            if (!writerDirectory.empty())
            {
                auto writer = std::make_shared<BKTWriterState>();
                if (writerHash == 0 || !writer->Recover(writerDirectory) || writer->ArtifactHash() != writerHash)
                    return false;
                candidate.bktWriterState = std::move(writer);
            }
            const auto writerSamples = candidate.bktWriterState == nullptr
                ? bkt->Evaluator()->GetNumSamples()
                : candidate.bktWriterState->Writer()->GetNumSamples();
            if (candidate.translation.size() != static_cast<size_t>(writerSamples)) return false;
            std::uint64_t epoch = 0;
            std::vector<BlockDeltaDirectory::CheckpointRoute> checkpoint;
            if (!DecodeBlockDelta(artifacts.blockDelta, epoch, checkpoint)) { std::cerr << "QueryRoot codec: block-delta decode failed\n"; return false; }
            if (!blockDelta.InstallCheckpoint(std::move(checkpoint))) { std::cerr << "QueryRoot codec: block-delta install failed\n"; return false; }
            candidate.topologyVersion = rootVersion;
            candidate.headGeneration = headGeneration;
            candidate.headIndex = bkt->Evaluator();
            candidate.bktQueryState = std::move(bkt);
            candidate.blockDelta = blockDelta.AcquireSnapshot();
            // Directory epochs are process-local publication counters. Checkpoint
            // restore creates a fresh root, so the persisted epoch is diagnostic
            // metadata rather than an ordering relation across processes.
            return candidate.blockDelta.Valid();
        }

        static bool ValidateDescriptor(const QueryRootManifest::Descriptor& descriptor,
                                       const QueryRootManifest::Artifacts& artifacts)
        {
            return descriptor == QueryRootManifest::Describe(descriptor.rootVersion, descriptor.bktGeneration, artifacts,
                                                             descriptor.parentRootVersion, descriptor.requestDecision);
        }

        static bool ValidateCandidate(const QueryRootManifest::Descriptor& descriptor,
                                      const QueryRootManifest::Artifacts& artifacts)
        {
            return ValidateCandidateImpl(descriptor, artifacts, nullptr, nullptr);
        }

        static bool ValidateCandidateTrustedBKT(const QueryRootManifest::Descriptor& descriptor,
                                                const QueryRootManifest::Artifacts& artifacts,
                                                const BKTQueryState* trustedBkt,
                                                const BKTWriterState* trustedWriter,
                                                const MetadataState* trustedMetadata)
        {
            return ValidateCandidateImpl(descriptor, artifacts, trustedBkt, trustedWriter, trustedMetadata);
        }

        // Authenticate every referenced component parent with bounded working memory.
        // This checks dependencies, not a second decoded copy of the candidate state.
        static bool ValidateReferencedParents(const QueryRootManifest::Artifacts& a)
        {
            const std::string* values[] = {&a.routing,&a.translation,&a.posting,&a.blockDelta,&a.visibility};
            struct ViewBuffer : std::streambuf {
                explicit ViewBuffer(const std::string& b) { auto p=const_cast<char*>(b.data());setg(p,p,p+b.size()); }
            };
            const auto u64=[](std::istream& in,std::uint64_t& v) {
                unsigned char b[8];if(!in.read(reinterpret_cast<char*>(b),8))return false;
                v=0;for(int i=0;i<8;++i)v|=std::uint64_t(b[i])<<(8*i);return true;
            };
            for (unsigned kind=0;kind<5;++kind)
            {
                ViewBuffer initial(*values[kind]);std::istream first(&initial);
                std::istream* input=&first;std::unique_ptr<std::ifstream> parentInput;
                std::unordered_set<std::string> visited;
                bool complete=false;
                for (size_t depth=0;depth<=1000000;++depth)
                {
                    unsigned char bytes[4];if(!input->read(reinterpret_cast<char*>(bytes),4))return false;
                    const auto encoding=std::uint32_t(bytes[0])|(std::uint32_t(bytes[1])<<8)|
                        (std::uint32_t(bytes[2])<<16)|(std::uint32_t(bytes[3])<<24);
                    if(encoding==kVersion){complete=true;break;}
                    if(encoding!=(kind==3?kBlockDeltaIncrementalVersion:kComponentReferenceVersion))return false;
                    std::uint64_t discard=0;
                    for(unsigned n=0;n<(kind==0?3:kind==3?1:0);++n)if(!u64(*input,discard))return false;
                    std::uint64_t size=0,expected=0;
                    if(!u64(*input,size)||size==0||size>1048576)return false;
                    std::string path(size,'\0');if(!input->read(path.data(),size)||!u64(*input,expected)||expected==0)return false;
                    const auto identity=std::filesystem::absolute(path).lexically_normal().string();
                    if(!visited.insert(identity).second)return false;
                    auto next=std::make_unique<std::ifstream>(path,std::ios::binary);if(!next->good())return false;
                    std::uint64_t hash=1469598103934665603ULL;char buffer[4096];
                    while(next->good()){
                        next->read(buffer,sizeof(buffer));
                        for(std::streamsize i=0;i<next->gcount();++i){hash^=static_cast<unsigned char>(buffer[i]);hash*=1099511628211ULL;}
                    }
                    if(!next->eof()||next->bad()||hash!=expected)return false;
                    next->clear();next->seekg(0);if(!next->good())return false;
                    parentInput=std::move(next);input=parentInput.get();
                }
                if(!complete)return false;
            }
            return true;
        }

        static bool ValidatePreparedCandidate(const QueryRootManifest::Descriptor& descriptor,
                                              const QueryRootManifest::Artifacts& persistedArtifacts,
                                              const QueryRootManifest::Descriptor& expectedDescriptor,
                                              const QueryRootManifest::Artifacts& expectedArtifacts,
                                              const QueryRootDirectory::Candidate& candidate)
        {
            const auto fail = [&](const char* reason) {
                std::cerr << "QUERY_ROOT_PREPARED_VALIDATE_FAIL reason=" << reason
                          << " root=" << descriptor.rootVersion
                          << " candidate_root=" << candidate.topologyVersion
                          << " descriptor_bkt=" << descriptor.bktGeneration
                          << " candidate_head=" << candidate.headGeneration
                          << " translation=" << candidate.translation.size()
                          << std::endl;
                return false;
            };
            if (!(descriptor == expectedDescriptor)) return fail("descriptor_mismatch");
            if (!(persistedArtifacts == expectedArtifacts)) return fail("artifact_bytes_mismatch");
            if (!ValidateDescriptor(descriptor, persistedArtifacts)) return fail("descriptor_hash_or_shape");
            if (descriptor.rootVersion != candidate.topologyVersion) return fail("root_version");
            if (descriptor.bktGeneration != candidate.headGeneration) return fail("bkt_generation");
            if (candidate.bktQueryState == nullptr) return fail("bkt_state_null");
            if (!candidate.bktQueryState->Valid()) return fail("bkt_state_invalid");
            if (!candidate.bktQueryState->ArtifactIdentityUnchanged()) return fail("bkt_identity_changed");
            if (!ValidateBlockDeltaEncoding(persistedArtifacts.blockDelta)) return fail("block_delta_encoding");
            if (!ValidateReferencedParents(persistedArtifacts)) return fail("referenced_parent_identity");
            const auto expectedSamples = candidate.bktWriterState == nullptr
                ? candidate.bktQueryState->Evaluator()->GetNumSamples()
                : candidate.bktWriterState->Writer()->GetNumSamples();
            if (candidate.bktWriterState != nullptr &&
                (!candidate.bktWriterState->Valid() ||
                 !candidate.bktWriterState->ArtifactIdentityUnchanged()))
                return fail("bkt_writer_identity");
            if (expectedSamples < 0) return fail("sample_count_negative");
            if (candidate.translation.size() != static_cast<size_t>(expectedSamples))
                return fail("translation_sample_count");
            if (candidate.metadataState == nullptr) return true;
            if (!candidate.metadataState->Valid()) return fail("metadata_invalid");
            if (candidate.metadataState->Count() != static_cast<SizeType>(candidate.versionVisibility.size()))
                return fail("metadata_visibility_count");
            if (!candidate.metadataState->ArtifactIdentityUnchanged()) return fail("metadata_identity_changed");
            return true;
        }

    private:
        static bool SameArtifactDirectory(const std::string& left, const std::string& right)
        {
            std::error_code error;
            const auto normalizedLeft = std::filesystem::absolute(left, error).lexically_normal();
            if (error) return left == right;
            const auto normalizedRight = std::filesystem::absolute(right, error).lexically_normal();
            return error ? left == right : normalizedLeft == normalizedRight;
        }

        static std::string RelocatedArtifactDirectory(const std::string& committedDirectory,
                                                      const std::string& indexDirectory,
                                                      const char* artifactFolder)
        {
            if (committedDirectory.empty() || indexDirectory.empty()) return committedDirectory;
            const auto generation = std::filesystem::path(committedDirectory).filename();
            if (generation.empty()) return committedDirectory;
            const auto local = std::filesystem::path(indexDirectory) / artifactFolder / generation;
            std::error_code error;
            if (!std::filesystem::is_directory(local, error) || error ||
                SameArtifactDirectory(committedDirectory, local.string()))
                return committedDirectory;
            return local.string();
        }

        static bool ValidateCandidateImpl(const QueryRootManifest::Descriptor& descriptor,
                                          const QueryRootManifest::Artifacts& artifacts,
                                          const BKTQueryState* trustedBkt,
                                          const BKTWriterState* trustedWriter,
                                          const MetadataState* trustedMetadata = nullptr)
        {
            if (!ValidateDescriptor(descriptor, artifacts)) return false;
            std::uint64_t root = 0, parent = 0, head = 0, bktHash = 0;
            std::unordered_map<SizeType, SizeType> routing;
            std::vector<std::uint64_t> translation;
            std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata> posting;
            std::uint64_t storageTransactionID = 0, storageArtifactHash = 0;
            std::vector<std::uint8_t> visibility;
            std::vector<BlockDeltaDirectory::CheckpointRoute> checkpoint;
            std::string directory, writerDirectory, metadataDirectory;
            std::uint64_t writerHash = 0, metadataHash = 0;
            Helper::ScopedLogMinimum quietArtifactLoad(Helper::LogLevel::LL_Error);
            if (!(DecodeRouting(artifacts.routing, root, parent, head, routing) && root == descriptor.rootVersion &&
                   parent == descriptor.parentRootVersion && head == descriptor.bktGeneration &&
                   DecodeTranslation(artifacts.translation, translation) &&
                   DecodePosting(artifacts.posting, posting, storageTransactionID, storageArtifactHash) &&
                   DecodeVisibility(artifacts.visibility, visibility, metadataDirectory, metadataHash) &&
                   ValidateBlockDeltaEncoding(artifacts.blockDelta) &&
                   DecodeBKT(artifacts.bkt, directory, bktHash, writerDirectory, writerHash)))
                return false;
            SizeType expectedSamples = -1;
            BKTQueryState recoveredBkt;
            if (trustedBkt != nullptr && trustedBkt->Valid() && trustedBkt->Directory() == directory &&
                trustedBkt->ArtifactHash() == bktHash && trustedBkt->ArtifactIdentityUnchanged())
                expectedSamples = trustedBkt->Evaluator()->GetNumSamples();
            else if (recoveredBkt.Recover(directory) && recoveredBkt.ArtifactHash() == bktHash)
                expectedSamples = recoveredBkt.Evaluator()->GetNumSamples();
            else
                return false;
            if (!writerDirectory.empty() && (writerDirectory != directory || writerHash != bktHash))
            {
                if (trustedWriter != nullptr && trustedWriter->Valid() &&
                    trustedWriter->Directory() == writerDirectory &&
                    trustedWriter->ArtifactHash() == writerHash &&
                    trustedWriter->ArtifactIdentityUnchanged())
                    expectedSamples = trustedWriter->Writer()->GetNumSamples();
                else
                {
                    BKTWriterState writer;
                    if (writerHash == 0 || !writer.Recover(writerDirectory) || writer.ArtifactHash() != writerHash)
                        return false;
                    expectedSamples = writer.Writer()->GetNumSamples();
                }
            }
            else if (!writerDirectory.empty() && writerHash == 0)
            {
                return false;
            }
            if (expectedSamples < 0 || translation.size() != static_cast<size_t>(expectedSamples)) return false;
            if (metadataDirectory.empty()) return metadataHash == 0;
            if (trustedMetadata != nullptr && trustedMetadata->Valid() &&
                trustedMetadata->Directory() == metadataDirectory &&
                trustedMetadata->ArtifactHash() == metadataHash &&
                trustedMetadata->Count() == static_cast<SizeType>(visibility.size()) &&
                trustedMetadata->ArtifactIdentityUnchanged())
                return true;
            MetadataState metadata;
            return metadataHash != 0 && metadata.Recover(metadataDirectory) &&
                   metadata.ArtifactHash() == metadataHash &&
                   metadata.Count() == static_cast<SizeType>(visibility.size());
        }

    public:
        static bool DecodeArtifactReferences(const QueryRootManifest::Artifacts& artifacts,
                                             ArtifactReferences& references)
        {
            std::uint64_t bktHash = 0, writerHash = 0, metadataHash = 0;
            std::vector<std::uint8_t> visibility;
            return DecodeBKT(artifacts.bkt, references.bktDirectory, bktHash,
                             references.bktWriterDirectory, writerHash) &&
                   DecodeVisibility(artifacts.visibility, visibility,
                                    references.metadataDirectory, metadataHash) &&
                   !references.bktDirectory.empty() && bktHash != 0;
        }

    private:
        static constexpr std::uint32_t kVersion = 1;
        static constexpr std::uint32_t kBlockDeltaIncrementalVersion = 2;
        static constexpr std::uint32_t kComponentReferenceVersion = 2;
        static void U32(std::string& out, std::uint32_t value)
        {
            for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>(value >> (i * 8)));
        }
        static void U64(std::string& out, std::uint64_t value)
        {
            for (int i = 0; i < 8; ++i) out.push_back(static_cast<char>(value >> (i * 8)));
        }
        static bool ReadU32(const std::string& in, size_t& at, std::uint32_t& value)
        {
            if (at + 4 > in.size()) return false;
            value = 0;
            for (int i = 0; i < 4; ++i) value |= static_cast<std::uint32_t>(static_cast<unsigned char>(in[at++])) << (i * 8);
            return true;
        }
        static bool ReadU64(const std::string& in, size_t& at, std::uint64_t& value)
        {
            if (at + 8 > in.size()) return false;
            value = 0;
            for (int i = 0; i < 8; ++i) value |= static_cast<std::uint64_t>(static_cast<unsigned char>(in[at++])) << (i * 8);
            return true;
        }
        static void Bytes(std::string& out, const std::string& value)
        {
            U64(out, value.size()); out += value;
        }
        static bool ReadBytes(const std::string& in, size_t& at, std::string& value)
        {
            std::uint64_t bytes = 0;
            if (!ReadU64(in, at, bytes) || bytes > in.size() - at) return false;
            value.assign(in.data() + at, static_cast<size_t>(bytes)); at += static_cast<size_t>(bytes); return true;
        }
        static bool Header(const std::string& in, size_t& at)
        {
            std::uint32_t version = 0; return ReadU32(in, at, version) && version == kVersion;
        }
        static bool ReadAuthenticatedParent(const std::string& path, std::uint64_t hash,
                                            std::string& bytes)
        {
            if (path.empty() || hash == 0) return false;
            std::ifstream input(path, std::ios::binary);
            if (!input.good()) return false;
            bytes.assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
            return !input.bad() && QueryRootManifest::Hash(bytes) == hash;
        }
        static std::string EncodeComponentReference(const std::string& parentPath,
                                                    std::uint64_t parentHash)
        {
            if (parentPath.empty() || parentHash == 0) return {};
            std::string out;
            U32(out, kComponentReferenceVersion);
            Bytes(out, parentPath);
            U64(out, parentHash);
            return out;
        }
        static bool DecodeComponentReference(const std::string& in, std::string& parentPath,
                                             std::uint64_t& parentHash)
        {
            size_t at = 0;
            std::uint32_t version = 0;
            return ReadU32(in, at, version) && version == kComponentReferenceVersion &&
                   ReadBytes(in, at, parentPath) && !parentPath.empty() &&
                   ReadU64(in, at, parentHash) && parentHash != 0 && at == in.size();
        }
        static bool SamePosting(const QueryRootDirectory::Candidate& left,
                                const QueryRootDirectory::Candidate& right)
        {
            return SamePosting(left.postingMetadata, left.storageTransactionID, left.storageArtifactHash,
                               right.postingMetadata, right.storageTransactionID, right.storageArtifactHash);
        }
        static bool SamePosting(const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>& left,
                                std::uint64_t leftTransactionID, std::uint64_t leftArtifactHash,
                                const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>& right,
                                std::uint64_t rightTransactionID, std::uint64_t rightArtifactHash)
        {
            if (leftTransactionID != rightTransactionID || leftArtifactHash != rightArtifactHash ||
                left.size() != right.size())
                return false;
            for (const auto& entry : left)
            {
                const auto found = right.find(entry.first);
                if (found == right.end() ||
                    found->second.physicalBaseKey != entry.second.physicalBaseKey ||
                    found->second.vectorCount != entry.second.vectorCount ||
                    found->second.checksum != entry.second.checksum)
                    return false;
            }
            return true;
        }
        static bool IsPrefix(const std::vector<std::uint8_t>& prefix,
                             const std::vector<std::uint8_t>& values)
        {
            return prefix.size() <= values.size() &&
                   std::equal(prefix.begin(), prefix.end(), values.begin());
        }
        static std::string EncodeBKT(const BKTQueryState& state, const BKTWriterState* writer)
        {
            std::string out; U32(out, kVersion); Bytes(out, state.Directory()); U64(out, state.ArtifactHash());
            Bytes(out, writer == nullptr ? std::string() : writer->Directory()); U64(out, writer == nullptr ? 0 : writer->ArtifactHash()); return out;
        }
        static bool DecodeBKT(const std::string& in, std::string& directory, std::uint64_t& hash,
                              std::string& writerDirectory, std::uint64_t& writerHash)
        {
            size_t at = 0;
            if (!Header(in, at) || !ReadBytes(in, at, directory) || !ReadU64(in, at, hash)) return false;
            writerDirectory.clear(); writerHash = 0;
            if (at == in.size()) return true;
            return ReadBytes(in, at, writerDirectory) && ReadU64(in, at, writerHash) && at == in.size() &&
                   ((writerDirectory.empty()) == (writerHash == 0));
        }
        static std::string EncodeRouting(const QueryRootDirectory::Candidate& root, std::uint64_t parent)
        {
            return EncodeRouting(root.headRouting, root.topologyVersion, root.headGeneration, parent);
        }
        static std::string EncodeRouting(const std::unordered_map<SizeType, SizeType>& routing,
                                         std::uint64_t topologyVersion, std::uint64_t headGeneration,
                                         std::uint64_t parent)
        {
            std::vector<std::pair<SizeType, SizeType>> entries(routing.begin(), routing.end());
            std::sort(entries.begin(), entries.end());
            std::string out; U32(out, kVersion); U64(out, topologyVersion); U64(out, parent); U64(out, headGeneration); U64(out, entries.size());
            for (const auto& entry : entries) { U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(entry.first))); U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(entry.second))); }
            return out;
        }
        static std::string EncodeRoutingReference(const QueryRootDirectory::Candidate& root,
                                                  std::uint64_t parent,
                                                  const std::string& parentPath,
                                                  std::uint64_t parentHash)
        {
            return EncodeRoutingReference(root.topologyVersion, root.headGeneration, parent, parentPath, parentHash);
        }
        static std::string EncodeRoutingReference(std::uint64_t topologyVersion, std::uint64_t headGeneration,
                                                  std::uint64_t parent, const std::string& parentPath,
                                                  std::uint64_t parentHash)
        {
            if (parentPath.empty() || parentHash == 0) return {};
            std::string out;
            U32(out, kComponentReferenceVersion);
            U64(out, topologyVersion);
            U64(out, parent);
            U64(out, headGeneration);
            Bytes(out, parentPath);
            U64(out, parentHash);
            return out;
        }
        static bool DecodeRouting(const std::string& in, std::uint64_t& version, std::uint64_t& parent, std::uint64_t& head,
                                  std::unordered_map<SizeType, SizeType>& routes)
        {
            std::string current = in;
            bool hasOuter = false;
            for (size_t depth = 0; depth <= 1000000; ++depth)
            {
                size_t at = 0;
                std::uint32_t encoding = 0;
                if (!ReadU32(current, at, encoding)) return false;
                if (encoding == kVersion)
                {
                    std::uint64_t decodedVersion = 0, decodedParent = 0, decodedHead = 0, count = 0;
                    if (!ReadU64(current, at, decodedVersion) || !ReadU64(current, at, decodedParent) ||
                        !ReadU64(current, at, decodedHead) || !ReadU64(current, at, count) ||
                        count > (current.size() - at) / 16)
                        return false;
                    routes.clear();
                    for (std::uint64_t index = 0; index < count; ++index)
                    {
                        std::uint64_t from = 0, to = 0;
                        if (!ReadU64(current, at, from) || !ReadU64(current, at, to) ||
                            !routes.emplace(static_cast<SizeType>(static_cast<std::int64_t>(from)),
                                            static_cast<SizeType>(static_cast<std::int64_t>(to))).second)
                            return false;
                    }
                    if (at != current.size()) return false;
                    if (!hasOuter)
                    {
                        version = decodedVersion;
                        parent = decodedParent;
                        head = decodedHead;
                    }
                    return true;
                }
                if (encoding != kComponentReferenceVersion) return false;
                std::uint64_t layerVersion = 0, layerParent = 0, layerHead = 0, parentHash = 0;
                std::string parentPath;
                if (!ReadU64(current, at, layerVersion) || !ReadU64(current, at, layerParent) ||
                    !ReadU64(current, at, layerHead) || !ReadBytes(current, at, parentPath) ||
                    parentPath.empty() || !ReadU64(current, at, parentHash) || parentHash == 0 ||
                    at != current.size())
                    return false;
                if (!hasOuter)
                {
                    version = layerVersion;
                    parent = layerParent;
                    head = layerHead;
                    hasOuter = true;
                }
                if (!ReadAuthenticatedParent(parentPath, parentHash, current)) return false;
            }
            return false;
        }
        static std::string EncodeTranslation(const std::vector<std::uint64_t>& values)
        {
            std::string out; U32(out, kVersion); U64(out, values.size()); for (auto value : values) U64(out, value); return out;
        }
        static bool DecodeTranslation(const std::string& in, std::vector<std::uint64_t>& values)
        {
            std::string current = in;
            for (size_t depth = 0; depth <= 1000000; ++depth)
            {
                size_t at = 0;
                std::uint32_t encoding = 0;
                if (!ReadU32(current, at, encoding)) return false;
                if (encoding == kVersion)
                {
                    std::uint64_t count = 0;
                    if (!ReadU64(current, at, count) || count > (current.size() - at) / 8) return false;
                    values.clear();
                    values.reserve(static_cast<size_t>(count));
                    for (std::uint64_t index = 0, value = 0; index < count; ++index)
                    {
                        if (!ReadU64(current, at, value)) return false;
                        values.push_back(value);
                    }
                    return at == current.size();
                }
                std::string parentPath;
                std::uint64_t parentHash = 0;
                if (encoding != kComponentReferenceVersion ||
                    !DecodeComponentReference(current, parentPath, parentHash) ||
                    !ReadAuthenticatedParent(parentPath, parentHash, current))
                    return false;
            }
            return false;
        }
        static std::string EncodePosting(const std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>& values,
                                         std::uint64_t storageTransactionID, std::uint64_t storageArtifactHash)
        {
            std::vector<std::pair<SizeType, QueryRootDirectory::PostingMetadata>> entries(values.begin(), values.end());
            std::sort(entries.begin(), entries.end(), [](const auto& left, const auto& right) { return left.first < right.first; });
            std::string out; U32(out, kVersion); U64(out, entries.size());
            for (const auto& entry : entries) { U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(entry.first))); U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(entry.second.physicalBaseKey))); U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(entry.second.vectorCount))); out.push_back(static_cast<char>(entry.second.checksum)); }
            U64(out, storageTransactionID); U64(out, storageArtifactHash);
            return out;
        }
        static bool DecodePosting(const std::string& in, std::unordered_map<SizeType, QueryRootDirectory::PostingMetadata>& values,
                                  std::uint64_t& storageTransactionID, std::uint64_t& storageArtifactHash)
        {
            std::string current = in;
            for (size_t depth = 0; depth <= 1000000; ++depth)
            {
                size_t at = 0;
                std::uint32_t encoding = 0;
                if (!ReadU32(current, at, encoding)) return false;
                if (encoding == kVersion)
                {
                    std::uint64_t count = 0;
                    if (!ReadU64(current, at, count) || count > (current.size() - at) / 25) return false;
                    values.clear();
                    for (std::uint64_t index = 0; index < count; ++index)
                    {
                        std::uint64_t route = 0, base = 0, vectors = 0;
                        if (!ReadU64(current, at, route) || !ReadU64(current, at, base) ||
                            !ReadU64(current, at, vectors) || at == current.size())
                            return false;
                        QueryRootDirectory::PostingMetadata metadata{
                            static_cast<SizeType>(static_cast<std::int64_t>(base)),
                            static_cast<SizeType>(static_cast<std::int64_t>(vectors)),
                            static_cast<std::uint8_t>(current[at++])};
                        if (!values.emplace(static_cast<SizeType>(static_cast<std::int64_t>(route)),
                                            metadata).second)
                            return false;
                    }
                    storageTransactionID = storageArtifactHash = 0;
                    // v1 candidates written before split storage support have no tail.
                    if (at == current.size()) return true;
                    return ReadU64(current, at, storageTransactionID) &&
                           ReadU64(current, at, storageArtifactHash) && at == current.size() &&
                           ((storageTransactionID == 0) == (storageArtifactHash == 0));
                }
                std::string parentPath;
                std::uint64_t parentHash = 0;
                if (encoding != kComponentReferenceVersion ||
                    !DecodeComponentReference(current, parentPath, parentHash) ||
                    !ReadAuthenticatedParent(parentPath, parentHash, current))
                    return false;
            }
            return false;
        }
        static std::string EncodeVisibility(const std::vector<std::uint8_t>& values, const MetadataState* metadata)
        {
            std::string out; U32(out, kVersion); U64(out, values.size());
            out.append(reinterpret_cast<const char*>(values.data()), values.size());
            Bytes(out, metadata == nullptr ? std::string() : metadata->Directory());
            U64(out, metadata == nullptr ? 0 : metadata->ArtifactHash());
            return out;
        }
        static std::string EncodeVisibilityIncremental(const std::vector<std::uint8_t>& values,
                                                       size_t parentCount,
                                                       const MetadataState* metadata,
                                                       const std::string& parentPath,
                                                       std::uint64_t parentHash)
        {
            if (parentCount > values.size() || parentPath.empty() || parentHash == 0) return {};
            std::string out;
            U32(out, kComponentReferenceVersion);
            Bytes(out, parentPath);
            U64(out, parentHash);
            U64(out, parentCount);
            U64(out, values.size() - parentCount);
            if (values.size() > parentCount) {
                out.append(reinterpret_cast<const char*>(values.data() + parentCount),
                           values.size() - parentCount);
            }
            Bytes(out, metadata == nullptr ? std::string() : metadata->Directory());
            U64(out, metadata == nullptr ? 0 : metadata->ArtifactHash());
            return out;
        }
        static bool DecodeVisibility(const std::string& in, std::vector<std::uint8_t>& values,
                                     std::string& metadataDirectory, std::uint64_t& metadataHash)
        {
            struct Layer
            {
                size_t parentCount = 0;
                std::vector<std::uint8_t> suffix;
            };
            std::vector<Layer> layers;
            std::string current = in;
            bool hasOuterMetadata = false;
            std::string outerMetadataDirectory;
            std::uint64_t outerMetadataHash = 0;
            for (size_t depth = 0; depth <= 1000000; ++depth)
            {
                size_t at = 0;
                std::uint32_t encoding = 0;
                if (!ReadU32(current, at, encoding)) return false;
                if (encoding == kVersion)
                {
                    std::uint64_t count = 0;
                    if (!ReadU64(current, at, count) || count > current.size() - at) return false;
                    values.assign(current.begin() + static_cast<std::ptrdiff_t>(at),
                                  current.begin() + static_cast<std::ptrdiff_t>(at + count));
                    at += static_cast<size_t>(count);
                    metadataDirectory.clear();
                    metadataHash = 0;
                    if (at != current.size() &&
                        (!ReadBytes(current, at, metadataDirectory) ||
                         !ReadU64(current, at, metadataHash) || at != current.size() ||
                         ((metadataDirectory.empty()) != (metadataHash == 0))))
                        return false;
                    for (auto layer = layers.rbegin(); layer != layers.rend(); ++layer)
                    {
                        if (values.size() != layer->parentCount) {
                            const char* d = std::getenv("SPTAG_GATE34D_LOAD_DIAGNOSTICS");
                            if (d && std::strcmp(d, "1") == 0) { std::fprintf(stderr, "GATE34D_VIS_FAIL branch_id=visibility_parent_count expected=%zu actual=%zu layers=%zu\n", layer->parentCount, values.size(), layers.size()); std::fflush(stderr); }
                            return false;
                        }
                        values.insert(values.end(), layer->suffix.begin(), layer->suffix.end());
                    }
                    if (hasOuterMetadata)
                    {
                        metadataDirectory = std::move(outerMetadataDirectory);
                        metadataHash = outerMetadataHash;
                    }
                    return true;
                }
                if (encoding != kComponentReferenceVersion) return false;
                std::string parentPath, layerMetadataDirectory;
                std::uint64_t parentHash = 0, parentCount = 0, suffixCount = 0, layerMetadataHash = 0;
                if (!ReadBytes(current, at, parentPath) || parentPath.empty() ||
                    !ReadU64(current, at, parentHash) || parentHash == 0 ||
                    !ReadU64(current, at, parentCount) || !ReadU64(current, at, suffixCount) ||
                    suffixCount > current.size() - at)
                    return false;
                Layer layer;
                layer.parentCount = static_cast<size_t>(parentCount);
                layer.suffix.assign(current.begin() + static_cast<std::ptrdiff_t>(at),
                                    current.begin() + static_cast<std::ptrdiff_t>(at + suffixCount));
                at += static_cast<size_t>(suffixCount);
                if (!ReadBytes(current, at, layerMetadataDirectory) ||
                    !ReadU64(current, at, layerMetadataHash) || at != current.size() ||
                    ((layerMetadataDirectory.empty()) != (layerMetadataHash == 0)))
                    return false;
                if (!hasOuterMetadata)
                {
                    outerMetadataDirectory = std::move(layerMetadataDirectory);
                    outerMetadataHash = layerMetadataHash;
                    hasOuterMetadata = true;
                }
                layers.emplace_back(std::move(layer));
                if (!ReadAuthenticatedParent(parentPath, parentHash, current)) return false;
            }
            return false;
        }
        static std::string EncodeBlockDelta(const std::vector<BlockDeltaDirectory::CheckpointRoute>& routes, std::uint64_t epoch)
        {
            // Sort a non-owning permutation; routes and their payloads remain alive
            // for this synchronous call. Preserve std::sort and byte order.
            std::vector<const BlockDeltaDirectory::CheckpointRoute*> sorted;
            sorted.reserve(routes.size());
            for (const auto& route : routes) sorted.push_back(&route);
            std::sort(sorted.begin(), sorted.end(), [](const auto* a, const auto* b) { return a->routeID < b->routeID; });
            std::string out; U32(out, kVersion); U64(out, epoch); U64(out, sorted.size());
            for (const auto* routePtr : sorted) { const auto& route = *routePtr; U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(route.routeID))); U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(route.baseKey))); U64(out, route.deltaRecords.size()); for (const auto& record : route.deltaRecords) { U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(record.vectorID))); Bytes(out, record.payload); } }
            return out;
        }

        static bool SameRecord(const BlockDeltaDirectory::Record& left,
                               const BlockDeltaDirectory::Record& right)
        {
            return left.vectorID == right.vectorID && left.payload == right.payload;
        }

        static void EncodeCheckpointRecords(std::string& out,
                                            const std::vector<BlockDeltaDirectory::Record>& records,
                                            size_t begin = 0)
        {
            U64(out, records.size() - begin);
            for (size_t index = begin; index < records.size(); ++index)
            {
                U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(records[index].vectorID)));
                Bytes(out, records[index].payload);
            }
        }

        static const std::vector<BlockDeltaDirectory::Record>& CheckpointRecords(
            const BlockDeltaDirectory::CheckpointRoute& route)
        {
            return route.deltaRecords;
        }

        static const std::vector<BlockDeltaDirectory::Record>& CheckpointRecords(
            const BlockDeltaDirectory::CheckpointRouteView& route)
        {
            return route.DeltaRecords();
        }

        static bool CheckpointRouteValid(const BlockDeltaDirectory::CheckpointRoute& route)
        {
            return route.routeID >= 0 && route.baseKey >= 0;
        }

        static bool CheckpointRouteValid(const BlockDeltaDirectory::CheckpointRouteView& route)
        {
            return route.Valid();
        }

        template <typename Route>
        static std::string EncodeBlockDeltaIncrementalImpl(
            const std::vector<Route>& routes, std::uint64_t epoch,
            const std::vector<Route>& parentRoutes,
            const std::string& parentPath, std::uint64_t parentHash)
        {
            if (parentPath.empty() || parentHash == 0) return {};
            std::map<SizeType, const Route*> parent;
            std::map<SizeType, const Route*> current;
            for (const auto& route : parentRoutes)
                if (!CheckpointRouteValid(route) || !parent.emplace(route.routeID, &route).second) return {};
            for (const auto& route : routes)
                if (!CheckpointRouteValid(route) || !current.emplace(route.routeID, &route).second) return {};

            struct Change
            {
                std::uint8_t operation;
                const Route* route;
                size_t parentRecords;
            };
            std::vector<Change> changes;
            for (const auto& entry : parent)
                if (current.find(entry.first) == current.end()) changes.push_back({0, entry.second, 0});
            for (const auto& entry : current)
            {
                const auto found = parent.find(entry.first);
                if (found == parent.end() || found->second->baseKey != entry.second->baseKey)
                {
                    changes.push_back({1, entry.second, 0});
                    continue;
                }
                const auto& before = CheckpointRecords(*found->second);
                const auto& after = CheckpointRecords(*entry.second);
                const bool prefix = before.size() <= after.size() &&
                    std::equal(before.begin(), before.end(), after.begin(), SameRecord);
                if (!prefix) changes.push_back({1, entry.second, 0});
                else if (before.size() != after.size()) changes.push_back({2, entry.second, before.size()});
            }

            std::string out;
            U32(out, kBlockDeltaIncrementalVersion);
            U64(out, epoch);
            Bytes(out, parentPath);
            U64(out, parentHash);
            U64(out, changes.size());
            for (const auto& change : changes)
            {
                out.push_back(static_cast<char>(change.operation));
                U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(change.route->routeID)));
                if (change.operation == 0) continue;
                U64(out, static_cast<std::uint64_t>(static_cast<std::int64_t>(change.route->baseKey)));
                U64(out, change.parentRecords);
                EncodeCheckpointRecords(out, CheckpointRecords(*change.route),
                                        change.operation == 2 ? change.parentRecords : 0);
            }
            return out;
        }

        static std::string EncodeBlockDeltaIncremental(
            const std::vector<BlockDeltaDirectory::CheckpointRoute>& routes, std::uint64_t epoch,
            const std::vector<BlockDeltaDirectory::CheckpointRoute>& parentRoutes,
            const std::string& parentPath, std::uint64_t parentHash)
        {
            return EncodeBlockDeltaIncrementalImpl(routes, epoch, parentRoutes, parentPath, parentHash);
        }

        static std::string EncodeBlockDeltaIncremental(
            const std::vector<BlockDeltaDirectory::CheckpointRouteView>& routes, std::uint64_t epoch,
            const std::vector<BlockDeltaDirectory::CheckpointRouteView>& parentRoutes,
            const std::string& parentPath, std::uint64_t parentHash)
        {
            return EncodeBlockDeltaIncrementalImpl(routes, epoch, parentRoutes, parentPath, parentHash);
        }

        struct BlockDeltaChange
        {
            std::uint8_t operation = 0;
            SizeType routeID = -1;
            SizeType baseKey = -1;
            size_t parentRecords = 0;
            std::vector<BlockDeltaDirectory::Record> records;
        };

        static bool ReadCheckpointRecords(const std::string& in, size_t& at,
                                          std::vector<BlockDeltaDirectory::Record>& records)
        {
            std::uint64_t count = 0;
            if (!ReadU64(in, at, count) || count > (in.size() - at) / 16) return false;
            records.clear();
            records.reserve(static_cast<size_t>(count));
            for (std::uint64_t index = 0; index < count; ++index)
            {
                std::uint64_t id = 0;
                BlockDeltaDirectory::Record record;
                if (!ReadU64(in, at, id) || !ReadBytes(in, at, record.payload)) return false;
                record.vectorID = static_cast<SizeType>(static_cast<std::int64_t>(id));
                records.emplace_back(std::move(record));
            }
            return true;
        }

        static bool DecodeBlockDeltaIncremental(const std::string& in, std::uint64_t& epoch,
                                                std::string& parentPath, std::uint64_t& parentHash,
                                                std::vector<BlockDeltaChange>& changes)
        {
            size_t at = 0;
            std::uint32_t version = 0;
            std::uint64_t count = 0;
            if (!ReadU32(in, at, version) || version != kBlockDeltaIncrementalVersion ||
                !ReadU64(in, at, epoch) || !ReadBytes(in, at, parentPath) || parentPath.empty() ||
                !ReadU64(in, at, parentHash) || parentHash == 0 || !ReadU64(in, at, count) ||
                count > (in.size() - at) / 9)
                return false;
            changes.clear();
            std::unordered_set<SizeType> changedRoutes;
            for (std::uint64_t index = 0; index < count; ++index)
            {
                if (at == in.size()) return false;
                BlockDeltaChange change;
                change.operation = static_cast<std::uint8_t>(in[at++]);
                std::uint64_t route = 0;
                if (change.operation > 2 || !ReadU64(in, at, route)) return false;
                change.routeID = static_cast<SizeType>(static_cast<std::int64_t>(route));
                if (!changedRoutes.emplace(change.routeID).second) return false;
                if (change.operation != 0)
                {
                    std::uint64_t base = 0, parentRecords = 0;
                    if (!ReadU64(in, at, base) || !ReadU64(in, at, parentRecords) ||
                        !ReadCheckpointRecords(in, at, change.records)) return false;
                    change.baseKey = static_cast<SizeType>(static_cast<std::int64_t>(base));
                    change.parentRecords = static_cast<size_t>(parentRecords);
                    if ((change.operation == 1 && change.parentRecords != 0) ||
                        (change.operation == 2 && change.records.empty())) return false;
                }
                changes.emplace_back(std::move(change));
            }
            return at == in.size();
        }

        static bool ValidateBlockDeltaEncoding(const std::string& in)
        {
            size_t at = 0;
            std::uint32_t version = 0;
            if (!ReadU32(in, at, version)) return false;
            if (version == kVersion)
            {
                std::uint64_t epoch = 0;
                std::vector<BlockDeltaDirectory::CheckpointRoute> routes;
                return DecodeBlockDeltaFull(in, epoch, routes);
            }
            std::uint64_t epoch = 0, parentHash = 0;
            std::string parentPath;
            std::vector<BlockDeltaChange> changes;
            return DecodeBlockDeltaIncremental(in, epoch, parentPath, parentHash, changes);
        }

        static bool DecodeBlockDeltaFull(const std::string& in, std::uint64_t& epoch,
                                         std::vector<BlockDeltaDirectory::CheckpointRoute>& routes)
        {
            size_t at = 0; std::uint64_t count = 0;
            if (!Header(in, at) || !ReadU64(in, at, epoch) || !ReadU64(in, at, count) || count > in.size() / 24) return false;
            routes.clear();
            std::unordered_set<SizeType> routeIDs;
            for (std::uint64_t i = 0; i < count; ++i)
            {
                std::uint64_t route = 0, base = 0;
                BlockDeltaDirectory::CheckpointRoute checkpoint;
                if (!ReadU64(in, at, route) || !ReadU64(in, at, base) ||
                    !ReadCheckpointRecords(in, at, checkpoint.deltaRecords)) return false;
                checkpoint.routeID = static_cast<SizeType>(static_cast<std::int64_t>(route));
                checkpoint.baseKey = static_cast<SizeType>(static_cast<std::int64_t>(base));
                if (!routeIDs.emplace(checkpoint.routeID).second) return false;
                routes.emplace_back(std::move(checkpoint));
            }
            return at == in.size();
        }

        static bool DecodeBlockDelta(const std::string& in, std::uint64_t& epoch, std::vector<BlockDeltaDirectory::CheckpointRoute>& routes)
        {
            std::vector<std::vector<BlockDeltaChange>> chain;
            std::string current = in;
            std::uint64_t outerEpoch = 0;
            bool hasOuterEpoch = false;
            for (size_t depth = 0; ; ++depth)
            {
                if (depth > 1000000) return false;
                size_t at = 0;
                std::uint32_t version = 0;
                if (!ReadU32(current, at, version)) return false;
                if (version == kVersion)
                {
                    std::uint64_t anchorEpoch = 0;
                    if (!DecodeBlockDeltaFull(current, anchorEpoch, routes)) return false;
                    epoch = hasOuterEpoch ? outerEpoch : anchorEpoch;
                    break;
                }
                std::string parentPath;
                std::uint64_t parentHash = 0;
                std::vector<BlockDeltaChange> changes;
                std::uint64_t layerEpoch = 0;
                if (!DecodeBlockDeltaIncremental(current, layerEpoch, parentPath, parentHash, changes)) return false;
                if (!hasOuterEpoch)
                {
                    outerEpoch = layerEpoch;
                    hasOuterEpoch = true;
                }
                chain.emplace_back(std::move(changes));
                std::ifstream parent(parentPath, std::ios::binary);
                if (!parent.good()) return false;
                current.assign(std::istreambuf_iterator<char>(parent), std::istreambuf_iterator<char>());
                if (parent.bad() || QueryRootManifest::Hash(current) != parentHash) return false;
            }
            std::map<SizeType, BlockDeltaDirectory::CheckpointRoute> state;
            for (auto& route : routes)
                if (!state.emplace(route.routeID, std::move(route)).second) return false;
            for (auto layer = chain.rbegin(); layer != chain.rend(); ++layer)
            {
                for (auto& change : *layer)
                {
                    auto found = state.find(change.routeID);
                    if (change.operation == 0)
                    {
                        if (found == state.end()) return false;
                        state.erase(found);
                    }
                    else if (change.operation == 1)
                    {
                        BlockDeltaDirectory::CheckpointRoute replacement;
                        replacement.routeID = change.routeID;
                        replacement.baseKey = change.baseKey;
                        replacement.deltaRecords = std::move(change.records);
                        state[change.routeID] = std::move(replacement);
                    }
                    else
                    {
                        if (found == state.end() || found->second.baseKey != change.baseKey ||
                            found->second.deltaRecords.size() != change.parentRecords) return false;
                        found->second.deltaRecords.insert(found->second.deltaRecords.end(),
                            std::make_move_iterator(change.records.begin()),
                            std::make_move_iterator(change.records.end()));
                    }
                }
            }
            routes.clear();
            routes.reserve(state.size());
            for (auto& entry : state) routes.emplace_back(std::move(entry.second));
            return true;
        }
    };
}

#endif
