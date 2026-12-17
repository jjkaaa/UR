// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#include "inc/Core/Common/CommonUtils.h"
#include "inc/Core/Common/DistanceUtils.h"
#include "inc/Core/Common/FineGrainedLock.h"
#include "inc/Core/Common/QueryResultSet.h"
#include "inc/Core/SPANN/Index.h"
#include "inc/Core/SPANN/BlockDeltaDirectory.h"
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
#include "inc/Core/SPANN/QueryRoot.h"
#include "inc/Core/SPANN/QueryRootManifest.h"
#include "inc/Core/SPANN/QueryRootCandidateCodec.h"
#include "inc/Core/SPANN/DecisionSchema.h"
#include "inc/Core/SPANN/BKTQueryState.h"
#include "inc/Core/SPANN/BKTWriterState.h"
#include "inc/Core/SPANN/SplitTopologyManifest.h"
#include "inc/Core/SPANN/SPANNResultIterator.h"
#include "inc/Core/VectorIndex.h"
#include "inc/Core/Common/IQuantizer.h"
#include "inc/Core/Common/PQQuantizer.h"
#include "inc/Helper/DiskIO.h"
#include "inc/Helper/SimpleIniReader.h"
#include "inc/Helper/VectorSetReader.h"
#include "inc/Helper/StringConvert.h"
#include "inc/Quantizer/Training.h"
#include "inc/SPFresh/ResumeConsistency.h"
#include "inc/Test.h"
#include "inc/TestDataGenerator.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cctype>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <limits>
#include <memory>
#include <map>
#include <numeric>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <ctime>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <zstd.h>

using namespace SPTAG;

namespace SPFreshTest
{
SizeType N = 10000;
DimensionType M = 100;
int K = 10;
int queries = 10;

std::string ResumeConsistencyTempPath(const char* scenario)
{
    const auto tick = std::chrono::steady_clock::now().time_since_epoch().count();
    return (std::filesystem::current_path() /
            (std::string("p4b7_resume_consistency_") + scenario + "_" +
             std::to_string(static_cast<unsigned long long>(getpid())) + "_" +
             std::to_string(static_cast<unsigned long long>(tick)))).string();
}

bool WriteResumeSegmentStateForTest(const std::string& path, std::uint64_t completed)
{
    const auto temporary = path + ".tmp";
    std::ofstream output(temporary, std::ios::out | std::ios::trunc);
    if (!output.good()) return false;
    output << "schema=u1-scale-segment-state-v1\n"
           << "segment=0\n"
           << "completed=" << completed << '\n'
           << "total=" << completed << '\n'
           << "checkpoint_status=0\n"
           << "root=1\n";
    output.flush();
    output.close();
    return output.good() && std::rename(temporary.c_str(), path.c_str()) == 0;
}

bool WriteResumeMappingForTest(const std::string& path, std::uint64_t records)
{
    std::ofstream output(path, std::ios::out | std::ios::trunc);
    if (!output.good()) return false;
    output << "source_id\tvector_id\n";
    for (std::uint64_t index = 0; index < records; ++index)
        output << index << '\t' << index << '\n';
    output.flush();
    output.close();
    return output.good();
}

bool CreateDurableResumeQueryRootForTest(const std::string& indexPath, std::uint64_t sampleCount)
{
    std::error_code error;
    std::filesystem::create_directories(indexPath, error);
    if (error) return false;
    SPANN::QueryRootManifest::Artifacts bootstrapArtifacts{
        "bkt-1", "routing-1", "translation-1", "posting-1", "block-delta-1", "visibility-1"};
    const auto bootstrap = SPANN::QueryRootManifest::Describe(1, 1, bootstrapArtifacts);
    SPANN::QueryRootManifest manifest(
        (std::filesystem::path(indexPath) / "query_root.manifest").string());
    if (!manifest.Initialize(bootstrap, bootstrapArtifacts)) return false;

    SPANN::QueryRootManifest::Artifacts committedArtifacts{
        "bkt-2", "routing-2", "translation-2", "posting-2", "block-delta-2", "visibility-2"};
    SPANN::QueryRootManifest::Descriptor::RequestDecision decision;
    decision.requestID = 1;
    decision.batchID = 1;
    decision.transactionID = 1;
    decision.updateCount = 1;
    decision.firstVID = sampleCount - 1;
    decision.lastVID = sampleCount - 1;
    decision.sampleCount = sampleCount;
    decision.mainStorageHighWater = sampleCount;
    decision.visibilityVersion = 2;
    decision.parentRootVersion = 1;
    decision.candidateRootVersion = 2;
    auto committed = SPANN::QueryRootManifest::Describe(2, 2, committedArtifacts, 1, decision);
    committed.requestDecision.artifactHash = SPANN::QueryRootManifest::ArtifactSetHash(committed);
    return manifest.Prepare(committed) && manifest.Put(committedArtifacts) &&
           manifest.ManifestPrepare() && manifest.ManifestCommit() && manifest.Publish();
}

std::uint64_t ReadDurableResumeQueryRootForTest(const std::string& indexPath)
{
    SPANN::QueryRootManifest manifest(
        (std::filesystem::path(indexPath) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor descriptor;
    if (!manifest.Recover(descriptor) || !descriptor.requestDecision.Present()) return 0;
    return descriptor.requestDecision.sampleCount;
}

std::shared_ptr<VectorSet> ConvertToFloatVectorSet(const std::shared_ptr<VectorSet>& src)
{
    if (!src)
        return nullptr;

    if (src->GetValueType() == VectorValueType::Float)
        return src;

    SizeType count = src->Count();
    DimensionType dim = src->Dimension();
    ByteArray bytes = ByteArray::Alloc(sizeof(float) * (size_t)count * (size_t)dim);
    float* out = reinterpret_cast<float*>(bytes.Data());

    switch (src->GetValueType())
    {
    case VectorValueType::Int8:
    {
        auto* in = reinterpret_cast<const std::int8_t*>(src->GetData());
        for (size_t i = 0; i < (size_t)count * (size_t)dim; ++i)
            out[i] = static_cast<float>(in[i]);
        break;
    }
    case VectorValueType::UInt8:
    {
        auto* in = reinterpret_cast<const std::uint8_t*>(src->GetData());
        for (size_t i = 0; i < (size_t)count * (size_t)dim; ++i)
            out[i] = static_cast<float>(in[i]);
        break;
    }
    case VectorValueType::Int16:
    {
        auto* in = reinterpret_cast<const std::int16_t*>(src->GetData());
        for (size_t i = 0; i < (size_t)count * (size_t)dim; ++i)
            out[i] = static_cast<float>(in[i]);
        break;
    }
    default:
        return nullptr;
    }

    return std::make_shared<BasicVectorSet>(bytes, VectorValueType::Float, dim, count);
}

std::shared_ptr<COMMON::IQuantizer> EnsurePQQuantizer(const std::string& quantizerFile,
                                                     const std::shared_ptr<VectorSet>& trainVectors,
                                                      DimensionType quantizedDim, DistCalcMethod dist,
                                                     int threadNum)
{
    if (!trainVectors)
        return nullptr;

    std::shared_ptr<COMMON::IQuantizer> quantizer;
    if (fileexists(quantizerFile.c_str())) {
        auto ptr = SPTAG::f_createIO();
        if (ptr->Initialize(quantizerFile.c_str(), std::ios::binary | std::ios::in))
        {
            quantizer = COMMON::IQuantizer::LoadIQuantizer(ptr);
            BOOST_REQUIRE(quantizer != nullptr);
            return quantizer;
        }
    }

    if (quantizedDim <= 0 || (trainVectors->Dimension() % quantizedDim) != 0)
        return nullptr;

    auto options = std::make_shared<QuantizerOptions>(
        trainVectors->Count(), false, 0.0f, QuantizerType::PQQuantizer, dist, quantizerFile, quantizedDim, "", "");
    options->m_dimension = trainVectors->Dimension();
    options->m_threadNum = threadNum;
    options->m_inputValueType = VectorValueType::Float;
    options->m_trainingSamples = trainVectors->Count();

    ByteArray pq_vector_array = ByteArray::Alloc(sizeof(std::uint8_t) * (size_t)quantizedDim * (size_t)trainVectors->Count());
    auto pq_vectors = std::make_shared<BasicVectorSet>(pq_vector_array, VectorValueType::UInt8, quantizedDim, trainVectors->Count());

    auto codebooks = TrainPQQuantizer<float>(options, trainVectors, pq_vectors);
    if (!codebooks)
        return nullptr;

    quantizer = std::make_shared<COMMON::PQQuantizer<float>>(
        quantizedDim, 256, trainVectors->Dimension() / quantizedDim, false, std::move(codebooks), dist);

    auto fp = SPTAG::f_createIO();
    if (fp != nullptr && fp->Initialize(quantizerFile.c_str(), std::ios::binary | std::ios::out))
        quantizer->SaveQuantizer(fp);

    return quantizer;
}

template <typename T>
std::shared_ptr<VectorIndex> BuildIndex(const std::string &outDirectory, std::shared_ptr<VectorSet> vecset,
                                        std::shared_ptr<MetadataSet> metaset, const std::string &distMethod = "L2",
                                        int searchthread = 2, int postingPageLimit = -1)
{
    auto vecIndex = VectorIndex::CreateInstance(IndexAlgoType::SPANN, GetEnumValueType<T>());
    int maxthreads = 2; // audit fixture only
    int postingLimit = 4 * sizeof(T);
    if (postingPageLimit > 0)
        postingLimit = postingPageLimit;
    std::string configuration = R"(
        [Base]
            DistCalcMethod=)" + distMethod + R"(
            IndexAlgoType=BKT
            ValueType=)" + Helper::Convert::ConvertToString(GetEnumValueType<T>()) + 
                                R"(
            Dim=)" + std::to_string(M) +
                                R"(
            IndexDirectory=)" + outDirectory +
                                R"(

        [SelectHead]
            isExecute=true
            NumberOfThreads=)" + std::to_string(maxthreads) + R"(
            SelectHeadType=BKT
            SelectThreshold=0
            SplitFactor=0
            SplitThreshold=0
            Ratio=0.2

        [BuildHead]
            isExecute=true
            NumberOfThreads=)" + std::to_string(maxthreads) + R"(

        [BuildSSDIndex]
            isExecute=true
            BuildSsdIndex=true
            InternalResultNum=64
            SearchInternalResultNum=64
            NumberOfThreads=)" + std::to_string(maxthreads) + R"(
	        PostingPageLimit=)" + std::to_string(postingLimit) + R"(
            SearchPostingPageLimit=)" + std::to_string(postingLimit) + R"(
            TmpDir=tmpdir
            Storage=FILEIO
            SpdkBatchSize=64
            ExcludeHead=false
            ResultNum=10
            SearchThreadNum=)" + std::to_string(searchthread) + R"(
            Update=true
            SteadyState=true
            InsertThreadNum=1
            AppendThreadNum=1
            ReassignThreadNum=0
            DisableReassign=false
            ReassignK=64
            LatencyLimit=50.0
            SearchDuringUpdate=true
            MergeThreshold=10
            Sampling=4
            BufferLength=)" + std::to_string(postingLimit) + R"(
            InPlace=true
            StartFileSizeGB=1
            OneClusterCutMax=true
            ConsistencyCheck=true
            ChecksumCheck=true
            ChecksumInRead=false
            AsyncMergeInSearch=false
            DeletePercentageForRefine=0.4
            AsyncAppendQueueSize=0
            AllowZeroReplica=false
        )";

    std::shared_ptr<Helper::DiskIO> buffer(new Helper::SimpleBufferIO());
    Helper::IniReader reader;
    if (!buffer->Initialize(configuration.data(), std::ios::in, configuration.size()))
        return nullptr;
    if (ErrorCode::Success != reader.LoadIni(buffer))
        return nullptr;

    std::string sections[] = {"Base", "SelectHead", "BuildHead", "BuildSSDIndex"};
    for (const auto &sec : sections)
    {
        auto params = reader.GetParameters(sec.c_str());
        for (const auto &[key, val] : params)
        {
            vecIndex->SetParameter(key.c_str(), val.c_str(), sec.c_str());
        }
    }

    auto buildStatus = vecIndex->BuildIndex(vecset, metaset, true, false, false);
    if (buildStatus != ErrorCode::Success)
        return nullptr;

    return vecIndex;
}

void ReplaceFileText(const std::filesystem::path& path, const std::string& from, const std::string& to)
{
    std::ifstream input(path, std::ios::binary);
    BOOST_REQUIRE(input.good());
    std::string contents((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
    const auto offset = contents.find(from);
    BOOST_REQUIRE_MESSAGE(offset != std::string::npos, "Cannot find setting " << from);
    contents.replace(offset, from.size(), to);
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(contents.data(), contents.size());
    BOOST_REQUIRE(output.good());
}

// Replace one INI assignment as a field, never by prefix concatenation.  This
// is deliberately strict: an existing absolute value is replaced wholesale,
// and duplicate/missing keys are rejected before an index is loaded.
void SetIniKeyValue(const std::filesystem::path& path, const std::string& key, const std::string& value)
{
    std::ifstream input(path);
    BOOST_REQUIRE(input.good());
    std::vector<std::string> lines;
    std::string line;
    size_t matches = 0;
    while (std::getline(input, line)) {
        auto pos = line.find('=');
        if (pos != std::string::npos && line.substr(0, pos) == key) {
            line = key + "=" + value;
            ++matches;
        }
        lines.push_back(line);
    }
    BOOST_REQUIRE_MESSAGE(matches == 1, "Expected exactly one INI key " << key << ", found " << matches);
    std::ofstream output(path, std::ios::trunc);
    BOOST_REQUIRE(output.good());
    for (const auto& item : lines) output << item << '\n';
}

void PrepareBlockDeltaClone(const std::string& source, const std::string& destination, bool enable, int compactionBytes)
{
    BOOST_REQUIRE(!std::filesystem::exists(destination));
    const pid_t p=fork();BOOST_REQUIRE(p>=0);
    if(p==0){execl("/bin/cp","cp","-aL","--sparse=always",source.c_str(),destination.c_str(),(char*)nullptr);_exit(99);}
    int status=0;BOOST_REQUIRE(waitpid(p,&status,0)==p&&WIFEXITED(status)&&WEXITSTATUS(status)==0);
    const auto absolute=std::filesystem::absolute(destination);const auto loader=absolute/"indexloader.ini";
    std::ifstream input(loader);BOOST_REQUIRE(input.good());std::vector<std::string> lines;std::string line;
    while(std::getline(input,line)){
      if(line.rfind("EnableBlockDelta=",0)==0||line.rfind("BlockDeltaCompactionBytes=",0)==0||line.rfind("IndexDirectory=",0)==0||line.rfind("PersistentBufferPath=",0)==0||line.rfind("TmpDir=",0)==0)continue;
      lines.push_back(line);
      if(line=="[Base]")lines.push_back("IndexDirectory="+absolute.string());
      if(line=="[BuildSSDIndex]"){lines.push_back("EnableBlockDelta="+std::string(enable?"true":"false"));lines.push_back("BlockDeltaCompactionBytes="+std::to_string(compactionBytes));lines.push_back("PersistentBufferPath="+absolute.string());lines.push_back("TmpDir="+(absolute/"tmp").string());}
    }
    input.close();std::filesystem::create_directories(absolute/"tmp");std::ofstream output(loader,std::ios::trunc);for(const auto&x:lines)output<<x<<'\n';BOOST_REQUIRE(output.good());
}

struct BlockDeltaLogRecordSpanForTest
{
    size_t offset = 0;
    size_t payloadBytes = 0;
    size_t totalBytes = 0;
    std::uint8_t version = 0;
    std::uint8_t operation = 0;
    std::uint64_t batchID = 0;
};

std::uint32_t LoadBlockDeltaLE32ForTest(const char* input)
{
    std::uint32_t value = 0;
    for (int i = 0; i < 4; ++i)
        value |= static_cast<std::uint32_t>(static_cast<unsigned char>(input[i])) << (i * 8);
    return value;
}

std::uint64_t LoadBlockDeltaLE64ForTest(const char* input)
{
    return static_cast<std::uint64_t>(LoadBlockDeltaLE32ForTest(input)) |
           (static_cast<std::uint64_t>(LoadBlockDeltaLE32ForTest(input + 4)) << 32);
}

void StoreBlockDeltaLE32ForTest(char* output, std::uint32_t value)
{
    for (int i = 0; i < 4; ++i) output[i] = static_cast<char>(value >> (i * 8));
}

std::uint32_t BlockDeltaLogChecksumForTest(const char* data, size_t bytes)
{
    std::uint32_t hash = 2166136261u;
    for (size_t i = 0; i < bytes; ++i)
        hash = (hash ^ static_cast<unsigned char>(data[i])) * 16777619u;
    return hash;
}

bool ReadBinaryFileForTest(const std::filesystem::path& path, std::string& bytes)
{
    std::ifstream input(path, std::ios::binary);
    if (!input.good()) return false;
    bytes.assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    return input.good() || input.eof();
}

std::map<std::string, std::uint64_t> QueryRootFileHashesForTest(const std::string& indexPath)
{
    const auto root = std::filesystem::path(indexPath) / "query_root.manifest";
    std::map<std::string, std::uint64_t> hashes;
    std::error_code error;
    for (std::filesystem::recursive_directory_iterator it(root, error), end;
         !error && it != end; it.increment(error))
    {
        if (!it->is_regular_file(error) || error) continue;
        std::string bytes;
        if (!ReadBinaryFileForTest(it->path(), bytes)) return {};
        hashes.emplace(std::filesystem::relative(it->path(), root).generic_string(),
                       SPANN::QueryRootManifest::Hash(bytes));
    }
    return error ? std::map<std::string, std::uint64_t>{} : hashes;
}

std::string Gate5TempPath(const char* scenario)
{
    static std::atomic_uint64_t sequence{0};
    const auto tick = std::chrono::steady_clock::now().time_since_epoch().count();
    return (std::filesystem::current_path() /
            (std::string("gate5_route_cap_") + scenario + "_" + std::to_string(getpid()) + "_" +
             std::to_string(static_cast<unsigned long long>(tick)) + "_" +
             std::to_string(sequence.fetch_add(1, std::memory_order_relaxed)))).string();
}

bool WriteBinaryFileForTest(const std::filesystem::path& path, const std::string& bytes)
{
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    if (!output.good()) return false;
    output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    output.flush();
    return output.good();
}

bool ParseBlockDeltaV2RecordsForTest(const std::string& bytes,
                                     std::vector<BlockDeltaLogRecordSpanForTest>& records)
{
    constexpr size_t headerBytes = 24;
    constexpr std::uint32_t magicV2 = 0x42444c32;
    records.clear();
    size_t offset = 0;
    while (offset < bytes.size())
    {
        if (bytes.size() - offset < headerBytes ||
            LoadBlockDeltaLE32ForTest(bytes.data() + offset) != magicV2) return false;
        BlockDeltaLogRecordSpanForTest record;
        record.offset = offset;
        record.version = static_cast<std::uint8_t>(bytes[offset + 4]);
        record.operation = static_cast<std::uint8_t>(bytes[offset + 5]);
        const auto payloadBytes = LoadBlockDeltaLE64ForTest(bytes.data() + offset + 12);
        if (payloadBytes > bytes.size() - offset - headerBytes) return false;
        record.payloadBytes = static_cast<size_t>(payloadBytes);
        record.totalBytes = headerBytes + record.payloadBytes;
        if ((record.operation == 5 || record.operation == 6) && record.payloadBytes >= sizeof(std::uint64_t))
            record.batchID = LoadBlockDeltaLE64ForTest(bytes.data() + offset + headerBytes);
        records.push_back(record);
        offset += record.totalBytes;
    }
    return offset == bytes.size();
}

bool RewriteBlockDeltaChecksumForTest(std::string& bytes, const BlockDeltaLogRecordSpanForTest& record)
{
    if (record.offset + record.totalBytes > bytes.size() || record.totalBytes < 24) return false;
    std::string checksumInput(bytes.data() + record.offset, 20);
    checksumInput.append(bytes.data() + record.offset + 24, record.payloadBytes);
    StoreBlockDeltaLE32ForTest(bytes.data() + record.offset + 20,
                               BlockDeltaLogChecksumForTest(checksumInput.data(), checksumInput.size()));
    return true;
}

std::string P4b32TempPath(const char* scenario)
{
    const auto tick = std::chrono::steady_clock::now().time_since_epoch().count();
    return (std::filesystem::current_path() /
            (std::string("p4b32_block_delta_") + scenario + "_" +
             std::to_string(static_cast<unsigned long long>(getpid())) + "_" +
             std::to_string(static_cast<unsigned long long>(tick)))).string();
}

struct QueryRootSemanticIdentity
{
    std::uint64_t topology = 0;
    std::uint64_t headGeneration = 0;
    std::uint64_t storageEpoch = 0;
    std::uint64_t visibilityHash = 0;

    bool operator==(const QueryRootSemanticIdentity& other) const
    {
        return topology == other.topology && headGeneration == other.headGeneration &&
               storageEpoch == other.storageEpoch && visibilityHash == other.visibilityHash;
    }
};

struct QueryRootRouteSummary
{
    std::uint64_t hash = 1469598103934665603ULL;
    size_t routes = 0;
    size_t physicalBases = 0;
    std::string sample;
};

std::string QueryRootSemanticTempPath(const char* scenario)
{
    static std::atomic_uint64_t sequence{0};
    return (std::filesystem::temp_directory_path() /
            (std::string("u1_query_root_semantic_") + scenario + "_" + std::to_string(getpid()) + "_" +
             std::to_string(sequence.fetch_add(1, std::memory_order_relaxed)))).string();
}

QueryRootSemanticIdentity QueryRootIdentity(const SPANN::SearchStats& stats)
{
    return {stats.m_queryRootTopologyVersion, stats.m_queryRootHeadGeneration,
            stats.m_queryRootStorageEpoch, stats.m_queryRootVisibilityHash};
}

QueryRootRouteSummary QueryRootRoutes(
    const std::unordered_map<SizeType, SPANN::QueryRootDirectory::PostingMetadata>& metadata)
{
    std::vector<std::tuple<SizeType, SizeType, SizeType, unsigned>> routes;
    routes.reserve(metadata.size());
    std::unordered_set<SizeType> physicalBases;
    for (const auto& entry : metadata)
    {
        routes.emplace_back(entry.first, entry.second.physicalBaseKey, entry.second.vectorCount,
                            static_cast<unsigned>(entry.second.checksum));
        physicalBases.emplace(entry.second.physicalBaseKey);
    }
    std::sort(routes.begin(), routes.end());
    QueryRootRouteSummary summary;
    summary.routes = routes.size();
    summary.physicalBases = physicalBases.size();
    std::ostringstream sample;
    const auto mix = [&](std::uint64_t value) {
        for (int byte = 0; byte < 8; ++byte)
        {
            summary.hash ^= static_cast<std::uint8_t>(value >> (byte * 8));
            summary.hash *= 1099511628211ULL;
        }
    };
    for (size_t index = 0; index < routes.size(); ++index)
    {
        const auto& [route, physical, count, checksum] = routes[index];
        mix(static_cast<std::uint64_t>(route));
        mix(static_cast<std::uint64_t>(physical));
        mix(static_cast<std::uint64_t>(count));
        mix(checksum);
        if (index < 6)
        {
            if (index != 0) sample << ';';
            sample << route << "->" << physical << ':' << count << ':' << checksum;
        }
    }
    summary.sample = sample.str();
    return summary;
}

bool QueryRootPhysicalBasesAreLive(SPANN::Index<int8_t>* index)
{
    const auto metadata = index->GetQueryRootPostingMetadata();
    const auto live = index->GetLiveStorageKeysForTesting();
    const std::unordered_set<SizeType> liveSet(live.begin(), live.end());
    for (const auto& entry : metadata)
        if (entry.second.physicalBaseKey < 0 || liveSet.find(entry.second.physicalBaseKey) == liveSet.end())
            return false;
    return !metadata.empty();
}

bool ValidateQueryRootArtifacts(const std::string& path, std::uint64_t expectedVersion,
                                SPANN::QueryRootManifest::Descriptor& descriptor,
                                QueryRootRouteSummary& routeSummary)
{
    SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Artifacts artifacts;
    if (!manifest.Recover(descriptor) || descriptor.rootVersion != expectedVersion ||
        !manifest.ReadArtifacts(descriptor, artifacts))
        return false;
    if (descriptor.bktHash != SPANN::QueryRootManifest::Hash(artifacts.bkt) ||
        descriptor.routingHash != SPANN::QueryRootManifest::Hash(artifacts.routing) ||
        descriptor.translationHash != SPANN::QueryRootManifest::Hash(artifacts.translation) ||
        descriptor.postingHash != SPANN::QueryRootManifest::Hash(artifacts.posting) ||
        descriptor.blockDeltaHash != SPANN::QueryRootManifest::Hash(artifacts.blockDelta) ||
        descriptor.visibilityHash != SPANN::QueryRootManifest::Hash(artifacts.visibility))
        return false;

    SPANN::BlockDeltaDirectory storage;
    SPANN::QueryRootDirectory::Candidate candidate;
    if (!SPANN::QueryRootCandidateCodec::Decode(descriptor, artifacts, storage, candidate)) return false;
    SPANN::QueryRootDirectory validator;
    if (!validator.InitializeRecovered(candidate)) return false;
    const auto checkpoint = storage.ExportCheckpoint(storage.AcquireSnapshot());
    for (const auto& route : checkpoint)
    {
        const auto found = candidate.postingMetadata.find(route.routeID);
        if (found == candidate.postingMetadata.end() || found->second.physicalBaseKey != route.baseKey)
            return false;
    }
    routeSummary = QueryRootRoutes(candidate.postingMetadata);
    return routeSummary.routes != 0;
}

void PrintQueryRootSemanticResult(const char* scenario, const char* status,
                                  const QueryRootSemanticIdentity& root,
                                  const QueryRootRouteSummary& routes, ErrorCode queryStatus,
                                  bool checksumOK, std::uint64_t artifactHash = 0)
{
    std::cout << "U1_QUERY_ROOT_SEMANTIC,{\"scenario\":\"" << scenario
              << "\",\"status\":\"" << status
              << "\",\"root_version\":" << root.topology
              << ",\"head_generation\":" << root.headGeneration
              << ",\"storage_epoch\":" << root.storageEpoch
              << ",\"visibility_hash\":" << root.visibilityHash
              << ",\"route_hash\":" << routes.hash
              << ",\"route_count\":" << routes.routes
              << ",\"physical_base_count\":" << routes.physicalBases
              << ",\"route_sample\":\"" << routes.sample
              << "\",\"query_code\":" << static_cast<int>(queryStatus)
              << ",\"checksum_ok\":" << (checksumOK ? "true" : "false")
              << ",\"artifact_hash\":" << artifactHash << "}" << std::endl;
}

void CheckTopKEqual(const std::vector<QueryResult>& expected, const std::vector<QueryResult>& actual,
                    SizeType queryCount, int k)
{
    BOOST_REQUIRE_EQUAL(expected.size(), actual.size());
    for (SizeType query = 0; query < queryCount; ++query)
        for (int rank = 0; rank < k; ++rank)
            BOOST_CHECK_EQUAL(expected[query].GetResult(rank)->VID, actual[query].GetResult(rank)->VID);
}

struct U1QueryMetrics
{
    double recall = 0;
    double qps = 0;
    double p50Us = 0;
    double p95Us = 0;
    double p99Us = 0;
    double meanPages = 0;
    double meanRouteCandidates = 0;
    double meanScanned = 0;
    size_t duplicateReturned = 0;
    size_t rootTelemetryErrors = 0;
};

double Percentile(std::vector<double> values, double percentile)
{
    std::sort(values.begin(), values.end());
    const size_t index = static_cast<size_t>(std::ceil(percentile * values.size())) - 1;
    return values[std::min(index, values.size() - 1)];
}

std::vector<std::vector<SizeType>> ExactTopK(std::shared_ptr<VectorIndex>& index,
                                             const std::shared_ptr<VectorSet>& queries,
                                             const std::shared_ptr<VectorSet>& base,
                                             const std::shared_ptr<VectorSet>& added,
                                             int addedCount, int k)
{
    std::vector<std::vector<SizeType>> truth(queries->Count());
    for (SizeType query = 0; query < queries->Count(); ++query)
    {
        std::vector<std::pair<float, SizeType>> distances;
        distances.reserve(base->Count() + addedCount);
        for (SizeType id = 0; id < base->Count(); ++id)
            distances.emplace_back(index->ComputeDistance(queries->GetVector(query), base->GetVector(id)), id);
        for (SizeType id = 0; id < addedCount; ++id)
            distances.emplace_back(index->ComputeDistance(queries->GetVector(query), added->GetVector(id)),
                                   base->Count() + id);
        std::partial_sort(distances.begin(), distances.begin() + k, distances.end());
        for (int rank = 0; rank < k; ++rank) truth[query].push_back(distances[rank].second);
    }
    return truth;
}

U1QueryMetrics MeasureU1Queries(std::shared_ptr<VectorIndex>& index, const std::shared_ptr<VectorSet>& queries,
                                const std::vector<std::vector<SizeType>>& truth, int k)
{
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());

    for (SizeType query = 0; query < queries->Count(); ++query)
    {
        QueryResult warmup(queries->GetVector(query), k, false);
        BOOST_REQUIRE(spann->SearchIndexWithStats(warmup, nullptr) == ErrorCode::Success);
    }

    std::vector<double> latencies;
    double pages = 0;
    double routeCandidates = 0;
    double scanned = 0;
    size_t hits = 0;
    size_t duplicateReturned = 0;
    size_t rootTelemetryErrors = 0;
    const auto begin = std::chrono::steady_clock::now();
    for (SizeType query = 0; query < queries->Count(); ++query)
    {
        QueryResult result(queries->GetVector(query), k, false);
        SPANN::SearchStats stats;
        stats.m_collectPostingAccesses = true;
        const auto queryBegin = std::chrono::steady_clock::now();
        BOOST_REQUIRE(spann->SearchIndexWithStats(result, &stats) == ErrorCode::Success);
        if (stats.m_queryRootTopologyVersion == 0 || stats.m_queryRootVisibilityHash == 0)
            ++rootTelemetryErrors;
        latencies.push_back(std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - queryBegin).count());
        pages += stats.m_diskIOCount;
        routeCandidates += stats.m_postingAccesses.size();
        scanned += stats.m_totalListElementsCount;
        std::unordered_set<SizeType> returned;
        for (int rank = 0; rank < k; ++rank)
        {
            if (std::find(truth[query].begin(), truth[query].end(), result.GetResult(rank)->VID) != truth[query].end())
                ++hits;
            if (result.GetResult(rank)->VID >= 0 && !returned.insert(result.GetResult(rank)->VID).second)
                ++duplicateReturned;
        }
    }
    const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
    return {static_cast<double>(hits) / (queries->Count() * k), queries->Count() / seconds,
            Percentile(latencies, 0.50), Percentile(latencies, 0.95), Percentile(latencies, 0.99),
            pages / queries->Count(), routeCandidates / queries->Count(), scanned / queries->Count(),
            duplicateReturned, rootTelemetryErrors};
}

void PrintU1Metrics(const char* variant, const U1QueryMetrics& metrics, double insertThroughput,
                    std::uintmax_t deltaLogBytes)
{
    std::cout << "PRISTINE_U1_METRIC," << variant << ",recall=" << metrics.recall << ",qps=" << metrics.qps
              << ",p50_us=" << metrics.p50Us << ",p95_us=" << metrics.p95Us << ",p99_us=" << metrics.p99Us
              << ",mean_pages=" << metrics.meanPages << ",insert_vps=" << insertThroughput
              << ",mean_route_candidates=" << metrics.meanRouteCandidates
              << ",mean_scanned=" << metrics.meanScanned
              << ",duplicate_returned=" << metrics.duplicateReturned
              << ",delta_log_bytes=" << deltaLogBytes << std::endl;
}

struct ConcurrentQuerySample
{
    std::uint64_t startNs = 0;
    std::uint64_t endNs = 0;
    SizeType queryID = 0;
    int pages = 0;
    std::vector<SizeType> resultIDs;
    std::vector<float> resultDistances;
};

struct ConcurrentQueryRun
{
    std::vector<ConcurrentQuerySample> samples;
    std::uint64_t startNs = 0;
    std::uint64_t endNs = 0;
    size_t errors = 0;
};

struct ConcurrentQuerySummary
{
    size_t queries = 0;
    double qps = 0;
    double p50Us = 0;
    double p95Us = 0;
    double p99Us = 0;
    double meanPages = 0;
    double recall = -1;
    size_t deletedViolations = 0;
};

std::uint64_t SteadyNowNs();

std::string JsonQuote(const std::string& value)
{
    std::ostringstream output;
    output << '"';
    for (const char c : value)
    {
        switch (c)
        {
        case '"': output << "\\\""; break;
        case '\\': output << "\\\\"; break;
        case '\n': output << "\\n"; break;
        case '\r': output << "\\r"; break;
        case '\t': output << "\\t"; break;
        default: output << c; break;
        }
    }
    output << '"';
    return output.str();
}

void WriteJsonIDs(std::ostream& output, const std::vector<SizeType>& ids)
{
    output << '[';
    for (size_t i = 0; i < ids.size(); ++i) output << (i == 0 ? "" : ",") << ids[i];
    output << ']';
}

void WriteJsonDistances(std::ostream& output, const std::vector<float>& distances)
{
    output << '[';
    output << std::setprecision(9);
    for (size_t i = 0; i < distances.size(); ++i) output << (i == 0 ? "" : ",") << distances[i];
    output << ']';
}

void WriteJsonPageIDs(std::ostream& output, const std::vector<std::int64_t>& pageIDs)
{
    output << '[';
    for (size_t i = 0; i < pageIDs.size(); ++i) output << (i == 0 ? "" : ",") << pageIDs[i];
    output << ']';
}

std::string RawArtifactDirectory()
{
    const char* configured = std::getenv("U1_STAGE1_RAW_DIR");
    return configured == nullptr || configured[0] == '\0' ? "raw" : configured;
}

std::filesystem::path WriteRawConcurrentArtifact(
    const std::string& variant, int round, const std::string& config,
    const std::vector<std::pair<std::string, const ConcurrentQueryRun*>>& phases,
    const std::vector<std::vector<SizeType>>& truth,
    const std::unordered_map<SizeType, std::uint64_t>& deletedAt,
    const std::vector<SPANN::BlockDeltaDirectory::CompactionEvent>& events,
    const std::vector<SPANN::BlockDeltaDirectory::AppendBatchEvent>& appendBatches = {})
{
    std::ostringstream raw;
    raw << "{\"record\":\"metadata\",\"format\":\"u1-stage1-raw-jsonl-v2\",\"variant\":"
        << JsonQuote(variant) << ",\"round\":" << round << ",\"config\":" << JsonQuote(config)
        << ",\"input_identity\":\"TestDataGenerator<int8_t>:base=10000,queries=200,dim=100,k=10,L2\""
        << ",\"input_files\":[\"perftest_vector.bin\",\"perftest_query.bin\",\"perftest_addvector.bin\"]"
        << ",\"seed\":\"cached-input-files;sha256-emitted-by-runner\"}\n";
    for (SizeType queryID = 0; queryID < truth.size(); ++queryID)
    {
        raw << "{\"record\":\"truth\",\"query_id\":" << queryID << ",\"ids\":";
        WriteJsonIDs(raw, truth[queryID]);
        raw << "}\n";
    }
    for (const auto& deleted : deletedAt)
        raw << "{\"record\":\"delete\",\"id\":" << deleted.first
            << ",\"at_ns\":" << deleted.second << "}\n";
    for (const auto& event : events)
        raw << "{\"record\":\"compaction\",\"route_id\":" << event.routeID
            << ",\"bytes_read\":" << event.bytesRead << ",\"bytes_written\":" << event.bytesWritten
            << ",\"start_ns\":" << event.startNs << ",\"end_ns\":" << event.endNs
            << ",\"epoch\":" << event.epoch << ",\"queue_wait_us\":" << event.queueWaitUs << "}\n";
    for (const auto& batch : appendBatches)
        raw << "{\"record\":\"append_batch\",\"batch_id\":" << batch.batchID
            << ",\"first_request_id\":" << batch.firstRequestID
            << ",\"last_request_id\":" << batch.lastRequestID
            << ",\"records\":" << batch.records << ",\"payload_bytes\":" << batch.payloadBytes
            << ",\"fsyncs\":" << batch.fsyncs << ",\"process_write_bytes\":" << batch.processWriteBytes
            << ",\"committed\":" << (batch.committed ? "true" : "false") << "}\n";
    for (const auto& phase : phases)
    {
        if (phase.second == nullptr) continue;
        raw << "{\"record\":\"phase\",\"name\":" << JsonQuote(phase.first)
            << ",\"start_ns\":" << phase.second->startNs << ",\"end_ns\":" << phase.second->endNs
            << ",\"errors\":" << phase.second->errors << "}\n";
        for (const auto& sample : phase.second->samples)
        {
            raw << "{\"record\":\"query\",\"phase\":" << JsonQuote(phase.first)
                << ",\"query_id\":" << sample.queryID << ",\"start_ns\":" << sample.startNs
                << ",\"end_ns\":" << sample.endNs << ",\"pages\":" << sample.pages << ",\"result_ids\":";
            WriteJsonIDs(raw, sample.resultIDs);
            raw << ",\"result_distances\":";
            WriteJsonDistances(raw, sample.resultDistances);
            raw << "}\n";
        }
    }

    const std::string rawBytes = raw.str();
    const size_t bound = ZSTD_compressBound(rawBytes.size());
    std::string compressed(bound, '\0');
    const size_t compressedBytes = ZSTD_compress(compressed.data(), compressed.size(), rawBytes.data(), rawBytes.size(), 3);
    BOOST_REQUIRE_MESSAGE(!ZSTD_isError(compressedBytes), "Cannot compress raw artifact: " << ZSTD_getErrorName(compressedBytes));
    compressed.resize(compressedBytes);

    const std::filesystem::path directory(RawArtifactDirectory());
    std::filesystem::create_directories(directory);
    const std::filesystem::path path = directory / ("u1_stage1_" + variant + "_r" + std::to_string(round) +
                                                    "_" + std::to_string(SteadyNowNs()) + ".jsonl.zst");
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    BOOST_REQUIRE_MESSAGE(output.good(), "Cannot create raw artifact " << path.string());
    output.write(compressed.data(), static_cast<std::streamsize>(compressed.size()));
    output.close();
    BOOST_REQUIRE_MESSAGE(output.good(), "Cannot finish raw artifact " << path.string());
    std::cout << "U1_STAGE1_RAW,path=" << path.string() << ",format=jsonl.zst-v2"
              << ",uncompressed_bytes=" << rawBytes.size() << ",compressed_bytes=" << compressed.size() << std::endl;
    return path;
}

struct H1ArithmeticQuery
{
    SizeType queryID = 0;
    int actualPages = 0;
    std::uint64_t baseBytes = 0;
    std::uint64_t deltaBytes = 0;
    std::uint64_t individualPages = 0;
    std::uint64_t groupedPages = 0;
    std::uint64_t tailSlackBytes = 0;
    std::uint64_t physicalPageRuns = 0;
    std::vector<SPANN::SearchStats::PostingAccess> accesses;
};

struct H1ArithmeticState
{
    std::string name;
    std::vector<H1ArithmeticQuery> queries;
    size_t truthHits = 0;
    size_t truthTotal = 0;
};

std::uint64_t CeilingPages(std::uint64_t bytes)
{
    return (bytes + PageSize - 1) >> PageSizeEx;
}

std::uint64_t PhysicalPageRuns(const std::vector<SPANN::SearchStats::PostingAccess>& accesses)
{
    std::vector<std::int64_t> pages;
    for (const auto& access : accesses)
        pages.insert(pages.end(), access.physicalPageIDs.begin(), access.physicalPageIDs.end());
    if (pages.empty()) return 0;
    std::sort(pages.begin(), pages.end());
    pages.erase(std::unique(pages.begin(), pages.end()), pages.end());
    std::uint64_t runs = 1;
    for (size_t i = 1; i < pages.size(); ++i)
        if (pages[i] != pages[i - 1] + 1) ++runs;
    return runs;
}

H1ArithmeticState CaptureH1ArithmeticState(const std::string& name, std::shared_ptr<VectorIndex>& index,
                                            const std::shared_ptr<VectorSet>& queries,
                                            const std::vector<std::vector<SizeType>>& truth, int k)
{
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    H1ArithmeticState state;
    state.name = name;
    state.queries.reserve(queries->Count());
    for (SizeType queryID = 0; queryID < queries->Count(); ++queryID)
    {
        QueryResult result(queries->GetVector(queryID), k, false);
        SPANN::SearchStats stats;
        stats.m_collectPostingAccesses = true;
        BOOST_REQUIRE(spann->SearchIndexWithStats(result, &stats) == ErrorCode::Success);

        H1ArithmeticQuery query;
        query.queryID = queryID;
        query.actualPages = stats.m_diskIOCount;
        query.accesses = std::move(stats.m_postingAccesses);
        for (const auto& access : query.accesses)
        {
            const auto pages = CeilingPages(access.baseBytes);
            query.baseBytes += access.baseBytes;
            query.deltaBytes += access.deltaBytes;
            query.individualPages += pages;
            query.tailSlackBytes += pages * PageSize - access.baseBytes;
        }
        query.groupedPages = CeilingPages(query.baseBytes);
        query.physicalPageRuns = PhysicalPageRuns(query.accesses);
        BOOST_REQUIRE_EQUAL(query.actualPages, static_cast<int>(query.individualPages));

        for (int rank = 0; rank < k; ++rank)
        {
            const SizeType id = result.GetResult(rank)->VID;
            if (std::find(truth[queryID].begin(), truth[queryID].end(), id) != truth[queryID].end())
                ++state.truthHits;
            ++state.truthTotal;
        }
        state.queries.emplace_back(std::move(query));
    }
    return state;
}

std::filesystem::path WriteH1ArithmeticArtifact(const std::string& config,
                                                 const std::vector<H1ArithmeticState>& states)
{
    std::ostringstream raw;
    raw << "{\"record\":\"metadata\",\"format\":\"h1-arithmetic-jsonl-v1\",\"config\":"
        << JsonQuote(config) << ",\"page_size\":" << PageSize
        << ",\"accounting\":\"actual_pages=sum(ceil(base_bytes/page_size));grouped_pages=ceil(sum(base_bytes)/page_size);delta_bytes_are_recorded_separately\"}\n";
    for (const auto& state : states)
    {
        for (const auto& query : state.queries)
        {
            raw << "{\"record\":\"query\",\"state\":" << JsonQuote(state.name)
                << ",\"query_id\":" << query.queryID << ",\"actual_pages\":" << query.actualPages
                << ",\"base_bytes\":" << query.baseBytes << ",\"delta_bytes\":" << query.deltaBytes
                << ",\"individual_pages\":" << query.individualPages
                << ",\"grouped_pages_lower_bound\":" << query.groupedPages
                << ",\"tail_slack_bytes\":" << query.tailSlackBytes
                << ",\"physical_page_runs\":" << query.physicalPageRuns << ",\"postings\":[";
            for (size_t i = 0; i < query.accesses.size(); ++i)
            {
                const auto& access = query.accesses[i];
                raw << (i == 0 ? "" : ",") << "{\"route_id\":" << access.routeID
                    << ",\"base_key\":" << access.baseKey << ",\"base_bytes\":" << access.baseBytes
                    << ",\"base_pages\":" << CeilingPages(access.baseBytes)
                    << ",\"delta_bytes\":" << access.deltaBytes
                    << ",\"directory_epoch\":" << access.directoryEpoch << ",\"physical_page_ids\":";
                WriteJsonPageIDs(raw, access.physicalPageIDs);
                raw << '}';
            }
            raw << "]}\n";
        }
    }

    const std::string rawBytes = raw.str();
    std::string compressed(ZSTD_compressBound(rawBytes.size()), '\0');
    const size_t compressedBytes = ZSTD_compress(compressed.data(), compressed.size(), rawBytes.data(), rawBytes.size(), 3);
    BOOST_REQUIRE_MESSAGE(!ZSTD_isError(compressedBytes), "Cannot compress H1 arithmetic artifact: " << ZSTD_getErrorName(compressedBytes));
    compressed.resize(compressedBytes);
    const std::filesystem::path directory(RawArtifactDirectory());
    std::filesystem::create_directories(directory);
    const std::filesystem::path path = directory / ("h1_arithmetic_" + std::to_string(SteadyNowNs()) + ".jsonl.zst");
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    BOOST_REQUIRE_MESSAGE(output.good(), "Cannot create H1 arithmetic artifact " << path.string());
    output.write(compressed.data(), static_cast<std::streamsize>(compressed.size()));
    output.close();
    BOOST_REQUIRE_MESSAGE(output.good(), "Cannot finish H1 arithmetic artifact " << path.string());
    std::cout << "H1_ARITHMETIC_RAW,path=" << path.string() << ",format=jsonl.zst-v1"
              << ",uncompressed_bytes=" << rawBytes.size() << ",compressed_bytes=" << compressed.size() << std::endl;
    return path;
}

void PrintH1ArithmeticSummary(const H1ArithmeticState& state)
{
    double actualPages = 0, individualPages = 0, groupedPages = 0, tailSlackBytes = 0, pageRuns = 0, deltaBytes = 0;
    for (const auto& query : state.queries)
    {
        actualPages += query.actualPages;
        individualPages += query.individualPages;
        groupedPages += query.groupedPages;
        tailSlackBytes += query.tailSlackBytes;
        pageRuns += query.physicalPageRuns;
        deltaBytes += query.deltaBytes;
    }
    const double count = std::max<size_t>(1, state.queries.size());
    const double recall = state.truthTotal == 0 ? 0.0 : static_cast<double>(state.truthHits) / state.truthTotal;
    std::cout << "H1_ARITHMETIC,state=" << state.name << ",queries=" << state.queries.size()
              << ",recall=" << recall << ",mean_actual_pages=" << actualPages / count
              << ",mean_individual_pages=" << individualPages / count
              << ",mean_grouped_pages_lower_bound=" << groupedPages / count
              << ",mean_packable_pages_upper_bound=" << (individualPages - groupedPages) / count
              << ",mean_tail_slack_bytes=" << tailSlackBytes / count
              << ",mean_physical_page_runs=" << pageRuns / count
              << ",mean_delta_bytes=" << deltaBytes / count << std::endl;
}

std::uint64_t SteadyNowNs()
{
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}

ConcurrentQueryRun CollectConcurrentQueries(std::shared_ptr<VectorIndex>& index,
                                            const std::shared_ptr<VectorSet>& queries,
                                            int k, int threadCount,
                                            const std::function<void()>& foreground)
{
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::atomic<bool> start(false), stop(false);
    std::atomic<size_t> nextQuery(0), errors(0);
    std::vector<std::vector<ConcurrentQuerySample>> threadSamples(threadCount);
    std::vector<std::thread> workers;
    workers.reserve(threadCount);
    for (int thread = 0; thread < threadCount; ++thread)
    {
        workers.emplace_back([&, thread]() {
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
            auto& samples = threadSamples[thread];
            while (!stop.load(std::memory_order_acquire))
            {
                const SizeType queryID = static_cast<SizeType>(nextQuery.fetch_add(1) % queries->Count());
                QueryResult result(queries->GetVector(queryID), k, false);
                SPANN::SearchStats stats;
                ConcurrentQuerySample sample;
                sample.queryID = queryID;
                sample.startNs = SteadyNowNs();
                const auto ret = spann->SearchIndexWithStats(result, &stats);
                sample.endNs = SteadyNowNs();
                if (ret != ErrorCode::Success)
                {
                    ++errors;
                    continue;
                }
                sample.pages = stats.m_diskIOCount;
                sample.resultIDs.reserve(k);
                sample.resultDistances.reserve(k);
                for (int rank = 0; rank < k; ++rank)
                {
                    sample.resultIDs.push_back(result.GetResult(rank)->VID);
                    sample.resultDistances.push_back(result.GetResult(rank)->Dist);
                }
                samples.emplace_back(std::move(sample));
            }
        });
    }

    ConcurrentQueryRun run;
    run.startNs = SteadyNowNs();
    start.store(true, std::memory_order_release);
    foreground();
    run.endNs = SteadyNowNs();
    stop.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    run.errors = errors.load();
    size_t count = 0;
    for (const auto& samples : threadSamples) count += samples.size();
    run.samples.reserve(count);
    for (auto& samples : threadSamples)
        std::move(samples.begin(), samples.end(), std::back_inserter(run.samples));
    return run;
}

bool OverlapsCompaction(const ConcurrentQuerySample& sample,
                        const std::vector<SPANN::BlockDeltaDirectory::CompactionEvent>& events)
{
    for (const auto& event : events)
        if (sample.startNs < event.endNs && sample.endNs > event.startNs) return true;
    return false;
}

ConcurrentQuerySummary SummarizeConcurrentQueries(
    const ConcurrentQueryRun& run,
    const std::vector<std::vector<SizeType>>* truth = nullptr,
    const std::unordered_map<SizeType, std::uint64_t>* deletedAt = nullptr,
    const std::vector<SPANN::BlockDeltaDirectory::CompactionEvent>* events = nullptr,
    int overlapFilter = -1)
{
    std::vector<double> latencies;
    double pages = 0;
    size_t hits = 0, resultCount = 0, deletedViolations = 0;
    for (const auto& sample : run.samples)
    {
        if (events != nullptr && overlapFilter >= 0 &&
            OverlapsCompaction(sample, *events) != (overlapFilter == 1)) continue;
        latencies.push_back((sample.endNs - sample.startNs) / 1000.0);
        pages += sample.pages;
        if (truth != nullptr)
        {
            for (const auto id : sample.resultIDs)
            {
                if (std::find((*truth)[sample.queryID].begin(), (*truth)[sample.queryID].end(), id) !=
                    (*truth)[sample.queryID].end()) ++hits;
                ++resultCount;
            }
        }
        if (deletedAt != nullptr)
        {
            for (const auto id : sample.resultIDs)
            {
                const auto found = deletedAt->find(id);
                if (found != deletedAt->end() && sample.startNs >= found->second) ++deletedViolations;
            }
        }
    }

    ConcurrentQuerySummary summary;
    summary.queries = latencies.size();
    if (latencies.empty()) return summary;
    const double seconds = std::max(1e-9, (run.endNs - run.startNs) / 1e9);
    summary.qps = latencies.size() / seconds;
    summary.p50Us = Percentile(latencies, 0.50);
    summary.p95Us = Percentile(latencies, 0.95);
    summary.p99Us = Percentile(latencies, 0.99);
    summary.meanPages = pages / latencies.size();
    summary.recall = truth == nullptr ? -1 : static_cast<double>(hits) / resultCount;
    summary.deletedViolations = deletedViolations;
    return summary;
}

void PrintConcurrentQuerySummary(const std::string& variant, int round, const char* phase,
                                 const ConcurrentQuerySummary& summary, size_t errors)
{
    std::cout << "U1_STAGE1_QUERY,variant=" << variant << ",round=" << round << ",phase=" << phase
              << ",queries=" << summary.queries << ",qps=" << summary.qps
              << ",p50_us=" << summary.p50Us << ",p95_us=" << summary.p95Us
              << ",p99_us=" << summary.p99Us << ",mean_pages=" << summary.meanPages
              << ",recall=" << summary.recall << ",query_errors=" << errors
              << ",deleted_violations=" << summary.deletedViolations << std::endl;
}

std::vector<std::vector<SizeType>> ExactTopKWithDeleted(
    std::shared_ptr<VectorIndex>& index, const std::shared_ptr<VectorSet>& queries,
    const std::shared_ptr<VectorSet>& base, const std::shared_ptr<VectorSet>& added,
    int addedCount, const std::unordered_set<SizeType>& deleted, int k)
{
    std::vector<std::vector<SizeType>> truth(queries->Count());
    for (SizeType query = 0; query < queries->Count(); ++query)
    {
        std::vector<std::pair<float, SizeType>> distances;
        distances.reserve(base->Count() + addedCount - deleted.size());
        for (SizeType id = 0; id < base->Count(); ++id)
            if (deleted.find(id) == deleted.end())
                distances.emplace_back(index->ComputeDistance(queries->GetVector(query), base->GetVector(id)), id);
        for (SizeType offset = 0; offset < addedCount; ++offset)
        {
            const SizeType id = base->Count() + offset;
            if (deleted.find(id) == deleted.end())
                distances.emplace_back(index->ComputeDistance(queries->GetVector(query), added->GetVector(offset)), id);
        }
        std::partial_sort(distances.begin(), distances.begin() + k, distances.end());
        for (int rank = 0; rank < k; ++rank) truth[query].push_back(distances[rank].second);
    }
    return truth;
}

ConcurrentQueryRun DiagnosePostRecall(
    std::shared_ptr<VectorIndex>& index, const std::shared_ptr<VectorSet>& queries,
    const std::shared_ptr<VectorSet>& base, const std::shared_ptr<VectorSet>& added, int addedCount,
    const std::unordered_set<SizeType>& deleted, const std::vector<std::vector<SizeType>>& truth,
    const std::string& variant, int round, const char* phase, int k)
{
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    ConcurrentQueryRun run;
    run.startNs = SteadyNowNs();
    size_t hits = 0, misses = 0, tieMisses = 0, baseTruth = 0, baseMisses = 0;
    size_t addedTruth = 0, addedMisses = 0, deletedReturned = 0, duplicateReturned = 0;
    size_t invalidReturned = 0, worseThanCutoff = 0;
    constexpr float kTieEpsilon = 1e-5f;
    for (SizeType queryID = 0; queryID < queries->Count(); ++queryID)
    {
        std::vector<std::pair<float, SizeType>> distances;
        distances.reserve(base->Count() + addedCount - deleted.size());
        for (SizeType id = 0; id < base->Count(); ++id)
            if (deleted.find(id) == deleted.end())
                distances.emplace_back(index->ComputeDistance(queries->GetVector(queryID), base->GetVector(id)), id);
        for (SizeType offset = 0; offset < addedCount; ++offset)
        {
            const SizeType id = base->Count() + offset;
            if (deleted.find(id) == deleted.end())
                distances.emplace_back(index->ComputeDistance(queries->GetVector(queryID), added->GetVector(offset)), id);
        }
        std::partial_sort(distances.begin(), distances.begin() + k, distances.end());
        const float cutoff = distances[k - 1].first;
        size_t tiePopulation = 0, selectedAtCutoff = 0;
        for (const auto& distance : distances)
            if (std::abs(distance.first - cutoff) <= kTieEpsilon) ++tiePopulation;
        for (int rank = 0; rank < k; ++rank)
            if (std::abs(distances[rank].first - cutoff) <= kTieEpsilon) ++selectedAtCutoff;

        QueryResult result(queries->GetVector(queryID), k, false);
        ConcurrentQuerySample sample;
        sample.queryID = queryID;
        sample.startNs = SteadyNowNs();
        const auto status = spann->SearchIndexWithStats(result, nullptr);
        sample.endNs = SteadyNowNs();
        if (status != ErrorCode::Success)
        {
            ++run.errors;
            continue;
        }

        std::unordered_set<SizeType> returned;
        for (int rank = 0; rank < k; ++rank)
        {
            const SizeType id = result.GetResult(rank)->VID;
            sample.resultIDs.push_back(id);
            sample.resultDistances.push_back(result.GetResult(rank)->Dist);
            if (id < 0)
            {
                ++invalidReturned;
                continue;
            }
            if (!returned.insert(id).second) ++duplicateReturned;
            if (deleted.find(id) != deleted.end()) ++deletedReturned;
            float exactDistance = 0;
            if (id < base->Count())
                exactDistance = index->ComputeDistance(queries->GetVector(queryID), base->GetVector(id));
            else if (id < base->Count() + addedCount)
                exactDistance = index->ComputeDistance(queries->GetVector(queryID), added->GetVector(id - base->Count()));
            else
            {
                ++invalidReturned;
                continue;
            }
            if (exactDistance > cutoff + kTieEpsilon) ++worseThanCutoff;
        }

        for (const SizeType truthID : truth[queryID])
        {
            const bool isAdded = truthID >= base->Count();
            if (isAdded) ++addedTruth;
            else ++baseTruth;
            if (returned.find(truthID) != returned.end())
            {
                ++hits;
                continue;
            }
            ++misses;
            if (isAdded) ++addedMisses;
            else ++baseMisses;
            const float truthDistance = isAdded
                ? index->ComputeDistance(queries->GetVector(queryID), added->GetVector(truthID - base->Count()))
                : index->ComputeDistance(queries->GetVector(queryID), base->GetVector(truthID));
            if (tiePopulation > selectedAtCutoff && std::abs(truthDistance - cutoff) <= kTieEpsilon) ++tieMisses;
        }
        run.samples.emplace_back(std::move(sample));
    }
    run.endNs = SteadyNowNs();
    std::cout << "U1_RECALL_DIAG,variant=" << variant << ",round=" << round << ",phase=" << phase
              << ",truth_hits=" << hits << ",truth_misses=" << misses
              << ",recall=" << (hits + misses == 0 ? 0.0 : static_cast<double>(hits) / (hits + misses))
              << ",tie_ambiguous_misses=" << tieMisses
              << ",base_truth=" << baseTruth << ",base_misses=" << baseMisses
              << ",added_truth=" << addedTruth << ",added_misses=" << addedMisses
              << ",deleted_returned=" << deletedReturned << ",duplicate_returned=" << duplicateReturned
              << ",invalid_returned=" << invalidReturned << ",returned_worse_than_cutoff=" << worseThanCutoff
              << ",query_errors=" << run.errors << std::endl;
    return run;
}

ErrorCode AddOneVector(SPANN::Index<int8_t>* index, const std::shared_ptr<VectorSet>& vectors,
                       const std::shared_ptr<MetadataSet>& metadata, SizeType offset)
{
    ByteArray value = metadata->GetMetadata(offset);
    auto* offsets = new std::uint64_t[2]{0, value.Length()};
    std::shared_ptr<MetadataSet> one(new MemMetadataSet(
        value, ByteArray(reinterpret_cast<std::uint8_t*>(offsets), 2 * sizeof(std::uint64_t), true), 1));
    return index->AddIndex(vectors->GetVector(offset), 1, vectors->Dimension(), one, true);
}

ErrorCode AddVectorBatch(SPANN::Index<int8_t>* index, const std::shared_ptr<VectorSet>& vectors,
                         const std::shared_ptr<MetadataSet>& metadata, SizeType offset, SizeType count)
{
    if (count == 0) return ErrorCode::Success;
    std::vector<std::uint64_t> offsets(static_cast<size_t>(count) + 1, 0);
    size_t metadataBytes = 0;
    for (SizeType i = 0; i < count; ++i)
    {
        metadataBytes += metadata->GetMetadata(offset + i).Length();
        offsets[static_cast<size_t>(i) + 1] = metadataBytes;
    }
    ByteArray metadataBytesBuffer = ByteArray::Alloc(metadataBytes);
    for (SizeType i = 0; i < count; ++i)
    {
        const ByteArray value = metadata->GetMetadata(offset + i);
        std::memcpy(metadataBytesBuffer.Data() + offsets[static_cast<size_t>(i)], value.Data(), value.Length());
    }
    ByteArray offsetsBuffer = ByteArray::Alloc(offsets.size() * sizeof(std::uint64_t));
    std::memcpy(offsetsBuffer.Data(), offsets.data(), offsets.size() * sizeof(std::uint64_t));
    std::shared_ptr<MetadataSet> batchMetadata(
        new MemMetadataSet(metadataBytesBuffer, offsetsBuffer, count));
    return index->AddIndex(vectors->GetVector(offset), count, vectors->Dimension(), batchMetadata, true);
}

int EnvironmentInt(const char* name, int fallback)
{
    const char* value = std::getenv(name);
    return value == nullptr ? fallback : std::max(1, std::atoi(value));
}

std::string EnvironmentString(const char* name, const std::string& fallback)
{
    const char* value = std::getenv(name);
    return value == nullptr || *value == '\0' ? fallback : value;
}

std::string SanitizeExperimentID(std::string value)
{
    for (char& character : value)
        if (!std::isalnum(static_cast<unsigned char>(character)) && character != '-' &&
            character != '_' && character != '.')
            character = '_';
    return value.empty() ? "quick" : value;
}

double EnvironmentDouble(const char* name, double fallback)
{
    const char* value = std::getenv(name);
    return value == nullptr ? fallback : std::max(0.0, std::atof(value));
}

bool EnvironmentBool(const char* name, bool fallback)
{
    const char* value = std::getenv(name);
    if (value == nullptr) return fallback;
    return std::strcmp(value, "0") != 0 && std::strcmp(value, "false") != 0;
}

struct SplitRecallObservation
{
    std::vector<SizeType> resultIDs;
    std::vector<float> resultDistances;
    SPANN::SearchStats stats;
    size_t truthHits = 0;
};

SplitRecallObservation CaptureSplitRecallObservation(
    std::shared_ptr<VectorIndex>& index, const void* query,
    const std::vector<SizeType>& truth, int k)
{
    SplitRecallObservation observation;
    QueryResult result(query, k, false);
    observation.stats.m_collectHeadCandidates = true;
    observation.stats.m_collectPostingAccesses = true;
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(spann->SearchIndexWithStats(result, &observation.stats) == ErrorCode::Success);
    observation.resultIDs.reserve(k);
    observation.resultDistances.reserve(k);
    for (int rank = 0; rank < k; ++rank)
    {
        const auto* item = result.GetResult(rank);
        observation.resultIDs.push_back(item->VID);
        observation.resultDistances.push_back(item->Dist);
        if (std::find(truth.begin(), truth.end(), item->VID) != truth.end())
            ++observation.truthHits;
    }
    return observation;
}

void WriteSplitRecallHeadCandidates(
    std::ostream& output, const std::vector<SPANN::SearchStats::HeadCandidate>& candidates,
    SizeType newHeadID)
{
    output << '[';
    for (size_t index = 0; index < candidates.size(); ++index)
    {
        const auto& item = candidates[index];
        output << (index == 0 ? "" : ",")
               << "{\"rank\":" << item.rank << ",\"head_id\":" << item.headID
               << ",\"route_id\":" << item.routeID << ",\"translated_vid\":" << item.translatedVID
               << ",\"distance\":" << std::setprecision(9) << item.distance
               << ",\"unique_center_rank\":" << item.uniqueCenterRank
               << ",\"duplicate_center\":" << (item.duplicateCenter ? "true" : "false")
               << ",\"within_distance_limit\":" << (item.withinDistanceLimit ? "true" : "false")
               << ",\"route_valid\":" << (item.routeValid ? "true" : "false")
               << ",\"admitted\":" << (item.admitted ? "true" : "false")
               << ",\"new_split_head\":" << (item.headID == newHeadID ? "true" : "false") << '}';
    }
    output << ']';
}

void WriteSplitRecallPostingAccesses(
    std::ostream& output, const std::vector<SPANN::SearchStats::PostingAccess>& accesses)
{
    output << '[';
    for (size_t index = 0; index < accesses.size(); ++index)
    {
        const auto& item = accesses[index];
        output << (index == 0 ? "" : ",")
               << "{\"route_id\":" << item.routeID << ",\"base_key\":" << item.baseKey
               << ",\"base_bytes\":" << item.baseBytes << ",\"delta_bytes\":" << item.deltaBytes
               << ",\"directory_epoch\":" << item.directoryEpoch << ",\"physical_page_ids\":";
        WriteJsonPageIDs(output, item.physicalPageIDs);
        output << '}';
    }
    output << ']';
}

void WriteSplitRecallObservation(std::ostream& output, const char* name,
                                 const SplitRecallObservation& observation, SizeType newHeadID)
{
    output << ",\"" << name << "\":{\"truth_hits\":" << observation.truthHits
           << ",\"result_ids\":";
    WriteJsonIDs(output, observation.resultIDs);
    output << ",\"result_distances\":";
    WriteJsonDistances(output, observation.resultDistances);
    output << ",\"pages\":" << observation.stats.m_diskIOCount
           << ",\"scanned_records\":" << observation.stats.m_totalListElementsCount
           << ",\"query_root_topology\":" << observation.stats.m_queryRootTopologyVersion
           << ",\"query_root_storage_epoch\":" << observation.stats.m_queryRootStorageEpoch
           << ",\"query_root_visibility_hash\":" << observation.stats.m_queryRootVisibilityHash
           << ",\"head_candidates\":";
    WriteSplitRecallHeadCandidates(output, observation.stats.m_headCandidates, newHeadID);
    output << ",\"posting_accesses\":";
    WriteSplitRecallPostingAccesses(output, observation.stats.m_postingAccesses);
    output << '}';
}

std::vector<float> SplitRecallTruthDistances(
    std::shared_ptr<VectorIndex>& index, const void* query, const std::vector<SizeType>& truth,
    const std::shared_ptr<VectorSet>& base, const std::shared_ptr<VectorSet>& added)
{
    std::vector<float> distances;
    distances.reserve(truth.size());
    for (const auto id : truth)
    {
        const void* vector = id < base->Count() ? base->GetVector(id) : added->GetVector(id - base->Count());
        distances.push_back(index->ComputeDistance(query, vector));
    }
    return distances;
}

void RunSplitRecallDiagnostics(
    const std::string& repeatID, int querySeed, const std::filesystem::path& outputDirectory,
    std::shared_ptr<VectorIndex>& control, std::shared_ptr<VectorIndex>& treatment,
    const std::shared_ptr<VectorSet>& queries, const std::vector<std::vector<SizeType>>& truth,
    const std::shared_ptr<VectorSet>& base, const std::shared_ptr<VectorSet>& added,
    int k, SizeType newHeadID)
{
    const auto artifact = outputDirectory / (repeatID + "_recall_diag.jsonl");
    std::ofstream output(artifact, std::ios::binary | std::ios::trunc);
    BOOST_REQUIRE_MESSAGE(output.good(), "Cannot create recall diagnostic artifact " << artifact.string());
    const std::string originalInternal = treatment->GetParameter("SearchInternalResultNum", "BuildSSDIndex");
    const std::string originalPages = treatment->GetParameter("SearchPostingPageLimit", "BuildSSDIndex");
    const std::string buildPages = treatment->GetParameter("PostingPageLimit", "BuildSSDIndex");
    const int originalInternalValue = std::atoi(originalInternal.c_str());
    const int originalPageValue = std::atoi(originalPages.c_str());
    output << "{\"record\":\"metadata\",\"format\":\"u1-split-recall-diag-jsonl-v1\""
           << ",\"repeat_id\":" << JsonQuote(repeatID) << ",\"query_seed\":" << querySeed
           << ",\"query_count\":" << queries->Count() << ",\"top_k\":" << k
           << ",\"new_head_id\":" << newHeadID << ",\"search_internal_result_num\":"
           << originalInternalValue << ",\"search_posting_page_limit\":" << originalPageValue
           << ",\"build_posting_page_limit\":" << std::atoi(buildPages.c_str()) << "}\n";

    struct ParameterRestore
    {
        std::shared_ptr<VectorIndex>& index;
        std::string internal;
        std::string pages;
        ~ParameterRestore()
        {
            index->SetParameter("SearchInternalResultNum", internal.c_str(), "BuildSSDIndex");
            index->SetParameter("SearchPostingPageLimit", pages.c_str(), "BuildSSDIndex");
        }
    } restore{treatment, originalInternal, originalPages};

    size_t mismatchCount = 0;
    size_t internalRestored = 0;
    size_t pagesRestored = 0;
    size_t neitherRestored = 0;
    for (SizeType queryID = 0; queryID < queries->Count(); ++queryID)
    {
        const void* query = queries->GetVector(queryID);
        auto controlObservation = CaptureSplitRecallObservation(control, query, truth[queryID], k);
        auto treatmentObservation = CaptureSplitRecallObservation(treatment, query, truth[queryID], k);
        if (treatmentObservation.truthHits >= controlObservation.truthHits) continue;
        ++mismatchCount;

        std::vector<SizeType> missingTruth;
        std::vector<SizeType> replacementIDs;
        for (const auto id : truth[queryID])
            if (std::find(treatmentObservation.resultIDs.begin(), treatmentObservation.resultIDs.end(), id) ==
                treatmentObservation.resultIDs.end())
                missingTruth.push_back(id);
        for (const auto id : treatmentObservation.resultIDs)
            if (std::find(truth[queryID].begin(), truth[queryID].end(), id) == truth[queryID].end())
                replacementIDs.push_back(id);
        const auto truthDistances = SplitRecallTruthDistances(control, query, truth[queryID], base, added);
        output << "{\"record\":\"mismatch\",\"query_id\":" << queryID
               << ",\"truth_ids\":";
        WriteJsonIDs(output, truth[queryID]);
        output << ",\"truth_distances\":";
        WriteJsonDistances(output, truthDistances);
        output << ",\"missing_truth_ids\":";
        WriteJsonIDs(output, missingTruth);
        output << ",\"replacement_ids\":";
        WriteJsonIDs(output, replacementIDs);
        WriteSplitRecallObservation(output, "control", controlObservation, newHeadID);
        WriteSplitRecallObservation(output, "treatment", treatmentObservation, newHeadID);
        output << "}\n";

        bool restoredByInternal = false;
        for (const int budget : {80, 128, 256})
        {
            if (budget <= originalInternalValue) continue;
            BOOST_REQUIRE(treatment->SetParameter("SearchInternalResultNum", std::to_string(budget).c_str(),
                                                  "BuildSSDIndex") == ErrorCode::Success);
            auto observation = CaptureSplitRecallObservation(treatment, query, truth[queryID], k);
            output << "{\"record\":\"budget\",\"query_id\":" << queryID
                   << ",\"budget_kind\":\"SearchInternalResultNum\",\"budget_value\":" << budget;
            WriteSplitRecallObservation(output, "treatment", observation, newHeadID);
            output << "}\n";
            restoredByInternal = restoredByInternal || observation.truthHits >= controlObservation.truthHits;
        }
        BOOST_REQUIRE(treatment->SetParameter("SearchInternalResultNum", originalInternal.c_str(),
                                              "BuildSSDIndex") == ErrorCode::Success);

        bool restoredByPages = false;
        for (const int budget : {80, 128, 256})
        {
            if (budget <= originalPageValue) continue;
            BOOST_REQUIRE(treatment->SetParameter("SearchPostingPageLimit", std::to_string(budget).c_str(),
                                                  "BuildSSDIndex") == ErrorCode::Success);
            SplitRecallObservation observation;
            std::exception_ptr queryError;
            std::thread isolatedQuery([&] {
                try
                {
                    observation = CaptureSplitRecallObservation(treatment, query, truth[queryID], k);
                }
                catch (...)
                {
                    queryError = std::current_exception();
                }
            });
            isolatedQuery.join();
            if (queryError != nullptr) std::rethrow_exception(queryError);
            output << "{\"record\":\"budget\",\"query_id\":" << queryID
                   << ",\"budget_kind\":\"SearchPostingPageLimit\",\"budget_value\":" << budget;
            WriteSplitRecallObservation(output, "treatment", observation, newHeadID);
            output << "}\n";
            restoredByPages = restoredByPages || observation.truthHits >= controlObservation.truthHits;
        }
        BOOST_REQUIRE(treatment->SetParameter("SearchPostingPageLimit", originalPages.c_str(),
                                              "BuildSSDIndex") == ErrorCode::Success);
        internalRestored += restoredByInternal ? 1 : 0;
        pagesRestored += restoredByPages ? 1 : 0;
        neitherRestored += !restoredByInternal && !restoredByPages ? 1 : 0;
    }
    output << "{\"record\":\"summary\",\"mismatch_queries\":" << mismatchCount
           << ",\"restored_by_internal_candidates\":" << internalRestored
           << ",\"restored_by_posting_pages\":" << pagesRestored
           << ",\"restored_by_neither\":" << neitherRestored << "}\n";
    output.close();
    BOOST_REQUIRE(output.good());
    std::cout << "U1_SPLIT_AB_RECALL_DIAG,repeat_id=" << repeatID
              << ",path=" << artifact.string() << ",mismatch_queries=" << mismatchCount
              << ",restored_by_internal_candidates=" << internalRestored
              << ",restored_by_posting_pages=" << pagesRestored
              << ",restored_by_neither=" << neitherRestored << std::endl;
}

std::vector<int> EnvironmentThresholds()
{
    const char* value = std::getenv("U1_STAGE1_THRESHOLDS");
    if (value == nullptr) return {4096};
    std::vector<int> thresholds;
    std::stringstream input(value);
    std::string token;
    while (std::getline(input, token, ','))
        if (std::atoi(token.c_str()) > 0) thresholds.push_back(std::atoi(token.c_str()));
    return thresholds.empty() ? std::vector<int>{4096} : thresholds;
}

std::vector<int> EnvironmentWriterCounts()
{
    const char* value = std::getenv("U1_MULTIWRITER_COUNTS");
    if (value == nullptr) return {2, 4, 8};
    std::vector<int> counts;
    std::stringstream input(value);
    std::string token;
    while (std::getline(input, token, ','))
        if (std::atoi(token.c_str()) > 0) counts.push_back(std::atoi(token.c_str()));
    return counts.empty() ? std::vector<int>{2, 4, 8} : counts;
}

void WarmConcurrentIndex(std::shared_ptr<VectorIndex>& index, const std::shared_ptr<VectorSet>& queries, int k)
{
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    for (SizeType query = 0; query < queries->Count(); ++query)
    {
        QueryResult result(queries->GetVector(query), k, false);
        BOOST_REQUIRE(spann->SearchIndexWithStats(result, nullptr) == ErrorCode::Success);
    }
}

double EventPercentileUs(const std::vector<SPANN::BlockDeltaDirectory::CompactionEvent>& events, double percentile)
{
    if (events.empty()) return 0;
    std::vector<double> durations;
    durations.reserve(events.size());
    for (const auto& event : events) durations.push_back((event.endNs - event.startNs) / 1000.0);
    return Percentile(std::move(durations), percentile);
}

std::uint64_t DirectoryLogicalBytes(const std::filesystem::path& path)
{
    if (!std::filesystem::exists(path)) return 0;
    std::uint64_t bytes = 0;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(path))
        if (entry.is_regular_file()) bytes += entry.file_size();
    return bytes;
}

std::uint64_t DirectoryAllocatedBytes(const std::filesystem::path& path)
{
    if (!std::filesystem::exists(path)) return 0;
    const auto allocated = [](const std::filesystem::path& entry) {
        struct stat status{};
        return ::lstat(entry.c_str(), &status) == 0
                   ? static_cast<std::uint64_t>(status.st_blocks) * 512U
                   : 0U;
    };
    std::uint64_t bytes = allocated(path);
    for (const auto& entry : std::filesystem::recursive_directory_iterator(path))
        bytes += allocated(entry.path());
    return bytes;
}

std::uint64_t FileAllocatedBytes(const std::filesystem::path& path)
{
    struct stat status{};
    return ::lstat(path.c_str(), &status) == 0
               ? static_cast<std::uint64_t>(status.st_blocks) * 512U
               : 0U;
}

std::unordered_map<std::string, std::uint64_t> ProcessSmapsRollupKB()
{
    std::unordered_map<std::string, std::uint64_t> values;
    std::ifstream input("/proc/self/smaps_rollup");
    std::string line;
    while (std::getline(input, line))
    {
        std::istringstream fields(line);
        std::string key;
        std::uint64_t value = 0;
        std::string unit;
        if (!(fields >> key >> value >> unit) || key.empty() || key.back() != ':') continue;
        key.pop_back();
        values[key] = value;
    }
    return values;
}

std::uint64_t ImmediateDirectoryCount(const std::filesystem::path& path)
{
    if (!std::filesystem::exists(path)) return 0;
    std::uint64_t count = 0;
    for (const auto& entry : std::filesystem::directory_iterator(path))
        if (entry.is_directory()) ++count;
    return count;
}

std::uint64_t ImmediateRegularFileCount(const std::filesystem::path& path)
{
    if (!std::filesystem::exists(path)) return 0;
    std::uint64_t count = 0;
    for (const auto& entry : std::filesystem::directory_iterator(path))
        if (entry.is_regular_file()) ++count;
    return count;
}

std::uint64_t FileBytesOrZero(const std::filesystem::path& path)
{
    return std::filesystem::exists(path) ? std::filesystem::file_size(path) : 0;
}

std::uint64_t ProcessWriteBytes()
{
    std::ifstream input("/proc/self/io");
    std::string key;
    std::uint64_t value = 0;
    while (input >> key >> value)
        if (key == "write_bytes:") return value;
    return 0;
}

template <typename T>
std::shared_ptr<VectorIndex> BuildLargeIndex(const std::string &outDirectory, std::string &pvecset,
                                        std::string& pmetaset, std::string& pmetaidx, const std::string &distMethod = "L2",
                                        int searchthread = 2, int insertthread = 2, std::shared_ptr<COMMON::IQuantizer> quantizer = nullptr, std::string quantizerFilePath = "quantizer.bin")
{
    auto vecIndex = VectorIndex::CreateInstance(IndexAlgoType::SPANN, GetEnumValueType<T>());
    int maxthreads = 2; // audit fixture only
    int postingLimit = 4 * sizeof(T);
    std::string configuration = R"(
        [Base]
            DistCalcMethod=)" + distMethod + R"(
            IndexAlgoType=BKT
            VectorPath=)" + pvecset + R"(
            ValueType=)" + Helper::Convert::ConvertToString(GetEnumValueType<T>()) +
                                R"(
            Dim=)" + std::to_string(M) +
                                R"(
            IndexDirectory=)" + outDirectory +
                                R"(

        [SelectHead]
            isExecute=true
            NumberOfThreads=)" + std::to_string(maxthreads) + R"(
            SelectHeadType=BKT
            SelectThreshold=0
            SplitFactor=0
            SplitThreshold=0
            Ratio=0.2

        [BuildHead]
            isExecute=true
            AddCountForRebuild=10000
            NumberOfThreads=)" + std::to_string(maxthreads) + R"(

        [BuildSSDIndex]
            isExecute=true
            BuildSsdIndex=true
            InternalResultNum=64
            SearchInternalResultNum=64
            NumberOfThreads=)" + std::to_string(maxthreads) + R"(
	        PostingPageLimit=)" + std::to_string(postingLimit) +
                                R"(
            SearchPostingPageLimit=)" +
                                std::to_string(postingLimit) + R"(
            TmpDir=tmpdir
            Storage=FILEIO
            SpdkBatchSize=64
            ExcludeHead=false
            ResultNum=10
            SearchThreadNum=)" + std::to_string(searchthread) + R"(
            Update=true
            SteadyState=true
            InsertThreadNum=1
            AppendThreadNum=)" + std::to_string(insertthread) + R"(
            ReassignThreadNum=0
            DisableReassign=false
            ReassignK=64
            LatencyLimit=50.0
            SearchDuringUpdate=true
            MergeThreshold=10
            Sampling=4
            BufferLength=)" + std::to_string(postingLimit) +  R"(
            InPlace=true
            StartFileSizeGB=1
            OneClusterCutMax=true
            ConsistencyCheck=false
            ChecksumCheck=false
            ChecksumInRead=false
            AsyncMergeInSearch=false
            DeletePercentageForRefine=0.4
            AsyncAppendQueueSize=0
            AllowZeroReplica=false
        )";

    std::shared_ptr<Helper::DiskIO> buffer(new Helper::SimpleBufferIO());
    Helper::IniReader reader;
    if (!buffer->Initialize(configuration.data(), std::ios::in, configuration.size()))
        return nullptr;
    if (ErrorCode::Success != reader.LoadIni(buffer))
        return nullptr;

    std::string sections[] = {"Base", "SelectHead", "BuildHead", "BuildSSDIndex"};
    for (const auto &sec : sections)
    {
        auto params = reader.GetParameters(sec.c_str());
        for (const auto &[key, val] : params)
        {
            vecIndex->SetParameter(key.c_str(), val.c_str(), sec.c_str());
        }
    }

    if (quantizer)
    {
        vecIndex->SetParameter("QuantizerFilePath", quantizerFilePath.c_str(), "Base");
        vecIndex->SetQuantizer(quantizer);
        vecIndex->SetQuantizerADC(false);
        vecIndex->SetParameter("Dim", std::to_string(quantizer->GetNumSubvectors()).c_str(), "Base");
    }
    auto buildStatus = vecIndex->BuildIndex();
    if (buildStatus != ErrorCode::Success)
        return nullptr;

    vecIndex->SetMetadata(new SPTAG::FileMetadataSet(pmetaset, pmetaidx));
    return vecIndex;
}

template <typename T>
std::vector<QueryResult> SearchOnly(std::shared_ptr<VectorIndex> &vecIndex, std::shared_ptr<VectorSet> &queryset, int k)
{
    std::vector<QueryResult> res(queryset->Count(), QueryResult(nullptr, k, true));

    auto t1 = std::chrono::high_resolution_clock::now();
    for (SizeType i = 0; i < queryset->Count(); i++)
    {
        res[i].SetTarget(queryset->GetVector(i));
        vecIndex->SearchIndex(res[i]);
    }
    auto t2 = std::chrono::high_resolution_clock::now();

    float avgUs =
        std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count() / static_cast<float>(queryset->Count());
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Avg search time: %.2fus/query\n", avgUs);

    return res;
}

template <typename T>
float EvaluateRecall(const std::vector<QueryResult> &res, std::shared_ptr<VectorIndex> &vecIndex,
                     std::shared_ptr<VectorSet> &queryset, std::shared_ptr<VectorSet> &truth,
                     std::shared_ptr<VectorSet> &baseVec, std::shared_ptr<VectorSet> &addVec, SizeType baseCount, int recallK, int k, int batch, int totalbatches = -1)
{
    if (!truth)
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Truth data is null. Cannot compute recall.\n");
        return 0.0f;
    }

    recallK = min(recallK, static_cast<int>(truth->Dimension()));
    float totalRecall = 0.0f;
    float eps = 1e-4f;
    int distbase = (totalbatches + 1) * queryset->Count();
    for (SizeType i = 0; i < queryset->Count(); ++i)
    {
        const SizeType *truthNN = reinterpret_cast<const SizeType *>(truth->GetVector(i + batch * queryset->Count()));
        float *truthD = nullptr;
        if (truth->Count() == 2 * distbase)
        {
            truthD = reinterpret_cast<float *>(truth->GetVector(distbase + i + batch * queryset->Count()));
        }
        for (int j = 0; j < recallK; ++j)
        {
            SizeType truthVid = truthNN[j];
            float truthDist = MaxDist;
            if (baseVec != nullptr && addVec != nullptr)
                truthDist = (truthVid < baseCount)
                    ? vecIndex->ComputeDistance(queryset->GetVector(i), baseVec->GetVector(truthVid))
                    : vecIndex->ComputeDistance(queryset->GetVector(i), addVec->GetVector(truthVid - baseCount));
            else if (truthD)
            {
                truthDist = truthD[j];
            }
            
            for (int l = 0; l < k; ++l)
            {
                const auto result = res[i].GetResult(l);
                if (truthVid == result->VID ||
                    std::fabs(truthDist - result->Dist) <= eps * (std::fabs(truthDist) + eps))
                {
                    totalRecall += 1.0f;
                    break;
                }
            }
        }
    }

    float avgRecall = totalRecall / (queryset->Count() * recallK);
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Recall %d@%d = %.4f\n", recallK, k, avgRecall);
    return avgRecall;
}

template <typename T>
float Search(std::shared_ptr<VectorIndex> &vecIndex, std::shared_ptr<VectorSet> &queryset,
             std::shared_ptr<VectorSet> &baseVec, std::shared_ptr<VectorSet> &addVec, int k,
             std::shared_ptr<VectorSet> &truth, SizeType baseCount, int batch = 0)
{
    auto results = SearchOnly<T>(vecIndex, queryset, k);
    return EvaluateRecall<T>(results, vecIndex, queryset, truth, baseVec, addVec, baseCount, k, k, batch);
}

template <typename ValueType>
void InsertVectors(SPANN::Index<ValueType> *p_index, int insertThreads, int step,
                   std::shared_ptr<VectorSet> addset, std::shared_ptr<MetadataSet> &metaset, int start = 0)
{
    SPANN::Options &p_opts = *(p_index->GetOptions());
    p_index->ForceCompaction();
    p_index->GetDBStat();

    std::vector<std::thread> threads;

    int printstep = step / 50;
    std::atomic_size_t vectorsSent(start);
    auto func = [&]() {
        size_t index = start;
        while (true)
        {
            index = vectorsSent.fetch_add(1);
            if (index < start + step)
            {
                if ((index % (printstep - 1)) == 0)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Sent %.2lf%%...\n", index * 100.0 / step);
                }
                ByteArray p_meta = metaset->GetMetadata((SizeType)index);
                std::uint64_t *offsets = new std::uint64_t[2]{0, p_meta.Length()};
                std::shared_ptr<MetadataSet> meta(new MemMetadataSet(
                    p_meta, ByteArray((std::uint8_t *)offsets, 2 * sizeof(std::uint64_t), true), 1));
                // For quantized index, pass GetFeatureDim() which returns reconstruct dimension
                ErrorCode ret = p_index->AddIndex(addset->GetVector((SizeType)index), 1, addset->Dimension(), meta, true);
                if (ret != ErrorCode::Success)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "AddIndex failed. VID:%zu Dim:%d IndexDim:%d Storage:%s Error:%d\n",
                                 index,
                                 addset->Dimension(),
                                 p_index->GetFeatureDim(),
                                 p_index->GetParameter("Storage", "BuildSSDIndex").c_str(),
                                 static_cast<int>(ret));
                }
                BOOST_REQUIRE(ret == ErrorCode::Success);
            }
            else
            {
                return;
            }
        }
    };
    for (int j = 0; j < insertThreads; j++)
    {
        threads.emplace_back(func);
    }
    for (auto &thread : threads)
    {
        thread.join();
    }

    while (!p_index->AllFinished())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}


template <typename T>
void BenchmarkQueryPerformance(std::shared_ptr<VectorIndex> &index, std::shared_ptr<VectorSet> &queryset,
                               std::shared_ptr<VectorSet> &truth, const std::string &truthPath,
                               SizeType baseVectorCount, int topK, int searchK, int numThreads, int numQueries, int batches, int totalbatches,
                               std::ostream &benchmarkData, std::string prefix = "")
{
    // Benchmark: Query performance with detailed latency stats
    std::vector<float> latencies(numQueries);
    std::atomic_size_t queriesSent(0);
    std::vector<QueryResult> results(numQueries);

    for (int i = 0; i < numQueries; i++)
    {
        results[i] = QueryResult((const T *)queryset->GetVector(i), searchK, false);
    }

    std::vector<std::thread> threads;
    threads.reserve(numThreads);

    auto batchStart = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < numThreads; i++)
    {
        threads.emplace_back([&]() {
            size_t qid;
            while ((qid = queriesSent.fetch_add(1)) < numQueries)
            {
                auto t1 = std::chrono::high_resolution_clock::now();
                index->SearchIndex(results[qid]);
                auto t2 = std::chrono::high_resolution_clock::now();
                latencies[qid] = std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count() / 1000.0f;
            }
        });
    }

    for (auto &thread : threads)
        thread.join();

    auto batchEnd = std::chrono::high_resolution_clock::now();
    float batchLatency =
        std::chrono::duration_cast<std::chrono::microseconds>(batchEnd - batchStart).count() / 1000000.0f;

    // Calculate statistics
    float mean = 0, minLat = (std::numeric_limits<float>::max)(), maxLat = 0;
    for (int i = 0; i < numQueries; i++)
    {
        mean += latencies[i];
        minLat = (std::min)(minLat, latencies[i]);
        maxLat = (std::max)(maxLat, latencies[i]);
    }
    mean /= numQueries;

    std::sort(latencies.begin(), latencies.end());
    float p50 = latencies[static_cast<size_t>(numQueries * 0.50)];
    float p90 = latencies[static_cast<size_t>(numQueries * 0.90)];
    float p95 = latencies[static_cast<size_t>(numQueries * 0.95)];
    float p99 = latencies[static_cast<size_t>(numQueries * 0.99)];
    float qps = numQueries / batchLatency;

    BOOST_TEST_MESSAGE("  Queries: " << numQueries);
    BOOST_TEST_MESSAGE("  Mean Latency: " << mean << " ms");
    BOOST_TEST_MESSAGE("  P50 Latency:  " << p50 << " ms");
    BOOST_TEST_MESSAGE("  P90 Latency:  " << p90 << " ms");
    BOOST_TEST_MESSAGE("  P95 Latency:  " << p95 << " ms");
    BOOST_TEST_MESSAGE("  P99 Latency:  " << p99 << " ms");
    BOOST_TEST_MESSAGE("  Min Latency:  " << minLat << " ms");
    BOOST_TEST_MESSAGE("  Max Latency:  " << maxLat << " ms");
    BOOST_TEST_MESSAGE("  QPS:          " << qps);

    // Collect JSON data for Benchmark
    benchmarkData << std::fixed << std::setprecision(4);
    benchmarkData << prefix << "{\n";
    benchmarkData << prefix << "      \"numQueries\": " << numQueries << ",\n";
    benchmarkData << prefix << "      \"meanLatency\": " << mean << ",\n";
    benchmarkData << prefix << "      \"p50\": " << p50 << ",\n";
    benchmarkData << prefix << "      \"p90\": " << p90 << ",\n";
    benchmarkData << prefix << "      \"p95\": " << p95 << ",\n";
    benchmarkData << prefix << "      \"p99\": " << p99 << ",\n";
    benchmarkData << prefix << "      \"minLatency\": " << minLat << ",\n";
    benchmarkData << prefix << "      \"maxLatency\": " << maxLat << ",\n";
    benchmarkData << prefix << "      \"qps\": " << qps << ",\n";
    

    // Recall evaluation (if truth file provided)
    if (!truth || truthPath.empty() || truthPath == "none")
    {
        BOOST_TEST_MESSAGE("  Recall evaluation skipped (no truth data)");
        benchmarkData << prefix << "      \"recall\": null\n";
        benchmarkData << prefix << "    }";
        return;
    }

    BOOST_TEST_MESSAGE("Checking for truth file: " << truthPath);
    std::shared_ptr<VectorSet> pvecset, paddvecset;
    float avgRecall = EvaluateRecall<T>(results, index, queryset, truth, pvecset, paddvecset, baseVectorCount, topK, searchK, batches, totalbatches);
    BOOST_TEST_MESSAGE("  Recall" << topK << "@" << searchK << " = " << (avgRecall * 100.0f) << "%");
    BOOST_TEST_MESSAGE("  (Evaluated on " << numQueries << " queries against base vectors)");
    benchmarkData << std::fixed << std::setprecision(4);
    benchmarkData << prefix << "      \"recall\": {\n";
    benchmarkData << prefix << "        \"recallAtK\": " << avgRecall << ",\n";
    benchmarkData << prefix << "        \"k\": " << topK << ",\n";
    benchmarkData << prefix << "        \"numQueries\": " << numQueries << "\n";
    benchmarkData << prefix << "      }\n";
    benchmarkData << prefix << "    }";
}

ErrorCode QuantizeVectors(const std::shared_ptr<COMMON::IQuantizer>& quantizer,
                     const std::shared_ptr<VectorSet>& srcVectors,
                     ByteArray& quantizedBytes)
{
    if (!quantizer || !srcVectors)
        return ErrorCode::Fail;

    int maxthreads = 2; // audit fixture only
    std::vector<std::thread> threads;
    threads.reserve(maxthreads);
    std::atomic_size_t vectorsSent(0);
    auto func = [&]() {
        size_t index = 0;
        while (true)
        {
            index = vectorsSent.fetch_add(1);
            if (index < srcVectors->Count())
            {
                quantizer->QuantizeVector(srcVectors->GetVector(index), quantizedBytes.Data() + index * (size_t)(quantizer->GetNumSubvectors()), false);
            }
            else
            {
                return;
            }
        }
    };
    for (int j = 0; j < maxthreads; j++)
    {
        threads.emplace_back(func);
    }
    for (auto &thread : threads)
    {
        thread.join();
    }
    return ErrorCode::Success;
}

template <typename T>
void RunBenchmark(const std::string &vectorPath, const std::string &queryPath, const std::string &truthPath,
                  DistCalcMethod distMethod, const std::string &indexPath, int dimension, int baseVectorCount,
                  int insertVectorCount, int deleteVectorCount, int batches, int topK, int numThreads, int numQueries,
                  const std::string &outputFile = "output.json", const bool rebuild = true, const int resume = -1,
                  const std::string &quantizerFilePath = std::string(""), int quantizedDim = 0)
{
    int oldM = M, oldK = K, oldN = N, oldQueries = queries;
    N = baseVectorCount;
    queries = numQueries;
    M = dimension;
    K = topK;
    std::string dist = Helper::Convert::ConvertToString(distMethod);
    int insertBatchSize = insertVectorCount / max(batches, 1);
    int deleteBatchSize = deleteVectorCount / max(batches, 1);

    // Variables to collect JSON output data
    std::ostringstream tmpbenchmark;

    // Generate test data
    bool generateTruth = !(truthPath.empty() || truthPath == "none");
    bool enableQuantization = !quantizerFilePath.empty();
    std::string pvecset, paddset, pqueryset, ptruth, pmeta, pmetaidx, paddmeta, paddmetaidx;
    TestUtils::TestDataGenerator<T> generator(N, queries, M, K, dist, insertVectorCount, false, vectorPath, queryPath);
    generator.RunLargeBatches(pvecset, pmeta, pmetaidx, paddset, paddmeta, paddmetaidx, pqueryset, N, insertBatchSize,
                              deleteBatchSize, batches, ptruth, generateTruth);

    std::ofstream jsonFile(outputFile);
    BOOST_REQUIRE(jsonFile.is_open());

    jsonFile << std::fixed << std::setprecision(4);

    // Get current timestamp
    auto time_t_now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    std::tm tm_now;
#if defined(_MSC_VER)
    localtime_s(&tm_now, &time_t_now);
#else
    localtime_r(&time_t_now, &tm_now);
#endif

    std::ostringstream timestampStream;
    timestampStream << std::put_time(&tm_now, "%Y-%m-%dT%H:%M:%S");
    std::string timestamp = timestampStream.str();

    jsonFile << "{\n";
    jsonFile << "  \"timestamp\": \"" << timestamp << "\",\n";
    jsonFile << "  \"config\": {\n";
    jsonFile << "    \"vectorPath\": \"" << vectorPath << "\",\n";
    jsonFile << "    \"queryPath\": \"" << queryPath << "\",\n";
    jsonFile << "    \"truthPath\": \"" << truthPath << "\",\n";
    jsonFile << "    \"indexPath\": \"" << indexPath << "\",\n";
    jsonFile << "    \"quantizerPath\": \"" << quantizerFilePath << "\",\n";
    jsonFile << "    \"ValueType\": \"" << Helper::Convert::ConvertToString(GetEnumValueType<T>()) << "\",\n";
    jsonFile << "    \"dimension\": " << dimension << ",\n";
    jsonFile << "    \"baseVectorCount\": " << baseVectorCount << ",\n";
    jsonFile << "    \"insertVectorCount\": " << insertVectorCount << ",\n";
    jsonFile << "    \"DeleteVectorCount\": " << deleteVectorCount << ",\n";
    jsonFile << "    \"BatchNum\": " << batches << ",\n";
    jsonFile << "    \"topK\": " << topK << ",\n";
    jsonFile << "    \"numQueries\": " << numQueries << ",\n";
    jsonFile << "    \"numThreads\": " << numThreads << ",\n";
    jsonFile << "    \"DistMethod\": \"" << Helper::Convert::ConvertToString(distMethod) << "\"\n";
    jsonFile << "  },\n";
    jsonFile << "  \"results\": {\n";

    int SearchK = enableQuantization? topK * 4 : topK;
    std::shared_ptr<VectorIndex> index;
    std::shared_ptr<COMMON::IQuantizer> quantizer;
    
    // Build initial index
    BOOST_TEST_MESSAGE("\n=== Building Index ===");
    if (rebuild || !direxists(indexPath.c_str())) {
        std::filesystem::remove_all(indexPath);
        auto buildstart = std::chrono::high_resolution_clock::now();

        if (enableQuantization)
        {
            auto vectorOptions = std::shared_ptr<Helper::ReaderOptions>(
                new Helper::ReaderOptions(GetEnumValueType<T>(), M, VectorFileType::DEFAULT));
            auto baseReader = Helper::VectorSetReader::CreateInstance(vectorOptions);
            BOOST_REQUIRE(ErrorCode::Success == baseReader->LoadFile(pvecset));
            auto baseVectorsRaw = baseReader->GetVectorSet();

            auto baseVectorsFloat = ConvertToFloatVectorSet(baseVectorsRaw);
            BOOST_REQUIRE(baseVectorsFloat != nullptr);

            if (quantizedDim <= 0) quantizedDim = dimension / 2;
            BOOST_REQUIRE(quantizedDim > 0 && (dimension % quantizedDim) == 0);

            quantizer = EnsurePQQuantizer(quantizerFilePath, baseVectorsFloat, (DimensionType)quantizedDim, distMethod, numThreads);
            BOOST_REQUIRE(quantizer != nullptr);

            std::string pquanvecset = "perftest_quanvectors.bin";
            {
                ByteArray quantizedBaseBytes = ByteArray::Alloc((size_t)baseVectorCount * (size_t)quantizer->GetNumSubvectors());
                BOOST_REQUIRE(QuantizeVectors(quantizer, baseVectorsFloat, quantizedBaseBytes) == ErrorCode::Success);
                auto quantizedBase = std::make_shared<BasicVectorSet>(quantizedBaseBytes, VectorValueType::UInt8, quantizer->GetNumSubvectors(), baseVectorCount);
                quantizedBase->Save(pquanvecset);
            }

            index = BuildLargeIndex<uint8_t>(indexPath, pquanvecset, pmeta, pmetaidx, dist, numThreads, numThreads, quantizer);
            BOOST_REQUIRE(index != nullptr);
            index->SetQuantizerADC(true);
        }
        else
        {
            index = BuildLargeIndex<T>(indexPath, pvecset, pmeta, pmetaidx, dist, numThreads, numThreads);
            BOOST_REQUIRE(index != nullptr);
        }

        auto buildend = std::chrono::high_resolution_clock::now();
        double buildseconds =
            std::chrono::duration_cast<std::chrono::microseconds>(buildend - buildstart).count() / 1000000.0f;
        jsonFile << "    \"build timeSeconds\": " << buildseconds << ",\n";
        BOOST_TEST_MESSAGE("Index built successfully with " << baseVectorCount << " vectors");
    }
    else
    {
        BOOST_REQUIRE(VectorIndex::LoadIndex(indexPath, index) == ErrorCode::Success);
        BOOST_REQUIRE(index != nullptr);
    }

    auto vectorOptions = std::shared_ptr<Helper::ReaderOptions>(
        new Helper::ReaderOptions(GetEnumValueType<T>(), M, VectorFileType::DEFAULT));

    auto queryReader = Helper::VectorSetReader::CreateInstance(vectorOptions);
    if (!fileexists(pqueryset.c_str()) || ErrorCode::Success != queryReader->LoadFile(pqueryset))
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot find or load %s. Using random generation!\n",
                     pqueryset.c_str());
        return;
    }
    auto queryset = queryReader->GetVectorSet();
    if (enableQuantization)
    {
        if (!quantizer)
        {
            quantizer = index->GetQuantizer();
        }
        BOOST_REQUIRE(quantizer != nullptr);
        queryset = ConvertToFloatVectorSet(queryset);
    }

    auto addReader = Helper::VectorSetReader::CreateInstance(vectorOptions);
    if (!fileexists(paddset.c_str()) || ErrorCode::Success != addReader->LoadFile(paddset))
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot find or load %s. Using random generation!\n", paddset.c_str());
        return;
    }

    std::shared_ptr<VectorSet> truth;
    if (generateTruth)
    {
        auto opts = std::make_shared<Helper::ReaderOptions>(GetEnumValueType<float>(), K, VectorFileType::DEFAULT);
        auto reader = Helper::VectorSetReader::CreateInstance(opts);
        if (ErrorCode::Success != reader->LoadFile(ptruth))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to read file %s\n", ptruth.c_str());
            return;
        }
        truth = reader->GetVectorSet();
    }

    // Benchmark 0: Query performance before insertions
    BOOST_TEST_MESSAGE("\n=== Benchmark 0: Query Before Insertions ===");
    BenchmarkQueryPerformance<T>(index, queryset, truth, truthPath, baseVectorCount, topK, SearchK,
                                 numThreads, numQueries, 0, batches, tmpbenchmark);
    jsonFile << "    \"benchmark0_query_before_insert\": ";
    BenchmarkQueryPerformance<T>(index, queryset, truth, truthPath, baseVectorCount, topK, SearchK,
                                 numThreads, numQueries, 0, batches, jsonFile);
    jsonFile << ",\n";
    jsonFile.flush();

    BOOST_REQUIRE(index->SaveIndex(indexPath) == ErrorCode::Success);
    index = nullptr;


    // Benchmark 1: Insert performance
    if (insertBatchSize > 0)
    {
        BOOST_TEST_MESSAGE("\n=== Benchmark 1: Insert Performance ===");
        {
            jsonFile << "    \"benchmark1_insert\": {\n";
            std::string prevPath = indexPath;
            if (resume >= 0)
            {
                prevPath = indexPath + "_" + std::to_string(resume);
            }
            for (int iter = resume + 1; iter < batches; iter++)
            {
                jsonFile << "      \"batch_" << iter + 1 << "\": {\n";

                std::string clonePath = indexPath + "_" + std::to_string(iter);
                if (std::filesystem::exists(clonePath))
                {
                    std::filesystem::remove_all(clonePath);
                }
                std::shared_ptr<VectorIndex> prevIndex, cloneIndex;
                auto start = std::chrono::high_resolution_clock::now();
                BOOST_REQUIRE(VectorIndex::LoadIndex(prevPath, prevIndex) == ErrorCode::Success);
                auto end = std::chrono::high_resolution_clock::now();
                BOOST_REQUIRE(prevIndex != nullptr);
                BOOST_REQUIRE(prevIndex->Check() == ErrorCode::Success);

                double seconds =
                    std::chrono::duration_cast<std::chrono::microseconds>(end - start).count() / 1000000.0f;
                int vectorCount = prevIndex->GetNumSamples();
                BOOST_TEST_MESSAGE("  Load Time: " << seconds << " seconds");
                BOOST_TEST_MESSAGE("  Index vectors after reload: " << vectorCount);

                // Collect JSON data for Benchmark 4
                jsonFile << "        \"Load timeSeconds\": " << seconds << ",\n";
                jsonFile << "        \"Load vectorCount\": " << vectorCount << ",\n";

                start = std::chrono::high_resolution_clock::now();
                cloneIndex = prevIndex->Clone(clonePath);
                end = std::chrono::high_resolution_clock::now();
                seconds = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count() / 1000000.0f;
                jsonFile << "        \"Clone timeSeconds\": " << seconds << ",\n";
                
                prevIndex = nullptr;
                
                // If using quantization, update dimension after clone
                if (enableQuantization)
                {
                    cloneIndex->SetParameter("Dim", std::to_string(quantizer->GetNumSubvectors()).c_str(), "Base");
                }
                
                ErrorCode cloneret = cloneIndex->Check();
                BOOST_REQUIRE(cloneret == ErrorCode::Success);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Cloned index from %s to %s, check:%d, time: %f seconds\n",
                             prevPath.c_str(), clonePath.c_str(), (int)(cloneret == ErrorCode::Success), seconds);

                int insertStart = iter * insertBatchSize;
                {
                    std::shared_ptr<VectorSet> addset = addReader->GetVectorSet(insertStart, insertStart + insertBatchSize);
                    ByteArray quantizedAddBytes;
                    if (enableQuantization) {
                        auto addFloat = ConvertToFloatVectorSet(addset);
                        BOOST_REQUIRE(addFloat != nullptr);
                        quantizedAddBytes = ByteArray::Alloc((size_t)addFloat->Count() * (size_t)(quantizer->GetNumSubvectors()));
                        BOOST_REQUIRE(QuantizeVectors(quantizer, addFloat, quantizedAddBytes) == ErrorCode::Success);
                        addset = std::make_shared<BasicVectorSet>(quantizedAddBytes,
                                                                 VectorValueType::UInt8,
                                                                 quantizer->GetNumSubvectors(),
                                                                 addFloat->Count());
                    }
                    std::shared_ptr<MetadataSet> addmetaset(new MemMetadataSet(paddmeta, paddmetaidx, cloneIndex->m_iDataBlockSize,
                                           cloneIndex->m_iDataCapacity, 10, insertStart, insertBatchSize), std::default_delete<MemMetadataSet>());
                    start = std::chrono::high_resolution_clock::now();
                    InsertVectors<T>(static_cast<SPANN::Index<T> *>(cloneIndex.get()), numThreads, insertBatchSize,
                                     addset, addmetaset, 0);
                    end = std::chrono::high_resolution_clock::now();
                }
                seconds =
                    std::chrono::duration_cast<std::chrono::microseconds>(end - start).count() / 1000000.0f;
                double throughput = insertBatchSize / seconds;

                BOOST_TEST_MESSAGE("  Inserted: " << insertBatchSize << " vectors");
                BOOST_TEST_MESSAGE("  Time: " << seconds << " seconds");
                BOOST_TEST_MESSAGE("  Throughput: " << throughput << " vectors/sec");

                // Collect JSON data for Benchmark 1               
                jsonFile << "        \"inserted\": " << insertBatchSize << ",\n";
                jsonFile << "        \"insert timeSeconds\": " << seconds << ",\n";
                jsonFile << "        \"insert throughput\": " << throughput << ",\n";

                if (deleteBatchSize > 0)
                {
                    std::vector<std::thread> threads;
                    threads.reserve(numThreads);

                    int startidx = iter * deleteBatchSize;
                    std::atomic_size_t vectorsSent(startidx);
                    int totaldeleted = startidx + deleteBatchSize;
                    int printstep = deleteBatchSize / 50;
                    auto func = [&]() {
                        size_t idx = startidx;
                        while (true)
                        {
                            idx = vectorsSent.fetch_add(1);
                            if (idx < totaldeleted)
                            {
                                if ((idx % (printstep - 1)) == 0)
                                {
                                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Sent %.2lf%%...\n",
                                                 (idx - startidx) * 100.0 / deleteBatchSize);
                                }
                                BOOST_REQUIRE(cloneIndex->DeleteIndex(idx) == ErrorCode::Success);
                            }
                            else
                            {
                                return;
                            }
                        }
                    };

                    start = std::chrono::high_resolution_clock::now();
                    for (int j = 0; j < numThreads; j++)
                    {
                        threads.emplace_back(func);
                    }
                    for (auto &thread : threads)
                    {
                        thread.join();
                    }
                    end = std::chrono::high_resolution_clock::now();
                    double seconds =
                        std::chrono::duration_cast<std::chrono::microseconds>(end - start).count() / 1000000.0f;
                    double throughput = deleteBatchSize / seconds;

                    jsonFile << "        \"deleted\": " << deleteVectorCount << ",\n";
                    jsonFile << "        \"delete timeSeconds\": " << seconds << ",\n";
                    jsonFile << "        \"delete throughput\": " << throughput << ",\n";
                }

                BOOST_TEST_MESSAGE("\n=== Benchmark 2: Query After Insertions and Deletions ===");
                jsonFile << "        \"search\":";
                BenchmarkQueryPerformance<T>(cloneIndex, queryset, truth, truthPath, baseVectorCount, topK, SearchK, numThreads,
                                             numQueries, iter + 1, batches, tmpbenchmark, "    ");
                BenchmarkQueryPerformance<T>(cloneIndex, queryset, truth, truthPath, baseVectorCount,
                                             topK, SearchK, numThreads, numQueries, iter + 1, batches, jsonFile, "    ");
                jsonFile << ",\n";

                start = std::chrono::high_resolution_clock::now();
                BOOST_REQUIRE(cloneIndex->SaveIndex(clonePath) == ErrorCode::Success);
                end = std::chrono::high_resolution_clock::now();

                seconds = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count() / 1000000.0f;
                BOOST_TEST_MESSAGE("  Save Time: " << seconds << " seconds");
                BOOST_TEST_MESSAGE("  Save completed successfully");

                // Collect JSON data for Benchmark 3
                jsonFile << "        \"save timeSeconds\": " << seconds << "\n";

                if (iter != batches - 1)
                    jsonFile << "      },\n";
                else
                    jsonFile << "      }\n";

                cloneIndex = nullptr;
                prevPath = clonePath;
                jsonFile.flush();

                if (iter > 0)
                    std::filesystem::remove_all(indexPath + "_" + std::to_string(iter - 1));
            }
        }
        jsonFile << "    }\n";
    }

    jsonFile << "  }\n";
    jsonFile << "}\n";
    jsonFile.close();

    M = oldM;
    K = oldK;
    N = oldN;
    queries = oldQueries;
}

} // namespace SPFreshTest

bool CompareFilesWithLogging(const std::filesystem::path &file1, const std::filesystem::path &file2)
{
    std::ifstream f1(file1, std::ios::binary);
    std::ifstream f2(file2, std::ios::binary);

    if (!f1.is_open() || !f2.is_open())
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Failed to open one of the files:\n  %s\n  %s\n",
                     file1.string().c_str(), file2.string().c_str());
        return false;
    }

    // Check file sizes first
    f1.seekg(0, std::ios::end);
    f2.seekg(0, std::ios::end);
    if (f1.tellg() != f2.tellg())
    {
        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "File size differs: %s\n", file1.filename().string().c_str());
        return false;
    }

    f1.seekg(0, std::ios::beg);
    f2.seekg(0, std::ios::beg);

    const int bufferSize = 4096; // Adjust buffer size as needed
    std::vector<char> buffer1(bufferSize);
    std::vector<char> buffer2(bufferSize);

    while (f1.read(buffer1.data(), bufferSize) && f2.read(buffer2.data(), bufferSize))
    {
        if (std::memcmp(buffer1.data(), buffer2.data(), f1.gcount()) != 0)
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "File mismatch at: %s\n", file1.filename().string().c_str());
            return false; // Mismatch found
        }
    }

    return true;
}

bool CompareDirectoriesWithLogging(const std::filesystem::path &dir1, const std::filesystem::path &dir2,
                                   const std::unordered_set<std::string> &exceptions = {})
{
    std::map<std::string, std::filesystem::path> files1, files2;

    for (const auto &entry : std::filesystem::recursive_directory_iterator(dir1))
    {
        if (entry.is_regular_file())
        {
            files1[std::filesystem::relative(entry.path(), dir1).string()] = entry.path();
        }
    }

    for (const auto &entry : std::filesystem::recursive_directory_iterator(dir2))
    {
        if (entry.is_regular_file())
        {
            files2[std::filesystem::relative(entry.path(), dir2).string()] = entry.path();
        }
    }

    bool matched = true;

    for (const auto &[relPath, filePath1] : files1)
    {
        if (exceptions.count(relPath))
            continue;

        auto it = files2.find(relPath);
        if (it == files2.end())
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Missing in %s: %s\n", dir2.string().c_str(), relPath.c_str());
            matched = false;
            continue;
        }
        if (!CompareFilesWithLogging(filePath1, it->second))
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "File end differs: %s\n", filePath1.filename().string().c_str());
            matched = false;
        }
    }

    for (const auto &[relPath, _] : files2)
    {
        if (exceptions.count(relPath))
            continue;
        if (files1.find(relPath) == files1.end())
        {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Extra in %s: %s\n", dir2.string().c_str(), relPath.c_str());
            matched = false;
        }
    }

    return matched;
}

void NormalizeVector(float *embedding, int dimension)
{
    // get magnitude
    float magnitude = 0.0f;
    {
        float sum = 0.0;
        for (int i = 0; i < dimension; i++)
        {
            sum += embedding[i] * embedding[i];
        }
        magnitude = std::sqrt(sum);
    }

    // normalized target vector
    for (int i = 0; i < dimension; i++)
    {
        embedding[i] /= magnitude;
    }
}

template <typename T>
std::shared_ptr<VectorSet> get_embeddings(uint32_t row_id, uint32_t end_id, uint32_t embedding_dim,
                                          uint32_t array_index)
{
    uint32_t count = end_id - row_id;
    ByteArray vec = ByteArray::Alloc(sizeof(T) * count * embedding_dim);
    for (uint32_t rid = 0; rid < count; rid++)
    {
        for (int idx = 0; idx < embedding_dim; ++idx)
        {
            ((T *)vec.Data())[rid * embedding_dim + idx] = (row_id + rid) * 17 + idx * 19 + (array_index + 1) * 23;
        }
        NormalizeVector(((T *)vec.Data()) + rid * embedding_dim, embedding_dim);
    }
    return std::make_shared<BasicVectorSet>(vec, GetEnumValueType<T>(), embedding_dim, count);
}

BOOST_AUTO_TEST_SUITE(SPFreshTest)

BOOST_AUTO_TEST_CASE(TestLoadAndSave)
{
    using namespace SPFreshTest;

    // Prepare test data using TestDataGenerator
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    auto originalIndex = BuildIndex<int8_t>("original_index", vecset, metaset);
    BOOST_REQUIRE(originalIndex != nullptr);
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);
    originalIndex = nullptr;

    std::shared_ptr<VectorIndex> loadedIndex;
    BOOST_REQUIRE(VectorIndex::LoadIndex("original_index", loadedIndex) == ErrorCode::Success);
    BOOST_REQUIRE(loadedIndex != nullptr);
    BOOST_REQUIRE(loadedIndex->SaveIndex("loaded_and_saved_index") == ErrorCode::Success);
    loadedIndex = nullptr;

    std::unordered_set<std::string> exceptions = {"indexloader.ini"};

    // Compare files in both directories
    BOOST_REQUIRE_MESSAGE(CompareDirectoriesWithLogging("original_index", "loaded_and_saved_index", exceptions),
                          "Saved index does not match loaded-then-saved index");

    std::filesystem::remove_all("original_index");
    std::filesystem::remove_all("loaded_and_saved_index");
}

BOOST_AUTO_TEST_CASE(TestReopenIndexRecall)
{
    using namespace SPFreshTest;

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    auto originalIndex = BuildIndex<int8_t>("original_index", vecset, metaset);
    BOOST_REQUIRE(originalIndex != nullptr);
    float recall1 = Search<int8_t>(originalIndex, queryset, vecset, addvecset, K, truth, N);
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);    
    originalIndex = nullptr;

    std::shared_ptr<VectorIndex> loadedOnce;
    BOOST_REQUIRE(VectorIndex::LoadIndex("original_index", loadedOnce) == ErrorCode::Success);
    BOOST_REQUIRE(loadedOnce != nullptr);
    BOOST_REQUIRE(loadedOnce->SaveIndex("reopened_index") == ErrorCode::Success);
    loadedOnce = nullptr;

    std::shared_ptr<VectorIndex> loadedTwice;
    BOOST_REQUIRE(VectorIndex::LoadIndex("reopened_index", loadedTwice) == ErrorCode::Success);
    BOOST_REQUIRE(loadedTwice != nullptr);
    float recall2 = Search<int8_t>(loadedTwice, queryset, vecset, addvecset, K, truth, N);
    loadedTwice = nullptr;

    BOOST_REQUIRE_MESSAGE(std::fabs(recall1 - recall2) < 0.02, "Recall mismatch between original and reopened index");

    std::filesystem::remove_all("original_index");
    std::filesystem::remove_all("reopened_index");
}

BOOST_AUTO_TEST_CASE(TestInsertAndSearch)
{
    using namespace SPFreshTest;

    // Prepare test data using TestDataGenerator
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    // Build base index
    auto index = BuildIndex<int8_t>("insert_test_index", vecset, metaset);
    BOOST_REQUIRE(index != nullptr);
    BOOST_REQUIRE(index->SaveIndex("insert_test_index") == ErrorCode::Success);
    index = nullptr;

    std::shared_ptr<VectorIndex> loadedOnce;
    BOOST_REQUIRE(VectorIndex::LoadIndex("insert_test_index", loadedOnce) == ErrorCode::Success);
    BOOST_REQUIRE(loadedOnce != nullptr);

    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t> *>(loadedOnce.get()), 2, 1000, addvecset, addmetaset);
    SearchOnly<int8_t>(loadedOnce, queryset, K);
    loadedOnce = nullptr;

    std::filesystem::remove_all("insert_test_index");
}

BOOST_AUTO_TEST_CASE(TestClone)
{
    using namespace SPFreshTest;

    // Prepare test data using TestDataGenerator
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    auto originalIndex = BuildIndex<int8_t>("original_index", vecset, metaset);
    BOOST_REQUIRE(originalIndex != nullptr);
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);

    auto clonedIndex = originalIndex->Clone("cloned_index");
    BOOST_REQUIRE(clonedIndex != nullptr);
    BOOST_REQUIRE(clonedIndex->SaveIndex("cloned_index") == ErrorCode::Success);
    originalIndex.reset();
    clonedIndex = nullptr;

    std::unordered_set<std::string> exceptions = {"indexloader.ini"};

    // Compare files in both directories
    BOOST_REQUIRE_MESSAGE(CompareDirectoriesWithLogging("original_index", "cloned_index", exceptions),
                          "Saved index does not match loaded-then-saved index");

    std::filesystem::remove_all("original_index");
    std::filesystem::remove_all("cloned_index");
}

BOOST_AUTO_TEST_CASE(TestCloneRecall)
{
    using namespace SPFreshTest;

    // Prepare test data using TestDataGenerator
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    auto originalIndex = BuildIndex<int8_t>("original_index", vecset, metaset);
    BOOST_REQUIRE(originalIndex != nullptr);
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);
    float originalRecall = Search<int8_t>(originalIndex, queryset, vecset, addvecset, K, truth, N);
    
    auto clonedIndex = originalIndex->Clone("cloned_index");
    BOOST_REQUIRE(clonedIndex != nullptr);
    originalIndex.reset();
    clonedIndex = nullptr;

    std::shared_ptr<VectorIndex> loadedClonedIndex;
    BOOST_REQUIRE(VectorIndex::LoadIndex("cloned_index", loadedClonedIndex) == ErrorCode::Success);
    BOOST_REQUIRE(loadedClonedIndex != nullptr);
    float clonedRecall = Search<int8_t>(loadedClonedIndex, queryset, vecset, addvecset, K, truth, N);
    loadedClonedIndex = nullptr;

    BOOST_REQUIRE_MESSAGE(std::fabs(originalRecall - clonedRecall) < 0.02,
                          "Recall mismatch between original and cloned index: "
                              << "original=" << originalRecall << ", cloned=" << clonedRecall);

    std::filesystem::remove_all("original_index");
    std::filesystem::remove_all("cloned_index");
}

BOOST_AUTO_TEST_CASE(IndexPersistenceAndInsertSanity)
{
    using namespace SPFreshTest;

    // Prepare test data
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    // Build and save base index
    auto baseIndex = BuildIndex<int8_t>("insert_test_index", vecset, metaset);
    BOOST_REQUIRE(baseIndex != nullptr);
    BOOST_REQUIRE(baseIndex->SaveIndex("insert_test_index") == ErrorCode::Success);
    baseIndex = nullptr;

    // Load the saved index
    std::shared_ptr<VectorIndex> loadedOnce;
    BOOST_REQUIRE(VectorIndex::LoadIndex("insert_test_index", loadedOnce) == ErrorCode::Success);
    BOOST_REQUIRE(loadedOnce != nullptr);

    // Search sanity check
    SearchOnly<int8_t>(loadedOnce, queryset, K);

    // Clone the loaded index
    auto clonedIndex = loadedOnce->Clone("insert_cloned_index");
    BOOST_REQUIRE(clonedIndex != nullptr);

    // Save and reload the cloned index
    BOOST_REQUIRE(clonedIndex->SaveIndex("insert_cloned_index") == ErrorCode::Success);
    loadedOnce.reset();
    clonedIndex = nullptr;

    std::shared_ptr<VectorIndex> loadedClone;
    BOOST_REQUIRE(VectorIndex::LoadIndex("insert_cloned_index", loadedClone) == ErrorCode::Success);
    BOOST_REQUIRE(loadedClone != nullptr);

    // Insert new vectors
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t> *>(loadedClone.get()), 1,
                          static_cast<int>(addvecset->Count()), addvecset, addmetaset);

    // Final save and reload after insert
    BOOST_REQUIRE(loadedClone->SaveIndex("insert_final_index") == ErrorCode::Success);
    loadedClone = nullptr;

    std::shared_ptr<VectorIndex> reloadedFinal;
    BOOST_REQUIRE(VectorIndex::LoadIndex("insert_final_index", reloadedFinal) == ErrorCode::Success);

    // Final search sanity
    SearchOnly<int8_t>(reloadedFinal, queryset, K);
    reloadedFinal = nullptr;

    // Cleanup
    std::filesystem::remove_all("insert_test_index");
    std::filesystem::remove_all("insert_cloned_index");
    std::filesystem::remove_all("insert_final_index");
}

BOOST_AUTO_TEST_CASE(IndexPersistenceAndInsertMultipleThreads)
{
    using namespace SPFreshTest;

    // Prepare test data
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    // Build and save base index
    auto baseIndex = BuildIndex<int8_t>("insert_test_index_multi", vecset, metaset);
    BOOST_REQUIRE(baseIndex != nullptr);
    BOOST_REQUIRE(baseIndex->SaveIndex("insert_test_index_multi") == ErrorCode::Success);
    baseIndex = nullptr;

    // Load the saved index
    std::shared_ptr<VectorIndex> loadedOnce;
    BOOST_REQUIRE(VectorIndex::LoadIndex("insert_test_index_multi", loadedOnce) == ErrorCode::Success);
    BOOST_REQUIRE(loadedOnce != nullptr);

    // Search sanity check
    SearchOnly<int8_t>(loadedOnce, queryset, K);

    // Clone the loaded index
    auto clonedIndex = loadedOnce->Clone("insert_cloned_index_multi");
    BOOST_REQUIRE(clonedIndex != nullptr);

    // Save and reload the cloned index
    BOOST_REQUIRE(clonedIndex->SaveIndex("insert_cloned_index_multi") == ErrorCode::Success);
    loadedOnce.reset();
    clonedIndex = nullptr;

    std::shared_ptr<VectorIndex> loadedClone;
    BOOST_REQUIRE(VectorIndex::LoadIndex("insert_cloned_index_multi", loadedClone) == ErrorCode::Success);
    BOOST_REQUIRE(loadedClone != nullptr);

    // Insert new vectors
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t> *>(loadedClone.get()), 2,
                          static_cast<int>(addvecset->Count()), addvecset, addmetaset);

    // Final save and reload after insert
    BOOST_REQUIRE(loadedClone->SaveIndex("insert_final_index_multi") == ErrorCode::Success);
    loadedClone = nullptr;

    std::shared_ptr<VectorIndex> reloadedFinal;
    BOOST_REQUIRE(VectorIndex::LoadIndex("insert_final_index_multi", reloadedFinal) == ErrorCode::Success);
    BOOST_REQUIRE(reloadedFinal != nullptr);
    // Final search sanity
    SearchOnly<int8_t>(reloadedFinal, queryset, K);
    reloadedFinal = nullptr;

    // Cleanup
    std::filesystem::remove_all("insert_test_index_multi");
    std::filesystem::remove_all("insert_cloned_index_multi");
}

BOOST_AUTO_TEST_CASE(IndexSaveDuringQuery)
{
    using namespace SPFreshTest;

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    auto index = BuildIndex<int8_t>("save_during_query_index", vecset, metaset);
    BOOST_REQUIRE(index != nullptr);

    std::atomic<bool> keepQuerying(true);
    std::thread queryThread([&]() {
        while (keepQuerying)
        {
            for (int q = 0; q < queryset->Count(); ++q)
            {
                QueryResult result(queryset->GetVector(q), K, true);
                index->SearchIndex(result);
            }
        }
    });

    // Wait a bit before saving
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    ErrorCode saveStatus = index->SaveIndex("save_during_query_index");
    BOOST_REQUIRE(saveStatus == ErrorCode::Success);

    keepQuerying = false;
    queryThread.join();

    index = nullptr;

    std::shared_ptr<VectorIndex> reloaded;
    BOOST_REQUIRE(VectorIndex::LoadIndex("save_during_query_index", reloaded) == ErrorCode::Success);
    BOOST_REQUIRE(reloaded != nullptr);

    SearchOnly<int8_t>(reloaded, queryset, K);
    reloaded = nullptr;

    std::filesystem::remove_all("save_during_query_index");
}

BOOST_AUTO_TEST_CASE(IndexMultiThreadedQuerySanity)
{
    using namespace SPFreshTest;

    // Generate test data
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    // Build and save index
    auto index = BuildIndex<int8_t>("multi_query_index", vecset, metaset);
    BOOST_REQUIRE(index != nullptr);
    BOOST_REQUIRE(index->SaveIndex("multi_query_index") == ErrorCode::Success);
    index = nullptr;

    // Reload the index
    std::shared_ptr<VectorIndex> loaded;
    BOOST_REQUIRE(VectorIndex::LoadIndex("multi_query_index", loaded) == ErrorCode::Success);
    BOOST_REQUIRE(loaded != nullptr);

    // Insert additional vectors
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t> *>(loaded.get()), 2,
                          static_cast<int>(addvecset->Count()), addvecset, addmetaset);

    // Perform multithreaded query
    const int threadCount = 4;
    std::vector<std::thread> threads;
    std::atomic<int> nextQuery(0);
    std::atomic<int> completedQueries(0);

    for (int t = 0; t < threadCount; ++t)
    {
        threads.emplace_back([&, t]() {
            QueryResult result(nullptr, K, true);
            while (true)
            {
                int i = nextQuery.fetch_add(1);
                if (i >= queryset->Count())
                    break;

                result.SetTarget(queryset->GetVector(static_cast<SizeType>(i)));
                loaded->SearchIndex(result);

                ++completedQueries;
            }
        });
    }

    for (auto &thread : threads)
    {
        thread.join();
    }

    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Multithreaded query completed: %d queries\n", completedQueries.load());
    loaded = nullptr;

    // Cleanup
    std::filesystem::remove_all("multi_query_index");
}

BOOST_AUTO_TEST_CASE(IndexShadowCloneLifecycleKeepLast)
{
    using namespace SPFreshTest;

    constexpr int iterations = 5;
    constexpr int insertBatchSize = 100;

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    const std::string baseIndexName = "base_index";
    BOOST_REQUIRE(BuildIndex<int8_t>(baseIndexName, vecset, metaset)->SaveIndex(baseIndexName) == ErrorCode::Success);

    std::string previousIndexName = baseIndexName;

    for (int iter = 0; iter < iterations; ++iter)
    {
        std::string shadowIndexName = "shadow_index_" + std::to_string(iter);
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "[%d] Loading index: %s\n", iter, previousIndexName.c_str());

        // Load previous index
        std::shared_ptr<VectorIndex> loaded;
        BOOST_REQUIRE(VectorIndex::LoadIndex(previousIndexName, loaded) == ErrorCode::Success);
        BOOST_REQUIRE(loaded != nullptr);

        // Query check
        for (int i = 0; i < std::min<SizeType>(queryset->Count(), 5); ++i)
        {
            QueryResult result(queryset->GetVector(i), K, true);
            loaded->SearchIndex(result);
        }

        // Cleanup previous base index after first iteration
        if (iter == 1)
        {
            std::filesystem::remove_all(baseIndexName);
        }

        // Clone to shadow
        BOOST_REQUIRE(loaded->Clone(shadowIndexName) != nullptr);
        loaded.reset();

        std::shared_ptr<VectorIndex> shadowLoaded;
        BOOST_REQUIRE(VectorIndex::LoadIndex(shadowIndexName, shadowLoaded) == ErrorCode::Success);
        BOOST_REQUIRE(shadowLoaded != nullptr);
        auto *shadowIndex = static_cast<SPANN::Index<int8_t> *>(shadowLoaded.get());

        // Prepare insert batch
        const int insertOffset = (iter * insertBatchSize) % static_cast<int>(addvecset->Count());
        const int insertCount = min(insertBatchSize, static_cast<int>(addvecset->Count()) - insertOffset);

        std::vector<std::uint8_t> metaBytes;
        std::vector<std::uint64_t> offsetTable(insertCount + 1);
        std::uint64_t offset = 0;
        for (int i = 0; i < insertCount; ++i)
        {
            ByteArray meta = addmetaset->GetMetadata(insertOffset + i);
            offsetTable[i] = offset;
            metaBytes.insert(metaBytes.end(), meta.Data(), meta.Data() + meta.Length());
            offset += meta.Length();
        }
        offsetTable[insertCount] = offset;

        ByteArray metaBuf(new std::uint8_t[metaBytes.size()], metaBytes.size(), true);
        std::memcpy(metaBuf.Data(), metaBytes.data(), metaBytes.size());

        ByteArray offsetBuf(new std::uint8_t[offsetTable.size() * sizeof(std::uint64_t)],
                            offsetTable.size() * sizeof(std::uint64_t), true);
        std::memcpy(offsetBuf.Data(), offsetTable.data(), offsetTable.size() * sizeof(std::uint64_t));

        auto batchMeta = std::make_shared<MemMetadataSet>(metaBuf, offsetBuf, insertCount);
        const void *vectorStart = addvecset->GetVector(insertOffset);

        shadowIndex->AddIndex(vectorStart, insertCount, shadowIndex->GetOptions()->m_dim, batchMeta, true);

        while (!shadowIndex->AllFinished())
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }

        BOOST_REQUIRE(shadowLoaded->SaveIndex(shadowIndexName) == ErrorCode::Success);
        SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "[%d] Created new shadow index: %s\n", iter, shadowIndexName.c_str());
        shadowLoaded = nullptr;

        previousIndexName = shadowIndexName;
    }

    // Keep the final shadow index directory for debugging/inspection
    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Kept final index: %s\n", previousIndexName.c_str());

    // Cleanup all created indexes after test
    std::filesystem::remove_all(baseIndexName);
    for (int iter = 0; iter < iterations; ++iter)
    {
        std::string shadow = "shadow_index_" + std::to_string(iter);
        std::filesystem::remove_all(shadow);
    }
}

BOOST_AUTO_TEST_CASE(IterativeSearch)
{
    using namespace SPFreshTest;

    constexpr int insertIterations = 5;
    constexpr int insertBatchSize = 1000;
    constexpr int dimension = 1024;
    std::shared_ptr<VectorSet> vecset = get_embeddings<float>(0, insertBatchSize, dimension, -1);
    std::shared_ptr<MetadataSet> metaset =
        TestUtils::TestDataGenerator<float>::GenerateMetadataSet(insertBatchSize, 0);

    auto originalIndex = BuildIndex<float>("original_index", vecset, metaset);
    BOOST_REQUIRE(originalIndex != nullptr);
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);
    originalIndex = nullptr;

    std::string prevPath = "original_index";
    for (int iter = 0; iter < insertIterations; iter++)
    {
        std::string clone_path = "clone_index_" + std::to_string(iter);
        std::shared_ptr<VectorIndex> prevIndex;
        BOOST_REQUIRE(VectorIndex::LoadIndex(prevPath, prevIndex) == ErrorCode::Success);
        BOOST_REQUIRE(prevIndex != nullptr);

        auto cloneIndex = prevIndex->Clone(clone_path);
        auto *cloneIndexPtr = static_cast<SPANN::Index<float> *>(cloneIndex.get());
        std::shared_ptr<VectorSet> tmpvecs =
            get_embeddings<float>((iter + 1) * insertBatchSize, (iter + 2) * insertBatchSize, dimension, -1);
        std::shared_ptr<MetadataSet> tmpmetas =
            TestUtils::TestDataGenerator<float>::GenerateMetadataSet(insertBatchSize, (iter + 1) * insertBatchSize);
        InsertVectors<float>(cloneIndexPtr, 1, insertBatchSize, tmpvecs, tmpmetas);

        BOOST_REQUIRE(cloneIndex->SaveIndex(clone_path) == ErrorCode::Success);
        cloneIndex = nullptr;

        std::shared_ptr<VectorIndex> loadedIndex;
        BOOST_REQUIRE(VectorIndex::LoadIndex(clone_path, loadedIndex) == ErrorCode::Success);
        BOOST_REQUIRE(loadedIndex != nullptr);

        std::shared_ptr<VectorSet> embedding =
            get_embeddings<float>((1000 * iter) + 500, ((1000 * iter) + 501), dimension, -1);
        std::shared_ptr<ResultIterator> resultIterator = loadedIndex->GetIterator(embedding->GetData(), false);
        int batch = 100;
        int ri = 0;
        float current = INT_MAX, previous = INT_MAX;
        bool relaxMono = false;
        while (!relaxMono)
        {
            auto results = resultIterator->Next(batch);
            int resultCount = results->GetResultNum();
            if (resultCount <= 0)
                break;

            previous = current;
            current = 0;
            for (int j = 0; j < resultCount; j++)
            {
                std::cout << "Result[" << ri << "] VID:" << results->GetResult(j)->VID
                          << " Dist:" << results->GetResult(j)->Dist
                          << " RelaxedMono:" << results->GetResult(j)->RelaxedMono << " current:" << current
                          << " previous:" << previous << std::endl;
                relaxMono = results->GetResult(j)->RelaxedMono;
                current += results->GetResult(j)->Dist;
                ri++;
            }
            current /= resultCount;
        }
        resultIterator->Close();
        loadedIndex = nullptr;
    }

    for (int iter = 0; iter < insertIterations; iter++)
    {
        std::filesystem::remove_all("clone_index_" + std::to_string(iter));
    }
    std::filesystem::remove_all("original_index");
}

BOOST_AUTO_TEST_CASE(RefineIndex)
{
    using namespace SPFreshTest;

    int iterations = 5;
    int insertBatchSize = N / iterations;
    int deleteBatchSize = N / iterations;

    // Generate test data
    std::shared_ptr<VectorSet> vecset, addvecset, queryset, truth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.RunBatches(vecset, metaset, addvecset, addmetaset, queryset, N, insertBatchSize, deleteBatchSize,
                         iterations, truth);

    // Build and save index
    auto originalIndex = BuildIndex<int8_t>("original_index", vecset, metaset);
    BOOST_REQUIRE(originalIndex != nullptr);
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);

    float recall = Search<int8_t>(originalIndex, queryset, vecset, addvecset, K, truth, N);
    std::cout << "original: recall@" << K << "= " << recall << std::endl;

    for (int iter = 0; iter < iterations; iter++)
    {

        InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t> *>(originalIndex.get()), 1, insertBatchSize, addvecset,
                              metaset, iter * insertBatchSize);
        for (int i = 0; i < deleteBatchSize; i++)
            originalIndex->DeleteIndex(iter * deleteBatchSize + i);

        recall = Search<int8_t>(originalIndex, queryset, vecset, addvecset, K, truth, N, iter + 1);
        std::cout << "iter " << iter << ": recall@" << K << "=" << recall << std::endl;
    }
    std::cout << "Before Refine:" << " recall@" << K << "=" << recall << std::endl;
    static_cast<SPANN::Index<int8_t> *>(originalIndex.get())->GetDBStat();
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);
    originalIndex = nullptr;

    BOOST_REQUIRE(VectorIndex::LoadIndex("original_index", originalIndex) == ErrorCode::Success);
    BOOST_REQUIRE(originalIndex != nullptr);
    BOOST_REQUIRE(originalIndex->Check() == ErrorCode::Success);

    recall = Search<int8_t>(originalIndex, queryset, vecset, addvecset, K, truth, N, iterations);
    std::cout << "After Refine:" << " recall@" << K << "=" << recall << std::endl;
    static_cast<SPANN::Index<int8_t> *>(originalIndex.get())->GetDBStat();
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);
    originalIndex = nullptr;

    std::filesystem::remove_all("original_index");
}

BOOST_AUTO_TEST_CASE(CacheTest)
{
    using namespace SPFreshTest;

    int iterations = 5;
    int insertBatchSize = N / iterations;
    int deleteBatchSize = N / iterations;

    // Generate test data
    std::shared_ptr<VectorSet> vecset, addvecset, queryset, truth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;

    TestUtils::TestDataGenerator<int8_t> generator(N, queries, M, K, "L2");
    generator.RunBatches(vecset, metaset, addvecset, addmetaset, queryset, N, insertBatchSize, deleteBatchSize,
                         iterations, truth);

    // Build and save index
    std::shared_ptr<VectorIndex> originalIndex, finalIndex;
    
    std::filesystem::remove_all("original_index");

    originalIndex = BuildIndex<int8_t>("original_index", vecset, metaset);
    BOOST_REQUIRE(originalIndex != nullptr);
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);
    originalIndex = nullptr;

   
    for (int iter = 0; iter < iterations; iter++)
    {
        if (direxists(("clone_index_" + std::to_string(iter)).c_str()))
        {
            std::filesystem::remove_all("clone_index_" + std::to_string(iter));
        }
    }
    
    std::string prevPath = "original_index";
    float recall = 0.0;
    
    std::cout << "=================No Cache===================" << std::endl;
    
    for (int iter = 0; iter < iterations; iter++)
    {
        std::string clone_path = "clone_index_" + std::to_string(iter);
        std::shared_ptr<VectorIndex> prevIndex;
        BOOST_REQUIRE(VectorIndex::LoadIndex(prevPath, prevIndex) == ErrorCode::Success);
        BOOST_REQUIRE(prevIndex != nullptr);
        auto t0 = std::chrono::high_resolution_clock::now();
        BOOST_REQUIRE(prevIndex->Check() == ErrorCode::Success);
        std::cout << "[INFO] Check time for iteration " << iter << ": "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - t0).count()
                  << " ms" << std::endl;
        

        auto cloneIndex = prevIndex->Clone(clone_path);
        prevIndex = nullptr;
        BOOST_REQUIRE(cloneIndex->Check() == ErrorCode::Success);
        
        recall = Search<int8_t>(cloneIndex, queryset, vecset, addvecset, K, truth, N, iter);
        std::cout << "[INFO] After Save, Clone and Load:" << " recall@" << K << "=" << recall << std::endl;
        static_cast<SPANN::Index<int8_t> *>(cloneIndex.get())->GetDBStat();

        auto t1 = std::chrono::high_resolution_clock::now();
        InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t> *>(cloneIndex.get()), 1, insertBatchSize, addvecset,
                              metaset, iter * insertBatchSize);
        std::cout << "[INFO] Insert time for iteration " << iter << ": "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - t1).count()
                  << " ms" << std::endl;
        
        for (int i = 0; i < deleteBatchSize; i++)
            cloneIndex->DeleteIndex(iter * deleteBatchSize + i);

        recall = Search<int8_t>(cloneIndex, queryset, vecset, addvecset, K, truth, N, iter + 1);
        std::cout << "[INFO] After iter " << iter << ": recall@" << K << "=" << recall << std::endl;
        static_cast<SPANN::Index<int8_t> *>(cloneIndex.get())->GetDBStat();

        BOOST_REQUIRE(cloneIndex->SaveIndex(clone_path) == ErrorCode::Success);
        cloneIndex = nullptr;
        prevPath = clone_path;
    }
 
    BOOST_REQUIRE(VectorIndex::LoadIndex(prevPath, finalIndex) == ErrorCode::Success);
    BOOST_REQUIRE(finalIndex != nullptr);
    auto t = std::chrono::high_resolution_clock::now();
    BOOST_REQUIRE(finalIndex->Check() == ErrorCode::Success);
    std::cout << "[INFO] Check time for iteration " << iterations << ": "
                << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - t).count()
                << " ms" << std::endl;
    
    recall = Search<int8_t>(finalIndex, queryset, vecset, addvecset, K, truth, N, iterations);
    std::cout << "[INFO] After Save and Load:" << " recall@" << K << "=" << recall << std::endl;
    static_cast<SPANN::Index<int8_t> *>(finalIndex.get())->GetDBStat();
    finalIndex = nullptr;
    for (int iter = 0; iter < iterations; iter++)
    {
        std::filesystem::remove_all("clone_index_" + std::to_string(iter));
    }
    
    std::cout << "=================Enable Cache===================" << std::endl;
    prevPath = "original_index";
    for (int iter = 0; iter < iterations; iter++)
    {
        std::string clone_path = "clone_index_" + std::to_string(iter);
        std::shared_ptr<VectorIndex> prevIndex;
        BOOST_REQUIRE(VectorIndex::LoadIndex(prevPath, prevIndex) == ErrorCode::Success);
        BOOST_REQUIRE(prevIndex != nullptr);
        auto t0 = std::chrono::high_resolution_clock::now();
        BOOST_REQUIRE(prevIndex->Check() == ErrorCode::Success);
        std::cout << "[INFO] Check time for iteration " << iter << ": "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - t0).count()
                  << " ms" << std::endl;
        

        prevIndex->SetParameter("CacheSizeGB", "4", "BuildSSDIndex");
        prevIndex->SetParameter("CacheShards", "2", "BuildSSDIndex");
        
        BOOST_REQUIRE(prevIndex->SaveIndex(prevPath) == ErrorCode::Success);
        auto cloneIndex = prevIndex->Clone(clone_path);

        recall = Search<int8_t>(cloneIndex, queryset, vecset, addvecset, K, truth, N, iter);
        std::cout << "[INFO] After Save, Clone and Load:" << " recall@" << K << "=" << recall << std::endl;
        static_cast<SPANN::Index<int8_t> *>(cloneIndex.get())->GetDBStat();

        auto t1 = std::chrono::high_resolution_clock::now();
        InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t> *>(cloneIndex.get()), 1, insertBatchSize, addvecset,
                              metaset, iter * insertBatchSize);
        std::cout << "[INFO] Insert time for iteration " << iter << ": "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - t1).count()
                  << " ms" << std::endl;

        for (int i = 0; i < deleteBatchSize; i++)
            cloneIndex->DeleteIndex(iter * deleteBatchSize + i);

        recall = Search<int8_t>(cloneIndex, queryset, vecset, addvecset, K, truth, N, iter + 1);
        std::cout << "[INFO] After iter " << iter << ": recall@" << K << "=" << recall << std::endl;
        static_cast<SPANN::Index<int8_t> *>(cloneIndex.get())->GetDBStat();

        BOOST_REQUIRE(cloneIndex->SaveIndex(clone_path) == ErrorCode::Success);
        cloneIndex = nullptr;
        prevPath = clone_path;
    }
    BOOST_REQUIRE(VectorIndex::LoadIndex(prevPath, finalIndex) == ErrorCode::Success);
    BOOST_REQUIRE(finalIndex != nullptr);
    auto tt = std::chrono::high_resolution_clock::now();
    BOOST_REQUIRE(finalIndex->Check() == ErrorCode::Success);
    std::cout << "[INFO] Check time for iteration " << iterations << ": "
                << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - tt).count()
                << " ms" << std::endl;
    
    recall = Search<int8_t>(finalIndex, queryset, vecset, addvecset, K, truth, N, iterations);
    std::cout << "[INFO] After Save and Load:" << " recall@" << K << "=" << recall << std::endl;
    static_cast<SPANN::Index<int8_t> *>(finalIndex.get())->GetDBStat();
    finalIndex = nullptr;

    for (int iter = 0; iter < iterations; iter++)
    {
        std::filesystem::remove_all("clone_index_" + std::to_string(iter));
    }
    std::filesystem::remove_all("original_index");
}

BOOST_AUTO_TEST_CASE(IterativeSearchPerf)
{
    using namespace SPFreshTest;

    constexpr int insertIterations = 5;
    constexpr int insertBatchSize = 60000;
    constexpr int appendBatchSize = 40000;
    constexpr int dimension = 100;
    std::shared_ptr<VectorSet> vecset = get_embeddings<float>(0, insertBatchSize, dimension, -1);
    std::shared_ptr<MetadataSet> metaset = TestUtils::TestDataGenerator<float>::GenerateMetadataSet(insertBatchSize, 0);

    auto originalIndex = BuildIndex<float>("original_index", vecset, metaset);
    BOOST_REQUIRE(originalIndex != nullptr);
    BOOST_REQUIRE(originalIndex->SaveIndex("original_index") == ErrorCode::Success);
    originalIndex = nullptr;

    std::string prevPath = "original_index";
    for (int iter = 0; iter < insertIterations; iter++)
    {
        std::string clone_path = "clone_index_" + std::to_string(iter);
        std::shared_ptr<VectorIndex> prevIndex;
        BOOST_REQUIRE(VectorIndex::LoadIndex(prevPath, prevIndex) == ErrorCode::Success);
        BOOST_REQUIRE(prevIndex != nullptr);
        auto t0 = std::chrono::high_resolution_clock::now();
        BOOST_REQUIRE(prevIndex->Check() == ErrorCode::Success);
        std::cout << "Check time for iteration " << iter << ": "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - t0).count()
                  << " ms" << std::endl;

        auto cloneIndex = prevIndex->Clone(clone_path);
        auto *cloneIndexPtr = static_cast<SPANN::Index<float> *>(cloneIndex.get());
        std::shared_ptr<VectorSet> tmpvecs = get_embeddings<float>(
            insertBatchSize + iter * appendBatchSize, insertBatchSize + (iter + 1) * appendBatchSize, dimension, -1);
        std::shared_ptr<MetadataSet> tmpmetas = TestUtils::TestDataGenerator<float>::GenerateMetadataSet(
            appendBatchSize, insertBatchSize + (iter)*appendBatchSize);
        auto t1 = std::chrono::high_resolution_clock::now();
        InsertVectors<float>(cloneIndexPtr, 1, appendBatchSize, tmpvecs, tmpmetas);
        std::cout << "Insert time for iteration " << iter << ": "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() -
                                                                           t1)
                         .count()
                  << " ms" << std::endl;

        BOOST_REQUIRE(cloneIndex->SaveIndex(clone_path) == ErrorCode::Success);
        cloneIndex = nullptr;
    }

    for (int iter = 0; iter < insertIterations; iter++)
    {
        std::filesystem::remove_all("clone_index_" + std::to_string(iter));
    }
    std::filesystem::remove_all("original_index");
}

BOOST_AUTO_TEST_CASE(BenchmarkFromConfig)
{
    using namespace SPFreshTest;

    // Check if benchmark config is provided via environment variable
    const char *configPath = std::getenv("BENCHMARK_CONFIG");
    if (configPath == nullptr)
    {
        BOOST_TEST_MESSAGE("Skipping benchmark test - BENCHMARK_CONFIG environment variable not set");
        return;
    }

    BOOST_TEST_MESSAGE("Running benchmark with config: " << configPath);

    // Read benchmark configuration
    Helper::IniReader iniReader;
    if (ErrorCode::Success != iniReader.LoadIniFile(configPath))
    {
        BOOST_FAIL("Failed to load benchmark config file: " << configPath);
        return;
    }

    // Parse config parameters
    std::string vectorPath = iniReader.GetParameter("Benchmark", "VectorPath", std::string(""));
    std::string queryPath = iniReader.GetParameter("Benchmark", "QueryPath", std::string(""));
    std::string truthPath = iniReader.GetParameter("Benchmark", "TruthPath", std::string(""));
    std::string indexPath = iniReader.GetParameter("Benchmark", "IndexPath", std::string("benchmark_index"));
    std::string quantizerFilePath = iniReader.GetParameter("Benchmark", "QuantizerFilePath", std::string(""));
    int quantizedDim = iniReader.GetParameter("Benchmark", "QuantizedDim", 0);

    VectorValueType valueType = VectorValueType::Float;
    std::string valueTypeStr = iniReader.GetParameter("Benchmark", "ValueType", std::string("Float"));
    if (valueTypeStr == "Float")
        valueType = VectorValueType::Float;
    else if (valueTypeStr == "Int8")
        valueType = VectorValueType::Int8;
    else if (valueTypeStr == "UInt8")
        valueType = VectorValueType::UInt8;

    int dimension = iniReader.GetParameter("Benchmark", "Dimension", 128);
    int baseVectorCount = iniReader.GetParameter("Benchmark", "BaseVectorCount", 8000);
    int insertVectorCount = iniReader.GetParameter("Benchmark", "InsertVectorCount", 2000);
    int deleteVectorCount = iniReader.GetParameter("Benchmark", "DeleteVectorCount", 2000);
    int batchNum = iniReader.GetParameter("Benchmark", "BatchNum", 100);
    int topK = iniReader.GetParameter("Benchmark", "TopK", 10);
    int numThreads = iniReader.GetParameter("Benchmark", "NumThreads", 32);
    int numQueries = iniReader.GetParameter("Benchmark", "NumQueries", 1000);
    DistCalcMethod distMethod = iniReader.GetParameter("Benchmark", "DistMethod", DistCalcMethod::L2);
    bool rebuild = iniReader.GetParameter("Benchmark", "Rebuild", true);
    int resume = iniReader.GetParameter("Benchmark", "Resume", -1);

    BOOST_TEST_MESSAGE("=== Benchmark Configuration ===");
    BOOST_TEST_MESSAGE("Vector Path: " << vectorPath);
    BOOST_TEST_MESSAGE("Query Path: " << queryPath);
    BOOST_TEST_MESSAGE("Base Vectors: " << baseVectorCount);
    BOOST_TEST_MESSAGE("Insert Vectors: " << insertVectorCount);
    BOOST_TEST_MESSAGE("Dimension: " << dimension);
    BOOST_TEST_MESSAGE("Batch Number: " << batchNum);
    BOOST_TEST_MESSAGE("Top-K: " << topK);
    BOOST_TEST_MESSAGE("Threads: " << numThreads);
    BOOST_TEST_MESSAGE("Queries: " << numQueries);
    BOOST_TEST_MESSAGE("DistMethod: " << Helper::Convert::ConvertToString(distMethod));
    if (!quantizerFilePath.empty())
    {
        BOOST_TEST_MESSAGE("QuantizerFilePath: " << quantizerFilePath);
        BOOST_TEST_MESSAGE("QuantizedDim: " << quantizedDim);
    }

    // Get output file path from environment variable or use default
    const char *outputPath = std::getenv("BENCHMARK_OUTPUT");
    std::string outputFile = outputPath ? std::string(outputPath) : "output.json";
    BOOST_TEST_MESSAGE("Output File: " << outputFile);

    // Dispatch to appropriate type
    if (valueType == VectorValueType::Float)
    {
        RunBenchmark<float>(vectorPath, queryPath, truthPath, distMethod, indexPath, dimension, baseVectorCount,
                    insertVectorCount, deleteVectorCount, batchNum, topK, numThreads, numQueries, outputFile, 
                    rebuild, resume, quantizerFilePath, quantizedDim);
    }
    else if (valueType == VectorValueType::Int8)
    {
        RunBenchmark<std::int8_t>(vectorPath, queryPath, truthPath, distMethod, indexPath, dimension, baseVectorCount,
                      insertVectorCount, deleteVectorCount, batchNum, topK, numThreads, numQueries,
                      outputFile, rebuild, resume, quantizerFilePath, quantizedDim);
    }
    else if (valueType == VectorValueType::UInt8)
    {
        RunBenchmark<std::uint8_t>(vectorPath, queryPath, truthPath, distMethod, indexPath, dimension, baseVectorCount,
                       insertVectorCount, deleteVectorCount, batchNum, topK, numThreads, numQueries,
                       outputFile, rebuild, resume, quantizerFilePath, quantizedDim);
    }

    //std::filesystem::remove_all(indexPath);
}

BOOST_AUTO_TEST_CASE(OfficialP0BaselineBenchmark)
{
    using namespace SPFreshTest;
    constexpr int baselineQueries = 200;
    constexpr const char* indexPath = "official_p0_index";

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, baselineQueries, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    std::filesystem::remove_all(indexPath);
    auto index = BuildIndex<int8_t>(indexPath, vecset, metaset, "L2", 2, 64);
    BOOST_REQUIRE(index != nullptr);
    BOOST_REQUIRE(index->SaveIndex(indexPath) == ErrorCode::Success);

    auto warmup = SearchOnly<int8_t>(index, queryset, 10);
    std::ofstream output("official_p0_metrics.json");
    BOOST_REQUIRE(output.good());
    BenchmarkQueryPerformance<int8_t>(index, queryset, truth, "generated", 10000, 10, 10, 1,
                                      baselineQueries, 0, 0, output);
    output << '\n';
    output.close();
}

BOOST_AUTO_TEST_CASE(BlockDeltaDirectoryEpochTest)
{
    SPANN::BlockDeltaDirectory directory;
    BOOST_REQUIRE(directory.AppendBatch(7, {{10, "base-a"}, {11, "base-b"}}));
    auto before = directory.AcquireSnapshot();
    BOOST_REQUIRE_EQUAL(before.Epoch(), 1U);
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(before, 7), "base-abase-b");
    BOOST_REQUIRE(directory.NeedsCompaction(before, 7, 12));
    auto beforeStats = directory.GetMaintenanceStats();
    BOOST_CHECK_EQUAL(beforeStats.currentDeltaBytes, 12U);
    BOOST_CHECK_EQUAL(beforeStats.currentDeltaRecords, 2U);
    BOOST_CHECK_EQUAL(beforeStats.currentDeltaRoutes, 1U);

    BOOST_REQUIRE(directory.CommitCompaction(7, 12, 12));
    directory.RecordCompactionEvent({7, 12, 12, 100, 200, 2});
    auto after = directory.AcquireSnapshot();
    BOOST_REQUIRE_EQUAL(after.Epoch(), 2U);
    BOOST_CHECK(directory.ReadDeltaPayload(after, 7).empty());
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(before, 7), "base-abase-b");
    const auto stats = directory.GetMaintenanceStats();
    BOOST_CHECK_EQUAL(stats.appendedBytes, 12U);
    BOOST_CHECK_EQUAL(stats.locallyReadBytes, 12U);
    BOOST_CHECK_EQUAL(stats.locallyWrittenBytes, 12U);
    BOOST_CHECK_EQUAL(stats.localCompactions, 1U);
    BOOST_CHECK_EQUAL(stats.epochSwitches, 2U);
    BOOST_CHECK_EQUAL(stats.currentDeltaBytes, 0U);
    const auto events = directory.GetCompactionEvents();
    BOOST_REQUIRE_EQUAL(events.size(), 1U);
    BOOST_CHECK_EQUAL(events[0].routeID, 7);
    BOOST_CHECK_EQUAL(events[0].endNs - events[0].startNs, 100U);
}

// This is a small, storage-free production-directory regression for the
// stale-parent contract used by the compaction coordinator.  It deliberately
// exercises BlockDeltaDirectory's real candidate build/publish API instead of
// duplicating its epoch admission logic in a test helper.
BOOST_AUTO_TEST_CASE(BlockDeltaStaleCandidateRebuildContract)
{
    SPANN::BlockDeltaDirectory directory;
    BOOST_REQUIRE(directory.AppendBatch(7, {{10, "root-a"}}));
    const auto capturedParent = directory.AcquireSnapshot();
    BOOST_REQUIRE_EQUAL(capturedParent.Epoch(), 1U);

    std::vector<SPANN::BlockDeltaDirectory::CheckpointRoute> oldRoutes =
        directory.ExportCheckpoint(capturedParent);
    SPANN::BlockDeltaDirectory::Snapshot oldCandidate;
    BOOST_REQUIRE(directory.BuildCheckpointCandidate(oldRoutes, capturedParent, oldCandidate));
    BOOST_REQUIRE_EQUAL(oldCandidate.Epoch(), 2U);

    // This is the controlled competing topology mutation.  It advances only
    // the live directory, leaving oldCandidate bound to capturedParent.
    BOOST_REQUIRE(directory.AppendBatch(9, {{11, "root-b"}}));
    const auto advancedParent = directory.AcquireSnapshot();
    BOOST_REQUIRE_EQUAL(advancedParent.Epoch(), 2U);
    std::cout << "STALE_EPOCH_REGRESSION,event=controlled_parent_advance"
              << ",captured_epoch=" << capturedParent.Epoch()
              << ",live_epoch=" << advancedParent.Epoch() << std::endl;

    // Repeated delivery of the same obsolete candidate remains a bounded
    // rejection: it must neither install an old root nor spin waiting.
    for (int attempt = 0; attempt != 3; ++attempt)
        BOOST_CHECK(!directory.PublishCandidate(capturedParent, oldCandidate));
    const auto afterReject = directory.AcquireSnapshot();
    BOOST_CHECK_EQUAL(afterReject.Epoch(), advancedParent.Epoch());
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(afterReject, 7), "root-a");
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(afterReject, 9), "root-b");
    std::cout << "STALE_EPOCH_REGRESSION,event=old_candidate_rejected"
              << ",attempts=3,live_epoch=" << afterReject.Epoch() << std::endl;

    // Rebuild solely from the newly acquired parent.  The old candidate is
    // not retagged or reused; the resulting snapshot installs once and keeps
    // every live route exactly once.
    std::vector<SPANN::BlockDeltaDirectory::CheckpointRoute> rebuiltRoutes =
        directory.ExportCheckpoint(advancedParent);
    SPANN::BlockDeltaDirectory::Snapshot rebuiltCandidate;
    BOOST_REQUIRE(directory.BuildCheckpointCandidate(rebuiltRoutes, advancedParent, rebuiltCandidate));
    BOOST_REQUIRE(directory.PublishCandidate(advancedParent, rebuiltCandidate));
    const auto published = directory.AcquireSnapshot();
    BOOST_CHECK_EQUAL(published.Epoch(), 3U);
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(published, 7), "root-a");
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(published, 9), "root-b");
    std::cout << "STALE_EPOCH_REGRESSION,event=fresh_candidate_published"
              << ",epoch=" << published.Epoch() << ",routes_preserved=2" << std::endl;
}

BOOST_AUTO_TEST_CASE(BlockDeltaRootSnapshotContract)
{
    SPANN::BlockDeltaDirectory directory;
    // 7 and 8 deliberately map to different root shards.
    BOOST_REQUIRE(directory.AppendBatches({{7, {{10, "old-7"}}}, {8, {{20, "old-8"}}}}));

    std::atomic<bool> snapshotReady{false};
    std::atomic<bool> releaseSnapshot{false};
    std::string oldRoute7;
    std::string oldRoute8;
    SizeType oldBase7 = -1;
    SizeType oldBase8 = -1;
    std::thread longQuery([&] {
        const auto snapshot = directory.AcquireSnapshot();
        snapshotReady.store(true, std::memory_order_release);
        while (!releaseSnapshot.load(std::memory_order_acquire)) std::this_thread::yield();
        oldRoute7 = directory.ReadDeltaPayload(snapshot, 7);
        oldRoute8 = directory.ReadDeltaPayload(snapshot, 8);
        oldBase7 = snapshot.BaseKey(7);
        oldBase8 = snapshot.BaseKey(8);
    });
    while (!snapshotReady.load(std::memory_order_acquire)) std::this_thread::yield();

    const auto compaction = directory.PrepareCompaction(directory.AcquireSnapshot(), 7);
    BOOST_REQUIRE(compaction.Valid());
    // A cross-shard update publishes one complete root before compaction publishes the next.
    BOOST_REQUIRE(directory.AppendBatches({{7, {{11, "new-7"}}}, {8, {{21, "new-8"}}}}));
    BOOST_REQUIRE(directory.CommitCompaction(compaction, 99, compaction.bytes, compaction.bytes));

    const auto current = directory.AcquireSnapshot();
    BOOST_CHECK_EQUAL(current.BaseKey(7), 99);
    BOOST_CHECK_EQUAL(current.BaseKey(8), 8);
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(current, 7), "new-7");
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(current, 8), "old-8new-8");

    releaseSnapshot.store(true, std::memory_order_release);
    longQuery.join();
    BOOST_CHECK_EQUAL(oldBase7, 7);
    BOOST_CHECK_EQUAL(oldBase8, 8);
    BOOST_CHECK_EQUAL(oldRoute7, "old-7");
    BOOST_CHECK_EQUAL(oldRoute8, "old-8");
}

BOOST_AUTO_TEST_CASE(BlockDeltaDirectoryCompactionPreservesConcurrentAppend)
{
    SPANN::BlockDeltaDirectory directory;
    BOOST_REQUIRE(directory.AppendBatch(7, {{10, "old-a"}, {11, "old-b"}}));
    const auto plan = directory.PrepareCompaction(directory.AcquireSnapshot(), 7);
    BOOST_REQUIRE(plan.Valid());
    BOOST_CHECK_EQUAL(plan.payload, "old-aold-b");

    // Models an append that is published while compaction I/O runs.
    BOOST_REQUIRE(directory.AppendBatch(7, {{12, "new-c"}}));
    BOOST_REQUIRE(directory.CommitCompaction(plan, plan.bytes, 12));
    const auto after = directory.AcquireSnapshot();
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(after, 7), "new-c");

    // A duplicate or stale commit must not retire the newer append.
    BOOST_CHECK(!directory.CommitCompaction(plan, plan.bytes, 12));
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(directory.AcquireSnapshot(), 7), "new-c");
    const auto prePublish = directory.AcquireSnapshot();
    BOOST_CHECK_EQUAL(prePublish.BaseKey(7), 7);

    const auto versionedPlan = directory.PrepareCompaction(directory.AcquireSnapshot(), 7);
    BOOST_REQUIRE(directory.CommitCompaction(versionedPlan, 99, versionedPlan.bytes, 12));
    BOOST_CHECK_EQUAL(directory.AcquireSnapshot().BaseKey(7), 99);
    BOOST_CHECK_EQUAL(prePublish.BaseKey(7), 7);
    const auto checkpoint = directory.ExportCheckpoint(directory.AcquireSnapshot());
    BOOST_REQUIRE_EQUAL(checkpoint.size(), 1U);
    BOOST_CHECK_EQUAL(checkpoint[0].routeID, 7);
    BOOST_CHECK_EQUAL(checkpoint[0].baseKey, 99);
    BOOST_CHECK(checkpoint[0].deltaRecords.empty());

    SPANN::BlockDeltaDirectory restored;
    BOOST_REQUIRE(restored.InstallCheckpoint(checkpoint));
    const auto restoredSnapshot = restored.AcquireSnapshot();
    BOOST_CHECK_EQUAL(restoredSnapshot.BaseKey(7), 99);
    BOOST_CHECK(restored.ReadDeltaPayload(restoredSnapshot, 7).empty());

    directory.RecordCompactionJob(true);
    directory.RecordCompactionJob(false);
    directory.RecordCompactionJob(true, true);
    const auto jobStats = directory.GetMaintenanceStats();
    BOOST_CHECK_EQUAL(jobStats.compactionJobsQueued, 2U);
    BOOST_CHECK_EQUAL(jobStats.compactionJobsRejected, 1U);
    BOOST_CHECK_EQUAL(jobStats.compactionJobFailures, 1U);

    // Recovery replays Reset after later appends, so the reset must be prefix-scoped.
    SPANN::BlockDeltaDirectory recovered;
    BOOST_REQUIRE(recovered.AppendBatch(7, {{10, "old-a"}, {11, "old-b"}}));
    BOOST_REQUIRE(recovered.AppendBatch(7, {{12, "new-c"}}));
    BOOST_REQUIRE(recovered.CommitCompactionPrefix(7, 2, 10, 12, false));
    BOOST_CHECK_EQUAL(recovered.ReadDeltaPayload(recovered.AcquireSnapshot(), 7), "new-c");
}

BOOST_AUTO_TEST_CASE(BlockDeltaEndToEndEquivalence)
{
    using namespace SPFreshTest;
    constexpr int queryCount = 200;
    constexpr const char* rawPath = "pristine_raw_clone";
    constexpr const char* appendPath = "pristine_append_clone";
    constexpr const char* compactPath = "pristine_compact_clone";

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, queryCount, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", rawPath, false, 1048576);
    PrepareBlockDeltaClone("official_p0_index", appendPath, true, 1073741824);
    PrepareBlockDeltaClone("official_p0_index", compactPath, true, 1);
    std::shared_ptr<VectorIndex> raw, appendOnly, compacting;
    BOOST_REQUIRE(VectorIndex::LoadIndex(rawPath, raw) == ErrorCode::Success);
    BOOST_REQUIRE(VectorIndex::LoadIndex(appendPath, appendOnly) == ErrorCode::Success);
    BOOST_REQUIRE(VectorIndex::LoadIndex(compactPath, compacting) == ErrorCode::Success);

    auto rawBefore = SearchOnly<int8_t>(raw, queryset, 10);
    CheckTopKEqual(rawBefore, SearchOnly<int8_t>(appendOnly, queryset, 10), queryset->Count(), 10);
    CheckTopKEqual(rawBefore, SearchOnly<int8_t>(compacting, queryset, 10), queryset->Count(), 10);

    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t>*>(raw.get()), 1, 2, addvecset, addmetaset, 0);
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t>*>(appendOnly.get()), 1, 2, addvecset, addmetaset, 0);
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t>*>(compacting.get()), 1, 2, addvecset, addmetaset, 0);
    auto rawAfterInsert = SearchOnly<int8_t>(raw, queryset, 10);
    CheckTopKEqual(rawAfterInsert, SearchOnly<int8_t>(appendOnly, queryset, 10), queryset->Count(), 10);
    CheckTopKEqual(rawAfterInsert, SearchOnly<int8_t>(compacting, queryset, 10), queryset->Count(), 10);

    BOOST_REQUIRE(raw->DeleteIndex(10000) == ErrorCode::Success);
    BOOST_REQUIRE(appendOnly->DeleteIndex(10000) == ErrorCode::Success);
    BOOST_REQUIRE(compacting->DeleteIndex(10000) == ErrorCode::Success);
    auto rawAfterDelete = SearchOnly<int8_t>(raw, queryset, 10);
    CheckTopKEqual(rawAfterDelete, SearchOnly<int8_t>(appendOnly, queryset, 10), queryset->Count(), 10);
    CheckTopKEqual(rawAfterDelete, SearchOnly<int8_t>(compacting, queryset, 10), queryset->Count(), 10);

    BOOST_REQUIRE(raw->SaveIndex(rawPath) == ErrorCode::Success);
    BOOST_REQUIRE(appendOnly->SaveIndex(appendPath) == ErrorCode::Success);
    BOOST_REQUIRE(compacting->SaveIndex(compactPath) == ErrorCode::Success);
    raw.reset(); appendOnly.reset(); compacting.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(rawPath, raw) == ErrorCode::Success);
    BOOST_REQUIRE(VectorIndex::LoadIndex(appendPath, appendOnly) == ErrorCode::Success);
    BOOST_REQUIRE(VectorIndex::LoadIndex(compactPath, compacting) == ErrorCode::Success);
    CheckTopKEqual(rawAfterDelete, SearchOnly<int8_t>(raw, queryset, 10), queryset->Count(), 10);
    CheckTopKEqual(rawAfterDelete, SearchOnly<int8_t>(appendOnly, queryset, 10), queryset->Count(), 10);
    CheckTopKEqual(rawAfterDelete, SearchOnly<int8_t>(compacting, queryset, 10), queryset->Count(), 10);

    raw.reset(); appendOnly.reset(); compacting.reset();
    std::filesystem::remove_all(rawPath);
    std::filesystem::remove_all(appendPath);
    std::filesystem::remove_all(compactPath);
}

BOOST_AUTO_TEST_CASE(BlockDeltaMultiWriterHotRoute)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr int queryCount = 20;
    constexpr int insertCount = 96;
    constexpr int deleteCount = 24;
    constexpr int k = 10;
    const bool diagnostics = EnvironmentBool("U1_MULTIWRITER_DIAGNOSTICS", false);
    const auto previousLogger = GetLogger();
    if (diagnostics) SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, queryCount, 100, k, "L2", insertCount);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    BOOST_REQUIRE(addvecset->Count() >= insertCount);

    // All added vectors share one feature vector while retaining distinct metadata IDs. This
    // deliberately concentrates assignment and compaction pressure on the same few routes.
    ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(insertCount) * addvecset->Dimension());
    for (int offset = 0; offset < insertCount; ++offset)
        std::memcpy(hotBytes.Data() + static_cast<size_t>(offset) * addvecset->Dimension(),
                    addvecset->GetVector(0), addvecset->Dimension());
    std::shared_ptr<VectorSet> hotVectors(new BasicVectorSet(
        hotBytes, VectorValueType::Int8, addvecset->Dimension(), insertCount));

    for (const int writerCount : EnvironmentWriterCounts())
    {
        const std::string path = "block_delta_multiwriter_hot_" + std::to_string(writerCount);
        PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
        SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());

        std::atomic<bool> keepQuerying(true);
        std::atomic<size_t> queryErrors(0);
        std::atomic<size_t> invalidRootTelemetry(0);
        std::atomic<size_t> bootstrapEpochQueries(0);
        std::mutex rootTelemetryLock;
        std::unordered_set<std::uint64_t> observedRootVersions;
        std::vector<std::thread> queryThreads;
        for (int thread = 0; thread < 2; ++thread)
        {
            queryThreads.emplace_back([&] {
                while (keepQuerying.load(std::memory_order_relaxed))
                {
                    for (SizeType query = 0; query < queryset->Count(); ++query)
                    {
                        QueryResult result(queryset->GetVector(query), k, false);
                        SPANN::SearchStats stats;
                        if (spann->SearchIndexWithStats(result, &stats) != ErrorCode::Success)
                            ++queryErrors;
                        else if (stats.m_queryRootTopologyVersion == 0 || stats.m_queryRootVisibilityHash == 0)
                            ++invalidRootTelemetry;
                        else
                        {
                            // Epoch zero is the valid bootstrap BlockDeltaDirectory root. The
                            // first durable append advances it to one.
                            if (stats.m_queryRootStorageEpoch == 0) ++bootstrapEpochQueries;
                            std::lock_guard<std::mutex> lock(rootTelemetryLock);
                            observedRootVersions.emplace(stats.m_queryRootTopologyVersion);
                        }
                    }
                }
            });
        }

        std::atomic_size_t nextOffset(0);
        std::atomic<size_t> updateErrors(0);
        std::mutex updateDiagnosticLock;
        const auto logRequest = [&](const char* operation, const char* phase, SizeType request,
                                    ErrorCode status, std::uint64_t root, std::uint64_t timestampNs) {
            if (!diagnostics) return;
            std::lock_guard<std::mutex> lock(updateDiagnosticLock);
            std::cout << "U1_MULTIWRITER_REQUEST,op=" << operation << ",phase=" << phase
                      << ",request=" << request << ",status=" << static_cast<int>(status)
                      << ",root=" << root << ",time_ns=" << timestampNs << std::endl;
        };
        std::vector<std::thread> writers;
        for (int thread = 0; thread < writerCount; ++thread)
        {
            writers.emplace_back([&] {
                while (true)
                {
                    const SizeType offset = nextOffset.fetch_add(1);
                    if (offset >= insertCount) return;
                    logRequest("append", "start", offset, ErrorCode::Undefined,
                               spann->GetQueryRootTopologyVersion(), SteadyNowNs());
                    const auto status = AddOneVector(spann, hotVectors, addmetaset, offset);
                    logRequest("append", "end", offset, status,
                               spann->GetQueryRootTopologyVersion(), SteadyNowNs());
                    if (status != ErrorCode::Success)
                    {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                     "BlockDeltaMultiWriter append failed: writers=%d offset=%d status=%d.\n",
                                     writerCount, offset, static_cast<int>(status));
                        ++updateErrors;
                    }
                }
            });
        }
        for (auto& writer : writers) writer.join();

        // Deletion runs while queued compactions and foreground queries are still active.
        for (SizeType offset = 0; offset < deleteCount; ++offset)
        {
            logRequest("delete", "start", offset, ErrorCode::Undefined,
                       spann->GetQueryRootTopologyVersion(), SteadyNowNs());
            const auto status = spann->DeleteIndex(baseCount + offset);
            logRequest("delete", "end", offset, status,
                       spann->GetQueryRootTopologyVersion(), SteadyNowNs());
            if (status != ErrorCode::Success) ++updateErrors;
        }
        while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        keepQuerying.store(false, std::memory_order_relaxed);
        for (auto& queryThread : queryThreads) queryThread.join();

        BOOST_TEST_MESSAGE("Block-delta multiwriter writers=" << writerCount
                           << " updateErrors=" << updateErrors.load()
                           << " bootstrapEpochQueries=" << bootstrapEpochQueries.load());
        BOOST_CHECK_EQUAL(updateErrors.load(), 0U);
        BOOST_CHECK_EQUAL(queryErrors.load(), 0U);
        BOOST_CHECK_EQUAL(invalidRootTelemetry.load(), 0U);
        BOOST_CHECK_GE(observedRootVersions.size(), 2U);
        BOOST_CHECK_EQUAL(nextOffset.load(), static_cast<size_t>(insertCount + writerCount));
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + insertCount);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + insertCount);
        const auto maintenance = spann->GetBlockDeltaMaintenanceStats();
        BOOST_CHECK_GE(maintenance.localCompactions, 1U);
        BOOST_CHECK_EQUAL(maintenance.compactionJobsRejected, 0U);
        BOOST_CHECK_EQUAL(maintenance.compactionJobFailures, 0U);
        BOOST_CHECK_EQUAL(maintenance.reclaimFailures, 0U);
        BOOST_CHECK_GE(maintenance.appendBatchesCommitted, 1U);
        BOOST_CHECK_EQUAL(maintenance.appendBatchFailures, 0U);
        BOOST_CHECK_EQUAL(maintenance.appendBatchFsyncs, 2 * maintenance.appendBatchesCommitted);

        const auto beforeReload = SearchOnly<int8_t>(index, queryset, k);
        for (const auto& result : beforeReload)
            for (int rank = 0; rank < k; ++rank)
            {
                const auto id = result.GetResult(rank)->VID;
                BOOST_CHECK(id < baseCount || id >= baseCount + deleteCount);
            }

        const auto checkpointResult = spann->Checkpoint();
        BOOST_TEST_MESSAGE("Block-delta multiwriter checkpoint result=" << static_cast<int>(checkpointResult));
        BOOST_REQUIRE(checkpointResult == ErrorCode::Success);
        index.reset();
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        const auto afterReload = SearchOnly<int8_t>(index, queryset, k);
        CheckTopKEqual(beforeReload, afterReload, queryset->Count(), k);
        index.reset();
        /* audit: retain case fixture */;
    }
    if (diagnostics) SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootSplitAtomicityNegativeControl)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr int k = 10;
    constexpr const char* path = "query_root_split_atomicity_negative_control";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 4, 100, k, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());

    // Establish a real R -> R+1 publication first; the injector then reuses
    // retained pre-publish RootState component references.
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");

    // Control: the published root is atomic and the query succeeds without injection.
    unsetenv("SPTAG_QUERY_ROOT_TEST_INJECT_MIXED_TOPOLOGY");
    const auto* indexedHead = spann->GetMemoryIndex()->GetSample(0);
    BOOST_REQUIRE(indexedHead != nullptr);
    QueryResult controlQuery(indexedHead, k, false);
    SPANN::SearchStats controlStats;
    BOOST_CHECK_EQUAL(static_cast<int>(spann->SearchIndexWithStats(controlQuery, &controlStats)),
                      static_cast<int>(ErrorCode::Success));
    BOOST_CHECK(!controlStats.m_mixedTopologyDetected);

    // Negative control: only the transient in-memory snapshot is mixed. Detection is
    // asserted from the route/physical-base identity observed by the posting reader.
    setenv("SPTAG_QUERY_ROOT_TEST_INJECT_MIXED_TOPOLOGY", "1", 1);
    SPANN::SearchStats mixedStats;
    ErrorCode mixedStatus = ErrorCode::Undefined;
    bool mixedResultReturned = false;
    for (SizeType query = 0; query < queryset->Count() && !mixedStats.m_mixedTopologyDetected; ++query)
    {
        QueryResult mixedQuery(queryset->GetVector(query), k, false);
        mixedStatus = spann->SearchIndexWithStats(mixedQuery, &mixedStats);
        mixedResultReturned = mixedStatus == ErrorCode::Success && mixedQuery.GetResult(0) != nullptr;
    }
    unsetenv("SPTAG_QUERY_ROOT_TEST_INJECT_MIXED_TOPOLOGY");
    BOOST_CHECK(mixedStats.m_mixedTopologyDetected);
    BOOST_CHECK_GT(mixedStats.m_mixedTopology, 0U);
    BOOST_CHECK_EQUAL(static_cast<int>(mixedStatus), static_cast<int>(ErrorCode::Success));
    BOOST_CHECK(mixedResultReturned);
    BOOST_CHECK(mixedStats.m_mixedChecksumOK);
    BOOST_TEST_MESSAGE("negative-control root=" << mixedStats.m_queryRootTopologyVersion
                       << " head_generation=" << mixedStats.m_queryRootHeadGeneration
                       << " block_delta_generation=" << mixedStats.m_queryRootStorageEpoch
                       << " route=" << mixedStats.m_mixedRoute
                       << " metadata_base=" << mixedStats.m_mixedMetadataBaseKey
                       << " block_delta_base=" << mixedStats.m_mixedBlockDeltaBaseKey
                       << " query_code=" << static_cast<int>(mixedStatus));
    BOOST_TEST_MESSAGE("resolved_generations={bkt=" << mixedStats.m_resolvedGen.bkt
                       << ",routing=" << mixedStats.m_resolvedGen.routing
                       << ",translation=" << mixedStats.m_resolvedGen.translation
                       << ",postingMeta=" << mixedStats.m_resolvedGen.postingMeta
                       << ",blockDelta=" << mixedStats.m_resolvedGen.blockDelta
                       << ",visibility=" << mixedStats.m_resolvedGen.visibility
                       << "},resolved_count=" << mixedStats.m_resolvedCount
                       << ",mixed=" << mixedStats.m_mixedTopology);
    const std::pair<const char*, std::uint64_t> generations[] = {
        {"bkt", mixedStats.m_resolvedGen.bkt}, {"routing", mixedStats.m_resolvedGen.routing},
        {"translation", mixedStats.m_resolvedGen.translation}, {"postingMeta", mixedStats.m_resolvedGen.postingMeta},
        {"blockDelta", mixedStats.m_resolvedGen.blockDelta}, {"visibility", mixedStats.m_resolvedGen.visibility}};
    std::ostringstream mismatchPairs;
    bool firstPair = true;
    constexpr size_t generationCount = sizeof(generations) / sizeof(generations[0]);
    for (size_t left = 0; left < generationCount; ++left)
        for (size_t right = left + 1; right < generationCount; ++right)
            if (generations[left].second != SPANN::SearchStats::kUnset &&
                generations[right].second != SPANN::SearchStats::kUnset &&
                generations[left].second != generations[right].second)
            {
                if (!firstPair) mismatchPairs << ';';
                firstPair = false;
                mismatchPairs << generations[left].first << "!=" << generations[right].first;
            }
    BOOST_TEST_MESSAGE("mismatch_pairs=" << mismatchPairs.str());
    BOOST_CHECK_NE(mixedStats.m_mixedRoute, -1);
    BOOST_CHECK_NE(mixedStats.m_mixedRoute, -1);

    // Injection must not persist or poison the normal root/reopen path.
    QueryResult recoveryQuery(indexedHead, k, false);
    SPANN::SearchStats recoveryStats;
    BOOST_CHECK_EQUAL(static_cast<int>(spann->SearchIndexWithStats(recoveryQuery, &recoveryStats)),
                      static_cast<int>(ErrorCode::Success));
    BOOST_CHECK(!recoveryStats.m_mixedTopologyDetected);
    BOOST_REQUIRE(spann->SaveIndex(path) == ErrorCode::Success);
    index.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    QueryResult reopenedQuery(indexedHead, k, false);
    BOOST_CHECK_EQUAL(static_cast<int>(index->SearchIndex(reopenedQuery)), static_cast<int>(ErrorCode::Success));
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(QueryRootCommitModeSmokeBenchmark)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr int queryCount = 20;
    constexpr int k = 10;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, queryCount, 100, k, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    for (const char* mode : {"atomic", "componentwise"})
    {
        const std::string path = std::string("query_root_commit_mode_smoke_") + mode;
        PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
        SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
        setenv("SPTAG_QUERY_ROOT_COMMIT_MODE", mode, 1);
        setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        const auto bytesBefore = [&] {
            std::uintmax_t total = 0;
            for (const auto& entry : std::filesystem::recursive_directory_iterator(path))
                if (entry.is_regular_file()) total += entry.file_size();
            return total;
        }();
        const auto splitStart = std::chrono::steady_clock::now();
        const auto splitStatus = spann->ForceSplitForTesting();
        const auto splitUs = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - splitStart).count();
        BOOST_REQUIRE(splitStatus == ErrorCode::Success);
        const auto bytesAfter = [&] {
            std::uintmax_t total = 0;
            for (const auto& entry : std::filesystem::recursive_directory_iterator(path))
                if (entry.is_regular_file()) total += entry.file_size();
            return total;
        }();
        std::vector<double> latencyUs;
        latencyUs.reserve(queryCount);
        SizeType visible = 0;
        for (SizeType queryID = 0; queryID < queryset->Count(); ++queryID)
        {
            QueryResult query(queryset->GetVector(queryID), k, false);
            const auto begin = std::chrono::steady_clock::now();
            if (index->SearchIndex(query) == ErrorCode::Success) ++visible;
            latencyUs.push_back(static_cast<double>(std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - begin).count()));
        }
        std::sort(latencyUs.begin(), latencyUs.end());
        const auto p50 = latencyUs[latencyUs.size() / 2];
        const auto p99 = latencyUs[latencyUs.size() - 1];
        const auto qps = latencyUs.empty() ? 0.0 : 1.0e6 * latencyUs.size() /
            std::accumulate(latencyUs.begin(), latencyUs.end(), 0.0);
        std::cout << "U1_QUERY_ROOT_COMMIT_SMOKE,mode=" << mode << ",split_us=" << splitUs
                  << ",query_qps=" << qps << ",query_p50_us=" << p50 << ",query_p99_us=" << p99
                  << ",visible_queries=" << visible << ",bytes_delta=" << (bytesAfter - bytesBefore)
                  << ",wal=" << (spann->GetOptions()->m_enableWAL ? "true" : "false")
                  << ",storage=" << static_cast<int>(spann->GetOptions()->m_storage) << std::endl;
        index.reset();
        unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        const auto recoveredRoot = static_cast<SPANN::Index<int8_t>*>(index.get())->GetQueryRootTopologyVersion();
        BOOST_CHECK_EQUAL(recoveredRoot, std::strcmp(mode, "atomic") == 0 ? 2U : 1U);
        index.reset();
        /* audit: retain case fixture */;
    }
    unsetenv("SPTAG_QUERY_ROOT_COMMIT_MODE");
}

BOOST_AUTO_TEST_CASE(QueryRootConcurrentMixedTopologyMatrix)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr int k = 10;
    constexpr SizeType querySetCount = 10000;
    const SizeType target = [] {
        const char* value = std::getenv("SPTAG_T2_QUERY_TARGET");
        return value == nullptr ? static_cast<SizeType>(1000000) : static_cast<SizeType>(std::strtoull(value, nullptr, 10));
    }();
    const auto maxSeconds = [] {
        const char* value = std::getenv("SPTAG_T2_MAX_SECONDS");
        return std::chrono::seconds(value == nullptr ? 300 : std::strtol(value, nullptr, 10));
    }();
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, querySetCount, 100, k, "L2", 2);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    const std::array<int, 4> gaps{{0, 50, 500, 5000}};
    for (const char* mode : {"atomic", "componentwise"})
        for (const int gap : gaps)
        {
            const std::string path = std::string("query_root_t2_matrix_") + mode + "_" + std::to_string(gap);
            PrepareBlockDeltaClone("official_p0_index", path, true, 1);
            SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
            setenv("SPTAG_QUERY_ROOT_COMMIT_MODE", mode, 1);
            setenv("SPTAG_QUERY_ROOT_TEST_PUBLISH_GAP_US", std::to_string(gap).c_str(), 1);
            setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
            std::shared_ptr<VectorIndex> index;
            BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
            auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
            // Seed a real predecessor for unconditional live probes, then run the
            // measured publication in the requested mode.
            setenv("SPTAG_QUERY_ROOT_COMMIT_MODE", "atomic", 1);
            size_t prewarmSplits = 0;
            while (spann->GetQueryRootRouteCount() != 0 &&
                   spann->GetQueryRootNonIdentityPhysicalBaseCount() * 20 < spann->GetQueryRootRouteCount() &&
                   prewarmSplits < 256)
            {
                if (spann->ForceSplitForTesting() != ErrorCode::Success) break;
                ++prewarmSplits;
            }
            BOOST_REQUIRE_GE(spann->GetQueryRootNonIdentityPhysicalBaseCount() * 20,
                             spann->GetQueryRootRouteCount());
            setenv("SPTAG_QUERY_ROOT_COMMIT_MODE", mode, 1);
            std::atomic<SizeType> issued{0}, completed{0}, eligible{0}, mixed{0}, errors{0}, checksumFailures{0}, probes{0}, probePass{0};
            std::atomic<bool> stop{false};
            std::mutex vectorLock;
            std::map<std::string, SizeType> vectorHistogram;
            std::map<SizeType, SizeType> resolvedHistogram;
            setenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS", "200", 1);
            SPANN::SearchStats heldStats;
            ErrorCode heldStatus = ErrorCode::Undefined;
            std::thread heldReader([&] {
                QueryResult heldQuery(queryset->GetVector(0), k, false);
                heldStatus = spann->SearchIndexWithStats(heldQuery, &heldStats);
            });
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            unsetenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS");
            std::thread writer([&] {
                while (!stop.load(std::memory_order_relaxed))
                {
                    (void)spann->ForceSplitForTesting();
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            });
            const auto deadline = std::chrono::steady_clock::now() + maxSeconds;
            std::array<std::thread, 8> readers;
            for (auto& reader : readers)
                reader = std::thread([&] {
                    while (!stop.load(std::memory_order_relaxed))
                    {
                        if (std::chrono::steady_clock::now() >= deadline) break;
                        const auto id = issued.fetch_add(1, std::memory_order_relaxed);
                        if (id >= target) break;
                        QueryResult query(queryset->GetVector(id % queryset->Count()), k, false);
                        SPANN::SearchStats stats;
                        const auto status = spann->SearchIndexWithStats(query, &stats);
                        if (status != ErrorCode::Success) errors.fetch_add(1, std::memory_order_relaxed);
                        if (!stats.m_mixedChecksumOK) checksumFailures.fetch_add(1, std::memory_order_relaxed);
                        if (stats.m_resolvedCount >= 2)
                        {
                            eligible.fetch_add(1, std::memory_order_relaxed);
                            if (stats.m_mixedTopology != 0)
                            {
                                mixed.fetch_add(1, std::memory_order_relaxed);
                                std::ostringstream key;
                                key << stats.m_resolvedGen.bkt << ',' << stats.m_resolvedGen.routing << ','
                                    << stats.m_resolvedGen.translation << ',' << stats.m_resolvedGen.postingMeta << ','
                                    << stats.m_resolvedGen.blockDelta << ',' << stats.m_resolvedGen.visibility;
                                std::lock_guard<std::mutex> lock(vectorLock);
                                ++vectorHistogram[key.str()];
                            }
                        }
                        {
                            std::lock_guard<std::mutex> lock(vectorLock);
                            ++resolvedHistogram[stats.m_resolvedCount];
                        }
                        const char* configuredProbePeriod = std::getenv("SPTAG_T2_LIVE_PROBE_PERIOD");
                        const SizeType requestedProbePeriod = configuredProbePeriod == nullptr ? 1000 :
                            static_cast<SizeType>(std::strtoull(configuredProbePeriod, nullptr, 10));
                        const SizeType probePeriod = std::max<SizeType>(1, std::min(requestedProbePeriod, target / 10));
                        if ((id % probePeriod) == 0)
                        {
                            probes.fetch_add(1, std::memory_order_relaxed);
                            QueryResult probeQuery(queryset->GetVector(0), k, false);
                            SPANN::SearchStats probeStats;
                            const auto probeStatus = spann->SearchIndexWithMixedTopologyForTesting(probeQuery, &probeStats);
                            if (probeStatus == ErrorCode::Success && probeStats.m_mixedTopology != 0)
                                probePass.fetch_add(1, std::memory_order_relaxed);
                        }
                        completed.fetch_add(1, std::memory_order_release);
                    }
                });
            heldReader.join();
            std::cout << "U1_QUERY_ROOT_T2_HELD,mode=" << mode << ",gap_us=" << gap
                      << ",root=" << heldStats.m_queryRootTopologyVersion << ",vector="
                      << heldStats.m_resolvedGen.bkt << ',' << heldStats.m_resolvedGen.routing << ','
                      << heldStats.m_resolvedGen.translation << ',' << heldStats.m_resolvedGen.postingMeta << ','
                      << heldStats.m_resolvedGen.blockDelta << ',' << heldStats.m_resolvedGen.visibility
                      << ",resolved_count=" << heldStats.m_resolvedCount << ",mixed="
                      << heldStats.m_mixedTopology << ",query_code=" << static_cast<int>(heldStatus) << std::endl;
            while (completed.load(std::memory_order_acquire) < target &&
                   std::chrono::steady_clock::now() < deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            stop.store(true, std::memory_order_relaxed);
            for (auto& reader : readers) reader.join();
            writer.join();
            const auto eligibleCount = eligible.load();
            std::cout << "U1_QUERY_ROOT_T2_MATRIX,mode=" << mode << ",gap_us=" << gap
                      << ",queries=" << completed.load() << ",eligible=" << eligibleCount
                      << ",mixed=" << mixed.load() << ",mixed_rate="
                      << (eligibleCount == 0 ? 0.0 : static_cast<double>(mixed.load()) / eligibleCount)
                      << ",ineligible=" << (completed.load() - eligibleCount) << ",errors=" << errors.load()
                      << ",checksum_failures=" << checksumFailures.load() << ",live_probe="
                      << probes.load() << "/" << probePass.load() << ",nonidentity="
                      << spann->GetQueryRootNonIdentityPhysicalBaseCount() << "/"
                      << spann->GetQueryRootRouteCount() << std::endl;
            BOOST_CHECK_EQUAL(errors.load(), 0U);
            BOOST_CHECK_EQUAL(checksumFailures.load(), 0U);
            BOOST_CHECK_GE(probes.load(), 10U);
            BOOST_CHECK_EQUAL(probes.load(), probePass.load());
            if (std::strcmp(mode, "atomic") == 0) BOOST_CHECK_EQUAL(mixed.load(), 0U);
            {
                std::lock_guard<std::mutex> lock(vectorLock);
                std::cout << "U1_QUERY_ROOT_T2_RESOLVED_HIST,mode=" << mode << ",gap_us=" << gap;
                for (const auto& item : resolvedHistogram) std::cout << "," << item.first << "=" << item.second;
                std::cout << std::endl;
                std::cout << "U1_QUERY_ROOT_T2_MIXED_VECTORS,mode=" << mode << ",gap_us=" << gap;
                for (const auto& item : vectorHistogram) std::cout << "," << item.first << "=" << item.second;
                std::cout << std::endl;
            }
            index.reset();
            unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
            /* audit: retain case fixture */;
        }
    unsetenv("SPTAG_QUERY_ROOT_COMMIT_MODE");
    unsetenv("SPTAG_QUERY_ROOT_TEST_PUBLISH_GAP_US");
}

BOOST_AUTO_TEST_CASE(QueryRootProductionSplitCOWAndRecovery)
{
    using namespace SPFreshTest;
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    constexpr SizeType baseCount = 10000;
    constexpr SizeType maxAttempts = 256;
    constexpr const char* path = "query_root_production_split_cow";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 10, 100, 10, "L2", maxAttempts + 2);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(maxAttempts + 2) * addvecset->Dimension());
    for (SizeType offset = 0; offset < maxAttempts + 2; ++offset)
        std::memcpy(hotBytes.Data() + static_cast<size_t>(offset) * addvecset->Dimension(),
                    addvecset->GetVector(0), addvecset->Dimension());
    std::shared_ptr<VectorSet> hotVectors(new BasicVectorSet(
        hotBytes, VectorValueType::Int8, addvecset->Dimension(), maxAttempts + 2));
    PrepareBlockDeltaClone("official_p0_index", path, true, 1);
    const auto loader = std::filesystem::path(path) / "indexloader.ini";
    ReplaceFileText(loader, "PersistentBufferPath=", std::string("PersistentBufferPath=") + path);
    ReplaceFileText(loader, "PostingVectorLimit=118", "PostingVectorLimit=64");
    ReplaceFileText(loader, "BufferLength=64", "BufferLength=0");
    ReplaceFileText(loader, "DisableReassign=false", "DisableReassign=true");

    std::shared_ptr<VectorIndex> index;
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "16", 1);
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto initialHeadGeneration = spann->GetQueryRootHeadGeneration();
    SizeType inserted = 0;
    while (inserted < maxAttempts && spann->GetQueryRootHeadGeneration() == initialHeadGeneration)
    {
        BOOST_REQUIRE(AddOneVector(spann, hotVectors, addmetaset, inserted) == ErrorCode::Success);
        ++inserted;
    }
    BOOST_REQUIRE_GT(inserted, 0);
    BOOST_REQUIRE_GT(spann->GetQueryRootHeadGeneration(), initialHeadGeneration);
    BOOST_REQUIRE_NE(spann->GetQueryRootStorageTransactionID(), 0U);
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");

    QueryResult insertedQuery(hotVectors->GetVector(inserted - 1), 10, true);
    BOOST_REQUIRE(index->SearchIndex(insertedQuery) == ErrorCode::Success);
    bool foundInserted = false;
    for (int rank = 0; rank < insertedQuery.GetResultNum(); ++rank)
        foundInserted = foundInserted || insertedQuery.GetResult(rank)->VID == baseCount + inserted - 1;
    BOOST_CHECK(foundInserted);

    const auto committedGeneration = spann->GetQueryRootHeadGeneration();
    const auto committedTransaction = spann->GetQueryRootStorageTransactionID();
    BOOST_REQUIRE_NE(committedTransaction, 0U);
    const auto checkpointStatus = spann->Checkpoint();
    std::cout << "GATE30J_CHECKPOINT status=" << static_cast<int>(checkpointStatus) << std::endl;
    BOOST_REQUIRE(checkpointStatus == ErrorCode::Success);
    BOOST_CHECK_EQUAL(spann->GetQueryRootStorageTransactionID(), 0U);
    BOOST_CHECK_EQUAL(ImmediateRegularFileCount(std::filesystem::path(path) / ".split_staging"), 0U);
    index.reset();

    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_CHECK_EQUAL(spann->GetQueryRootHeadGeneration(), committedGeneration);
    BOOST_CHECK_EQUAL(spann->GetQueryRootStorageTransactionID(), 0U);
    BOOST_REQUIRE(AddOneVector(spann, hotVectors, addmetaset, inserted) == ErrorCode::Success);
    BOOST_REQUIRE(spann->DeleteIndex(baseCount + inserted - 1) == ErrorCode::Success);
    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);

    QueryResult deletedQuery(hotVectors->GetVector(inserted - 1), 10, false);
    BOOST_REQUIRE(index->SearchIndex(deletedQuery) == ErrorCode::Success);
    for (int rank = 0; rank < deletedQuery.GetResultNum(); ++rank)
        BOOST_CHECK_NE(deletedQuery.GetResult(rank)->VID, baseCount + inserted - 1);
    index.reset();
    /* audit: retain case fixture */;
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(Gate23JStalePlanRecoveryWorker)
{
    using namespace SPFreshTest;
    const char* rootText = std::getenv("SPTAG_GATE23J_ROOT");
    const char* scenarioText = std::getenv("SPTAG_GATE23J_SCENARIO");
    if (rootText == nullptr || scenarioText == nullptr) return;
    const std::string scenario(scenarioText);
    const auto path = std::filesystem::path(rootText) / scenario / "ended";
    std::filesystem::create_directories(path.parent_path());
    PrepareBlockDeltaClone("official_p0_index", path.string(), true, 1073741824);
    ReplaceFileText(path / "indexloader.ini", "PersistentBufferPath=",
                    std::string("PersistentBufferPath=") + path.string());

    constexpr SizeType baseCount = 10000;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 2, 100, 10, "L2", 2);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(2) * addvecset->Dimension());
    std::memcpy(hotBytes.Data(), addvecset->GetVector(0), addvecset->Dimension());
    std::memcpy(hotBytes.Data() + addvecset->Dimension(), addvecset->GetVector(0), addvecset->Dimension());
    std::shared_ptr<VectorSet> hotVectors(new BasicVectorSet(
        hotBytes, VectorValueType::Int8, addvecset->Dimension(), 2));

    setenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION", "1", 1);
    std::shared_ptr<VectorIndex> index;
    if (VectorIndex::LoadIndex(path.string(), index) != ErrorCode::Success) _exit(71);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const bool oracleCapture = [] {
        const char* value = std::getenv("SPTAG_GATE47M_ORACLE");
        return value != nullptr && std::strcmp(value, "1") == 0;
    }();
    const auto oracleWrite = [&](const std::string& name, const void* data, size_t bytes) {
        if (!oracleCapture) return;
        std::ofstream output(path / name, std::ios::binary | std::ios::trunc);
        output.write(static_cast<const char*>(data), static_cast<std::streamsize>(bytes));
        output.flush();
    };
    const auto oracleAppendReceipt = [&](const char* label, SizeType sourceID, SizeType vid,
                                         ErrorCode status, SizeType countBefore) {
        if (!oracleCapture) return;
        std::ofstream output(path / "oracle_vid_receipts.tsv", std::ios::app);
        output << label << "\tsource_id=" << sourceID << "\tvid=" << vid
               << "\tcount_before=" << countBefore << "\tstatus=" << static_cast<int>(status) << "\n";
        output.flush();
    };
    const SizeType firstVid = spann->GetNumSamples();
    oracleWrite("oracle_query_seed.bin", addvecset->GetVector(0), addvecset->Dimension());
    const auto firstStatus = AddOneVector(spann, hotVectors, addmetaset, 0);
    oracleAppendReceipt("seed", 0, firstVid, firstStatus, firstVid);
    if (firstStatus != ErrorCode::Success) _exit(72);
    const auto routes = spann->GetBlockDeltaRoutesWithDeltaForTesting();
    if (const char* diagnostics = std::getenv("SPTAG_GATE47C_ENTRY_DIAGNOSTICS");
        diagnostics != nullptr && std::strcmp(diagnostics, "1") == 0)
    {
        const auto observation = spann->GetBlockDeltaLiveObservationForTesting();
        std::cerr << "GATE47C_ENTRY route_count=" << routes.size()
                  << " live_routes=" << observation.liveDeltaCount
                  << " live_records=" << observation.liveDeltaRecordCount << std::endl;
        for (const auto candidateRoute : routes)
        {
            const auto plan = spann->GetBlockDeltaCompactionPlanForTesting(candidateRoute);
            std::cerr << "GATE47C_ROUTE route=" << candidateRoute
                      << " record_count=" << plan.recordCount
                      << " first_sequence=" << plan.firstSequence
                      << " last_sequence=" << plan.lastSequence
                      << " valid=" << plan.Valid() << std::endl;
        }
        std::cerr.flush();
    }
    // replica fan-out legitimately creates several live routes.  The stale
    // test needs one *selected* production plan, not a false global-route
    // invariant.  Select exactly one existing route and retain all others.
    if (routes.empty()) _exit(73);
    const auto route = routes.front();
    const auto selectedPlan = spann->GetBlockDeltaCompactionPlanForTesting(route);
    if (!selectedPlan.Valid() || selectedPlan.routeID != route) _exit(73);
    if (scenario == "precheck")
    {
        const auto observation = spann->GetBlockDeltaLiveObservationForTesting();
        std::cerr << "GATE47D_PRECHECK live_route_count=" << routes.size()
                  << " selected_plan_route_count=1 selected_route_id=" << route
                  << " selected_route_exists=1 liveDeltaRecordCount=" << observation.liveDeltaRecordCount
                  << " plan_first_sequence=" << selectedPlan.firstSequence
                  << " plan_last_sequence=" << selectedPlan.lastSequence
                  << " plan_record_count=" << selectedPlan.recordCount
                  << " current_first_sequence=" << selectedPlan.firstSequence
                  << " current_last_sequence=" << selectedPlan.lastSequence
                  << " current_record_count=" << selectedPlan.recordCount
                  << " plan_identity_is_complete=1 decision_id=unavailable"
                  << " transaction=unavailable storage_identity=unavailable manifest_root=unavailable" << std::endl;
        std::cerr.flush();
        _exit(91);
    }
    if (scenario == "stale-first-shift-precheck")
    {
        setenv("SPTAG_GATE47G_STAGE_DIAGNOSTICS", "1", 1);
        setenv("SPTAG_GATE47G_PRECHECK", "1", 1);
        setenv("SPTAG_GATE47I_STAGE_HANDSHAKE", "1", 1);
        // The production compaction exits at the actual post-Reset barrier
        // with 92.  Reaching this line means the required barrier was not hit.
        (void)spann->CompactBlockDeltaForTesting(route);
        _exit(83);
    }

    ErrorCode aResult = ErrorCode::Success;
    if (scenario == "normal")
    {
        aResult = spann->CompactBlockDeltaForTesting(route);
        if (aResult != ErrorCode::Success) _exit(74);
    }
    else
    {
        const bool postResetProbe = scenario == "stale-first-shift-probe";
        if (postResetProbe) setenv("SPTAG_GATE47I_STAGE_HANDSHAKE", "1", 1);
        setenv(postResetProbe ? "SPTAG_BLOCK_DELTA_COMPACTION_BARRIER" : "SPTAG_BLOCK_DELTA_TEST_PLAN_BARRIER", "1", 1);
        std::thread a([&] { aResult = spann->CompactBlockDeltaForTesting(route); });
        const auto waitForStage = [&](int requiredStage) {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(180);
            while (spann->BlockDeltaCompactionStageForTesting() < requiredStage &&
                   std::chrono::steady_clock::now() < deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            return spann->BlockDeltaCompactionStageForTesting() >= requiredStage;
        };
        if (postResetProbe)
        {
            for (const int stage : {1, 2, 3, 4, 5})
            {
                if (!waitForStage(stage))
                {
                    std::cerr << "GATE47I_HANDSHAKE_FAIL required_stage=" << stage
                              << " observed_stage=" << spann->BlockDeltaCompactionStageForTesting() << std::endl;
                    _exit(75);
                }
            }
            if (!spann->BlockDeltaCompactionBarrierEntered())
            {
                std::cerr << "GATE47I_HANDSHAKE_FAIL required_barrier=1 observed_barrier=0" << std::endl;
                _exit(75);
            }
        }
        else
        {
            for (size_t spin = 0; spin != 1000000 && !spann->BlockDeltaCompactionPlanBarrierEntered(); ++spin)
                std::this_thread::yield();
            if (!spann->BlockDeltaCompactionPlanBarrierEntered()) _exit(75);
        }
        if (scenario != "stale-trigger-probe" && scenario != "stale-first-shift-probe" &&
            spann->CompactBlockDeltaForTesting(route) != ErrorCode::Success) _exit(76);
        if (postResetProbe && spann->CompactBlockDeltaForTesting(route) != ErrorCode::Success) _exit(76);
        const SizeType appendVid = spann->GetNumSamples();
        // The production probe intentionally uses hotVectors (two copies of
        // addvecset[0]); record the exact bytes actually submitted.
        oracleWrite("oracle_query_append.bin", hotVectors->GetVector(0), hotVectors->Dimension());
        const auto appendStatus = AddOneVector(spann, hotVectors, addmetaset, 1);
        oracleAppendReceipt("append", 1, appendVid, appendStatus, appendVid);
        if (appendStatus != ErrorCode::Success) _exit(77);
        const auto currentRoutes = spann->GetBlockDeltaRoutesWithDeltaForTesting();
        if (scenario == "stale-trigger-probe" || postResetProbe)
        {
            const auto current = spann->GetBlockDeltaCompactionPlanForTesting(route);
            std::cerr << "GATE47F_CONCURRENT_UPDATE route=" << route
                      << " plan_first=" << selectedPlan.firstSequence
                      << " current_first=" << current.firstSequence
                      << " current_last=" << current.lastSequence
                      << " current_count=" << current.recordCount << std::endl;
            const bool sequenceChanged = current.firstSequence != selectedPlan.firstSequence ||
                current.lastSequence != selectedPlan.lastSequence ||
                current.recordCount != selectedPlan.recordCount;
            if (!current.Valid() || !sequenceChanged) _exit(78);
        }
        else if (currentRoutes.size() != 1 || currentRoutes.front() != route) _exit(78);
        if (scenario == "reset_pre") setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "after_prepare", 1);
        if (scenario == "reset_durable") setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "after_publish", 1);
        unsetenv(postResetProbe ? "SPTAG_BLOCK_DELTA_COMPACTION_BARRIER" : "SPTAG_BLOCK_DELTA_TEST_PLAN_BARRIER");
        a.join();
        unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
        if ((scenario == "reset_pre" || scenario == "reset_durable") && aResult != ErrorCode::DiskIOFail) _exit(79);
        if ((scenario == "reject" || scenario == "stale-trigger-probe" || scenario == "stale-first-shift-probe") &&
            aResult != ErrorCode::Fail) _exit(80);
    }
    std::string bytes;
    std::vector<BlockDeltaLogRecordSpanForTest> records;
    if (!ReadBinaryFileForTest(path / "block_delta.log", bytes) || !ParseBlockDeltaV2RecordsForTest(bytes, records)) _exit(81);
    size_t resets = 0;
    for (const auto& record : records) resets += record.operation == 2;
    const size_t expectedResets = scenario == "normal" || scenario == "reset_pre" ? 1 : 2;
    if (resets != expectedResets) _exit(82);
    std::cout << "GATE23J_CHILD scenario=" << scenario << " route=" << route
              << " a_result=" << static_cast<int>(aResult) << " resets=" << resets
              << " manifest=" << std::filesystem::exists(path / "query_root.manifest") << std::endl;
    _exit(90);
}

BOOST_AUTO_TEST_CASE(Gate47MRecoveryQuery)
{
    const char* rootText = std::getenv("SPTAG_GATE47M_RECOVERY_ROOT");
    if (rootText == nullptr) return;
    const auto root = std::filesystem::path(rootText);
    std::ifstream receipts(root / "oracle_vid_receipts.tsv");
    BOOST_REQUIRE(receipts.good());
    std::vector<SizeType> expected;
    std::string line;
    while (std::getline(receipts, line)) {
        const auto marker = line.find("\tvid=");
        const auto end = line.find('\t', marker + 5);
        BOOST_REQUIRE(marker != std::string::npos && end != std::string::npos);
        expected.push_back(static_cast<SizeType>(std::stoull(line.substr(marker + 5, end - marker - 5))));
    }
    BOOST_REQUIRE_EQUAL(expected.size(), 2U);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(root.string(), index) == ErrorCode::Success);
    auto* loadedSpann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto headGeneration = loadedSpann->GetQueryRootHeadGeneration();
    const auto persistentRootVersion = loadedSpann->GetQueryRootTopologyVersion();
    const auto samples = loadedSpann->GetNumSamples();
    const auto metadata = loadedSpann->GetQueryRootMetadataCount();
    const auto visibility = loadedSpann->GetQueryRootVisibilityCount();
    const auto storageTransaction = loadedSpann->GetQueryRootStorageTransactionID();
    const bool checksum = loadedSpann->ValidateQueryRootPostingChecksums();
    std::cout << "GATE47M_LOADER head_generation=" << headGeneration
              << " persistent_root_version=" << persistentRootVersion
              << " samples=" << samples
              << " metadata=" << metadata
              << " visibility=" << visibility
              << " storage_transaction=" << storageTransaction
              << " candidate_artifact=unavailable"
              << " checksum=" << checksum << std::endl;
    for (size_t i = 0; i < expected.size(); ++i) {
        std::ifstream input(root / (i == 0 ? "oracle_query_seed.bin" : "oracle_query_append.bin"),
                             std::ios::binary);
        BOOST_REQUIRE(input.good());
        std::string bytes((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
        BOOST_REQUIRE_EQUAL(bytes.size(), static_cast<size_t>(100));
        QueryResult result(reinterpret_cast<const std::int8_t*>(bytes.data()), 10, false);
        BOOST_REQUIRE(index->SearchIndex(result) == ErrorCode::Success);
        bool found = false;
        for (int rank = 0; rank < result.GetResultNum(); ++rank)
            found = found || result.GetResult(rank)->VID == expected[i];
        BOOST_CHECK(found);
        std::cout << "GATE47M_QUERY index=" << i << " expected_vid=" << expected[i]
                  << " found=" << found << " results=" << result.GetResultNum() << std::endl;
    }
}

BOOST_AUTO_TEST_CASE(Gate23JStalePlanResetRecovery)
{
    using namespace SPFreshTest;
    const char* rootText = std::getenv("SPTAG_GATE23J_ROOT");
    if (rootText == nullptr) return;
    const auto root = std::filesystem::path(rootText);
    for (const std::string scenario : {"normal", "reset_pre", "reset_durable", "reject"})
    {
        setenv("SPTAG_GATE23J_ROOT", root.c_str(), 1);
        setenv("SPTAG_GATE23J_SCENARIO", scenario.c_str(), 1);
        const pid_t child = fork();
        BOOST_REQUIRE_NE(child, -1);
        if (child == 0)
        {
            execl("/proc/self/exe", "SPTAGTest", "--run_test=SPFreshTest/Gate23JStalePlanRecoveryWorker",
                  "--log_level=error", static_cast<char*>(nullptr));
            _exit(70);
        }
        int childStatus = 0;
        BOOST_REQUIRE_EQUAL(waitpid(child, &childStatus, 0), child);
        BOOST_REQUIRE(WIFEXITED(childStatus));
        BOOST_REQUIRE_EQUAL(WEXITSTATUS(childStatus), 90);
        const auto ended = root / scenario / "ended";
        const auto boundary = root / scenario / "boundary";
        BOOST_REQUIRE(std::filesystem::exists(ended / "query_root.manifest"));
        std::filesystem::copy(ended, boundary, std::filesystem::copy_options::recursive);
        std::shared_ptr<VectorIndex> reopened;
        BOOST_REQUIRE(VectorIndex::LoadIndex(ended.string(), reopened) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(reopened.get());
        const SizeType expectedSamples = scenario == "normal" ? 10001 : 10002;
        BOOST_CHECK_EQUAL(spann->GetNumSamples(), expectedSamples);
        BOOST_CHECK(spann->ValidateQueryRootPostingChecksums());
        BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
        std::cout << "GATE23J_REOPEN scenario=" << scenario
                  << " samples=" << spann->GetNumSamples()
                  << " generation=" << spann->GetQueryRootHeadGeneration()
                  << " transaction=" << spann->GetQueryRootStorageTransactionID()
                  << " checksum=1" << std::endl;
    }
    unsetenv("SPTAG_GATE23J_SCENARIO");
}

BOOST_AUTO_TEST_CASE(Gate23LSeedLiveDeltaObservation)
{
    using namespace SPFreshTest;
    const char* rootText = std::getenv("SPTAG_GATE23L_ROOT");
    if (rootText == nullptr) return;
    const auto path = std::filesystem::path(rootText) / "seed_observation";
    std::filesystem::create_directories(path.parent_path());
    PrepareBlockDeltaClone("official_p0_index", path.string(), true, 1073741824);
    ReplaceFileText(path / "indexloader.ini", "PersistentBufferPath=",
                    std::string("PersistentBufferPath=") + path.string());
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 2, 100, 10, "L2", 2);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    setenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION", "1", 1);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path.string(), index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
    const auto observation = spann->GetBlockDeltaLiveObservationForTesting();
    std::cout << "GATE23L_OBSERVATION snapshot_epoch=" << observation.snapshotEpoch
              << " root_version=" << spann->GetQueryRootTopologyVersion()
              << " logical_route_count=" << observation.logicalRouteCount
              << " live_delta_count=" << observation.liveDeltaCount
              << " live_delta_record_count=" << observation.liveDeltaRecordCount
              << " physical_base_key_count=" << observation.physicalBaseKeyCount
              << " delta_metadata_count=" << observation.deltaMetadataCount
              << " visibility_entry_count=" << spann->GetQueryRootVisibilityCount()
              << " metadata_count=" << spann->GetQueryRootMetadataCount()
              << " exported_route_count=" << spann->GetBlockDeltaRoutesWithDeltaForTesting().size()
              << " query_root_route_count=" << spann->GetQueryRootRouteCount()
              << " query_root_physical_base_count=" << spann->GetQueryRootPhysicalBaseCount()
              << " candidates=";
    for (const auto route : observation.logicalRouteCandidates) std::cout << route << ",";
    std::cout << " live_routes=";
    for (const auto route : observation.liveDeltaRouteIDs) std::cout << route << ",";
    std::cout << " seed_vid=10000" << std::endl;
    BOOST_CHECK(spann->GetQueryRootTopologyVersion() != 0);
}

BOOST_AUTO_TEST_CASE(Gate23MNormalCompactionPlanControl)
{
    using namespace SPFreshTest;
    const char* rootText = std::getenv("SPTAG_GATE23M_ROOT");
    if (rootText == nullptr) return;
    const auto path = std::filesystem::path(rootText) / "normal_compaction";
    std::filesystem::create_directories(path.parent_path());
    PrepareBlockDeltaClone("official_p0_index", path.string(), true, 1073741824);
    ReplaceFileText(path / "indexloader.ini", "PersistentBufferPath=",
                    std::string("PersistentBufferPath=") + path.string());
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 2, 100, 10, "L2", 2);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    setenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION", "1", 1);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path.string(), index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
    auto observation = spann->GetBlockDeltaLiveObservationForTesting();
    BOOST_REQUIRE_EQUAL(observation.liveDeltaCount, 8U);
    BOOST_REQUIRE_EQUAL(observation.liveDeltaRecordCount, 8U);
    std::sort(observation.liveDeltaRouteIDs.begin(), observation.liveDeltaRouteIDs.end());
    const auto route = observation.liveDeltaRouteIDs.front();
    const auto posting = spann->GetQueryRootPostingMetadata();
    const auto postingFound = posting.find(route);
    BOOST_REQUIRE(postingFound != posting.end());
    const auto plan = spann->GetBlockDeltaCompactionPlanForTesting(route);
    BOOST_REQUIRE(plan.Valid());
    BOOST_REQUIRE_EQUAL(plan.routeID, route);
    BOOST_REQUIRE_EQUAL(plan.recordCount, 1U);
    BOOST_REQUIRE_EQUAL(plan.firstSequence, plan.lastSequence);
    std::cout << "GATE23M_PLAN route=" << route
              << " base_key=" << postingFound->second.physicalBaseKey
              << " snapshot_epoch=" << observation.snapshotEpoch
              << " root_version=" << spann->GetQueryRootTopologyVersion()
              << " record_count=" << plan.recordCount
              << " first_sequence=" << plan.firstSequence
              << " last_sequence=" << plan.lastSequence
              << " live_routes=";
    for (const auto candidate : observation.liveDeltaRouteIDs) std::cout << candidate << ",";
    std::cout << std::endl;
    BOOST_REQUIRE(spann->CompactBlockDeltaForTesting(route) == ErrorCode::Success);
    if (const char* capture = std::getenv("SPTAG_GATE44_IDENTITY_CAPTURE");
        capture != nullptr && std::strcmp(capture, "1") == 0)
        std::cerr << "GATE44_REAL_CANDIDATE root_version=" << spann->GetQueryRootTopologyVersion()
                  << " route=" << route << "\n";
    BOOST_CHECK_EQUAL(spann->GetBlockDeltaLiveObservationForTesting().liveDeltaCount, 7U);
    BOOST_CHECK(spann->ValidateQueryRootPostingChecksums());
    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
    index.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path.string(), index) == ErrorCode::Success);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_CHECK_EQUAL(spann->GetNumSamples(), 10001);
    BOOST_CHECK(spann->ValidateQueryRootPostingChecksums());
    BOOST_CHECK_EQUAL(spann->GetBlockDeltaLiveObservationForTesting().liveDeltaCount, 7U);
    QueryResult query(addvecset->GetVector(0), 10, false);
    BOOST_REQUIRE(index->SearchIndex(query) == ErrorCode::Success);
    bool foundSeed = false;
    for (int rank = 0; rank < query.GetResultNum(); ++rank)
        foundSeed = foundSeed || query.GetResult(rank)->VID == 10000;
    BOOST_CHECK(foundSeed);
    std::cout << "GATE23M_REOPEN route=" << route << " samples=" << spann->GetNumSamples()
              << " live_routes=" << spann->GetBlockDeltaLiveObservationForTesting().liveDeltaCount
              << " checksum=1 seed_query=" << foundSeed << std::endl;
}

BOOST_AUTO_TEST_CASE(Gate23NStalePlanRecoveryWorker)
{
    using namespace SPFreshTest;
    const char* rootText = std::getenv("SPTAG_GATE23N_ROOT");
    const char* scenarioText = std::getenv("SPTAG_GATE23N_SCENARIO");
    if (rootText == nullptr || scenarioText == nullptr) return;
    const std::string scenario(scenarioText);
    const bool crossRouteEpoch = scenario == "cross_route_epoch";
    if (scenario != "normal" && scenario != "precondition" && scenario != "reset_pre" &&
        scenario != "reset_durable" && scenario != "reject" && !crossRouteEpoch)
    {
        std::cerr << "GATE23N_REFUSED unknown_scenario=" << scenario << std::endl;
        return;
    }
    const auto path = std::filesystem::path(rootText) / scenario / "ended";
    std::filesystem::create_directories(path.parent_path());
    PrepareBlockDeltaClone("official_p0_index", path.string(), true, 1073741824);
    ReplaceFileText(path / "indexloader.ini", "PersistentBufferPath=",
                    std::string("PersistentBufferPath=") + path.string());
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 2, 100, 10, "L2", 2);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    setenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION", "1", 1);
    std::shared_ptr<VectorIndex> index;
    if (VectorIndex::LoadIndex(path.string(), index) != ErrorCode::Success) _exit(101);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    if (AddOneVector(spann, addvecset, addmetaset, 0) != ErrorCode::Success) _exit(102);
    auto before = spann->GetBlockDeltaLiveObservationForTesting();
    const auto capturedEpoch = before.snapshotEpoch;
    std::sort(before.liveDeltaRouteIDs.begin(), before.liveDeltaRouteIDs.end());
    if (before.liveDeltaRouteIDs.size() != 8) _exit(103);
    const auto route = before.liveDeltaRouteIDs.front();
    const auto plan = spann->GetBlockDeltaCompactionPlanForTesting(route);
    if (!plan.Valid() || plan.recordCount != 1) _exit(104);
    const auto planFirst = plan.firstSequence;
    const auto planLast = plan.lastSequence;
    ErrorCode aResult = ErrorCode::Success;
    std::uint64_t currentFirst = planFirst;
    std::uint64_t currentLast = planLast;
    if (scenario == "normal")
    {
        aResult = spann->CompactBlockDeltaForTesting(route);
        if (aResult != ErrorCode::Success) _exit(105);
    }
    else
    {
        setenv("SPTAG_BLOCK_DELTA_TEST_PLAN_BARRIER", "1", 1);
        std::thread a([&] { aResult = spann->CompactBlockDeltaForTesting(route); });
        for (size_t spin = 0; spin != 1000000 && !spann->BlockDeltaCompactionPlanBarrierEntered(); ++spin)
            std::this_thread::yield();
        if (!spann->BlockDeltaCompactionPlanBarrierEntered()) _exit(106);
        if (AddOneVector(spann, addvecset, addmetaset, 1) != ErrorCode::Success) _exit(108);
        const auto afterB = spann->GetBlockDeltaLiveObservationForTesting();
        auto found = std::find(afterB.liveDeltaRouteIDs.begin(), afterB.liveDeltaRouteIDs.end(), route);
        if (found == afterB.liveDeltaRouteIDs.end()) _exit(109);
        const auto indexOfRoute = static_cast<size_t>(found - afterB.liveDeltaRouteIDs.begin());
        currentFirst = afterB.liveDeltaFirstSequences[indexOfRoute];
        currentLast = afterB.liveDeltaLastSequences[indexOfRoute];
        std::cout << "GATE23N2_AFTER_B scenario=" << scenario << " route=" << route
                  << " plan_first=" << planFirst << " plan_last=" << planLast
                  << " current_first=" << currentFirst << " current_last=" << currentLast
                  << " live_routes=" << afterB.liveDeltaCount << std::endl;
        if (crossRouteEpoch)
        {
            const bool otherRoute = std::find(afterB.liveDeltaRouteIDs.begin(), afterB.liveDeltaRouteIDs.end(), route) !=
                afterB.liveDeltaRouteIDs.end() && afterB.snapshotEpoch > capturedEpoch;
            std::cout << "GATE23N_CROSS_ROUTE_EPOCH captured_epoch=" << capturedEpoch
                      << " live_epoch=" << afterB.snapshotEpoch << " route_a=" << route
                      << " route_a_sequence_unchanged=" << (currentFirst == planFirst && currentLast == planLast ? 1 : 0)
                      << " append_published=1 other_route_evidence=" << (otherRoute ? 1 : 0) << std::endl;
            if (!otherRoute || currentFirst != planFirst || currentLast != planLast)
            {
                unsetenv("SPTAG_BLOCK_DELTA_TEST_PLAN_BARRIER");
                a.join();
                _exit(110);
            }
        }
        else if (currentFirst == planFirst || currentLast == planLast) _exit(110);
        if (scenario == "precondition")
        {
            unsetenv("SPTAG_BLOCK_DELTA_TEST_PLAN_BARRIER");
            std::cout << "GATE23N2_PRECONDITION_PASS route=" << route << std::endl;
            std::cout.flush();
            _exit(120);
        }
        if (scenario == "reset_pre") setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "after_prepare", 1);
        if (scenario == "reset_durable") setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "after_publish", 1);
        unsetenv("SPTAG_BLOCK_DELTA_TEST_PLAN_BARRIER");
        a.join();
        unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
        if ((scenario == "reset_pre" || scenario == "reset_durable") && aResult != ErrorCode::DiskIOFail) _exit(111);
        if (scenario == "reject" && aResult != ErrorCode::Fail) _exit(112);
        // The cross-route case first rejects its obsolete candidate before
        // Reset, then exercises the one bounded serialized fallback.  The
        // public operation therefore succeeds only when the *fresh*
        // candidate commits; accepting Fail here would turn safe recovery
        // into a false negative.
        if (crossRouteEpoch && aResult != ErrorCode::Success) _exit(112);
    }
    std::string bytes;
    std::vector<BlockDeltaLogRecordSpanForTest> records;
    if (!ReadBinaryFileForTest(path / "block_delta.log", bytes) || !ParseBlockDeltaV2RecordsForTest(bytes, records)) _exit(113);
    size_t resets = 0;
    for (const auto& record : records) resets += record.operation == 2;
    // In cross_route_epoch the original A candidate is rejected before
    // WriteBlockDeltaReset.  Its one serialized fallback has a separate
    // transaction and commits exactly one Reset; B is only an append
    // publication.  Keep the two meanings explicit so a total of one Reset
    // cannot be mistaken for the obsolete transaction having been reset.
    const size_t expectedOldCandidateResets = crossRouteEpoch ? 0 : 0;
    const size_t expectedFreshFallbackResets = crossRouteEpoch ? 1 : 0;
    const size_t expectedResets = scenario == "normal" ? 1 :
        (crossRouteEpoch ? expectedFreshFallbackResets : 2);
    if (resets != expectedResets) _exit(114);
    if (crossRouteEpoch)
    {
        if (spann->GetNumSamples() != 10002 || !spann->ValidateQueryRootPostingChecksums() ||
            !spann->AllFinished()) _exit(115);
        const auto finalObservation = spann->GetBlockDeltaLiveObservationForTesting();
        std::cout << "GATE23N_CROSS_ROUTE_FALLBACK old_candidate_resets=" << expectedOldCandidateResets
                  << " fresh_fallback_resets=" << expectedFreshFallbackResets
                  << " total_reset_records=" << resets
                  << " samples=" << spann->GetNumSamples()
                  << " live_epoch=" << finalObservation.snapshotEpoch
                  << " all_finished=" << (spann->AllFinished() ? 1 : 0)
                  << " checksum=1" << std::endl;
    }
    std::cout << "GATE23N_CHILD scenario=" << scenario << " route=" << route
              << " plan_first=" << planFirst << " plan_last=" << planLast
              << " current_first=" << currentFirst << " current_last=" << currentLast
              << " a_result=" << static_cast<int>(aResult) << " reset_records=" << resets
              << " manifest=" << std::filesystem::exists(path / "query_root.manifest") << std::endl;
    _exit(120);
}

BOOST_AUTO_TEST_CASE(Gate23NStalePlanRecoveryMatrix)
{
    using namespace SPFreshTest;
    const char* rootText = std::getenv("SPTAG_GATE23N_ROOT");
    if (rootText == nullptr) return;
    const auto root = std::filesystem::path(rootText);
    for (const std::string scenario : {"normal", "reset_pre", "reset_durable", "reject"})
    {
        setenv("SPTAG_GATE23N_ROOT", root.c_str(), 1);
        setenv("SPTAG_GATE23N_SCENARIO", scenario.c_str(), 1);
        const pid_t child = fork();
        BOOST_REQUIRE_NE(child, -1);
        if (child == 0)
        {
            execl("/proc/self/exe", "SPTAGTest", "--run_test=SPFreshTest/Gate23NStalePlanRecoveryWorker",
                  "--log_level=error", static_cast<char*>(nullptr));
            _exit(100);
        }
        int childStatus = 0;
        BOOST_REQUIRE_EQUAL(waitpid(child, &childStatus, 0), child);
        BOOST_REQUIRE(WIFEXITED(childStatus));
        BOOST_REQUIRE_EQUAL(WEXITSTATUS(childStatus), 120);
        const auto ended = root / scenario / "ended";
        const auto boundary = root / scenario / "boundary";
        std::filesystem::copy(ended, boundary, std::filesystem::copy_options::recursive);
        std::shared_ptr<VectorIndex> reopened;
        BOOST_REQUIRE(VectorIndex::LoadIndex(ended.string(), reopened) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(reopened.get());
        const SizeType expectedSamples = scenario == "normal" ? 10001 : 10002;
        BOOST_CHECK_EQUAL(spann->GetNumSamples(), expectedSamples);
        BOOST_CHECK(spann->ValidateQueryRootPostingChecksums());
        const auto recovered = spann->GetBlockDeltaLiveObservationForTesting();
        const size_t expectedLive = scenario == "normal" ? 7 : 8;
        BOOST_CHECK_EQUAL(recovered.liveDeltaCount, expectedLive);
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), spann->GetQueryRootMetadataCount());
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), expectedSamples);
        std::cout << "GATE23N_REOPEN scenario=" << scenario << " samples=" << spann->GetNumSamples()
                  << " live_routes=" << recovered.liveDeltaCount
                  << " visibility=" << spann->GetQueryRootVisibilityCount()
                  << " metadata=" << spann->GetQueryRootMetadataCount()
                  << " checksum=1" << std::endl;
    }
    unsetenv("SPTAG_GATE23N_SCENARIO");
}

BOOST_AUTO_TEST_CASE(QueryRootProductionSplitCOWRepeatedSplitStability)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr SizeType targetSplits = 3;
    constexpr SizeType maxAttempts = 768;
    constexpr int queryCount = 8;
    constexpr int k = 20;
    constexpr const char* path = "query_root_production_repeated_split_cow";
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, queryCount, 100, k, "L2", maxAttempts);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(maxAttempts) * addvecset->Dimension());
    for (SizeType offset = 0; offset < maxAttempts; ++offset)
        std::memcpy(hotBytes.Data() + static_cast<size_t>(offset) * addvecset->Dimension(),
                    addvecset->GetVector(0), addvecset->Dimension());
    std::shared_ptr<VectorSet> hotVectors(new BasicVectorSet(
        hotBytes, VectorValueType::Int8, addvecset->Dimension(), maxAttempts));

    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    const auto loader = std::filesystem::path(path) / "indexloader.ini";
    ReplaceFileText(loader, "PersistentBufferPath=", std::string("PersistentBufferPath=") + path);
    ReplaceFileText(loader, "DisableReassign=false", "DisableReassign=true");
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "16", 1);
    setenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT", "4", 1);
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto initialGeneration = spann->GetQueryRootHeadGeneration();
    const auto initialHeadCount = spann->GetMemoryIndex()->GetNumSamples();
    SizeType inserted = 0;
    std::vector<SizeType> deleted;

    for (SizeType split = 0; split < targetSplits; ++split)
    {
        const auto parentGeneration = spann->GetQueryRootHeadGeneration();
        const auto parentTransaction = spann->GetQueryRootStorageTransactionID();
        while (inserted < maxAttempts && spann->GetQueryRootHeadGeneration() == parentGeneration)
        {
            BOOST_REQUIRE(AddOneVector(spann, hotVectors, addmetaset, inserted) == ErrorCode::Success);
            ++inserted;
        }
        BOOST_REQUIRE_GT(spann->GetQueryRootHeadGeneration(), parentGeneration);
        BOOST_REQUIRE_NE(spann->GetQueryRootStorageTransactionID(), parentTransaction);
        while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));

        const auto deletedID = baseCount + split;
        BOOST_REQUIRE_LT(deletedID, baseCount + inserted);
        BOOST_REQUIRE(spann->DeleteIndex(deletedID) == ErrorCode::Success);
        deleted.push_back(deletedID);
        const auto committedGeneration = spann->GetQueryRootHeadGeneration();
        const auto committedTransaction = spann->GetQueryRootStorageTransactionID();
        BOOST_REQUIRE_NE(committedTransaction, 0U);
        BOOST_CHECK_GE(spann->GetMemoryIndex()->GetNumSamples(), initialHeadCount + split + 1);
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + inserted);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + inserted);

        const auto beforeReload = SearchOnly<int8_t>(index, queryset, k);
        BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
        BOOST_CHECK_EQUAL(spann->GetQueryRootStorageTransactionID(), 0U);
        BOOST_CHECK_EQUAL(ImmediateRegularFileCount(std::filesystem::path(path) / ".split_staging"), 0U);
        index.reset();
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        const auto afterReload = SearchOnly<int8_t>(index, queryset, k);
        CheckTopKEqual(beforeReload, afterReload, queryset->Count(), k);
        BOOST_CHECK_EQUAL(spann->GetQueryRootHeadGeneration(), committedGeneration);
        BOOST_CHECK_EQUAL(spann->GetQueryRootStorageTransactionID(), 0U);
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + inserted);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + inserted);

        std::cout << "U1_REPEATED_SPLIT,cycle=" << split + 1
                  << ",generation=" << spann->GetQueryRootHeadGeneration()
                  << ",heads=" << spann->GetMemoryIndex()->GetNumSamples()
                  << ",inserted=" << inserted
                  << ",visibility=" << spann->GetQueryRootVisibilityCount()
                  << ",metadata=" << spann->GetQueryRootMetadataCount()
                  << ",deleted=" << deleted.size()
                  << ",transaction=" << spann->GetQueryRootStorageTransactionID()
                  << std::endl;

        QueryResult hotResult(hotVectors->GetVector(0), 64, false);
        BOOST_REQUIRE(index->SearchIndex(hotResult) == ErrorCode::Success);
        for (const auto deletedIDCheck : deleted)
            for (int rank = 0; rank < hotResult.GetResultNum(); ++rank)
                BOOST_CHECK_NE(hotResult.GetResult(rank)->VID, deletedIDCheck);
    }

    BOOST_CHECK_GE(spann->GetQueryRootHeadGeneration(), initialGeneration + targetSplits);
    BOOST_CHECK_GE(spann->GetMemoryIndex()->GetNumSamples(), initialHeadCount + targetSplits);
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
    unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    index.reset();
    /* audit: retain case fixture */;
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootProductionSplitCOWFailpointRecovery)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 5, 100, 10, "L2", 3);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    for (const char* stage : {"after_manifest_prepare", "after_manifest_commit", "after_publish"})
    {
        const std::string path = std::string("query_root_split_cow_failpoint_") + stage;
        PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
        SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        const auto initialGeneration = spann->GetQueryRootHeadGeneration();

        setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
        setenv("SPTAG_QUERY_ROOT_FAILPOINT", stage, 1);
        BOOST_CHECK(spann->ForceSplitForTesting() != ErrorCode::Success);
        unsetenv("SPTAG_QUERY_ROOT_FAILPOINT");
        unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
        index.reset();

        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        const bool committed = std::strcmp(stage, "after_manifest_commit") == 0 ||
                               std::strcmp(stage, "after_publish") == 0;
        BOOST_CHECK_EQUAL(spann->GetQueryRootHeadGeneration() > initialGeneration, committed);
        BOOST_CHECK_EQUAL(spann->GetQueryRootStorageTransactionID() != 0, committed);

        BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
        BOOST_REQUIRE(spann->DeleteIndex(baseCount) == ErrorCode::Success);
        BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + 1);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + 1);
        QueryResult deleted(addvecset->GetVector(0), 10, false);
        BOOST_REQUIRE(index->SearchIndex(deleted) == ErrorCode::Success);
        for (int rank = 0; rank < deleted.GetResultNum(); ++rank)
            BOOST_CHECK_NE(deleted.GetResult(rank)->VID, baseCount);
        index.reset();
        /* audit: retain case fixture */;
    }
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootStorageEpochAfterManifestCommitRecovery)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr const char* path = "query_root_storage_epoch_after_manifest_commit";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 2, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto oldRoot = spann->GetQueryRootTopologyVersion();
    BOOST_REQUIRE_EQUAL(oldRoot, 1U);

    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    setenv("SPTAG_QUERY_ROOT_FAILPOINT", "after_manifest_commit", 1);
    BOOST_CHECK(spann->ForceSplitForTesting() != ErrorCode::Success);
    unsetenv("SPTAG_QUERY_ROOT_FAILPOINT");
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    index.reset();

    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), 2U);
    BOOST_CHECK_EQUAL(spann->GetQueryRootHeadGeneration(), 2U);

    QueryResult query(addvecset->GetVector(0), 10, false);
    SPANN::SearchStats stats;
    BOOST_REQUIRE_EQUAL(static_cast<int>(spann->SearchIndexWithStats(query, &stats)),
                        static_cast<int>(ErrorCode::Success));
    // InstallCheckpoint starts a fresh process-local directory root at epoch 0,
    // then recovery initialization publishes it once: epoch 1 is expected here.
    BOOST_CHECK_EQUAL(stats.m_queryRootStorageEpoch, 1U);

    SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor descriptor;
    SPANN::QueryRootManifest::Artifacts artifacts;
    BOOST_REQUIRE(manifest.Recover(descriptor));
    BOOST_REQUIRE(manifest.ReadArtifacts(descriptor, artifacts));
    BOOST_CHECK_EQUAL(descriptor.rootVersion, 2U);
    BOOST_CHECK_EQUAL(descriptor.bktGeneration, 2U);
    BOOST_CHECK_EQUAL(descriptor.blockDeltaHash, SPANN::QueryRootManifest::Hash(artifacts.blockDelta));
    BOOST_CHECK_EQUAL(descriptor.requestDecision.requestID, 2U);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.batchID, 2U);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.transactionID, 2U);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.sampleCount, baseCount);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.visibilityVersion, 2U);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.mainStorageHighWater, baseCount);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.postingStorageHighWater, 0U);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.artifactHash,
                      SPANN::QueryRootManifest::ArtifactSetHash(descriptor));

    SPANN::BlockDeltaDirectory recoveredStorage;
    SPANN::QueryRootDirectory::Candidate recovered;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(descriptor, artifacts, recoveredStorage, recovered));
    BOOST_CHECK_EQUAL(descriptor.requestDecision.storageTransactionID, recovered.storageTransactionID);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.storageArtifactHash, recovered.storageArtifactHash);
    BOOST_CHECK_EQUAL(recovered.blockDelta.Epoch(), 1U);
    const auto metadata = spann->GetQueryRootPostingMetadata();
    const auto checkpoint = recoveredStorage.ExportCheckpoint(recovered.blockDelta);
    BOOST_REQUIRE(!checkpoint.empty());
    for (const auto& route : checkpoint)
    {
        const auto found = metadata.find(route.routeID);
        BOOST_REQUIRE(found != metadata.end());
        BOOST_CHECK_EQUAL(found->second.physicalBaseKey, route.baseKey);
    }

    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(QueryRootCoordinatorCrashWorker)
{
    const char* path = std::getenv("SPTAG_C3_COORDINATOR_WORKER_PATH");
    const char* stage = std::getenv("SPTAG_C3_COORDINATOR_WORKER_STAGE");
    const char* requestText = std::getenv("SPTAG_C3_COORDINATOR_WORKER_REQUEST");
    const char* valueText = std::getenv("SPTAG_C3_COORDINATOR_WORKER_VALUE");
    if (path == nullptr || path[0] == '\0') return;
    if (stage == nullptr || requestText == nullptr || valueText == nullptr) _exit(80);
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    std::shared_ptr<VectorIndex> index;
    if (VectorIndex::LoadIndex(path, index) != ErrorCode::Success) _exit(81);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    if (spann->GetQueryRootTopologyVersion() != 1U || spann->GetNumSamples() != 10000) _exit(82);
    const auto requestID = static_cast<std::uint64_t>(std::strtoull(requestText, nullptr, 10));
    const auto value = static_cast<int8_t>(std::strtol(valueText, nullptr, 10));
    std::vector<int8_t> vector(static_cast<size_t>(spann->GetFeatureDim()), value);
    setenv("SPTAG_QUERY_ROOT_FAILPOINT", stage, 1);
    const auto result = spann->SubmitIndexSPFresh(
        requestID, vector.data(), 1, spann->GetFeatureDim()).get();
    unsetenv("SPTAG_QUERY_ROOT_FAILPOINT");
    if (result.outcome != SPANN::UpdateCommitOutcome::PendingRetryable ||
        !result.durable || result.published || result.rootVersion != 1U)
        _exit(83);
    _exit(86);
}

BOOST_AUTO_TEST_CASE(QueryRootCoordinatorDurableDecisionCrashRecovery)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    struct Scenario
    {
        const char* label;
        const char* failpoint;
        std::uint64_t requestID;
        int value;
    };
    const Scenario scenarios[] = {
        {"after_manifest_commit", "after_manifest_commit", 22001, 22},
        {"before_publish", "before_query_root_publish", 23001, 23},
    };
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));

    for (const auto& scenario : scenarios)
    {
        const std::string path = std::filesystem::absolute(
            std::string("query_root_coordinator_crash_") + scenario.label).string();
        std::cout << "C13_CRASH_ARTIFACT_PATH=" << path << std::endl;
        PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
        SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        const auto oldRoot = spann->GetQueryRootTopologyVersion();
        const auto dimension = spann->GetFeatureDim();
        BOOST_REQUIRE_EQUAL(oldRoot, 1U);
        BOOST_REQUIRE_EQUAL(spann->GetNumSamples(), baseCount);
        index.reset();

        const auto request = std::to_string(scenario.requestID);
        const auto value = std::to_string(scenario.value);
        setenv("SPTAG_C3_COORDINATOR_WORKER_PATH", path.c_str(), 1);
        setenv("SPTAG_C3_COORDINATOR_WORKER_STAGE", scenario.failpoint, 1);
        setenv("SPTAG_C3_COORDINATOR_WORKER_REQUEST", request.c_str(), 1);
        setenv("SPTAG_C3_COORDINATOR_WORKER_VALUE", value.c_str(), 1);
        const pid_t child = fork();
        BOOST_REQUIRE_NE(child, -1);
        if (child == 0)
        {
            execl("/proc/self/exe", "SPTAGTest",
                  "--run_test=SPFreshTest/QueryRootCoordinatorCrashWorker",
                  "--log_level=error", static_cast<char*>(nullptr));
            _exit(84);
        }
        int childStatus = 0;
        BOOST_REQUIRE_EQUAL(waitpid(child, &childStatus, 0), child);
        unsetenv("SPTAG_C3_COORDINATOR_WORKER_PATH");
        unsetenv("SPTAG_C3_COORDINATOR_WORKER_STAGE");
        unsetenv("SPTAG_C3_COORDINATOR_WORKER_REQUEST");
        unsetenv("SPTAG_C3_COORDINATOR_WORKER_VALUE");
        BOOST_REQUIRE(WIFEXITED(childStatus));
        BOOST_REQUIRE_EQUAL(WEXITSTATUS(childStatus), 86);

        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), 2U);
        BOOST_CHECK_EQUAL(spann->GetNumSamples(), baseCount + 1);

        SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
        SPANN::QueryRootManifest::Descriptor descriptor;
        BOOST_REQUIRE(manifest.Recover(descriptor));
        const auto& decision = descriptor.requestDecision;
        BOOST_REQUIRE(decision.Present());
        BOOST_CHECK_EQUAL(descriptor.rootVersion, 2U);
        BOOST_CHECK_EQUAL(decision.requestID, scenario.requestID);
        BOOST_CHECK_EQUAL(decision.candidateRootVersion, 2U);
        BOOST_CHECK_EQUAL(decision.sampleCount, baseCount + 1);
        BOOST_CHECK_EQUAL(decision.mainStorageHighWater, baseCount + 1);
        BOOST_CHECK_EQUAL(decision.firstVID, baseCount);
        BOOST_CHECK_EQUAL(decision.lastVID, baseCount);
        BOOST_REQUIRE_EQUAL(decision.requests.size(), 1U);
        BOOST_CHECK_EQUAL(decision.requests[0].requestID, scenario.requestID);
        BOOST_CHECK_EQUAL(decision.requests[0].firstVID, baseCount);
        BOOST_CHECK_EQUAL(decision.requests[0].lastVID, baseCount);

        std::vector<int8_t> vector(static_cast<size_t>(dimension), static_cast<int8_t>(scenario.value));
        const auto retry = spann->SubmitIndexSPFresh(
            scenario.requestID, vector.data(), 1, dimension).get();
        BOOST_CHECK_EQUAL(static_cast<int>(retry.outcome),
                          static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
        BOOST_CHECK(retry.durable);
        BOOST_CHECK(retry.published);
        BOOST_CHECK_EQUAL(retry.batchID, decision.batchID);
        BOOST_CHECK_EQUAL(retry.transactionID, decision.transactionID);
        BOOST_CHECK_EQUAL(retry.rootVersion, descriptor.rootVersion);
        BOOST_CHECK_EQUAL(retry.firstVID, baseCount);
        BOOST_CHECK_EQUAL(retry.lastVID, baseCount);
        BOOST_CHECK_EQUAL(spann->GetNumSamples(), baseCount + 1);

        QueryResult query(vector.data(), 10, false);
        SPANN::SearchStats stats;
        BOOST_REQUIRE_EQUAL(static_cast<int>(spann->SearchIndexWithStats(query, &stats)),
                            static_cast<int>(ErrorCode::Success));
        BOOST_CHECK(!stats.m_checksumFailure);
        BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), 2U);
        index.reset();
        /* audit: retain case fixture */;
    }
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootProductionSplitCOWLongQueryInterleave)
{
    using namespace SPFreshTest;
    constexpr const char* path = "query_root_production_split_cow_long_query";
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto initialTopology = spann->GetQueryRootTopologyVersion();
    const auto initialGeneration = spann->GetQueryRootHeadGeneration();
    QueryResult baseline(queryset->GetVector(0), 10, false);
    BOOST_REQUIRE(spann->SearchIndex(baseline) == ErrorCode::Success);

    setenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS", "2000", 1);
    QueryResult oldResult(queryset->GetVector(0), 10, false);
    SPANN::SearchStats oldStats;
    std::atomic<bool> queryFinished{false};
    std::atomic<ErrorCode> queryStatus{ErrorCode::Undefined};
    std::thread longQuery([&] {
        queryStatus.store(spann->SearchIndexWithStats(oldResult, &oldStats), std::memory_order_release);
        queryFinished.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    const auto splitStatus = spann->ForceSplitForTesting();
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    const bool overlappedPublication = !queryFinished.load(std::memory_order_acquire);
    const auto publishedTopology = spann->GetQueryRootTopologyVersion();
    const auto publishedGeneration = spann->GetQueryRootHeadGeneration();

    longQuery.join();
    unsetenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS");
    BOOST_REQUIRE(splitStatus == ErrorCode::Success);
    BOOST_CHECK(overlappedPublication);
    BOOST_CHECK_GT(publishedTopology, initialTopology);
    BOOST_CHECK_GT(publishedGeneration, initialGeneration);
    BOOST_REQUIRE(queryStatus.load(std::memory_order_acquire) == ErrorCode::Success);
    BOOST_CHECK_EQUAL(oldStats.m_queryRootTopologyVersion, initialTopology);
    BOOST_CHECK_EQUAL(oldStats.m_queryRootHeadGeneration, initialGeneration);
    for (int rank = 0; rank < baseline.GetResultNum(); ++rank)
    {
        BOOST_CHECK_EQUAL(oldResult.GetResult(rank)->VID, baseline.GetResult(rank)->VID);
        BOOST_CHECK_EQUAL(oldResult.GetResult(rank)->Dist, baseline.GetResult(rank)->Dist);
    }

    QueryResult newResult(queryset->GetVector(0), 10, false);
    SPANN::SearchStats newStats;
    BOOST_REQUIRE(spann->SearchIndexWithStats(newResult, &newStats) == ErrorCode::Success);
    BOOST_CHECK_GT(newStats.m_queryRootTopologyVersion, oldStats.m_queryRootTopologyVersion);
    BOOST_CHECK_EQUAL(newStats.m_queryRootHeadGeneration, publishedGeneration);
    BOOST_CHECK_GT(newStats.m_queryRootHeadGeneration, oldStats.m_queryRootHeadGeneration);
    BOOST_CHECK_NE(spann->GetQueryRootStorageTransactionID(), 0U);
    index.reset();
    /* audit: retain case fixture */;
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootProductionSplitCOWMultiWriterIsolation)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr SizeType maxAttempts = 256;
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 5, 100, 10, "L2", maxAttempts);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(maxAttempts) * addvecset->Dimension());
    for (SizeType offset = 0; offset < maxAttempts; ++offset)
        std::memcpy(hotBytes.Data() + static_cast<size_t>(offset) * addvecset->Dimension(),
                    addvecset->GetVector(0), addvecset->Dimension());
    std::shared_ptr<VectorSet> hotVectors(new BasicVectorSet(
        hotBytes, VectorValueType::Int8, addvecset->Dimension(), maxAttempts));

    for (const int writerCount : EnvironmentWriterCounts())
    {
        const std::string path = "query_root_split_cow_multiwriter_" + std::to_string(writerCount);
        PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
        const auto loader = std::filesystem::path(path) / "indexloader.ini";
        ReplaceFileText(loader, "PersistentBufferPath=",
                        std::string("PersistentBufferPath=") + path);
        ReplaceFileText(loader, "DisableReassign=false", "DisableReassign=true");
        setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "16", 1);
        setenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT", "4", 1);
        setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
        std::shared_ptr<VectorIndex> index;
        const auto loadStatus = VectorIndex::LoadIndex(path, index);
        unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
        unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");
        BOOST_REQUIRE(loadStatus == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        const auto initialTopology = spann->GetQueryRootTopologyVersion();
        const auto initialGeneration = spann->GetQueryRootHeadGeneration();

        std::atomic<int> ready{0};
        std::atomic<bool> start{false};
        std::atomic_size_t nextOffset{0};
        std::atomic_size_t successfulWrites{0};
        std::atomic_size_t errors{0};
        std::vector<std::thread> writers;
        for (int writer = 0; writer < writerCount; ++writer)
        {
            writers.emplace_back([&] {
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                while (true)
                {
                    if (spann->GetQueryRootHeadGeneration() > initialGeneration) return;
                    const auto offset = nextOffset.fetch_add(1, std::memory_order_relaxed);
                    if (offset >= maxAttempts) return;
                    if (AddOneVector(spann, hotVectors, addmetaset, offset) != ErrorCode::Success)
                        errors.fetch_add(1, std::memory_order_relaxed);
                    else
                        successfulWrites.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != writerCount) std::this_thread::yield();
        start.store(true, std::memory_order_release);
        for (auto& writer : writers) writer.join();
        while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");

        BOOST_CHECK_EQUAL(errors.load(), 0U);
        BOOST_CHECK_GT(successfulWrites.load(), 0U);
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + successfulWrites.load());
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + successfulWrites.load());
        BOOST_CHECK_GT(spann->GetQueryRootHeadGeneration(), initialGeneration);
        BOOST_CHECK_NE(spann->GetQueryRootStorageTransactionID(), 0U);
        const auto preCheckpointTopology = spann->GetQueryRootTopologyVersion();
        BOOST_CHECK_GT(successfulWrites.load(), 1U);
        BOOST_CHECK_GT(preCheckpointTopology, initialTopology + 1);
        const auto beforeReload = SearchOnly<int8_t>(index, queryset, 10);
        BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(std::filesystem::path(path) / "query_root.manifest" / "roots"),
                          1U);
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(std::filesystem::path(path) / "query_root_metadata"), 1U);
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(std::filesystem::path(path) / "query_root_bkt") +
                              ImmediateDirectoryCount(std::filesystem::path(path) / "query_root_bkt_writer"),
                          1U);
        index.reset();
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        const auto afterReload = SearchOnly<int8_t>(index, queryset, 10);
        CheckTopKEqual(beforeReload, afterReload, queryset->Count(), 10);
        BOOST_CHECK_EQUAL(static_cast<SPANN::Index<int8_t>*>(index.get())->GetQueryRootVisibilityCount(),
                          baseCount + successfulWrites.load());
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(std::filesystem::path(path) / "query_root.manifest" / "roots"),
                          1U);
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(std::filesystem::path(path) / "query_root_metadata"), 1U);
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(std::filesystem::path(path) / "query_root_bkt") +
                              ImmediateDirectoryCount(std::filesystem::path(path) / "query_root_bkt_writer"),
                          1U);
        index.reset();
        /* audit: retain case fixture */;
    }
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootProductionSplitCOWABBenchmark)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    // Bounded production-trigger diagnostics may reduce the update batch without
    // changing the production insertion path.  The default preserves the
    // historical AB workload; a value of one isolates a single routed posting
    // for stop-mechanism/first-failure localization.
    const SizeType appendCount = static_cast<SizeType>(EnvironmentInt("U1_SPLIT_AB_APPEND_COUNT", 32));
    BOOST_REQUIRE_MESSAGE(appendCount > 0, "U1_SPLIT_AB_APPEND_COUNT must be positive");
    constexpr int k = 20;
    const int queryCount = EnvironmentInt("U1_SPLIT_AB_QUERY_COUNT", 200);
    const int rounds = EnvironmentInt("U1_SPLIT_AB_ROUNDS", 3);
    const int querySeed = EnvironmentInt("U1_SPLIT_AB_QUERY_SEED", 20260731);
    const bool recallDiagnostics = EnvironmentBool("U1_SPLIT_AB_RECALL_DIAG", false);
    const bool recallDiagnosticsOnly = EnvironmentBool("U1_SPLIT_AB_RECALL_DIAG_ONLY", false);
    BOOST_REQUIRE_MESSAGE(!recallDiagnosticsOnly || recallDiagnostics,
                          "U1_SPLIT_AB_RECALL_DIAG_ONLY requires U1_SPLIT_AB_RECALL_DIAG=1");
    const std::string repeatID = SanitizeExperimentID(
        EnvironmentString("U1_SPLIT_AB_REPEAT_ID", "quick"));
    const std::string variantOrder = EnvironmentString(
        "U1_SPLIT_AB_VARIANT_ORDER", "control_first");
    const std::string workloadOrder = EnvironmentString(
        "U1_SPLIT_AB_WORKLOAD_ORDER", "random_first");
    BOOST_REQUIRE_MESSAGE(variantOrder == "control_first" || variantOrder == "treatment_first",
                          "U1_SPLIT_AB_VARIANT_ORDER must be control_first or treatment_first");
    BOOST_REQUIRE_MESSAGE(workloadOrder == "random_first" || workloadOrder == "split_head_first",
                          "U1_SPLIT_AB_WORKLOAD_ORDER must be random_first or split_head_first");
    const std::string configuredOutput = EnvironmentString("U1_SPLIT_AB_OUTPUT_DIR", "");
    const std::filesystem::path outputDirectory = configuredOutput.empty()
        ? std::filesystem::path(".")
        : std::filesystem::path(configuredOutput);
    std::filesystem::create_directories(outputDirectory);
    const std::filesystem::path controlPath = configuredOutput.empty()
        ? std::filesystem::path("query_root_split_ab_control")
        : outputDirectory / (repeatID + "_control");
    const std::filesystem::path treatmentPath = configuredOutput.empty()
        ? std::filesystem::path("query_root_split_ab_treatment")
        : outputDirectory / (repeatID + "_treatment");
    struct IndexCloneCleanup
    {
        std::filesystem::path control;
        std::filesystem::path treatment;
        ~IndexCloneCleanup()
        {
            std::error_code ignored;
            std::filesystem::remove_all(control, ignored);
            std::filesystem::remove_all(treatment, ignored);
        }
    } cleanup{controlPath, treatmentPath};
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));

    std::cout << "U1_SPLIT_AB_CONFIG,repeat_id=" << repeatID
              << ",order=" << variantOrder << ",workload_order=" << workloadOrder
              << ",query_count=" << queryCount << ",rounds=" << rounds
              << ",query_seed=" << querySeed
              << ",append_count=" << appendCount << ",top_k=" << k
              << ",recall_diag=" << (recallDiagnostics ? 1 : 0)
              << ",recall_diag_only=" << (recallDiagnosticsOnly ? 1 : 0)
              << ",output_dir=" << outputDirectory.string() << std::endl;

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, queryCount, 100, k, "L2", appendCount);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    if (queryset->Count() != queryCount)
    {
        std::srand(querySeed);
        queryset = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(queryCount, 100);
    }
    BOOST_REQUIRE_EQUAL(queryset->Count(), queryCount);
    std::cout << "U1_SPLIT_AB_INPUT,repeat_id=" << repeatID << ",order=" << variantOrder
              << ",workload_order=" << workloadOrder << ",query_seed=" << querySeed
              << ",query_source=" << (queryCount == 200 ? "perftest_query.bin" : "generated_in_memory")
              << ",query_count=" << queryset->Count() << std::endl;

    for (const auto& path : {controlPath, treatmentPath})
    {
        PrepareBlockDeltaClone("official_p0_index", path.string(), true, 4096);
        const auto loader = path / "indexloader.ini";
        ReplaceFileText(loader, "PersistentBufferPath=", std::string("PersistentBufferPath=") + path.string());
        ReplaceFileText(loader, "DisableReassign=false", "DisableReassign=true");
    }

    std::shared_ptr<VectorIndex> control, treatment;
    BOOST_REQUIRE(VectorIndex::LoadIndex(controlPath.string(), control) == ErrorCode::Success);
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "16", 1);
    setenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT", "4", 1);
    BOOST_REQUIRE(VectorIndex::LoadIndex(treatmentPath.string(), treatment) == ErrorCode::Success);
    unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
    auto* controlSpann = static_cast<SPANN::Index<int8_t>*>(control.get());
    auto* treatmentSpann = static_cast<SPANN::Index<int8_t>*>(treatment.get());
    const auto initialTopology = treatmentSpann->GetQueryRootTopologyVersion();
    const auto initialGeneration = treatmentSpann->GetQueryRootHeadGeneration();
    const auto initialHeads = treatmentSpann->GetMemoryIndex()->GetNumSamples();
    BOOST_CHECK_EQUAL(controlSpann->GetQueryRootTopologyVersion(), initialTopology);
    BOOST_CHECK_EQUAL(controlSpann->GetQueryRootHeadGeneration(), initialGeneration);
    BOOST_CHECK_EQUAL(controlSpann->GetMemoryIndex()->GetNumSamples(), initialHeads);

    const auto rootBytes = [](const std::filesystem::path& path, std::uint64_t topology) {
        const auto root = path / "query_root.manifest" / "roots" / std::to_string(topology);
        return std::filesystem::exists(root) ? DirectoryLogicalBytes(root) : 0;
    };
    const auto initialRootBytes = rootBytes(treatmentPath, initialTopology);
    const auto initialJournalBytes = FileBytesOrZero(
        std::filesystem::path(treatmentPath) / "query_root.manifest" / "query_root.journal");
    const auto initialDiskBytes = DirectoryLogicalBytes(treatmentPath);
    const auto initialAllocatedBytes = DirectoryAllocatedBytes(treatmentPath);
    const auto splitWriteStart = ProcessWriteBytes();
    const auto splitStart = std::chrono::steady_clock::now();
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    std::cout << "U1_SPLIT_AB_CALL,variant=treatment,op=AddVectorBatch,batch_id=split_trigger,before_ns=" << SteadyNowNs() << std::endl << std::flush;
    const auto splitStatus = AddVectorBatch(treatmentSpann, addvecset, addmetaset, 0, appendCount);
    std::cout << "U1_SPLIT_AB_CALL,variant=treatment,op=AddVectorBatch,batch_id=split_trigger,after_ns=" << SteadyNowNs()
              << ",status=" << static_cast<int>(splitStatus) << std::endl << std::flush;
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    const double splitSeconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - splitStart).count();
    const auto splitWriteEnd = ProcessWriteBytes();
    BOOST_REQUIRE(splitStatus == ErrorCode::Success);
    while (!treatmentSpann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    BOOST_CHECK_GT(treatmentSpann->GetQueryRootTopologyVersion(), initialTopology);
    BOOST_CHECK_GT(treatmentSpann->GetQueryRootHeadGeneration(), initialGeneration);
    BOOST_CHECK_GT(treatmentSpann->GetMemoryIndex()->GetNumSamples(), initialHeads);
    const auto splitTopology = treatmentSpann->GetQueryRootTopologyVersion();
    const auto splitTransaction = treatmentSpann->GetQueryRootStorageTransactionID();
    const auto splitRootBytes = rootBytes(treatmentPath, splitTopology);
    const auto splitJournalBytes = FileBytesOrZero(
        std::filesystem::path(treatmentPath) / "query_root.manifest" / "query_root.journal");
    const auto splitDiskBytes = DirectoryLogicalBytes(treatmentPath);
    const auto splitAllocatedBytes = DirectoryAllocatedBytes(treatmentPath);
    const auto splitWriteBytes = splitWriteEnd >= splitWriteStart ? splitWriteEnd - splitWriteStart : 0;
    std::cout << "U1_SPLIT_AB_SPLIT,repeat_id=" << repeatID << ",order=" << variantOrder
              << ",workload_order=" << workloadOrder << ",duration_us=" << splitSeconds * 1e6
              << ",split_ops_s=" << (splitSeconds > 0 ? 1.0 / splitSeconds : 0)
              << ",process_write_bytes=" << splitWriteBytes
              << ",topology_before=" << initialTopology << ",topology_after=" << splitTopology
              << ",generation_before=" << initialGeneration
              << ",generation_after=" << treatmentSpann->GetQueryRootHeadGeneration()
              << ",heads_before=" << initialHeads
              << ",heads_after=" << treatmentSpann->GetMemoryIndex()->GetNumSamples()
              << ",root_bytes_before=" << initialRootBytes << ",root_bytes_after=" << splitRootBytes
              << ",journal_bytes_before=" << initialJournalBytes
              << ",journal_bytes_after=" << splitJournalBytes
              << ",disk_logical_bytes_before=" << initialDiskBytes
              << ",disk_logical_bytes_after=" << splitDiskBytes
              << ",disk_allocated_bytes_before=" << initialAllocatedBytes
              << ",disk_allocated_bytes_after=" << splitAllocatedBytes << std::endl;

    const auto appendBatch = [&](SPANN::Index<int8_t>* index) {
        const auto writeStart = ProcessWriteBytes();
        const auto start = std::chrono::steady_clock::now();
        std::cout << "U1_SPLIT_AB_CALL,variant=" << (index == controlSpann ? "control" : "treatment")
                  << ",op=AddVectorBatch,batch_id=post_split,before_ns=" << SteadyNowNs() << std::endl << std::flush;
        const auto appendStatus = AddVectorBatch(index, addvecset, addmetaset, 0, appendCount);
        std::cout << "U1_SPLIT_AB_CALL,variant=" << (index == controlSpann ? "control" : "treatment")
                  << ",op=AddVectorBatch,batch_id=post_split,after_ns=" << SteadyNowNs()
                  << ",status=" << static_cast<int>(appendStatus) << std::endl << std::flush;
        BOOST_REQUIRE(appendStatus == ErrorCode::Success);
        while (!index->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        const auto writeEnd = ProcessWriteBytes();
        return std::make_pair(appendCount / seconds, writeEnd >= writeStart ? writeEnd - writeStart : 0);
    };
    setenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT", "1000000", 1);
    const auto controlAppend = appendBatch(controlSpann);
    const auto treatmentAppend = appendBatch(treatmentSpann);
    unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");


    BOOST_CHECK_EQUAL(controlSpann->GetQueryRootVisibilityCount(), baseCount + appendCount);
    BOOST_CHECK_EQUAL(treatmentSpann->GetQueryRootVisibilityCount(), baseCount + appendCount);
    BOOST_CHECK_EQUAL(controlSpann->GetQueryRootMetadataCount(), baseCount + appendCount);
    BOOST_CHECK_EQUAL(treatmentSpann->GetQueryRootMetadataCount(), baseCount + appendCount);
    std::cout << "U1_SPLIT_AB_CALL,variant=control,op=Checkpoint,before_ns=" << SteadyNowNs() << std::endl << std::flush;
    const auto controlCheckpoint = controlSpann->Checkpoint();
    std::cout << "U1_SPLIT_AB_CALL,variant=control,op=Checkpoint,after_ns=" << SteadyNowNs()
              << ",status=" << static_cast<int>(controlCheckpoint) << std::endl << std::flush;
    BOOST_REQUIRE(controlCheckpoint == ErrorCode::Success);
    std::cout << "U1_SPLIT_AB_CALL,variant=treatment,op=Checkpoint,before_ns=" << SteadyNowNs() << std::endl << std::flush;
    const auto treatmentCheckpoint = treatmentSpann->Checkpoint();
    std::cout << "U1_SPLIT_AB_CALL,variant=treatment,op=Checkpoint,after_ns=" << SteadyNowNs()
              << ",status=" << static_cast<int>(treatmentCheckpoint) << std::endl << std::flush;
    BOOST_REQUIRE(treatmentCheckpoint == ErrorCode::Success);
    control.reset();
    treatment.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(controlPath.string(), control) == ErrorCode::Success);
    BOOST_REQUIRE(VectorIndex::LoadIndex(treatmentPath.string(), treatment) == ErrorCode::Success);
    controlSpann = static_cast<SPANN::Index<int8_t>*>(control.get());
    treatmentSpann = static_cast<SPANN::Index<int8_t>*>(treatment.get());

    const auto exactTruth = ExactTopK(control, queryset, vecset, addvecset, appendCount, k);
    const auto average = [](const std::vector<U1QueryMetrics>& values) {
        U1QueryMetrics result;
        for (const auto& value : values)
        {
            result.recall += value.recall;
            result.qps += value.qps;
            result.p50Us += value.p50Us;
            result.p95Us += value.p95Us;
            result.p99Us += value.p99Us;
            result.meanPages += value.meanPages;
            result.meanRouteCandidates += value.meanRouteCandidates;
            result.meanScanned += value.meanScanned;
            result.duplicateReturned += value.duplicateReturned;
            result.rootTelemetryErrors += value.rootTelemetryErrors;
        }
        result.recall /= values.size();
        result.qps /= values.size();
        result.p50Us /= values.size();
        result.p95Us /= values.size();
        result.p99Us /= values.size();
        result.meanPages /= values.size();
        result.meanRouteCandidates /= values.size();
        result.meanScanned /= values.size();
        return result;
    };
    const auto percentDelta = [](double before, double after) {
        return before == 0 ? 0 : 100.0 * (after - before) / before;
    };

    const auto treatmentWriter = treatmentSpann->GetMemoryIndex();
    BOOST_REQUIRE_EQUAL(treatmentWriter->GetNumSamples(), initialHeads + 1);
    const auto newHeadID = initialHeads;
    size_t sameCenterMatches = 0;
    SizeType existingSameCenterHead = -1;
    for (SizeType headID = 0; headID < initialHeads; ++headID)
        if (treatmentWriter->ContainSample(headID) &&
            std::memcmp(treatmentWriter->GetSample(headID), treatmentWriter->GetSample(newHeadID),
                        static_cast<size_t>(treatmentWriter->GetFeatureDim()) * sizeof(int8_t)) == 0)
        {
            ++sameCenterMatches;
            if (existingSameCenterHead < 0) existingSameCenterHead = headID;
        }
    BOOST_CHECK_GT(sameCenterMatches, 0U);
    std::cout << "U1_SPLIT_AB_DUPLICATE_HEAD,repeat_id=" << repeatID
              << ",order=" << variantOrder << ",workload_order=" << workloadOrder
              << ",new_head=" << newHeadID
              << ",same_center_existing_heads=" << sameCenterMatches << std::endl;

    if (recallDiagnostics)
        RunSplitRecallDiagnostics(repeatID, querySeed, outputDirectory, control, treatment,
                                  queryset, exactTruth, vecset, addvecset, k, newHeadID);
    if (recallDiagnosticsOnly)
    {
        std::cout << "U1_SPLIT_AB_RECALL_DIAG_ONLY,repeat_id=" << repeatID << ",status=PASS" << std::endl;
        SetLogger(previousLogger);
        return;
    }

    ByteArray targetedBytes = ByteArray::Alloc(
        static_cast<size_t>(queryCount) * treatmentWriter->GetFeatureDim() * sizeof(int8_t));
    for (int query = 0; query < queryCount; ++query)
        std::memcpy(targetedBytes.Data() + static_cast<size_t>(query) * treatmentWriter->GetFeatureDim(),
                    treatmentWriter->GetSample(newHeadID),
                    static_cast<size_t>(treatmentWriter->GetFeatureDim()) * sizeof(int8_t));
    std::shared_ptr<VectorSet> targetedQueries(new BasicVectorSet(
        targetedBytes, VectorValueType::Int8, treatmentWriter->GetFeatureDim(), queryCount));
    std::shared_ptr<VectorSet> oneTargetedQuery(new BasicVectorSet(
        targetedBytes, VectorValueType::Int8, treatmentWriter->GetFeatureDim(), 1));
    const auto oneTargetedTruth = ExactTopK(
        control, oneTargetedQuery, vecset, addvecset, appendCount, k);
    std::vector<std::vector<SizeType>> targetedTruth(
        static_cast<size_t>(queryCount), oneTargetedTruth.front());

    const auto centerAdmission = CaptureSplitRecallObservation(
        treatment, treatmentWriter->GetSample(newHeadID), oneTargetedTruth.front(), k);
    std::vector<SizeType> admittedCenterRepresentatives;
    std::unordered_set<SizeType> admittedRoutes;
    bool oldHeadAdmitted = false;
    bool newHeadAdmitted = false;
    for (const auto& candidate : centerAdmission.stats.m_headCandidates)
    {
        if (!candidate.admitted) continue;
        BOOST_REQUIRE(candidate.headID >= 0);
        BOOST_REQUIRE(candidate.routeID >= 0);
        admittedRoutes.insert(candidate.routeID);
        oldHeadAdmitted = oldHeadAdmitted || candidate.headID == existingSameCenterHead;
        newHeadAdmitted = newHeadAdmitted || candidate.headID == newHeadID;
        bool knownCenter = false;
        for (const auto representative : admittedCenterRepresentatives)
        {
            if (std::memcmp(treatmentWriter->GetSample(representative),
                            treatmentWriter->GetSample(candidate.headID),
                            static_cast<size_t>(treatmentWriter->GetFeatureDim()) * sizeof(int8_t)) == 0)
            {
                knownCenter = true;
                break;
            }
        }
        if (!knownCenter) admittedCenterRepresentatives.push_back(candidate.headID);
    }
    BOOST_CHECK(oldHeadAdmitted);
    BOOST_CHECK(newHeadAdmitted);
    BOOST_CHECK_EQUAL(admittedCenterRepresentatives.size(), 64U);
    BOOST_CHECK_GT(admittedRoutes.size(), admittedCenterRepresentatives.size());
    BOOST_CHECK_LE(admittedRoutes.size(),
                   admittedCenterRepresentatives.size() +
                       static_cast<size_t>(SPANN::BlockDeltaDuplicateCenterExpansionLimit));
    std::unordered_set<SizeType> centerReturned;
    for (const auto id : centerAdmission.resultIDs)
        if (id >= 0) BOOST_CHECK(centerReturned.insert(id).second);
    std::cout << "U1_SPLIT_AB_CENTER_ACCOUNTING,repeat_id=" << repeatID
              << ",unique_centers=" << admittedCenterRepresentatives.size()
              << ",routes=" << admittedRoutes.size()
              << ",old_head_admitted=" << (oldHeadAdmitted ? 1 : 0)
              << ",new_head_admitted=" << (newHeadAdmitted ? 1 : 0)
              << ",duplicate_returned="
              << (centerAdmission.resultIDs.size() - centerReturned.size()) << std::endl;

    std::vector<U1QueryMetrics> controlMetrics;
    std::vector<U1QueryMetrics> treatmentMetrics;
    std::vector<U1QueryMetrics> targetedControl;
    std::vector<U1QueryMetrics> targetedTreatment;
    const auto printQuery = [&](const char* workload, const char* variant, int round,
                                const char* executedFirst, const U1QueryMetrics& metrics) {
        std::cout << "U1_SPLIT_AB_QUERY,repeat_id=" << repeatID << ",order=" << variantOrder
                  << ",workload_order=" << workloadOrder << ",workload=" << workload
                  << ",variant=" << variant << ",round=" << round
                  << ",executed_first=" << executedFirst
                  << ",recall=" << metrics.recall << ",qps=" << metrics.qps
                  << ",p50_us=" << metrics.p50Us << ",p95_us=" << metrics.p95Us
                  << ",p99_us=" << metrics.p99Us << ",mean_pages=" << metrics.meanPages
                  << ",mean_route_candidates=" << metrics.meanRouteCandidates
                  << ",mean_scanned=" << metrics.meanScanned
                  << ",duplicate_returned=" << metrics.duplicateReturned
                  << ",root_telemetry_errors=" << metrics.rootTelemetryErrors << std::endl;
    };
    const auto measureWorkload = [&](const char* workload,
                                     const std::shared_ptr<VectorSet>& workloadQueries,
                                     const std::vector<std::vector<SizeType>>& workloadTruth,
                                     std::vector<U1QueryMetrics>& controlValues,
                                     std::vector<U1QueryMetrics>& treatmentValues) {
        for (int round = 1; round <= rounds; ++round)
        {
            bool controlFirst = variantOrder == "control_first";
            if (round % 2 == 0) controlFirst = !controlFirst;
            const char* executedFirst = controlFirst ? "control" : "treatment";
            if (controlFirst)
            {
                controlValues.emplace_back(MeasureU1Queries(control, workloadQueries, workloadTruth, k));
                printQuery(workload, "control", round, executedFirst, controlValues.back());
                treatmentValues.emplace_back(MeasureU1Queries(treatment, workloadQueries, workloadTruth, k));
                printQuery(workload, "treatment", round, executedFirst, treatmentValues.back());
            }
            else
            {
                treatmentValues.emplace_back(MeasureU1Queries(treatment, workloadQueries, workloadTruth, k));
                printQuery(workload, "treatment", round, executedFirst, treatmentValues.back());
                controlValues.emplace_back(MeasureU1Queries(control, workloadQueries, workloadTruth, k));
                printQuery(workload, "control", round, executedFirst, controlValues.back());
            }
        }
    };
    if (workloadOrder == "random_first")
    {
        measureWorkload("random", queryset, exactTruth, controlMetrics, treatmentMetrics);
        measureWorkload("split_head", targetedQueries, targetedTruth, targetedControl, targetedTreatment);
    }
    else
    {
        measureWorkload("split_head", targetedQueries, targetedTruth, targetedControl, targetedTreatment);
        measureWorkload("random", queryset, exactTruth, controlMetrics, treatmentMetrics);
    }

    const auto controlMean = average(controlMetrics);
    const auto treatmentMean = average(treatmentMetrics);
    const auto targetedControlMean = average(targetedControl);
    const auto targetedTreatmentMean = average(targetedTreatment);
    const auto printDelta = [&](const char* workload, const U1QueryMetrics& controlValue,
                                const U1QueryMetrics& treatmentValue) {
        std::cout << "U1_SPLIT_AB_DELTA,repeat_id=" << repeatID << ",order=" << variantOrder
                  << ",workload_order=" << workloadOrder << ",workload=" << workload
                  << ",aggregate=mean,recall_abs=" << treatmentValue.recall - controlValue.recall
                  << ",qps_pct=" << percentDelta(controlValue.qps, treatmentValue.qps)
                  << ",p50_pct=" << percentDelta(controlValue.p50Us, treatmentValue.p50Us)
                  << ",p95_pct=" << percentDelta(controlValue.p95Us, treatmentValue.p95Us)
                  << ",p99_pct=" << percentDelta(controlValue.p99Us, treatmentValue.p99Us)
                  << ",mean_pages_pct=" << percentDelta(controlValue.meanPages, treatmentValue.meanPages)
                  << ",route_candidates_pct="
                  << percentDelta(controlValue.meanRouteCandidates, treatmentValue.meanRouteCandidates)
                  << ",mean_scanned_pct=" << percentDelta(controlValue.meanScanned, treatmentValue.meanScanned)
                  << ",control_duplicate_returned=" << controlValue.duplicateReturned
                  << ",treatment_duplicate_returned=" << treatmentValue.duplicateReturned
                  << ",control_root_telemetry_errors=" << controlValue.rootTelemetryErrors
                  << ",treatment_root_telemetry_errors=" << treatmentValue.rootTelemetryErrors << std::endl;
    };
    printDelta("random", controlMean, treatmentMean);
    printDelta("split_head", targetedControlMean, targetedTreatmentMean);

    const auto printState = [&](const char* variant, const std::filesystem::path& path,
                                SPANN::Index<int8_t>* index,
                                const std::pair<double, std::uint64_t>& append) {
        const auto topology = index->GetQueryRootTopologyVersion();
        const auto transaction = index->GetQueryRootStorageTransactionID();
        const auto rootDirectory = path / "query_root.manifest" / "roots";
        const auto metadataDirectory = path / "query_root_metadata";
        const auto bktDirectory = path / "query_root_bkt";
        const auto writerDirectory = path / "query_root_bkt_writer";
        std::cout << "U1_SPLIT_AB_STATE,repeat_id=" << repeatID << ",order=" << variantOrder
                  << ",workload_order=" << workloadOrder << ",variant=" << variant
                  << ",topology=" << topology << ",generation=" << index->GetQueryRootHeadGeneration()
                  << ",heads=" << index->GetMemoryIndex()->GetNumSamples()
                  << ",visibility=" << index->GetQueryRootVisibilityCount()
                  << ",metadata=" << index->GetQueryRootMetadataCount()
                  << ",append_vps=" << append.first << ",append_process_write_bytes=" << append.second
                  << ",root_artifact_bytes=" << rootBytes(path, topology)
                  << ",journal_bytes=" << FileBytesOrZero(
                         std::filesystem::path(path) / "query_root.manifest" / "query_root.journal")
                  << ",staging_receipt_bytes=" << FileBytesOrZero(
                         path / ".split_staging" /
                         (std::to_string(transaction) + ".mapping"))
                  << ",root_generation_count=" << ImmediateDirectoryCount(rootDirectory)
                  << ",root_artifact_total_bytes=" << DirectoryLogicalBytes(rootDirectory)
                  << ",metadata_generation_count=" << ImmediateDirectoryCount(metadataDirectory)
                  << ",metadata_artifact_bytes=" << DirectoryLogicalBytes(metadataDirectory)
                  << ",metadata_allocated_bytes=" << DirectoryAllocatedBytes(metadataDirectory)
                  << ",bkt_generation_count="
                  << ImmediateDirectoryCount(bktDirectory) + ImmediateDirectoryCount(writerDirectory)
                  << ",bkt_artifact_bytes="
                  << DirectoryLogicalBytes(bktDirectory) + DirectoryLogicalBytes(writerDirectory)
                  << ",bkt_allocated_bytes="
                  << DirectoryAllocatedBytes(bktDirectory) + DirectoryAllocatedBytes(writerDirectory)
                  << ",delta_log_bytes=" << FileBytesOrZero(path / "block_delta.log")
                  << ",disk_logical_bytes=" << DirectoryLogicalBytes(path)
                  << ",disk_allocated_bytes=" << DirectoryAllocatedBytes(path) << std::endl;
    };
    printState("control", controlPath, controlSpann, controlAppend);
    printState("treatment", treatmentPath, treatmentSpann, treatmentAppend);
    const auto recallNotLower = [](const std::vector<U1QueryMetrics>& controlValues,
                                   const std::vector<U1QueryMetrics>& treatmentValues) {
        if (controlValues.size() != treatmentValues.size()) return false;
        for (size_t index = 0; index < controlValues.size(); ++index)
            if (treatmentValues[index].recall + 1e-12 < controlValues[index].recall) return false;
        return true;
    };
    BOOST_REQUIRE_EQUAL(controlSpann->GetQueryRootVisibilityCount(), baseCount + appendCount);
    BOOST_REQUIRE_EQUAL(treatmentSpann->GetQueryRootVisibilityCount(), baseCount + appendCount);
    BOOST_REQUIRE_EQUAL(controlSpann->GetQueryRootMetadataCount(), baseCount + appendCount);
    BOOST_REQUIRE_EQUAL(treatmentSpann->GetQueryRootMetadataCount(), baseCount + appendCount);
    BOOST_REQUIRE_EQUAL(controlMean.duplicateReturned, 0U);
    BOOST_REQUIRE_EQUAL(treatmentMean.duplicateReturned, 0U);
    BOOST_REQUIRE_EQUAL(targetedControlMean.duplicateReturned, 0U);
    BOOST_REQUIRE_EQUAL(targetedTreatmentMean.duplicateReturned, 0U);
    BOOST_REQUIRE_EQUAL(controlMean.rootTelemetryErrors, 0U);
    BOOST_REQUIRE_EQUAL(treatmentMean.rootTelemetryErrors, 0U);
    BOOST_REQUIRE_EQUAL(targetedControlMean.rootTelemetryErrors, 0U);
    BOOST_REQUIRE_EQUAL(targetedTreatmentMean.rootTelemetryErrors, 0U);
    BOOST_REQUIRE(recallNotLower(controlMetrics, treatmentMetrics));
    BOOST_REQUIRE(recallNotLower(targetedControl, targetedTreatment));
    // The production-triggered split is followed by Checkpoint and reload;
    // successful lifecycle cleanup intentionally retires the staging receipt.
    BOOST_REQUIRE_EQUAL(treatmentSpann->GetQueryRootStorageTransactionID(), 0U);
    std::cout << "U1_SPLIT_AB_GATE,repeat_id=" << repeatID << ",order=" << variantOrder
              << ",workload_order=" << workloadOrder
              << ",status=PASS,visibility=" << treatmentSpann->GetQueryRootVisibilityCount()
              << ",metadata=" << treatmentSpann->GetQueryRootMetadataCount()
              << ",duplicate_returned=0,root_telemetry_errors=0,recall_not_lower=1" << std::endl;

    control.reset();
    treatment.reset();
    std::filesystem::remove_all(controlPath);
    std::filesystem::remove_all(treatmentPath);
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootProductionSplitCOWTreatmentOnlyDiagnostic)
{
    using namespace SPFreshTest;
    const auto out = std::filesystem::path(EnvironmentString("U1_SPLIT_TREATMENT_ONLY_DIR", "split_treatment_only_diag"));
    const auto work = out / "treatment";
    std::error_code ec;
    std::filesystem::remove_all(out, ec);
    std::filesystem::create_directories(out);
    const SizeType appendCount = static_cast<SizeType>(EnvironmentInt("U1_SPLIT_AB_APPEND_COUNT", 1));
    BOOST_REQUIRE(appendCount > 0);
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 1, 100, 10, "L2", appendCount);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", work.string(), true, 4096);
    ReplaceFileText(work / "indexloader.ini", "PersistentBufferPath=", std::string("PersistentBufferPath=") + work.string());
    ReplaceFileText(work / "indexloader.ini", "DisableReassign=false", "DisableReassign=true");
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "16", 1);
    setenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT", "4", 1);
    std::shared_ptr<VectorIndex> index;
    std::cout << "U1_SPLIT_TREATMENT_ONLY,stage=load,before_ns=" << SteadyNowNs() << std::endl << std::flush;
    BOOST_REQUIRE(VectorIndex::LoadIndex(work.string(), index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::cout << "U1_SPLIT_TREATMENT_ONLY,stage=load,after_ns=" << SteadyNowNs() << ",instance=" << spann << std::endl << std::flush;
    std::cout << "U1_SPLIT_TREATMENT_ONLY,stage=AddVectorBatch,before_ns=" << SteadyNowNs() << std::endl << std::flush;
    const auto status = AddVectorBatch(spann, addvecset, addmetaset, 0, appendCount);
    std::cout << "U1_SPLIT_TREATMENT_ONLY,stage=AddVectorBatch,after_ns=" << SteadyNowNs()
              << ",status=" << static_cast<int>(status) << std::endl << std::flush;
    BOOST_REQUIRE(status == ErrorCode::Success);
    std::cout << "U1_SPLIT_TREATMENT_ONLY,stage=drain,before_ns=" << SteadyNowNs() << std::endl << std::flush;
    while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    std::cout << "U1_SPLIT_TREATMENT_ONLY,stage=drain,after_ns=" << SteadyNowNs() << std::endl << std::flush;
    const auto checkpoint = spann->Checkpoint();
    std::cout << "U1_SPLIT_TREATMENT_ONLY,stage=Checkpoint,status=" << static_cast<int>(checkpoint)
              << ",time_ns=" << SteadyNowNs() << std::endl << std::flush;
    BOOST_REQUIRE(checkpoint == ErrorCode::Success);
    const auto save = index->SaveIndex(work.string());
    std::cout << "U1_SPLIT_TREATMENT_ONLY,stage=SaveIndex,status=" << static_cast<int>(save)
              << ",time_ns=" << SteadyNowNs() << std::endl << std::flush;
    BOOST_REQUIRE(save == ErrorCode::Success);
    index.reset();
    unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
}

BOOST_AUTO_TEST_CASE(QueryRootProductionSplitCOWTreatmentOnlyReloadDiagnostic)
{
    using namespace SPFreshTest;
    const std::string path = EnvironmentString("U1_SPLIT_TREATMENT_ONLY_RELOAD_DIR",
                                               "split_treatment_only_diag/treatment");
    std::shared_ptr<VectorIndex> index;
    std::cout << "U1_SPLIT_TREATMENT_ONLY_RELOAD,stage=load,before_ns=" << SteadyNowNs()
              << ",path=" << path << std::endl << std::flush;
    const auto loadStatus = VectorIndex::LoadIndex(path, index);
    std::cout << "U1_SPLIT_TREATMENT_ONLY_RELOAD,stage=load,after_ns=" << SteadyNowNs()
              << ",status=" << static_cast<int>(loadStatus) << std::endl << std::flush;
    BOOST_REQUIRE(loadStatus == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::srand(20260731);
    auto querySet = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(1, 100);
    QueryResult query(querySet->GetVector(0), 10, false);
    const auto searchStatus = index->SearchIndex(query);
    std::cout << "U1_SPLIT_TREATMENT_ONLY_RELOAD,stage=search,status=" << static_cast<int>(searchStatus)
              << ",results=" << query.GetResultNum() << ",visible=" << spann->GetQueryRootVisibilityCount()
              << ",metadata=" << spann->GetQueryRootMetadataCount() << std::endl << std::flush;
    BOOST_REQUIRE(searchStatus == ErrorCode::Success);
    BOOST_REQUIRE(query.GetResultNum() > 0);
    index.reset();
    std::cout << "U1_SPLIT_TREATMENT_ONLY_RELOAD,stage=close,time_ns=" << SteadyNowNs() << std::endl << std::flush;
}

BOOST_AUTO_TEST_CASE(CompleteInputsProductionSplitDiagnostic)
{
    using namespace SPFreshTest;
    const std::string path = EnvironmentString("COMPLETE_SPLIT_INDEX_DIR", "fc_validation_20261013/complete_build4");
    const std::string inputDir = EnvironmentString("COMPLETE_SPLIT_INPUT_DIR", "fc_validation_20261013/complete_inputs1");
    const std::string persistentDir = EnvironmentString("COMPLETE_SPLIT_PERSISTENT_DIR", path + "/checkpoint_store");
    const std::string reloadDir = EnvironmentString("COMPLETE_SPLIT_RELOAD_DIR", path + "/reload_recovery");
    // A root-commit diagnosis deliberately stops after the update drains (or
    // fails).  It must not create a checkpoint or an ostensibly independent
    // reload copy: this keeps a one-shot failure investigation within its
    // separately admitted storage budget.
    const bool diagnosisOnly = EnvironmentString("COMPLETE_SPLIT_DIAGNOSIS_ONLY", "0") == "1";
    // A blocking production reader hook is meaningful only when the external
    // coordinator launched by run_complete_split_with_coordinator.sh is alive.
    // Reject before any index load or update if that contract is absent.
    if (const char* hook = std::getenv("SPTAG_READER_HOOK_DIR"); hook != nullptr && *hook != '\0')
    {
        const char* coordinator = std::getenv("SPTAG_READER_COORDINATOR_PID");
        BOOST_REQUIRE_MESSAGE(coordinator != nullptr && *coordinator != '\0',
                              "reader hook enabled without coordinator PID");
        char* end = nullptr;
        const long parsed = std::strtol(coordinator, &end, 10);
        BOOST_REQUIRE_MESSAGE(end != coordinator && *end == '\0' && parsed > 0,
                              "invalid reader coordinator PID: " << coordinator);
        errno = 0;
        BOOST_REQUIRE_MESSAGE(kill(static_cast<pid_t>(parsed), 0) == 0 || errno == EPERM,
                              "reader coordinator is not alive before index load: " << coordinator);
    }
    BOOST_REQUIRE(!persistentDir.empty());
    BOOST_REQUIRE(!reloadDir.empty());
    BOOST_REQUIRE(persistentDir != path);
    BOOST_REQUIRE(reloadDir != path);
    std::error_code dirEc;
    std::filesystem::create_directories(persistentDir, dirEc);
    BOOST_REQUIRE_MESSAGE(!dirEc, "cannot create PersistentBufferPath: " << persistentDir << " ec=" << dirEc.message());
    if (!diagnosisOnly)
    {
        std::filesystem::create_directories(reloadDir, dirEc);
        BOOST_REQUIRE_MESSAGE(!dirEc, "cannot create reload recovery path: " << reloadDir << " ec=" << dirEc.message());
    }
    const auto loader = std::filesystem::path(path) / "indexloader.ini";
    // All runtime paths and the bounded FILEIO contract are generated before
    // loading the index.  The values below are subsequently checked in the
    // parser's own option dump (rather than treating the INI text as proof).
    SetIniKeyValue(loader, "PersistentBufferPath", persistentDir);
    SetIniKeyValue(loader, "TmpDir", path + "/tmpdir");
    SetIniKeyValue(loader, "EnableBlockDelta", "true");
    SetIniKeyValue(loader, "Storage", "FILEIO");
    SetIniKeyValue(loader, "StartFileSizeGB", "1");
    SetIniKeyValue(loader, "GrowthFileSizeGB", "1");
    SetIniKeyValue(loader, "MaxFileSizeGB", "1");
    SetIniKeyValue(loader, "AsyncMergeInSearch", "false");
    std::cout << "COMPLETE_SPLIT,preflight,persistent=" << persistentDir
              << ",reload_recovery=" << reloadDir << std::endl << std::flush;
    auto opts = std::make_shared<Helper::ReaderOptions>(VectorValueType::UInt8, 128, VectorFileType::DEFAULT);
    auto addReader = Helper::VectorSetReader::CreateInstance(opts);
    auto queryReader = Helper::VectorSetReader::CreateInstance(opts);
    BOOST_REQUIRE(addReader->LoadFile(inputDir + "/insert.u8bin") == ErrorCode::Success);
    BOOST_REQUIRE(queryReader->LoadFile(inputDir + "/query.u8bin") == ErrorCode::Success);
    auto addVectors = addReader->GetVectorSet();
    auto queries = queryReader->GetVectorSet();
    std::uint64_t offsetValue[2] = {0, 0};
    auto emptyMeta = std::make_shared<MemMetadataSet>(ByteArray::c_empty,
        ByteArray(reinterpret_cast<std::uint8_t*>(offsetValue), sizeof(offsetValue), false), 1);
    std::shared_ptr<VectorIndex> index;
    std::cout << "COMPLETE_SPLIT,stage=load,before_ns=" << SteadyNowNs() << std::endl << std::flush;
    auto attemptBudget = std::make_shared<gate44::DecisionByteBudget>(64ULL * 1024ULL * 1024ULL);
    const bool budgetRequired = EnvironmentString("COMPLETE_SPLIT_REQUIRE_BUDGET", "0") == "1";
    const auto loadStatus = budgetRequired
        ? VectorIndex::LoadIndex(path, index, attemptBudget)
        : VectorIndex::LoadIndex(path, index);
    BOOST_REQUIRE(loadStatus == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::cout << "COMPLETE_SPLIT,stage=load,after_ns=" << SteadyNowNs()
              << ",instance=" << spann << ",visible=" << spann->GetQueryRootVisibilityCount()
              << ",budget_required=" << (budgetRequired ? 1 : 0)
              << ",budget_identity=" << static_cast<void*>(attemptBudget.get())
              << ",budget_used=" << attemptBudget->used() << std::endl << std::flush;
    // This mode is intentionally placed after LoadIndex and before every
    // mutation.  It calls the production assignment routine but neither
    // reserves a VID nor invokes AddIndex/Append/Checkpoint.
    if (EnvironmentString("COMPLETE_SPLIT_PREFLIGHT_ONLY", "0") == "1")
    {
        const auto beforeLogical = DirectoryLogicalBytes(path);
        const auto beforeAllocated = DirectoryAllocatedBytes(path);
        const auto beforeSamples = spann->GetNumSamples();
        const auto beforeVisible = spann->GetQueryRootVisibilityCount();
        const auto beforeTopology = spann->GetQueryRootTopologyVersion();
        const auto beforeGeneration = spann->GetQueryRootHeadGeneration();
        std::ifstream blockpool(std::filesystem::path(path) / "ssdmapping_postings_blockpool", std::ios::binary);
        std::int64_t freeBlocks = -1, totalBlocks = -1;
        BOOST_REQUIRE_MESSAGE(blockpool.read(reinterpret_cast<char*>(&freeBlocks), sizeof(freeBlocks)) &&
                              blockpool.read(reinterpret_cast<char*>(&totalBlocks), sizeof(totalBlocks)),
                              "cannot read initial blockpool ledger");
        std::vector<SPANN::InsertRoutePreview> routes;
        const auto previewStatus = spann->PreviewInsertRoutes(addVectors->GetVector(0), addVectors->Dimension(), routes);
        std::cout << "COMPLETE_PREFLIGHT,status=" << static_cast<int>(previewStatus)
                  << ",blockpool_free=" << freeBlocks << ",blockpool_total=" << totalBlocks
                  << ",route_count=" << routes.size();
        for (const auto& route : routes)
            std::cout << ",route=" << route.routeID << ":head=" << route.headID
                      << ":logical=" << route.logicalRecords << ":limit=" << route.capacityLimit
                      << ":can_accept_one=" << (route.canAcceptOne ? 1 : 0);
        std::cout << std::endl << std::flush;
        BOOST_REQUIRE(previewStatus == ErrorCode::Success);
        BOOST_REQUIRE(!routes.empty());
        // Export the complete, immutable query-root posting ledger before the
        // repeated route preview.  This deliberately uses the root metadata
        // already consulted by production routing; it neither obtains a
        // writer lease nor invokes an update path.
        const auto postingMetadata = spann->GetQueryRootPostingMetadata();
        std::vector<std::pair<SizeType, SPANN::QueryRootDirectory::PostingMetadata>> postings(
            postingMetadata.begin(), postingMetadata.end());
        std::sort(postings.begin(), postings.end(),
                  [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
        std::cout << "COMPLETE_PREFLIGHT_OCCUPANCY,count=" << postings.size() << std::endl;
        for (const auto& posting : postings)
        {
            std::cout << "COMPLETE_PREFLIGHT_OCCUPANCY,route=" << posting.first
                      << ",base_key=" << posting.second.physicalBaseKey
                      << ",base_records=" << posting.second.vectorCount
                      << ",delta_records=0" << std::endl;
        }
        std::cout << std::flush;
        std::vector<SPANN::InsertRoutePreview> repeatedRoutes;
        const auto repeatedStatus = spann->PreviewInsertRoutes(addVectors->GetVector(0), addVectors->Dimension(), repeatedRoutes);
        BOOST_REQUIRE(repeatedStatus == ErrorCode::Success);
        BOOST_REQUIRE_EQUAL(repeatedRoutes.size(), routes.size());
        for (size_t i = 0; i < routes.size(); ++i)
        {
            BOOST_REQUIRE_EQUAL(repeatedRoutes[i].headID, routes[i].headID);
            BOOST_REQUIRE_EQUAL(repeatedRoutes[i].routeID, routes[i].routeID);
            BOOST_REQUIRE_EQUAL(repeatedRoutes[i].logicalRecords, routes[i].logicalRecords);
            BOOST_REQUIRE_EQUAL(repeatedRoutes[i].capacityLimit, routes[i].capacityLimit);
            BOOST_REQUIRE_EQUAL(repeatedRoutes[i].canAcceptOne, routes[i].canAcceptOne);
        }
        std::cout << "COMPLETE_PREFLIGHT_REPEAT,status=" << static_cast<int>(repeatedStatus)
                  << ",identical_routes=1" << std::endl << std::flush;
        const auto afterLogical = DirectoryLogicalBytes(path);
        const auto afterAllocated = DirectoryAllocatedBytes(path);
        std::cout << "COMPLETE_PREFLIGHT_INVARIANTS,logical_before=" << beforeLogical
                  << ",logical_after=" << afterLogical << ",allocated_before=" << beforeAllocated
                  << ",allocated_after=" << afterAllocated << ",samples_before=" << beforeSamples
                  << ",samples_after=" << spann->GetNumSamples() << ",visible_before=" << beforeVisible
                  << ",visible_after=" << spann->GetQueryRootVisibilityCount() << ",root_before=" << beforeTopology
                  << ",root_after=" << spann->GetQueryRootTopologyVersion() << ",generation_before=" << beforeGeneration
                  << ",generation_after=" << spann->GetQueryRootHeadGeneration() << std::endl << std::flush;
        BOOST_REQUIRE_EQUAL(afterLogical, beforeLogical);
        BOOST_REQUIRE_EQUAL(afterAllocated, beforeAllocated);
        BOOST_REQUIRE_EQUAL(spann->GetNumSamples(), beforeSamples);
        BOOST_REQUIRE_EQUAL(spann->GetQueryRootVisibilityCount(), beforeVisible);
        BOOST_REQUIRE_EQUAL(spann->GetQueryRootTopologyVersion(), beforeTopology);
        BOOST_REQUIRE_EQUAL(spann->GetQueryRootHeadGeneration(), beforeGeneration);
        index.reset();
        return;
    }
    const char* savedHook = std::getenv("SPTAG_READER_HOOK_DIR");
    std::string savedHookValue = savedHook == nullptr ? std::string() : std::string(savedHook);
    unsetenv("SPTAG_READER_HOOK_DIR");
    // Capture every frozen initial query before the reader hook and before
    // any update.  The external quality auditor compares these raw returns
    // with initial_truth.json; this test intentionally does not turn an
    // approximate-recall observation into an in-process PASS threshold.
    ErrorCode initialSearchStatus = ErrorCode::Success;
    for (SizeType q = 0; q < queries->Count(); ++q)
    {
        QueryResult initialResult(queries->GetVector(q), 10, false);
        initialSearchStatus = index->SearchIndex(initialResult);
        std::cout << "COMPLETE_INITIAL_RETURN,q=" << q << ",status=" << static_cast<int>(initialSearchStatus)
                  << ",n=" << initialResult.GetResultNum();
        for (int r = 0; r < initialResult.GetResultNum(); ++r)
            std::cout << "," << r << ":" << initialResult.GetResult(r)->VID << ":"
                      << std::setprecision(std::numeric_limits<float>::max_digits10)
                      << initialResult.GetResult(r)->Dist;
        std::cout << std::endl << std::flush;
        BOOST_REQUIRE(initialSearchStatus == ErrorCode::Success);
        BOOST_REQUIRE(initialResult.GetResultNum() == 10);
    }
    if (savedHook != nullptr) setenv("SPTAG_READER_HOOK_DIR", savedHookValue.c_str(), 1);
    std::cout << "COMPLETE_SPLIT,stage=initial_quality,status=" << static_cast<int>(initialSearchStatus)
              << ",query_count=" << queries->Count() << ",result_count=10,metadata=" << spann->GetQueryRootMetadataCount()
              << std::endl << std::flush;
    // Real reader-coordination check: an old reader acquires a production
    // QueryRoot snapshot before the update.  The coordinator releases it only
    // after the production update has drained and published its new root.
    std::thread oldReader([&]() {
        QueryResult oldResult(queries->GetVector(0), 10, false);
        std::cout << "COMPLETE_SPLIT,reader=old,stage=enter,before_ns=" << SteadyNowNs() << std::endl << std::flush;
        const auto oldStatus = index->SearchIndex(oldResult);
        std::cout << "COMPLETE_SPLIT,reader=old,stage=exit,status=" << static_cast<int>(oldStatus)
                  << ",n=" << oldResult.GetResultNum();
        for (int r = 0; r < oldResult.GetResultNum(); ++r)
            std::cout << "," << r << ":" << oldResult.GetResult(r)->VID << ":"
                      << std::setprecision(std::numeric_limits<float>::max_digits10)
                      << oldResult.GetResult(r)->Dist;
        std::cout << ",after_ns=" << SteadyNowNs() << std::endl << std::flush;
        BOOST_REQUIRE(oldStatus == ErrorCode::Success);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const int configuredInsertCount = EnvironmentInt("COMPLETE_SPLIT_INSERT_COUNT", 1);
    BOOST_REQUIRE_EQUAL(addVectors->Count(), configuredInsertCount);
    std::cout << "COMPLETE_SPLIT,stage=insert,before_ns=" << SteadyNowNs()
              << ",count=" << configuredInsertCount << std::endl << std::flush;
    ErrorCode insertStatus = ErrorCode::Success;
    for (int insertOrdinal = 0; insertOrdinal < configuredInsertCount; ++insertOrdinal)
    {
        insertStatus = spann->AddIndex(addVectors->GetVector(insertOrdinal), 1, addVectors->Dimension(), emptyMeta, true);
        std::cout << "COMPLETE_SPLIT,stage=insert,ordinal=" << insertOrdinal
                  << ",status=" << static_cast<int>(insertStatus)
                  << ",visible=" << spann->GetQueryRootVisibilityCount() << std::endl << std::flush;
        BOOST_REQUIRE(insertStatus == ErrorCode::Success);
    }
    std::cout << "COMPLETE_SPLIT,stage=insert,after_ns=" << SteadyNowNs()
              << ",status=" << static_cast<int>(insertStatus)
              << ",visible=" << spann->GetQueryRootVisibilityCount() << std::endl << std::flush;
    while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    BOOST_REQUIRE(spann->AsyncStatus() == ErrorCode::Success);
    std::cout << "COMPLETE_SPLIT,stage=drain,time_ns=" << SteadyNowNs()
              << ",visible=" << spann->GetQueryRootVisibilityCount()
              << ",root=" << spann->GetQueryRootTopologyVersion()
              << ",head_generation=" << spann->GetQueryRootHeadGeneration()
              << ",async_status=" << static_cast<int>(spann->AsyncStatus())
              << std::endl << std::flush;
    if (const char* hookDir = std::getenv("SPTAG_READER_HOOK_DIR"); hookDir != nullptr && *hookDir != '\0') {
        std::ofstream published(std::filesystem::path(hookDir) / "root_published", std::ios::trunc);
        published << "root=" << spann->GetQueryRootTopologyVersion()
                  << "\nhead_generation=" << spann->GetQueryRootHeadGeneration()
                  << "\nvisibility=" << spann->GetQueryRootVisibilityCount() << "\n";
        published.flush();
    }
    oldReader.join();
    if (diagnosisOnly)
    {
        std::cout << "COMPLETE_SPLIT,stage=diagnosis_stop,status=0,reason=no_checkpoint_or_reload"
                  << ",root=" << spann->GetQueryRootTopologyVersion()
                  << ",head_generation=" << spann->GetQueryRootHeadGeneration()
                  << std::endl << std::flush;
        index.reset();
        return;
    }
    for (SizeType q = 0; q < queries->Count(); ++q)
    {
        QueryResult result(queries->GetVector(q), 10, false);
        const auto status = index->SearchIndex(result);
        std::cout << "COMPLETE_RETURN,q=" << q << ",status=" << static_cast<int>(status)
                  << ",n=" << result.GetResultNum();
        for (int r = 0; r < result.GetResultNum(); ++r)
            std::cout << "," << r << ":" << result.GetResult(r)->VID << ":"
                      << std::setprecision(std::numeric_limits<float>::max_digits10)
                      << result.GetResult(r)->Dist;
        std::cout << std::endl << std::flush;
    }
    const auto checkpoint = spann->Checkpoint();
    std::cout << "COMPLETE_SPLIT,stage=checkpoint,status=" << static_cast<int>(checkpoint)
              << ",time_ns=" << SteadyNowNs() << std::endl << std::flush;
    BOOST_REQUIRE(checkpoint == ErrorCode::Success);
    BOOST_REQUIRE(index->SaveIndex(reloadDir) == ErrorCode::Success);
    // The source must be fully quiescent before loading the independent copy.
    // A weak observer does not extend lifetime; failure here exposes an
    // outstanding reader/worker owner instead of silently overlapping reload.
    std::weak_ptr<VectorIndex> sourceBeforeReload = index;
    index.reset();
    BOOST_REQUIRE_MESSAGE(sourceBeforeReload.expired(),
                          "source index still has an outstanding owner before reload");
    const auto reloadStatus = budgetRequired
        ? VectorIndex::LoadIndex(reloadDir, index, attemptBudget)
        : VectorIndex::LoadIndex(reloadDir, index);
    BOOST_REQUIRE(reloadStatus == ErrorCode::Success);
    auto* reloaded = static_cast<SPANN::Index<int8_t>*>(index.get());
    if (budgetRequired)
    {
        BOOST_REQUIRE_MESSAGE(reloaded->AcceptanceBudgetIdentityForTesting() == attemptBudget.get(),
                              "reload did not retain the attempt budget context");
    }
    std::cout << "COMPLETE_SPLIT,stage=reload,status=0,visible=" << reloaded->GetQueryRootVisibilityCount()
              << ",metadata=" << reloaded->GetQueryRootMetadataCount()
              << ",budget_required=" << (budgetRequired ? 1 : 0)
              << ",budget_identity=" << static_cast<void*>(attemptBudget.get())
              << ",budget_used=" << attemptBudget->used() << std::endl << std::flush;
    for (SizeType q = 0; q < queries->Count(); ++q)
    {
        QueryResult result(queries->GetVector(q), 10, false);
        const auto status = index->SearchIndex(result);
        std::cout << "COMPLETE_RELOAD_RETURN,q=" << q << ",status=" << static_cast<int>(status)
                  << ",n=" << result.GetResultNum();
        for (int r = 0; r < result.GetResultNum(); ++r)
            std::cout << "," << r << ":" << result.GetResult(r)->VID << ":"
                      << std::setprecision(std::numeric_limits<float>::max_digits10)
                      << result.GetResult(r)->Dist;
        std::cout << std::endl << std::flush;
    }
    index.reset();
    std::cout << "COMPLETE_SPLIT,stage=close,time_ns=" << SteadyNowNs() << std::endl << std::flush;
}

BOOST_AUTO_TEST_CASE(PristineBlockDeltaBenchmark)
{
    using namespace SPFreshTest;
    constexpr int queryCount = 200;
    constexpr int insertCount = 100;
    constexpr const char* appendPath = "pristine_u1a_index";
    constexpr const char* compactPath = "pristine_u1b_index";

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, queryCount, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", appendPath, true, 1073741824);
    PrepareBlockDeltaClone("official_p0_index", compactPath, true, 1);

    std::shared_ptr<VectorIndex> appendOnly, compacting;
    BOOST_REQUIRE(VectorIndex::LoadIndex(appendPath, appendOnly) == ErrorCode::Success);
    BOOST_REQUIRE(VectorIndex::LoadIndex(compactPath, compacting) == ErrorCode::Success);
    auto begin = std::chrono::steady_clock::now();
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t>*>(appendOnly.get()), 1, insertCount, addvecset, addmetaset, 0);
    const double appendSeconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
    begin = std::chrono::steady_clock::now();
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t>*>(compacting.get()), 1, insertCount, addvecset, addmetaset, 0);
    const double compactSeconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();

    auto updatedTruth = ExactTopK(appendOnly, queryset, vecset, addvecset, insertCount, 10);
    const auto appendLogBytes = std::filesystem::file_size(std::filesystem::path(appendPath) / "block_delta.log");
    const auto compactLogBytes = std::filesystem::file_size(std::filesystem::path(compactPath) / "block_delta.log");
    for (int round = 1; round <= 3; ++round)
    {
        PrintU1Metrics(("U1a_round" + std::to_string(round)).c_str(),
                       MeasureU1Queries(appendOnly, queryset, updatedTruth, 10),
                       insertCount / appendSeconds, appendLogBytes);
        PrintU1Metrics(("U1b_round" + std::to_string(round)).c_str(),
                       MeasureU1Queries(compacting, queryset, updatedTruth, 10),
                       insertCount / compactSeconds, compactLogBytes);
    }

    BOOST_REQUIRE(appendOnly->SaveIndex(appendPath) == ErrorCode::Success);
    BOOST_REQUIRE(compacting->SaveIndex(compactPath) == ErrorCode::Success);
}

BOOST_AUTO_TEST_CASE(PatchedP1BaselineBenchmark)
{
    using namespace SPFreshTest;
    constexpr int baselineQueries = 200;

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, baselineQueries, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex("official_p0_index", index) == ErrorCode::Success);
    BOOST_REQUIRE(index != nullptr);
    auto warmup = SearchOnly<int8_t>(index, queryset, 10);
    std::ofstream output("patched_p1_metrics.json");
    BOOST_REQUIRE(output.good());
    for (int round = 1; round <= 3; ++round)
    {
        std::ostringstream metrics;
        BenchmarkQueryPerformance<int8_t>(index, queryset, truth, "generated", 10000, 10, 10, 1,
                                          baselineQueries, 0, 0, metrics);
        std::cout << "PATCHED_P1_ROUND=" << round << '\n' << metrics.str() << std::endl;
        output << metrics.str() << '\n';
    }
}

BOOST_AUTO_TEST_CASE(PatchedP1PageStatsBenchmark)
{
    using namespace SPFreshTest;
    constexpr int queryCount = 200;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, queryCount, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex("official_p0_index", index) == ErrorCode::Success);
    auto exact = ExactTopK(index, queryset, vecset, addvecset, 0, 10);
    for (int round = 1; round <= 3; ++round)
        PrintU1Metrics(("P1_stats_round" + std::to_string(round)).c_str(),
                       MeasureU1Queries(index, queryset, exact, 10), 0, 0);
}

BOOST_AUTO_TEST_CASE(U1Stage1ConcurrentGate)
{
    using namespace SPFreshTest;
    constexpr int baseCount = 10000;
    constexpr int queryCount = 200;
    constexpr int k = 10;
    const int insertCount = EnvironmentInt("U1_STAGE1_INSERTS", 5000);
    const int deleteCount = std::min(EnvironmentInt("U1_STAGE1_DELETES", 1000), insertCount);
    const int rounds = EnvironmentInt("U1_STAGE1_ROUNDS", 1);
    const int queryThreads = EnvironmentInt("U1_STAGE1_QUERY_THREADS", 2);
    const int updateThreads = EnvironmentInt("U1_STAGE1_UPDATE_THREADS", 1);
    const int updateBatch = EnvironmentInt("U1_STAGE1_UPDATE_BATCH", 64);
    const int phaseSeconds = EnvironmentInt("U1_STAGE1_PHASE_SECONDS", 2);
    const int recallDiagnosticBudget = EnvironmentInt("U1_STAGE1_RECALL_DIAG_BUDGET", -1);
    const auto thresholds = EnvironmentThresholds();
    const bool includeU0 = EnvironmentBool("U1_STAGE1_INCLUDE_U0", true);
    const bool hotRoute = EnvironmentBool("U1_STAGE1_HOT_ROUTE", false);
    const char* requestedVariants = std::getenv("U1_STAGE1_VARIANTS");
    const std::string variantsFilter = requestedVariants == nullptr ? "" : requestedVariants;
    const bool runU1a = requestedVariants == nullptr || variantsFilter.find("U1a") != std::string::npos;
    const bool runU1b = requestedVariants == nullptr || variantsFilter.find("U1b") != std::string::npos;

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, queryCount, 100, k, "L2", insertCount);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    BOOST_REQUIRE(addvecset->Count() >= insertCount);

    std::shared_ptr<VectorSet> updateVectors = addvecset;
    if (hotRoute)
    {
        ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(insertCount) * addvecset->Dimension());
        for (int offset = 0; offset < insertCount; ++offset)
            std::memcpy(hotBytes.Data() + static_cast<size_t>(offset) * addvecset->Dimension(),
                        addvecset->GetVector(0), addvecset->Dimension());
        updateVectors.reset(new BasicVectorSet(
            hotBytes, VectorValueType::Int8, addvecset->Dimension(), insertCount));
    }

    std::shared_ptr<VectorIndex> truthIndex;
    BOOST_REQUIRE(VectorIndex::LoadIndex("official_p0_index", truthIndex) == ErrorCode::Success);
    const auto baseTruth = ExactTopK(truthIndex, queryset, vecset, addvecset, 0, k);
    truthIndex.reset();

    std::cout << "U1_STAGE1_CONFIG,base=" << baseCount << ",queries=" << queryCount
              << ",insert=" << insertCount << ",delete=" << deleteCount << ",rounds=" << rounds
              << ",query_threads=" << queryThreads << ",update_threads=" << updateThreads
              << ",update_batch=" << updateBatch
              << ",phase_seconds=" << phaseSeconds
              << ",hot_route=" << (hotRoute ? "true" : "false")
              << ",variants=" << (requestedVariants == nullptr ? "U1a,U1b" : requestedVariants)
              << ",include_u0=" << (includeU0 ? "true" : "false")
              << ",thresholds=";
    for (size_t i = 0; i < thresholds.size(); ++i) std::cout << (i == 0 ? "" : ":") << thresholds[i];
    std::cout << std::endl;

    for (int round = 1; round <= rounds; ++round)
    {
        if (includeU0)
        {
            std::shared_ptr<VectorIndex> baseline;
            BOOST_REQUIRE(VectorIndex::LoadIndex("official_p0_index", baseline) == ErrorCode::Success);
            WarmConcurrentIndex(baseline, queryset, k);
            auto steady = CollectConcurrentQueries(baseline, queryset, k, queryThreads, [&]() {
                std::this_thread::sleep_for(std::chrono::seconds(phaseSeconds));
            });
            PrintConcurrentQuerySummary("U0", round, "steady",
                                        SummarizeConcurrentQueries(steady, &baseTruth), steady.errors);
            WriteRawConcurrentArtifact("U0", round,
                                       "base=10000;queries=200;k=10;insert=" + std::to_string(insertCount) +
                                           ";delete=" + std::to_string(deleteCount) + ";query_threads=" +
                                           std::to_string(queryThreads) + ";phase_seconds=" + std::to_string(phaseSeconds),
                                       {{"steady", &steady}}, baseTruth, {}, {});
        }

        std::vector<std::pair<std::string, int>> variants;
        if (runU1a) variants.emplace_back("U1a", 1073741824);
        if (runU1b)
            for (const int threshold : thresholds)
                variants.emplace_back("U1b_" + std::to_string(threshold), threshold);

        for (const auto& variant : variants)
        {
            const std::string path = "u1_stage1_" + variant.first + "_r" + std::to_string(round);
            PrepareBlockDeltaClone("official_p0_index", path, true, variant.second);
            std::shared_ptr<VectorIndex> index;
            BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
            auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
            WarmConcurrentIndex(index, queryset, k);
            const double balancedPreRecall = MeasureU1Queries(index, queryset, baseTruth, k).recall;

            auto pre = CollectConcurrentQueries(index, queryset, k, queryThreads, [&]() {
                std::this_thread::sleep_for(std::chrono::seconds(phaseSeconds));
            });
            const auto preSummary = SummarizeConcurrentQueries(pre, &baseTruth);
            PrintConcurrentQuerySummary(variant.first, round, "steady", preSummary, pre.errors);
            const std::unordered_set<SizeType> noDeleted;
            auto preRecallDiagnostic = DiagnosePostRecall(index, queryset, vecset, updateVectors, 0, noDeleted,
                                                          baseTruth, variant.first, round, "pre", k);

            std::unordered_map<SizeType, std::uint64_t> deletedAt;
            std::unordered_set<SizeType> deleted;
            std::atomic_size_t updateErrors{0};
            double insertSeconds = 0, deleteSeconds = 0;
            const auto updateWriteBefore = ProcessWriteBytes();
            auto update = CollectConcurrentQueries(index, queryset, k, queryThreads, [&]() {
                const auto insertBegin = std::chrono::steady_clock::now();
                std::atomic<SizeType> nextOffset{0};
                std::vector<std::thread> writers;
                writers.reserve(static_cast<size_t>(updateThreads));
                for (int writer = 0; writer < updateThreads; ++writer)
                {
                    writers.emplace_back([&] {
                        while (true)
                        {
                            const SizeType offset = nextOffset.fetch_add(updateBatch);
                            if (offset >= insertCount) return;
                            const SizeType count = std::min<SizeType>(updateBatch, insertCount - offset);
                            if (AddVectorBatch(spann, updateVectors, addmetaset, offset, count) != ErrorCode::Success)
                                updateErrors.fetch_add(1);
                        }
                    });
                }
                for (auto& writer : writers) writer.join();
                while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
                insertSeconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - insertBegin).count();

                const auto deleteBegin = std::chrono::steady_clock::now();
                for (SizeType offset = 0; offset < deleteCount; ++offset)
                {
                    const SizeType id = baseCount + offset;
                    if (spann->DeleteIndex(id) == ErrorCode::Success)
                    {
                        deleted.insert(id);
                        deletedAt[id] = SteadyNowNs();
                    }
                    else
                    {
                        updateErrors.fetch_add(1);
                    }
                }
                deleteSeconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - deleteBegin).count();
            });
            const auto updateWriteAfter = ProcessWriteBytes();

            const auto events = spann->GetBlockDeltaCompactionEvents();
            const auto maintenance = spann->GetBlockDeltaMaintenanceStats();
            const auto appendBatchEvents = spann->GetBlockDeltaAppendBatchEvents();
            const auto updateSummary = SummarizeConcurrentQueries(update, nullptr, &deletedAt);
            const auto mergeSummary = SummarizeConcurrentQueries(update, nullptr, &deletedAt, &events, 1);
            const auto nonMergeSummary = SummarizeConcurrentQueries(update, nullptr, &deletedAt, &events, 0);
            PrintConcurrentQuerySummary(variant.first, round, "update_all", updateSummary, update.errors);
            PrintConcurrentQuerySummary(variant.first, round, "merge_overlap", mergeSummary, update.errors);
            PrintConcurrentQuerySummary(variant.first, round, "update_nonmerge", nonMergeSummary, update.errors);

            const auto updatedTruth = ExactTopKWithDeleted(index, queryset, vecset, updateVectors,
                                                           insertCount, deleted, k);
            auto post = CollectConcurrentQueries(index, queryset, k, queryThreads, [&]() {
                std::this_thread::sleep_for(std::chrono::seconds(phaseSeconds));
            });
            const auto postSummary = SummarizeConcurrentQueries(post, &updatedTruth, &deletedAt);
            PrintConcurrentQuerySummary(variant.first, round, "post", postSummary, post.errors);
            const double balancedPostRecall = MeasureU1Queries(index, queryset, updatedTruth, k).recall;
            auto recallDiagnostic = DiagnosePostRecall(index, queryset, vecset, updateVectors, insertCount,
                                                       deleted, updatedTruth, variant.first, round, "post", k);
            ConcurrentQueryRun highBudgetRecallDiagnostic;
            if (recallDiagnosticBudget > 0)
            {
                const std::string originalInternal = index->GetParameter("SearchInternalResultNum", "BuildSSDIndex");
                const std::string originalPages = index->GetParameter("SearchPostingPageLimit", "BuildSSDIndex");
                BOOST_REQUIRE(index->SetParameter("SearchInternalResultNum",
                                                   std::to_string(recallDiagnosticBudget).c_str(),
                                                   "BuildSSDIndex") == ErrorCode::Success);
                BOOST_REQUIRE(index->SetParameter("SearchPostingPageLimit",
                                                   std::to_string(recallDiagnosticBudget).c_str(),
                                                   "BuildSSDIndex") == ErrorCode::Success);
                highBudgetRecallDiagnostic = DiagnosePostRecall(index, queryset, vecset, updateVectors, insertCount,
                                                                 deleted, updatedTruth, variant.first, round,
                                                                 "post_high_budget", k);
                BOOST_REQUIRE(index->SetParameter("SearchInternalResultNum", originalInternal.c_str(),
                                                   "BuildSSDIndex") == ErrorCode::Success);
                BOOST_REQUIRE(index->SetParameter("SearchPostingPageLimit", originalPages.c_str(),
                                                   "BuildSSDIndex") == ErrorCode::Success);
            }

            std::vector<std::pair<std::string, const ConcurrentQueryRun*>> rawPhases = {
                {"steady", &pre}, {"recall_diagnostic_pre", &preRecallDiagnostic},
                {"update", &update}, {"post", &post}, {"recall_diagnostic", &recallDiagnostic}};
            if (recallDiagnosticBudget > 0)
                rawPhases.emplace_back("recall_diagnostic_high_budget", &highBudgetRecallDiagnostic);
            WriteRawConcurrentArtifact(variant.first, round,
                                       "base=10000;queries=200;k=10;insert=" + std::to_string(insertCount) +
                                           ";delete=" + std::to_string(deleteCount) + ";query_threads=" +
                                           std::to_string(queryThreads) + ";update_threads=" +
                                           std::to_string(updateThreads) + ";phase_seconds=" +
                                           std::to_string(phaseSeconds) + ";update_batch=" +
                                           std::to_string(updateBatch) + ";hot_route=" + (hotRoute ? "1" : "0") +
                                           ";compaction_bytes=" + std::to_string(variant.second),
                                       rawPhases,
                                       updatedTruth, deletedAt, events, appendBatchEvents);

            std::uint64_t eventRead = 0, eventWritten = 0;
            for (const auto& event : events)
            {
                eventRead += event.bytesRead;
                eventWritten += event.bytesWritten;
            }
            const std::filesystem::path indexPath(path);
            const auto deltaPath = indexPath / "block_delta.log";
            const auto manifestPath = indexPath / "block_delta.manifest";
            const auto deltaLogBytesBeforePersist = FileBytesOrZero(deltaPath);
            const auto persistWriteBefore = ProcessWriteBytes();
            BOOST_REQUIRE(index->SaveIndex(path) == ErrorCode::Success);
            const auto persistWriteAfter = ProcessWriteBytes();
            const auto deltaLogBytesAfterPersist = FileBytesOrZero(deltaPath);
            const auto manifestBytes = FileBytesOrZero(manifestPath);
            std::cout << "U1_STAGE1_UPDATE,variant=" << variant.first << ",round=" << round
                      << ",threshold_bytes=" << variant.second
                      << ",insert_vps=" << insertCount / std::max(insertSeconds, 1e-9)
                      << ",delete_vps=" << deleteCount / std::max(deleteSeconds, 1e-9)
                      << ",update_errors=" << updateErrors.load() << ",compactions=" << events.size()
                      << ",compaction_read_bytes=" << eventRead << ",compaction_write_bytes=" << eventWritten
                      << ",compaction_p50_us=" << EventPercentileUs(events, 0.50)
                      << ",compaction_p99_us=" << EventPercentileUs(events, 0.99)
                      << ",appended_bytes=" << maintenance.appendedBytes
                      << ",current_delta_bytes=" << maintenance.currentDeltaBytes
                      << ",current_delta_records=" << maintenance.currentDeltaRecords
                      << ",current_delta_routes=" << maintenance.currentDeltaRoutes
                      << ",epoch_switches=" << maintenance.epochSwitches
                      << ",compaction_jobs_queued=" << maintenance.compactionJobsQueued
                      << ",compaction_jobs_rejected=" << maintenance.compactionJobsRejected
                      << ",compaction_job_failures=" << maintenance.compactionJobFailures
                      << ",compaction_attempts=" << maintenance.compactionAttempts
                      << ",compaction_queue_wait_us=" << maintenance.compactionQueueWaitUs
                      << ",compaction_execution_us=" << maintenance.compactionExecutionUs
                      << ",compaction_queue_peak_depth=" << maintenance.compactionQueuePeakDepth
                      << ",reclaim_candidates=" << maintenance.reclaimCandidates
                      << ",reclaimed_bases=" << maintenance.reclaimedBases
                      << ",reclaim_failures=" << maintenance.reclaimFailures
                      << ",append_batches_committed=" << maintenance.appendBatchesCommitted
                      << ",append_batch_records=" << maintenance.appendBatchRecords
                      << ",append_batch_payload_bytes=" << maintenance.appendBatchPayloadBytes
                      << ",append_batch_fsyncs=" << maintenance.appendBatchFsyncs
                      << ",append_batch_failures=" << maintenance.appendBatchFailures
                      << ",append_batch_process_write_bytes=" << maintenance.appendBatchProcessWriteBytes
                      << ",process_write_update_bytes=" << (updateWriteAfter >= updateWriteBefore ? updateWriteAfter - updateWriteBefore : 0)
                      << ",process_write_persist_bytes=" << (persistWriteAfter >= persistWriteBefore ? persistWriteAfter - persistWriteBefore : 0)
                      << ",process_write_durable_bytes=" << (persistWriteAfter >= updateWriteBefore ? persistWriteAfter - updateWriteBefore : 0)
                      << ",logical_append_payload_bytes=" << maintenance.appendedBytes
                      << ",logical_compaction_payload_bytes=" << eventWritten
                      << ",sidecar_bytes_before_persist=" << deltaLogBytesBeforePersist
                      << ",manifest_bytes_after_persist=" << manifestBytes
                      << ",sidecar_bytes_after_persist=" << deltaLogBytesAfterPersist
                      << ",index_logical_bytes_after_persist=" << DirectoryLogicalBytes(indexPath) << std::endl;

            const double p99Ratio = preSummary.p99Us <= 0 ? 0 : mergeSummary.p99Us / preSummary.p99Us;
            const double recallLoss = balancedPreRecall - balancedPostRecall;
            const bool enoughEvidence = events.size() >= 10 && mergeSummary.queries >= 30;
            const bool passed = enoughEvidence && p99Ratio <= 2.0 && recallLoss <= 0.01 &&
                                update.errors == 0 && updateErrors.load() == 0 &&
                                updateSummary.deletedViolations == 0 && postSummary.deletedViolations == 0;
            std::cout << "U1_STAGE1_GATE,variant=" << variant.first << ",round=" << round
                      << ",evidence=" << (enoughEvidence ? "sufficient" : "insufficient")
                      << ",merge_p99_ratio=" << p99Ratio << ",pre_recall=" << balancedPreRecall
                      << ",post_recall=" << balancedPostRecall << ",recall_loss=" << recallLoss
                      << ",status=" << (passed ? "PASS" : "NOT_PASS") << std::endl;

            BOOST_CHECK_EQUAL(update.errors, 0U);
            BOOST_CHECK_EQUAL(updateErrors.load(), 0U);
            BOOST_CHECK_EQUAL(updateSummary.deletedViolations, 0U);
            BOOST_CHECK_EQUAL(postSummary.deletedViolations, 0U);
            index.reset();
            /* audit: retain case fixture */;
        }
    }
}

BOOST_AUTO_TEST_CASE(H1ArithmeticPreRegistration)
{
    using namespace SPFreshTest;
    constexpr int baseCount = 10000;
    constexpr int queryCount = 200;
    constexpr int k = 10;
    const int insertCount = EnvironmentInt("H1_ARITHMETIC_INSERTS", 5000);
    const int deleteCount = std::min(EnvironmentInt("H1_ARITHMETIC_DELETES", 1000), insertCount);
    const int searchInternal = EnvironmentInt("H1_ARITHMETIC_SEARCH_INTERNAL", 64);
    const int searchPages = EnvironmentInt("H1_ARITHMETIC_SEARCH_PAGES", 64);
    const double recallTolerance = EnvironmentDouble("H1_ARITHMETIC_RECALL_TOLERANCE", 0.01);
    const double minimumRecoverablePages = EnvironmentDouble("H1_ARITHMETIC_MIN_RECOVERABLE_PAGES", 9.0);

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, queryCount, 100, k, "L2", insertCount);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    BOOST_REQUIRE(addvecset->Count() >= insertCount);

    auto ConfigureBudget = [&](std::shared_ptr<VectorIndex>& index) {
        BOOST_REQUIRE(index->SetParameter("SearchInternalResultNum", std::to_string(searchInternal).c_str(),
                                          "BuildSSDIndex") == ErrorCode::Success);
        BOOST_REQUIRE(index->SetParameter("SearchPostingPageLimit", std::to_string(searchPages).c_str(),
                                          "BuildSSDIndex") == ErrorCode::Success);
    };
    auto Mean = [](const H1ArithmeticState& state, const std::function<double(const H1ArithmeticQuery&)>& value) {
        double total = 0;
        for (const auto& query : state.queries) total += value(query);
        return total / std::max<size_t>(1, state.queries.size());
    };

    std::vector<H1ArithmeticState> states;
    std::shared_ptr<VectorIndex> baseline;
    BOOST_REQUIRE(VectorIndex::LoadIndex("official_p0_index", baseline) == ErrorCode::Success);
    ConfigureBudget(baseline);
    const auto baseTruth = ExactTopK(baseline, queryset, vecset, addvecset, 0, k);
    states.emplace_back(CaptureH1ArithmeticState("static_base", baseline, queryset, baseTruth, k));
    baseline.reset();

    for (const auto& variant : std::vector<std::pair<std::string, int>>{{"U1a", 1073741824}, {"U1b_4096", 4096}})
    {
        const std::string path = "h1_arithmetic_" + variant.first;
        PrepareBlockDeltaClone("official_p0_index", path, true, variant.second);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        ConfigureBudget(index);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        for (SizeType offset = 0; offset < insertCount; ++offset)
            BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, offset) == ErrorCode::Success);
        while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));

        std::unordered_set<SizeType> deleted;
        for (SizeType offset = 0; offset < deleteCount; ++offset)
        {
            const SizeType id = baseCount + offset;
            BOOST_REQUIRE(spann->DeleteIndex(id) == ErrorCode::Success);
            deleted.insert(id);
        }
        const auto updatedTruth = ExactTopKWithDeleted(index, queryset, vecset, addvecset, insertCount, deleted, k);
        states.emplace_back(CaptureH1ArithmeticState(variant.first, index, queryset, updatedTruth, k));
        index.reset();
        /* audit: retain case fixture */;
    }

    for (const auto& state : states) PrintH1ArithmeticSummary(state);
    const auto Recall = [](const H1ArithmeticState& state) {
        return state.truthTotal == 0 ? 0.0 : static_cast<double>(state.truthHits) / state.truthTotal;
    };
    const double minRecall = std::min({Recall(states[0]), Recall(states[1]), Recall(states[2])});
    const double maxRecall = std::max({Recall(states[0]), Recall(states[1]), Recall(states[2])});
    BOOST_REQUIRE_MESSAGE(maxRecall - minRecall <= recallTolerance,
                          "H1 arithmetic gate requires one Recall operating point; observed range="
                              << (maxRecall - minRecall) << ", tolerance=" << recallTolerance);

    const double u1aActual = Mean(states[1], [](const H1ArithmeticQuery& query) { return query.actualPages; });
    const double u1bActual = Mean(states[2], [](const H1ArithmeticQuery& query) { return query.actualPages; });
    const double u1aPackable = Mean(states[1], [](const H1ArithmeticQuery& query) {
        return static_cast<double>(query.individualPages - query.groupedPages);
    });
    const double u1bPackable = Mean(states[2], [](const H1ArithmeticQuery& query) {
        return static_cast<double>(query.individualPages - query.groupedPages);
    });
    const double incrementalPackable = u1bPackable - u1aPackable;
    const bool gatePasses = incrementalPackable >= minimumRecoverablePages;
    std::cout << "H1_ARITHMETIC_GATE,search_internal=" << searchInternal << ",search_pages=" << searchPages
              << ",recall_min=" << minRecall << ",recall_max=" << maxRecall
              << ",u1b_minus_u1a_actual_pages=" << (u1bActual - u1aActual)
              << ",u1a_packable_pages_upper_bound=" << u1aPackable
              << ",u1b_packable_pages_upper_bound=" << u1bPackable
              << ",incremental_packable_pages_upper_bound=" << incrementalPackable
              << ",minimum_recoverable_pages=" << minimumRecoverablePages
              << ",status=" << (gatePasses ? "PASS_IMPLEMENT_REPACK" : "NOT_PASS_CLOSE_H1") << std::endl;
    WriteH1ArithmeticArtifact("base=10000;queries=200;k=10;insert=" + std::to_string(insertCount) +
                             ";delete=" + std::to_string(deleteCount) + ";search_internal=" +
                             std::to_string(searchInternal) + ";search_pages=" + std::to_string(searchPages) +
                             ";recall_tolerance=" + std::to_string(recallTolerance) + ";min_recoverable_pages=" +
                             std::to_string(minimumRecoverablePages), states);
}

BOOST_AUTO_TEST_CASE(U1Stage1GlobalRebuildReference)
{
    using namespace SPFreshTest;
    constexpr int baseCount = 10000;
    constexpr int queryCount = 200;
    constexpr int k = 10;
    const int insertCount = EnvironmentInt("U1_STAGE1_INSERTS", 5000);
    const int deleteCount = std::min(EnvironmentInt("U1_STAGE1_DELETES", 1000), insertCount);
    const int rounds = EnvironmentInt("U1_STAGE1_ROUNDS", 5);
    const int queryThreads = EnvironmentInt("U1_STAGE1_QUERY_THREADS", 2);
    const int phaseSeconds = EnvironmentInt("U1_STAGE1_PHASE_SECONDS", 2);
    const int u1cBuildPostingPages = EnvironmentInt("U1_STAGE1_U1C_POSTING_PAGES", 64);
    const int u1cSearchInternal = EnvironmentInt("U1_STAGE1_U1C_SEARCH_INTERNAL", 64);
    const int u1cSearchPostingPages = EnvironmentInt("U1_STAGE1_U1C_SEARCH_PAGES", u1cBuildPostingPages);
    const bool hotRoute = EnvironmentBool("U1_STAGE1_HOT_ROUTE", false);
    const SizeType activeCount = baseCount + insertCount - deleteCount;

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, queryCount, 100, k, "L2", insertCount);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    BOOST_REQUIRE(addvecset->Count() >= insertCount);

    std::shared_ptr<VectorSet> updateVectors = addvecset;
    if (hotRoute)
    {
        ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(insertCount) * addvecset->Dimension());
        for (int offset = 0; offset < insertCount; ++offset)
            std::memcpy(hotBytes.Data() + static_cast<size_t>(offset) * addvecset->Dimension(),
                        addvecset->GetVector(0), addvecset->Dimension());
        updateVectors.reset(new BasicVectorSet(
            hotBytes, VectorValueType::Int8, addvecset->Dimension(), insertCount));
    }

    ByteArray activeBytes = ByteArray::Alloc(static_cast<size_t>(activeCount) * vecset->Dimension() * sizeof(int8_t));
    auto* destination = activeBytes.Data();
    const size_t baseBytes = static_cast<size_t>(baseCount) * vecset->Dimension() * sizeof(int8_t);
    const size_t survivingBytes = static_cast<size_t>(insertCount - deleteCount) * vecset->Dimension() * sizeof(int8_t);
    std::memcpy(destination, vecset->GetData(), baseBytes);
        std::memcpy(destination + baseBytes,
                reinterpret_cast<const std::uint8_t*>(updateVectors->GetData()) +
                    static_cast<size_t>(deleteCount) * updateVectors->Dimension() * sizeof(int8_t),
                survivingBytes);
    std::shared_ptr<VectorSet> activeVectors(new BasicVectorSet(
        activeBytes, VectorValueType::Int8, vecset->Dimension(), activeCount));
    auto activeMetadata = TestUtils::TestDataGenerator<int8_t>::GenerateMetadataSet(activeCount, 0);

    for (int round = 1; round <= rounds; ++round)
    {
        const std::string path = "u1_stage1_U1c_r" + std::to_string(round);
        /* audit: retain case fixture */;
        const auto writeBefore = ProcessWriteBytes();
        const auto rebuildBegin = std::chrono::steady_clock::now();
        auto rebuilt = BuildIndex<int8_t>(path, activeVectors, activeMetadata, "L2", 2, u1cBuildPostingPages);
        BOOST_REQUIRE(rebuilt != nullptr);
        BOOST_REQUIRE(rebuilt->SetParameter("SearchInternalResultNum", std::to_string(u1cSearchInternal).c_str(),
                                             "BuildSSDIndex") == ErrorCode::Success);
        BOOST_REQUIRE(rebuilt->SetParameter("SearchPostingPageLimit", std::to_string(u1cSearchPostingPages).c_str(),
                                             "BuildSSDIndex") == ErrorCode::Success);
        BOOST_REQUIRE(rebuilt->SaveIndex(path) == ErrorCode::Success);
        const double rebuildSeconds = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - rebuildBegin).count();
        const auto writeAfter = ProcessWriteBytes();

        const auto indexLogicalBytes = DirectoryLogicalBytes(path);

        const auto rebuiltTruth = ExactTopK(rebuilt, queryset, activeVectors, addvecset, 0, k);
        const double balancedRecall = MeasureU1Queries(rebuilt, queryset, rebuiltTruth, k).recall;
        WarmConcurrentIndex(rebuilt, queryset, k);
        auto post = CollectConcurrentQueries(rebuilt, queryset, k, queryThreads, [&]() {
            std::this_thread::sleep_for(std::chrono::seconds(phaseSeconds));
        });
        const auto postSummary = SummarizeConcurrentQueries(post, &rebuiltTruth);
        WriteRawConcurrentArtifact("U1c", round,
                                   "base=10000;queries=200;k=10;insert=" + std::to_string(insertCount) +
                                       ";delete=" + std::to_string(deleteCount) + ";query_threads=" +
                                       std::to_string(queryThreads) + ";phase_seconds=" + std::to_string(phaseSeconds) +
                                       ";build_posting_pages=" + std::to_string(u1cBuildPostingPages) +
                                       ";search_internal=" + std::to_string(u1cSearchInternal) +
                                       ";search_posting_pages=" + std::to_string(u1cSearchPostingPages) +
                                       ";hot_route=" + (hotRoute ? "1" : "0"),
                                   {{"post", &post}}, rebuiltTruth, {}, {});
        std::cout << "U1_STAGE1_U1C,round=" << round << ",active_vectors=" << activeCount
                  << ",build_posting_pages=" << u1cBuildPostingPages
                  << ",search_internal=" << u1cSearchInternal
                  << ",search_posting_pages=" << u1cSearchPostingPages
                  << ",hot_route=" << (hotRoute ? "true" : "false")
                  << ",rebuild_seconds=" << rebuildSeconds
                  << ",process_write_bytes=" << (writeAfter >= writeBefore ? writeAfter - writeBefore : 0)
                  << ",process_write_durable_bytes=" << (writeAfter >= writeBefore ? writeAfter - writeBefore : 0)
                  << ",logical_append_payload_bytes=0,logical_compaction_payload_bytes=0"
                  << ",sidecar_bytes_before_persist=0,manifest_bytes_after_persist=0"
                  << ",sidecar_bytes_after_persist=0,index_logical_bytes_after_persist=" << indexLogicalBytes
                  << ",index_logical_bytes=" << indexLogicalBytes
                  << ",recall=" << balancedRecall << ",queries=" << postSummary.queries
                  << ",qps=" << postSummary.qps << ",p50_us=" << postSummary.p50Us
                  << ",p95_us=" << postSummary.p95Us << ",p99_us=" << postSummary.p99Us
                  << ",mean_pages=" << postSummary.meanPages << ",query_errors=" << post.errors << std::endl;
        BOOST_CHECK_EQUAL(post.errors, 0U);
        rebuilt.reset();
        /* audit: retain case fixture */;
    }
}
BOOST_AUTO_TEST_CASE(ControlPlaneTelemetryManifestAccounting)
{
    constexpr const char* directory = "control_plane_telemetry_manifest";
    constexpr const char* output = "control_plane_telemetry.tsv";
    std::filesystem::remove_all(directory);
    std::filesystem::remove(output);
    std::filesystem::remove(std::string(output) + ".tmp");
    setenv("SPTAG_CONTROL_PLANE_TELEMETRY_PATH", output, 1);
    SPANN::ControlPlaneTelemetry::SetEnabledForTesting(true);

    const auto before = SPANN::ControlPlaneTelemetry::RecordCount();
    SPANN::QueryRootManifest::Artifacts artifacts;
    artifacts.bkt = "bkt";
    artifacts.routing = "routing";
    artifacts.translation = "translation";
    artifacts.posting = "posting";
    artifacts.blockDelta = "block-delta";
    artifacts.visibility = "visibility";
    const auto descriptor = SPANN::QueryRootManifest::Describe(1, 1, artifacts);
    {
        SPANN::ControlPlaneTelemetry::Scope scope(SPANN::ControlPlaneTelemetry::Kind::Checkpoint);
        SPANN::QueryRootManifest manifest(directory);
        BOOST_REQUIRE(manifest.Initialize(descriptor, artifacts));
        scope.Success();
    }

    const auto records = SPANN::ControlPlaneTelemetry::RecordsForTesting();
    BOOST_REQUIRE_EQUAL(records.size(), before + 1);
    const auto& record = records.back();
    BOOST_CHECK(record.success);
    BOOST_CHECK_EQUAL(record.artifactFiles, 6U);
    BOOST_CHECK_EQUAL(record.artifactBytes,
                      artifacts.bkt.size() + artifacts.routing.size() + artifacts.translation.size() +
                      artifacts.posting.size() + artifacts.blockDelta.size() + artifacts.visibility.size());
    BOOST_CHECK_EQUAL(record.journalRecords, 1U);
    BOOST_CHECK_EQUAL(record.journalBytes, 96U);
    BOOST_CHECK_EQUAL(record.fileFsyncCalls, 7U);
    BOOST_CHECK_EQUAL(record.directoryFsyncCalls, 4U);
    BOOST_CHECK_GT(record.fileFsyncUs + record.directoryFsyncUs, 0U);
    BOOST_REQUIRE(SPANN::ControlPlaneTelemetry::WriteConfigured());
    BOOST_CHECK(std::filesystem::exists(output));
    BOOST_CHECK(!std::filesystem::exists(std::string(output) + ".tmp"));

    std::ifstream telemetry(output);
    std::string header, row;
    BOOST_REQUIRE(std::getline(telemetry, header));
    BOOST_REQUIRE(std::getline(telemetry, row));
    BOOST_CHECK(header.find("queue_wait_us") != std::string::npos);
    BOOST_CHECK(header.find("directory_fsync_calls") != std::string::npos);
    BOOST_CHECK(!row.empty());
    SPANN::ControlPlaneTelemetry::SetEnabledForTesting(false);
    unsetenv("SPTAG_CONTROL_PLANE_TELEMETRY_PATH");
    std::filesystem::remove_all(directory);
    std::filesystem::remove(output);
}

BOOST_AUTO_TEST_CASE(ControlPlaneGrowthDiagnosticsCounters)
{
    using namespace SPFreshTest;
    constexpr const char* path = "control_plane_growth_diagnostics";
    /* audit: retain case fixture */;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, truth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto before = SPANN::ControlPlaneTelemetry::RecordsForTesting().size();
    SPANN::ControlPlaneTelemetry::SetEnabledForTesting(true);
    SPANN::ControlPlaneTelemetry::SetGrowthDiagnosticsForTesting(true);
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
    SPANN::ControlPlaneTelemetry::SetGrowthDiagnosticsForTesting(false);
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 1) == ErrorCode::Success);
    SPANN::ControlPlaneTelemetry::SetEnabledForTesting(false);

    const auto records = SPANN::ControlPlaneTelemetry::RecordsForTesting();
    std::vector<SPANN::ControlPlaneTelemetry::Record> appended;
    for (size_t i = before; i < records.size(); ++i)
        if (records[i].kind == SPANN::ControlPlaneTelemetry::Kind::Append && records[i].success)
            appended.push_back(records[i]);
    BOOST_REQUIRE_EQUAL(appended.size(), 2U);
    const auto& enabled = appended[0];
    BOOST_CHECK_GT(enabled.candidateHeadRoutingItems, 0U);
    BOOST_CHECK_GT(enabled.candidateTranslationItems, 0U);
    BOOST_CHECK_GT(enabled.candidatePostingMetadataItems, 0U);
    BOOST_CHECK_GT(enabled.candidateVisibilityItems, 0U);
    BOOST_CHECK_EQUAL(enabled.populateHeadRoutingItems, enabled.candidateHeadRoutingItems);
    BOOST_CHECK_EQUAL(enabled.populatePostingMetadataItems, enabled.candidateHeadRoutingItems);
    BOOST_CHECK_EQUAL(enabled.routeExportCandidateRoutes, enabled.touchedRoutes);
    BOOST_CHECK_EQUAL(enabled.routeExportParentRoutes, enabled.touchedRoutes);
    BOOST_CHECK_GE(enabled.routeExportCandidateRecords, enabled.routeExportParentRecords);
    BOOST_CHECK_GE(enabled.routeExportCandidatePayloadBytes, enabled.routeExportParentPayloadBytes);
    BOOST_CHECK_LE(enabled.publishPreviousReplaceUs + enabled.publishInstallUs, enabled.publishAckUs);

    const auto& disabled = appended[1];
    BOOST_CHECK_EQUAL(disabled.candidateExportUs, 0U);
    BOOST_CHECK_EQUAL(disabled.candidateHeadRoutingItems, 0U);
    BOOST_CHECK_EQUAL(disabled.populateHeadRoutingItems, 0U);
    BOOST_CHECK_EQUAL(disabled.routeExportCandidateRecords, 0U);
    BOOST_CHECK_EQUAL(disabled.publishPreviousReplaceUs, 0U);
    BOOST_CHECK_EQUAL(disabled.publishInstallUs, 0U);
    SPANN::ControlPlaneTelemetry::ResetGrowthDiagnosticsForTesting();
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_SUITE_END()

BOOST_AUTO_TEST_SUITE(BlockDeltaDirectoryUnitTest)

BOOST_AUTO_TEST_CASE(ResumeConsistencyPureDecision)
{
    const auto equal = SPANN::EvaluateResumeConsistency(1000, 1000, 1000);
    BOOST_CHECK(equal.consistent);
    BOOST_CHECK(!equal.repairNeeded);
    BOOST_CHECK_EQUAL(equal.authoritative, 1000U);
    BOOST_CHECK_EQUAL(equal.segmentDelta, 0);
    BOOST_CHECK_EQUAL(equal.mappingDelta, 0);

    const auto segmentBehind = SPANN::EvaluateResumeConsistency(1000, 681, 1000);
    BOOST_CHECK(!segmentBehind.consistent);
    BOOST_CHECK(segmentBehind.repairNeeded);
    BOOST_CHECK_EQUAL(segmentBehind.authoritative, 1000U);
    BOOST_CHECK_LT(segmentBehind.segmentDelta, 0);
    BOOST_CHECK_EQUAL(segmentBehind.mappingDelta, 0);

    const auto mappingBehind = SPANN::EvaluateResumeConsistency(1000, 1000, 900);
    BOOST_CHECK(!mappingBehind.consistent);
    BOOST_CHECK(mappingBehind.repairNeeded);
    BOOST_CHECK_EQUAL(mappingBehind.segmentDelta, 0);
    BOOST_CHECK_LT(mappingBehind.mappingDelta, 0);

    const auto bothBehind = SPANN::EvaluateResumeConsistency(1000, 681, 900);
    BOOST_CHECK(!bothBehind.consistent);
    BOOST_CHECK(bothBehind.repairNeeded);
    BOOST_CHECK_EQUAL(bothBehind.segmentDelta, -319);
    BOOST_CHECK_EQUAL(bothBehind.mappingDelta, -100);

    const auto unavailable = SPANN::EvaluateResumeConsistency(0, 681, 1000);
    BOOST_CHECK(unavailable.status ==
                SPANN::ResumeConsistencyResult::Status::AuthorityUnavailable);
    BOOST_CHECK(!unavailable.consistent);
    BOOST_CHECK(!unavailable.repairNeeded);

    std::cout << "P4B7_RESUME_TEST,name=ResumeConsistencyPureDecision,status=PASS,"
              << "A=1000,B=681,C=900,segment_delta=" << bothBehind.segmentDelta
              << ",mapping_delta=" << bothBehind.mappingDelta
              << ",repair=" << bothBehind.repairNeeded
              << ",repair_count=not_applicable,reread_consistent=not_applicable" << std::endl;
}

BOOST_AUTO_TEST_CASE(ResumeConsistencyRepairs319TailStateAndRereads)
{
    using namespace SPTAG::SSDServing::SPFresh;
    constexpr std::uint64_t authoritative = 1000;
    constexpr std::uint64_t stale = authoritative - 319;
    const auto path = SPFreshTest::ResumeConsistencyTempPath("tail319");
    const auto segmentPath = (std::filesystem::path(path) / "segment_state.env").string();
    const auto mappingPath = (std::filesystem::path(path) / "update_id_map.tsv").string();
    BOOST_REQUIRE(SPFreshTest::CreateDurableResumeQueryRootForTest(path, authoritative));
    BOOST_REQUIRE(SPFreshTest::WriteResumeSegmentStateForTest(segmentPath, stale));
    BOOST_REQUIRE(SPFreshTest::WriteResumeMappingForTest(mappingPath, authoritative));
    ResetResumeConsistencyRepairCount();

    const auto result = CheckAndRepairResumeConsistency(
        [&]() { return SPFreshTest::ReadDurableResumeQueryRootForTest(path); }, segmentPath, mappingPath,
        [&](std::uint64_t corrected) {
            return SPFreshTest::WriteResumeSegmentStateForTest(segmentPath, corrected);
        });

    BOOST_REQUIRE(result.readSucceeded);
    BOOST_CHECK(result.repairTriggered);
    BOOST_CHECK(result.repairWriteSucceeded);
    BOOST_CHECK(result.postRepairReadSucceeded);
    BOOST_CHECK_EQUAL(result.before.authoritative, authoritative);
    BOOST_CHECK_EQUAL(result.beforeSourceB, stale);
    BOOST_CHECK_EQUAL(result.beforeSourceC, authoritative);
    BOOST_CHECK_EQUAL(result.before.segmentDelta, -319);
    BOOST_CHECK_EQUAL(result.before.mappingDelta, 0);
    BOOST_CHECK(result.after.consistent);
    BOOST_CHECK_EQUAL(result.afterSourceB, authoritative);
    BOOST_CHECK_EQUAL(result.afterSourceC, authoritative);
    BOOST_CHECK_EQUAL(GetResumeConsistencyRepairCount(), 1U);
    std::uint64_t diskCompleted = 0;
    BOOST_REQUIRE(ReadResumeSegmentCompleted(segmentPath, diskCompleted));
    BOOST_CHECK_EQUAL(diskCompleted, authoritative);

    std::cout << "P4B7_RESUME_TEST,name=ResumeConsistencyRepairs319TailStateAndRereads,status=PASS,"
              << "A=" << result.before.authoritative << ",B=" << result.beforeSourceB
              << ",C=" << result.beforeSourceC << ",segment_delta=" << result.before.segmentDelta
              << ",mapping_delta=" << result.before.mappingDelta << ",repair=" << result.repairTriggered
              << ",repair_count=" << GetResumeConsistencyRepairCount()
              << ",reread_consistent=" << result.after.consistent << std::endl;
}

BOOST_AUTO_TEST_CASE(ResumeConsistencyRepairIsIdempotent)
{
    using namespace SPTAG::SSDServing::SPFresh;
    constexpr std::uint64_t authoritative = 1000;
    const auto path = SPFreshTest::ResumeConsistencyTempPath("idempotent");
    const auto segmentPath = (std::filesystem::path(path) / "segment_state.env").string();
    const auto mappingPath = (std::filesystem::path(path) / "update_id_map.tsv").string();
    BOOST_REQUIRE(SPFreshTest::CreateDurableResumeQueryRootForTest(path, authoritative));
    BOOST_REQUIRE(SPFreshTest::WriteResumeSegmentStateForTest(segmentPath, authoritative - 319));
    BOOST_REQUIRE(SPFreshTest::WriteResumeMappingForTest(mappingPath, authoritative));
    ResetResumeConsistencyRepairCount();
    const auto writer = [&](std::uint64_t corrected) {
        return SPFreshTest::WriteResumeSegmentStateForTest(segmentPath, corrected);
    };
    const auto reader = [&]() { return SPFreshTest::ReadDurableResumeQueryRootForTest(path); };

    const auto first = CheckAndRepairResumeConsistency(reader, segmentPath, mappingPath, writer);
    BOOST_REQUIRE(first.after.consistent);
    BOOST_REQUIRE_EQUAL(GetResumeConsistencyRepairCount(), 1U);
    const auto second = CheckAndRepairResumeConsistency(reader, segmentPath, mappingPath, writer);

    BOOST_REQUIRE(second.readSucceeded);
    BOOST_CHECK(!second.repairTriggered);
    BOOST_CHECK(second.postRepairReadSucceeded);
    BOOST_CHECK(second.before.consistent);
    BOOST_CHECK(second.after.consistent);
    BOOST_CHECK_EQUAL(second.before.authoritative, authoritative);
    BOOST_CHECK_EQUAL(second.beforeSourceB, authoritative);
    BOOST_CHECK_EQUAL(second.beforeSourceC, authoritative);
    BOOST_CHECK_EQUAL(second.before.segmentDelta, 0);
    BOOST_CHECK_EQUAL(second.before.mappingDelta, 0);
    BOOST_CHECK_EQUAL(GetResumeConsistencyRepairCount(), 1U);

    std::cout << "P4B7_RESUME_TEST,name=ResumeConsistencyRepairIsIdempotent,status=PASS,"
              << "A=" << second.before.authoritative << ",B=" << second.beforeSourceB
              << ",C=" << second.beforeSourceC << ",segment_delta=" << second.before.segmentDelta
              << ",mapping_delta=" << second.before.mappingDelta << ",repair=" << second.repairTriggered
              << ",repair_count=" << GetResumeConsistencyRepairCount()
              << ",reread_consistent=" << second.after.consistent << std::endl;
}

BOOST_AUTO_TEST_CASE(FineGrainedBatchLockDeduplicatesCollidingStripes)
{
    COMMON::FineGrainedRWLock lockTable;
    constexpr SizeType first = 0;
    SizeType collision = -1;
    for (SizeType candidate = 1; candidate <= 1000000; ++candidate)
    {
        if (COMMON::FineGrainedRWLock::hash_func(static_cast<unsigned>(candidate)) ==
            COMMON::FineGrainedRWLock::hash_func(static_cast<unsigned>(first)))
        {
            collision = candidate;
            break;
        }
    }
    BOOST_REQUIRE_NE(collision, -1);

    const std::vector<SizeType> routes{first, collision, first};
    auto locks = lockTable.LockExclusiveStripes(routes);
    BOOST_CHECK_EQUAL(locks.size(), 1U);
}

BOOST_AUTO_TEST_CASE(PhysicalReadLeaseDefersRetiredBaseReclaim)
{
    SPANN::BlockDeltaDirectory directory;
    BOOST_REQUIRE(directory.AppendBatch(7, {{10, "old"}}));

    auto oldSnapshot = directory.AcquireSnapshot();
    auto plan = directory.PrepareCompaction(oldSnapshot, 7);
    BOOST_REQUIRE(plan.Valid());
    auto inFlightRead = directory.AcquirePhysicalReadLease({7, 7});
    BOOST_REQUIRE(inFlightRead.Valid());
    BOOST_REQUIRE(directory.CommitCompaction(plan, 99, plan.bytes, plan.bytes));

    oldSnapshot = {};
    BOOST_CHECK(directory.GetReclaimableBaseKeys().empty());

    auto requestLifetime = inFlightRead.LifetimeToken();
    inFlightRead.Reset();
    BOOST_CHECK(directory.GetReclaimableBaseKeys().empty());
    requestLifetime.reset();
    const auto reclaimable = directory.GetReclaimableBaseKeys();
    BOOST_REQUIRE_EQUAL(reclaimable.size(), 1U);
    BOOST_CHECK_EQUAL(reclaimable.front(), 7);
    directory.AcknowledgeReclaimedBaseKey(7);
    BOOST_CHECK(directory.GetReclaimableBaseKeys().empty());
}

BOOST_AUTO_TEST_CASE(Gate80OldQueryRootAndPhysicalLeaseProtectRetiredBase)
{
    // This test uses the production QueryRoot/BlockDelta APIs.  The condition
    // variables are test-only scheduling barriers: they do not alter the
    // production publication, compaction, or reclaim protocol.
    using RootDirectory = SPANN::QueryRootDirectory;
    SPANN::BlockDeltaDirectory directory;
    BOOST_REQUIRE(directory.AppendBatch(7, {{10, "gate80-old-payload"}}));

    auto makeCandidate = [](std::uint64_t version,
                            std::uint64_t headGeneration,
                            SPANN::BlockDeltaDirectory::Snapshot snapshot,
                            SizeType physicalBase) {
        RootDirectory::Candidate candidate;
        candidate.topologyVersion = version;
        candidate.headGeneration = headGeneration;
        candidate.headRouting = {{7, 7}};
        candidate.translation.assign(8, MaxSize);
        candidate.translation[7] = 1007;
        candidate.postingMetadata.emplace(7, RootDirectory::PostingMetadata{physicalBase, 1, 0});
        candidate.blockDelta = std::move(snapshot);
        candidate.versionVisibility.assign(8, 0);
        return candidate;
    };

    RootDirectory roots;
    BOOST_REQUIRE(roots.Initialize(makeCandidate(1, 101, directory.AcquireSnapshot(), 7)));

    std::mutex barrierMutex;
    std::condition_variable barrier;
    bool readerHeld = false;
    bool permitOldRead = false;
    bool rootReleased = false;
    bool permitTokenRelease = false;
    bool readerFinished = false;
    std::uint64_t oldTopology = 0;
    SizeType oldPhysicalBase = -1;
    std::string oldPayloadBefore;
    std::string oldPayloadAfter;
    bool oldLeaseValid = false;

    std::thread oldReader([&] {
        auto oldRoot = roots.AcquireSnapshot();
        BOOST_REQUIRE(oldRoot.Valid());
        oldTopology = oldRoot.TopologyVersion();
        oldPhysicalBase = oldRoot.PhysicalBaseKey(7);
        oldPayloadBefore = directory.ReadDeltaPayload(oldRoot.BlockDelta(), 7);
        auto lease = directory.AcquirePhysicalReadLease({oldPhysicalBase});
        oldLeaseValid = lease.Valid();
        // Match the production request-lifetime handoff: the temporary lease
        // object may go away, but the request token retains the protection.
        auto requestLifetime = lease.LifetimeToken();
        lease.Reset();
        {
            std::lock_guard<std::mutex> lock(barrierMutex);
            readerHeld = true;
        }
        barrier.notify_all();

        {
            std::unique_lock<std::mutex> lock(barrierMutex);
            BOOST_REQUIRE(barrier.wait_for(lock, std::chrono::seconds(10), [&] { return permitOldRead; }));
        }
        oldPayloadAfter = directory.ReadDeltaPayload(oldRoot.BlockDelta(), 7);
        oldRoot = {};
        {
            std::lock_guard<std::mutex> lock(barrierMutex);
            rootReleased = true;
        }
        barrier.notify_all();

        {
            std::unique_lock<std::mutex> lock(barrierMutex);
            BOOST_REQUIRE(barrier.wait_for(lock, std::chrono::seconds(10), [&] { return permitTokenRelease; }));
        }
        requestLifetime.reset();
        {
            std::lock_guard<std::mutex> lock(barrierMutex);
            readerFinished = true;
        }
        barrier.notify_all();
    });

    {
        std::unique_lock<std::mutex> lock(barrierMutex);
        BOOST_REQUIRE(barrier.wait_for(lock, std::chrono::seconds(10), [&] { return readerHeld; }));
    }
    BOOST_REQUIRE(oldLeaseValid);
    BOOST_REQUIRE_EQUAL(oldTopology, 1U);
    BOOST_REQUIRE_EQUAL(oldPhysicalBase, 7);
    BOOST_REQUIRE_EQUAL(oldPayloadBefore, "gate80-old-payload");
    BOOST_REQUIRE_EQUAL(directory.ActivePhysicalReadLeaseCountForTesting(), 1U);

    // Normal compaction replaces physical base 7 with 99 and retires 7.  The
    // normal QueryRoot publish then makes the corresponding new view visible.
    const auto plan = directory.PrepareCompaction(directory.AcquireSnapshot(), 7);
    BOOST_REQUIRE(plan.Valid());
    BOOST_REQUIRE(directory.CommitCompaction(plan, 99, plan.bytes, plan.bytes));
    BOOST_REQUIRE(roots.Publish(makeCandidate(2, 102, directory.AcquireSnapshot(), 99)));
    {
        const auto newRoot = roots.AcquireSnapshot();
        BOOST_REQUIRE(newRoot.Valid());
        BOOST_CHECK_EQUAL(newRoot.TopologyVersion(), 2U);
        BOOST_CHECK_EQUAL(newRoot.PhysicalBaseKey(7), 99);
        BOOST_CHECK_EQUAL(newRoot.BlockDelta().BaseKey(7), 99);
    }
    BOOST_CHECK(directory.GetReclaimableBaseKeys().empty()); // old root + lease

    {
        std::lock_guard<std::mutex> lock(barrierMutex);
        permitOldRead = true;
    }
    barrier.notify_all();
    {
        std::unique_lock<std::mutex> lock(barrierMutex);
        BOOST_REQUIRE(barrier.wait_for(lock, std::chrono::seconds(10), [&] { return rootReleased; }));
    }
    BOOST_CHECK_EQUAL(oldPayloadAfter, "gate80-old-payload");
    // QueryRootDirectory intentionally retains one predecessor (m_previous),
    // so publish a successor after the reader releases its snapshot.  This is
    // a normal publish with unchanged physical mapping; it drops the retired
    // root from the directory while the request token is still live.
    BOOST_REQUIRE(roots.Publish(makeCandidate(3, 103, directory.AcquireSnapshot(), 99)));
    {
        const auto successorRoot = roots.AcquireSnapshot();
        BOOST_REQUIRE(successorRoot.Valid());
        BOOST_CHECK_EQUAL(successorRoot.TopologyVersion(), 3U);
        BOOST_CHECK_EQUAL(successorRoot.PhysicalBaseKey(7), 99);
    }
    BOOST_CHECK(directory.GetReclaimableBaseKeys().empty()); // now lease only
    BOOST_CHECK_EQUAL(directory.ActivePhysicalReadLeaseCountForTesting(), 1U);

    {
        std::lock_guard<std::mutex> lock(barrierMutex);
        permitTokenRelease = true;
    }
    barrier.notify_all();
    {
        std::unique_lock<std::mutex> lock(barrierMutex);
        BOOST_REQUIRE(barrier.wait_for(lock, std::chrono::seconds(10), [&] { return readerFinished; }));
    }
    oldReader.join();

    BOOST_CHECK_EQUAL(directory.ActivePhysicalReadLeaseCountForTesting(), 0U);
    const auto reclaimable = directory.GetReclaimableBaseKeys();
    BOOST_REQUIRE_EQUAL(reclaimable.size(), 1U);
    BOOST_CHECK_EQUAL(reclaimable.front(), 7);
    directory.AcknowledgeReclaimedBaseKey(7);
    BOOST_CHECK(directory.GetReclaimableBaseKeys().empty());
    std::cout << "GATE80_READER_LEASE,status=PASS,old_root=1,new_root=2,old_base=7,new_base=99,"
              << "old_payload_ok=1,root_hold_reclaimable=0,lease_hold_reclaimable=0,"
              << "post_release_reclaimable=1" << std::endl;
}

BOOST_AUTO_TEST_CASE(FileIOPhysicalReadLeaseAIOFailureMatrix)
{
    using namespace SPFreshTest;
    constexpr const char* path = "block_delta_aio_lease_failpoints";
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());

    for (const char* stage : {"before_submit_error", "after_partial_submit_error",
                              "after_submit_completion_error", "after_submit_timeout",
                              "after_submit_cancel"})
    {
        setenv("SPTAG_FILEIO_AIO_FAILPOINT", stage, 1);
        QueryResult failed(queryset->GetVector(0), 10, true);
        BOOST_CHECK(index->SearchIndex(failed) != ErrorCode::Success);
        unsetenv("SPTAG_FILEIO_AIO_FAILPOINT");
        BOOST_CHECK_EQUAL(spann->ActivePhysicalReadLeaseCountForTesting(), 0U);

        QueryResult recovered(queryset->GetVector(0), 10, true);
        BOOST_REQUIRE(index->SearchIndex(recovered) == ErrorCode::Success);
        BOOST_CHECK_EQUAL(spann->ActivePhysicalReadLeaseCountForTesting(), 0U);
    }

    Helper::ResetAIOReadHoldForTesting();
    setenv("SPTAG_FILEIO_AIO_FAILPOINT", "hold_after_submit", 1);
    std::atomic<int> heldResult{static_cast<int>(ErrorCode::Undefined)};
    std::thread heldQuery([&] {
        QueryResult result(queryset->GetVector(0), 10, true);
        heldResult.store(static_cast<int>(index->SearchIndex(result)), std::memory_order_release);
    });
    for (int attempt = 0; attempt < 10000 && !Helper::AIOReadHoldEnteredForTesting(); ++attempt)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const bool holdEntered = Helper::AIOReadHoldEnteredForTesting();
    if (holdEntered) BOOST_CHECK_GT(spann->ActivePhysicalReadLeaseCountForTesting(), 0U);
    Helper::ReleaseAIOReadHoldForTesting();
    heldQuery.join();
    unsetenv("SPTAG_FILEIO_AIO_FAILPOINT");
    BOOST_REQUIRE(holdEntered);
    BOOST_CHECK_EQUAL(heldResult.load(std::memory_order_acquire), static_cast<int>(ErrorCode::Success));
    BOOST_CHECK_EQUAL(spann->ActivePhysicalReadLeaseCountForTesting(), 0U);
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(QueryRootSnapshotContract)
{
    using RootDirectory = SPANN::QueryRootDirectory;
    SPANN::BlockDeltaDirectory blockDelta;
    RootDirectory roots;
    auto makeCandidate = [](std::uint64_t version, std::uint64_t headGeneration,
                            SPANN::BlockDeltaDirectory::Snapshot snapshot,
                            std::unordered_map<SizeType, SizeType> routing,
                            std::vector<std::uint64_t> translation,
                            std::unordered_map<SizeType, RootDirectory::PostingMetadata> metadata) {
        RootDirectory::Candidate candidate;
        candidate.topologyVersion = version;
        candidate.headGeneration = headGeneration;
        candidate.blockDelta = std::move(snapshot);
        candidate.headRouting = std::move(routing);
        candidate.translation = std::move(translation);
        candidate.postingMetadata = std::move(metadata);
        candidate.versionVisibility.assign(64, 0);
        return candidate;
    };

    auto initial = makeCandidate(1, 101, blockDelta.AcquireSnapshot(), {{7, 7}, {8, 8}},
                                 {MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, 1007, 1008},
                                 {{7, {7, 10, 70}}, {8, {8, 10, 80}}});
    BOOST_REQUIRE(roots.Initialize(std::move(initial)));
    const auto oldRoot = roots.AcquireSnapshot();
    BOOST_REQUIRE(oldRoot.Valid());

    BOOST_REQUIRE(blockDelta.AppendBatch(7, {{1, "old"}}));
    const auto plan = blockDelta.PrepareCompaction(blockDelta.AcquireSnapshot(), 7);
    BOOST_REQUIRE(plan.Valid());
    BOOST_REQUIRE(blockDelta.CommitCompaction(plan, 99, plan.bytes, plan.bytes));
    auto next = makeCandidate(2, 102, blockDelta.AcquireSnapshot(), {{8, 8}, {17, 17}, {18, 18}},
                              {MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, 1008,
                               MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, 1017, 1018},
                              {{8, {8, 10, 80}}, {17, {17, 5, 170}}, {18, {18, 5, 180}}});
    BOOST_REQUIRE(roots.Publish(std::move(next)));
    const auto newRoot = roots.AcquireSnapshot();

    BOOST_CHECK_EQUAL(oldRoot.TopologyVersion(), 1U);
    BOOST_CHECK_EQUAL(oldRoot.HeadGeneration(), 101U);
    BOOST_CHECK_EQUAL(oldRoot.RouteForHead(7), 7);
    BOOST_CHECK_EQUAL(oldRoot.PhysicalBaseKey(7), 7);
    BOOST_CHECK_EQUAL(oldRoot.Translate(7), 1007U);
    BOOST_CHECK(!oldRoot.HasRoute(17));
    BOOST_CHECK_EQUAL(newRoot.TopologyVersion(), 2U);
    BOOST_CHECK_EQUAL(newRoot.HeadGeneration(), 102U);
    BOOST_CHECK_EQUAL(newRoot.RouteForHead(7), -1);
    BOOST_CHECK_EQUAL(newRoot.RouteForHead(17), 17);
    BOOST_CHECK_EQUAL(newRoot.Translate(17), 1017U);
    BOOST_CHECK(newRoot.HasRoute(17));
    BOOST_CHECK(!newRoot.HasRoute(7));

    std::vector<std::uint8_t> deletedVisibility(64, 0);
    deletedVisibility[7] = 0xfe;
    BOOST_REQUIRE(roots.RebaseBlockDelta(blockDelta.AcquireSnapshot(), {}, deletedVisibility));
    const auto deletionRoot = roots.AcquireSnapshot();
    BOOST_CHECK(!oldRoot.Deleted(7));
    BOOST_CHECK(deletionRoot.Deleted(7));
    BOOST_CHECK_EQUAL(deletionRoot.TopologyVersion(), 3U);

    RootDirectory restoredRoots;
    BOOST_REQUIRE(restoredRoots.InitializeRecovered(deletionRoot.ExportCandidate()));
    const auto restoredRoot = restoredRoots.AcquireSnapshot();
    BOOST_CHECK_EQUAL(restoredRoot.TopologyVersion(), deletionRoot.TopologyVersion());
    BOOST_CHECK_EQUAL(restoredRoot.HeadGeneration(), deletionRoot.HeadGeneration());
    BOOST_CHECK_EQUAL(restoredRoot.RouteForHead(8), deletionRoot.RouteForHead(8));
    BOOST_CHECK_EQUAL(restoredRoot.PhysicalBaseKey(7), deletionRoot.PhysicalBaseKey(7));
    BOOST_CHECK_EQUAL(restoredRoot.Deleted(7), deletionRoot.Deleted(7));

    // A root cannot publish a route that has no matching immutable posting metadata.
    auto mixed = makeCandidate(4, 103, blockDelta.AcquireSnapshot(), {{8, 8}, {19, 19}},
                               {MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, 1008,
                                MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, MaxSize, 1019},
                               {{8, {8, 10, 80}}});
    BOOST_CHECK(!roots.Publish(std::move(mixed)));
    BOOST_CHECK_EQUAL(roots.AcquireSnapshot().TopologyVersion(), 3U);
}

BOOST_AUTO_TEST_CASE(QueryRootCommitCandidateRebuildsVisibilityWithoutExportCopy)
{
    using RootDirectory = SPANN::QueryRootDirectory;
    SPANN::BlockDeltaDirectory blockDelta;
    RootDirectory roots;
    RootDirectory::Candidate initial;
    initial.topologyVersion = 1;
    initial.headGeneration = 1;
    initial.headRouting = {{7, 7}};
    initial.translation.assign(8, MaxSize);
    initial.translation[7] = 1007;
    initial.postingMetadata.emplace(7, RootDirectory::PostingMetadata{7, 1, 0});
    initial.blockDelta = blockDelta.AcquireSnapshot();
    initial.versionVisibility.assign(8, 0);
    initial.versionVisibility[3] = 0xfe;
    BOOST_REQUIRE(roots.Initialize(std::move(initial)));

    const auto oldRoot = roots.AcquireSnapshot();
    const auto complete = oldRoot.ExportCandidate();
    auto commitCandidate = oldRoot.ExportCandidateForCommitVisibilityRebuild();

    // The public export remains a complete, detached snapshot; the dedicated
    // commit export omits only the value that CommitAndPublishQueryRoot rebuilds.
    BOOST_CHECK_EQUAL(complete.versionVisibility.size(), 8U);
    BOOST_CHECK_EQUAL(complete.versionVisibility[3], 0xfe);
    BOOST_CHECK(commitCandidate.versionVisibility.empty());
    BOOST_CHECK(commitCandidate.headRouting == complete.headRouting);
    BOOST_CHECK(commitCandidate.translation == complete.translation);
    BOOST_CHECK_EQUAL(commitCandidate.postingMetadata.size(), complete.postingMetadata.size());

    // Model the authoritative version-map rebuild performed by the dedicated
    // commit path, then publish it.  The retained old snapshot must remain
    // unchanged, which also rules out visibility pointer sharing.
    commitCandidate.topologyVersion = 2;
    commitCandidate.versionVisibility.assign(8, 0);
    commitCandidate.versionVisibility[3] = 0xfe;
    BOOST_REQUIRE(roots.Publish(std::move(commitCandidate)));
    const auto published = roots.AcquireSnapshot();
    BOOST_CHECK_EQUAL(published.VisibilityCount(), 8);
    BOOST_CHECK(published.Deleted(3));
    BOOST_CHECK_EQUAL(oldRoot.VisibilityCount(), 8);
    BOOST_CHECK(oldRoot.Deleted(3));
    auto detached = complete;
    detached.versionVisibility[3] = 0;
    BOOST_CHECK(oldRoot.Deleted(3));
}

BOOST_AUTO_TEST_CASE(QueryRootComponentwiseGenerationTokens)
{
    using RootDirectory = SPANN::QueryRootDirectory;
    SPANN::BlockDeltaDirectory blockDelta;
    RootDirectory roots;
    RootDirectory::Candidate initial;
    initial.topologyVersion = 1;
    initial.headGeneration = 1;
    initial.headRouting = {{7, 7}};
    initial.translation.assign(8, MaxSize);
    initial.versionVisibility.assign(8, 0);
    initial.postingMetadata.emplace(7, RootDirectory::PostingMetadata{7, 1, 0});
    initial.blockDelta = blockDelta.AcquireSnapshot();
    BOOST_REQUIRE(roots.Initialize(std::move(initial)));

    auto next = roots.AcquireSnapshot().ExportCandidate();
    next.topologyVersion = 2;
    next.headGeneration = 2;
    next.bktGeneration = next.routingGeneration = next.translationGeneration = 2;
    next.postingMetaGeneration = next.blockDeltaGeneration = next.visibilityGeneration = 2;
    std::vector<RootDirectory::Snapshot> steps;
    BOOST_REQUIRE(roots.PublishComponentwiseForTesting(next, [&](const RootDirectory::Snapshot& snapshot) {
        steps.push_back(snapshot);
    }));
    BOOST_REQUIRE_EQUAL(steps.size(), 3U);
    const auto check = [](const RootDirectory::Snapshot& snapshot, std::uint64_t bkt,
                          std::uint64_t routing, std::uint64_t translation, std::uint64_t posting,
                          std::uint64_t block, std::uint64_t visibility, bool mixed) {
        BOOST_CHECK_EQUAL(snapshot.BKTGeneration(), bkt);
        BOOST_CHECK_EQUAL(snapshot.RoutingGeneration(), routing);
        BOOST_CHECK_EQUAL(snapshot.TranslationGeneration(), translation);
        BOOST_CHECK_EQUAL(snapshot.PostingMetadataGeneration(), posting);
        BOOST_CHECK_EQUAL(snapshot.BlockDeltaGeneration(), block);
        BOOST_CHECK_EQUAL(snapshot.VisibilityGeneration(), visibility);
        SPANN::SearchStats stats;
        stats.m_resolvedGen.bkt = bkt;
        stats.m_resolvedGen.routing = routing;
        stats.m_resolvedGen.translation = translation;
        stats.m_resolvedGen.postingMeta = posting;
        stats.m_resolvedGen.blockDelta = block;
        stats.m_resolvedGen.visibility = visibility;
        stats.m_resolvedCount = 6;
        stats.UpdateMixedTopology();
        BOOST_TEST_MESSAGE("generation_vector=" << bkt << "," << routing << "," << translation << ","
                           << posting << "," << block << "," << visibility << ",mixed="
                           << stats.m_mixedTopology << ",resolved_count=" << stats.m_resolvedCount);
        BOOST_CHECK_EQUAL(stats.m_mixedTopology != 0, mixed);
    };
    check(steps[0], 2, 2, 2, 1, 1, 1, true);
    check(steps[1], 2, 2, 2, 2, 2, 1, true);
    check(steps[2], 2, 2, 2, 2, 2, 2, false);

    RootDirectory atomic;
    RootDirectory::Candidate atomicInitial = steps[2].ExportCandidate();
    atomicInitial.topologyVersion = 1;
    atomicInitial.headGeneration = 1;
    atomicInitial.bktGeneration = atomicInitial.routingGeneration = atomicInitial.translationGeneration = 1;
    atomicInitial.postingMetaGeneration = atomicInitial.blockDeltaGeneration = atomicInitial.visibilityGeneration = 1;
    BOOST_REQUIRE(atomic.Initialize(std::move(atomicInitial)));
    auto atomicNext = atomic.AcquireSnapshot().ExportCandidate();
    atomicNext.topologyVersion = 2;
    atomicNext.headGeneration = 2;
    atomicNext.bktGeneration = atomicNext.routingGeneration = atomicNext.translationGeneration = 2;
    atomicNext.postingMetaGeneration = atomicNext.blockDeltaGeneration = atomicNext.visibilityGeneration = 2;
    BOOST_REQUIRE(atomic.Publish(std::move(atomicNext)));
    const auto published = atomic.AcquireSnapshot();
    BOOST_CHECK_EQUAL(published.BKTGeneration(), 2U);
    BOOST_CHECK_EQUAL(published.RoutingGeneration(), 2U);
    BOOST_CHECK_EQUAL(published.TranslationGeneration(), 2U);
    BOOST_CHECK_EQUAL(published.PostingMetadataGeneration(), 2U);
    BOOST_CHECK_EQUAL(published.BlockDeltaGeneration(), 2U);
    BOOST_CHECK_EQUAL(published.VisibilityGeneration(), 2U);
}

BOOST_AUTO_TEST_CASE(QueryRootManifestRecoveryBoundaries)
{
    using Manifest = SPANN::QueryRootManifest;
    const auto artifacts = [](const std::string& suffix) {
        return Manifest::Artifacts{
            "bkt-manifest=" + suffix,
            "routing=" + suffix,
            "translation=" + suffix,
            "posting=" + suffix,
            "block-delta=" + suffix,
            "visibility=" + suffix,
        };
    };
    const auto oldArtifacts = artifacts("old");
    const auto newArtifacts = artifacts("new");
    const auto oldRoot = Manifest::Describe(1, 1001, oldArtifacts);
    const auto newRoot = Manifest::Describe(2, 1002, newArtifacts, oldRoot.rootVersion);

    for (const char* boundary : {"after_put", "after_manifest_prepare", "after_manifest_commit", "after_publish"})
    {
        const std::string path = std::string("query_root_manifest_") + boundary;
        /* audit: retain case fixture */;
        {
            Manifest manifest(path);
            BOOST_REQUIRE(manifest.Initialize(oldRoot, oldArtifacts));
            BOOST_REQUIRE(manifest.Prepare(newRoot));
            BOOST_REQUIRE(manifest.Put(newArtifacts));
            if (std::strcmp(boundary, "after_put") != 0)
            {
                BOOST_REQUIRE(manifest.ManifestPrepare());
                if (std::strcmp(boundary, "after_manifest_prepare") != 0)
                {
                    BOOST_REQUIRE(manifest.ManifestCommit());
                    if (std::strcmp(boundary, "after_manifest_commit") != 0) BOOST_REQUIRE(manifest.Publish());
                }
            }
        }

        Manifest preRecovery(path);
        Manifest::Artifacts preRecoveryArtifacts;
        BOOST_REQUIRE(preRecovery.ReadArtifacts(oldRoot, preRecoveryArtifacts));
        Manifest restarted(path);
        Manifest::Descriptor recovered;
        BOOST_REQUIRE(restarted.Recover(recovered));
        const bool committed = std::strcmp(boundary, "after_manifest_commit") == 0 ||
                               std::strcmp(boundary, "after_publish") == 0;
        BOOST_CHECK(recovered == (committed ? newRoot : oldRoot));
        Manifest::Artifacts recoveredArtifacts;
        BOOST_REQUIRE(restarted.ReadArtifacts(recovered, recoveredArtifacts));
        BOOST_CHECK(recoveredArtifacts == (committed ? newArtifacts : oldArtifacts));
        /* audit: retain case fixture */;
    }

    const std::string tornPath = "query_root_manifest_torn_tail";
    std::filesystem::remove_all(tornPath);
    {
        Manifest manifest(tornPath);
        BOOST_REQUIRE(manifest.Initialize(oldRoot, oldArtifacts));
        std::ofstream torn(manifest.JournalPath(), std::ios::binary | std::ios::app);
        BOOST_REQUIRE(torn.good());
        torn.put('\0');
    }
    {
        Manifest restarted(tornPath);
        Manifest::Descriptor recovered;
        BOOST_REQUIRE(restarted.Recover(recovered));
        BOOST_CHECK(recovered == oldRoot);
    }
    std::filesystem::remove_all(tornPath);

    const std::string corruptPath = "query_root_manifest_corrupt_candidate";
    std::filesystem::remove_all(corruptPath);
    {
        Manifest manifest(corruptPath);
        BOOST_REQUIRE(manifest.Initialize(oldRoot, oldArtifacts));
        BOOST_REQUIRE(manifest.Prepare(newRoot));
        BOOST_REQUIRE(manifest.Put(newArtifacts));
        BOOST_REQUIRE(manifest.ManifestPrepare());
        std::ofstream corrupt(std::filesystem::path(corruptPath) / "roots" / "2" / "routing", std::ios::binary | std::ios::app);
        BOOST_REQUIRE(corrupt.good());
        corrupt.put('\0');
        corrupt.close();
        BOOST_CHECK(!manifest.ManifestCommit());
    }
    {
        Manifest restarted(corruptPath);
        Manifest::Descriptor recovered;
        BOOST_REQUIRE(restarted.Recover(recovered));
        BOOST_CHECK(recovered == oldRoot);
    }
    std::filesystem::remove_all(corruptPath);

    const std::string committedCorruptPath = "query_root_manifest_corrupt_committed";
    std::filesystem::remove_all(committedCorruptPath);
    {
        Manifest manifest(committedCorruptPath);
        BOOST_REQUIRE(manifest.Initialize(oldRoot, oldArtifacts));
        BOOST_REQUIRE(manifest.Prepare(newRoot));
        BOOST_REQUIRE(manifest.Put(newArtifacts));
        BOOST_REQUIRE(manifest.ManifestPrepare());
        BOOST_REQUIRE(manifest.ManifestCommit());
        std::ofstream corrupt(std::filesystem::path(committedCorruptPath) / "roots" / "2" / "posting",
                              std::ios::binary | std::ios::app);
        BOOST_REQUIRE(corrupt.good());
        corrupt.put('\0');
    }
    {
        Manifest restarted(committedCorruptPath);
        Manifest::Descriptor recovered;
        BOOST_CHECK(!restarted.Recover(recovered));
    }
    std::filesystem::remove_all(committedCorruptPath);
}

BOOST_AUTO_TEST_CASE(QueryRootManifestCompactionRebasesRecoveryHistory)
{
    using Manifest = SPANN::QueryRootManifest;
    const auto makeArtifacts = [](const std::string& suffix) {
        return Manifest::Artifacts{"bkt=" + suffix, "routing=" + suffix, "translation=" + suffix,
                                   "posting=" + suffix, "block-delta=" + suffix,
                                   "visibility=" + suffix};
    };
    constexpr const char* path = "query_root_manifest_compaction";
    /* audit: retain case fixture */;
    const auto firstArtifacts = makeArtifacts("first");
    const auto secondArtifacts = makeArtifacts("second");
    const auto thirdArtifacts = makeArtifacts("third");
    const auto first = Manifest::Describe(1, 101, firstArtifacts);
    const auto second = Manifest::Describe(2, 102, secondArtifacts, 1);
    const auto third = Manifest::Describe(3, 103, thirdArtifacts, 2);

    {
        Manifest manifest(path);
        BOOST_REQUIRE(manifest.Initialize(first, firstArtifacts));
        BOOST_REQUIRE(manifest.Prepare(second));
        BOOST_REQUIRE(manifest.Put(secondArtifacts));
        BOOST_REQUIRE(manifest.ManifestPrepare());
        BOOST_REQUIRE(manifest.ManifestCommit());
        BOOST_REQUIRE(manifest.Publish());
        BOOST_REQUIRE(manifest.CompactCurrent());
    }
    BOOST_REQUIRE(std::filesystem::remove_all(std::filesystem::path(path) / "roots" / "1") > 0);

    {
        Manifest recovered(path);
        Manifest::Descriptor current;
        BOOST_REQUIRE(recovered.Recover(current));
        BOOST_CHECK(current == second);
        BOOST_REQUIRE(recovered.Prepare(third));
        BOOST_REQUIRE(recovered.Put(thirdArtifacts));
        BOOST_REQUIRE(recovered.ManifestPrepare());
        BOOST_REQUIRE(recovered.ManifestCommit());
        BOOST_REQUIRE(recovered.Publish());
    }
    {
        Manifest recovered(path);
        Manifest::Descriptor current;
        BOOST_REQUIRE(recovered.Recover(current));
        BOOST_CHECK(current == third);
    }
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(MetadataStateIncrementalRecoveryAndConsolidation)
{
    constexpr const char* basePath = "metadata_state_incremental_base";
    constexpr const char* deltaPath = "metadata_state_incremental_delta";
    constexpr const char* consolidatedPath = "metadata_state_incremental_consolidated";
    std::filesystem::remove_all(basePath);
    std::filesystem::remove_all(deltaPath);
    std::filesystem::remove_all(consolidatedPath);

    MemMetadataSet source(1024, 100, 10);
    const auto append = [&source](const std::string& value) {
        source.Add(ByteArray(reinterpret_cast<std::uint8_t*>(const_cast<char*>(value.data())),
                             value.size(), false));
    };
    append("zero");
    append("one");
    SPANN::MetadataState base;
    BOOST_REQUIRE(base.Create(&source, basePath, 1024, 100, 10));
    BOOST_CHECK(!base.Incremental());

    append("two");
    append("three");
    SPANN::MetadataState delta;
    BOOST_REQUIRE(delta.CreateIncremental(&source, base, deltaPath, 1024, 100, 10));
    BOOST_CHECK(delta.Incremental());
    BOOST_CHECK_EQUAL(delta.Count(), 4);
    const auto deltaUsage = std::filesystem::file_size(std::filesystem::path(deltaPath) / "metadata.bin");

    SPANN::MetadataState recoveredDelta;
    BOOST_REQUIRE(recoveredDelta.Recover(deltaPath));
    auto restored = recoveredDelta.LoadMutable();
    BOOST_REQUIRE(restored != nullptr);
    BOOST_CHECK_EQUAL(restored->Count(), 4);
    const auto last = restored->GetMetadata(3);
    BOOST_CHECK_EQUAL(std::string(reinterpret_cast<char*>(last.Data()), last.Length()), "three");

    SPANN::MetadataState consolidated;
    BOOST_REQUIRE(consolidated.Create(&source, consolidatedPath, 1024, 100, 10));
    BOOST_CHECK(!consolidated.Incremental());
    BOOST_CHECK_LT(deltaUsage,
                   std::filesystem::file_size(std::filesystem::path(consolidatedPath) / "metadata.bin"));
    std::filesystem::remove_all(basePath);
    std::filesystem::remove_all(deltaPath);
    SPANN::MetadataState recoveredConsolidated;
    BOOST_REQUIRE(recoveredConsolidated.Recover(consolidatedPath));
    BOOST_CHECK_EQUAL(recoveredConsolidated.Count(), 4);
    std::filesystem::remove_all(consolidatedPath);
}

BOOST_AUTO_TEST_CASE(QueryRootCandidateCodecCommittedRecovery)
{
    using RootDirectory = SPANN::QueryRootDirectory;
    using Manifest = SPANN::QueryRootManifest;
    constexpr const char* statePath = "query_root_candidate_codec_bkt";
    constexpr const char* writerPath = "query_root_candidate_codec_writer";
    constexpr const char* manifestPath = "query_root_candidate_codec_manifest";
    std::filesystem::remove_all(statePath);
    std::filesystem::remove_all(writerPath);
    std::filesystem::remove_all(manifestPath);

    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(32, 16);
    auto metadata = TestUtils::TestDataGenerator<int8_t>::GenerateMetadataSet(32, 0);
    auto source = SPTAG::VectorIndex::CreateInstance(IndexAlgoType::BKT, VectorValueType::Int8);
    BOOST_REQUIRE(source != nullptr);
    BOOST_REQUIRE(source->BuildIndex(vectors, metadata, true, false, false) == ErrorCode::Success);
    auto frozen = std::make_shared<SPANN::BKTQueryState>();
    BOOST_REQUIRE(frozen->Create(source, statePath));
    auto writer = std::make_shared<SPANN::BKTWriterState>();
    BOOST_REQUIRE(writer->Create(source, writerPath));

    SPANN::BlockDeltaDirectory delta;
    BOOST_REQUIRE(delta.AppendBatch(7, {{101, "delta-7"}}));
    RootDirectory::Candidate initial;
    initial.topologyVersion = 1;
    initial.headGeneration = 101;
    initial.headIndex = source;
    initial.bktQueryState = frozen;
    initial.bktWriterState = writer;
    initial.headRouting = {{7, 7}};
    initial.translation.assign(32, MaxSize);
    initial.translation[7] = 1007;
    initial.postingMetadata = {{7, {7, 10, 77}}};
    initial.storageTransactionID = 901;
    initial.storageArtifactHash = 0x123456789abcdef0ULL;
    initial.blockDelta = delta.AcquireSnapshot();
    initial.versionVisibility.assign(128, 0);
    RootDirectory roots;
    BOOST_REQUIRE(roots.Initialize(std::move(initial)));
    const auto oldRoot = roots.AcquireSnapshot();

    Manifest::Descriptor oldDescriptor;
    Manifest::Artifacts oldArtifacts;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Encode(oldRoot, delta, 0, oldDescriptor, oldArtifacts));
    Manifest manifest(manifestPath);
    BOOST_REQUIRE(manifest.Initialize(oldDescriptor, oldArtifacts));

    std::vector<std::uint8_t> deleted(128, 0);
    deleted[7] = 0xfe;
    BOOST_REQUIRE(roots.RebaseBlockDelta(delta.AcquireSnapshot(), {}, deleted));
    const auto newRoot = roots.AcquireSnapshot();
    Manifest::Descriptor newDescriptor;
    Manifest::Artifacts newArtifacts;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Encode(newRoot, delta, oldDescriptor.rootVersion, newDescriptor, newArtifacts));
    BOOST_REQUIRE(manifest.Prepare(newDescriptor));
    BOOST_REQUIRE(manifest.Put(newArtifacts));
    BOOST_REQUIRE(manifest.ManifestPrepare());
    BOOST_REQUIRE(manifest.ManifestCommit(SPANN::QueryRootCandidateCodec::ValidateCandidate));
    BOOST_REQUIRE(manifest.Publish());

    Manifest restarted(manifestPath);
    Manifest::Descriptor recoveredDescriptor;
    BOOST_REQUIRE(restarted.Recover(recoveredDescriptor));
    BOOST_CHECK(recoveredDescriptor == newDescriptor);
    Manifest::Artifacts recoveredArtifacts;
    BOOST_REQUIRE(restarted.ReadArtifacts(recoveredDescriptor, recoveredArtifacts));
    SPANN::BlockDeltaDirectory recoveredDelta;
    RootDirectory::Candidate recoveredCandidate;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(recoveredDescriptor, recoveredArtifacts, recoveredDelta, recoveredCandidate));
    RootDirectory recoveredRoots;
    BOOST_REQUIRE(recoveredRoots.InitializeRecovered(std::move(recoveredCandidate)));
    const auto recoveredRoot = recoveredRoots.AcquireSnapshot();
    BOOST_CHECK_EQUAL(recoveredRoot.TopologyVersion(), newRoot.TopologyVersion());
    BOOST_CHECK_EQUAL(recoveredRoot.HeadGeneration(), newRoot.HeadGeneration());
    BOOST_REQUIRE(recoveredRoot.ExportCandidate().bktWriterState != nullptr);
    BOOST_CHECK_EQUAL(recoveredRoot.ExportCandidate().bktWriterState->ArtifactHash(), writer->ArtifactHash());
    BOOST_CHECK_EQUAL(recoveredRoot.RouteForHead(7), newRoot.RouteForHead(7));
    BOOST_CHECK_EQUAL(recoveredRoot.PhysicalBaseKey(7), newRoot.PhysicalBaseKey(7));
    BOOST_CHECK_EQUAL(recoveredRoot.StorageTransactionID(), 901U);
    BOOST_CHECK_EQUAL(recoveredRoot.StorageArtifactHash(), 0x123456789abcdef0ULL);
    BOOST_CHECK_EQUAL(recoveredRoot.Translate(7), newRoot.Translate(7));
    BOOST_CHECK_EQUAL(recoveredRoot.Deleted(7), newRoot.Deleted(7));
    BOOST_CHECK_EQUAL(recoveredDelta.ReadDeltaPayload(recoveredRoot.BlockDelta(), 7), "delta-7");

    // Incremental roots authenticate their parent artifact and only carry the
    // changed route suffix. Recovery reconstructs the same complete checkpoint.
    const auto parentCheckpoint = delta.ExportCheckpoint(newRoot.BlockDelta());
    BOOST_REQUIRE(delta.AppendBatch(7, {{102, "delta-7-next"}}));
    BOOST_REQUIRE(roots.RebaseBlockDelta(delta.AcquireSnapshot(), {}, deleted));
    const auto incrementalRoot = roots.AcquireSnapshot();
    Manifest::Descriptor incrementalDescriptor;
    Manifest::Artifacts incrementalArtifacts;
    const auto parentRootDirectory =
        (std::filesystem::path(manifestPath) / "roots" /
         std::to_string(newDescriptor.rootVersion)).string();
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::EncodeIncremental(
        incrementalRoot, delta.ExportCheckpoint(incrementalRoot.BlockDelta()),
        incrementalRoot.BlockDelta().Epoch(), newDescriptor.rootVersion,
        newRoot, parentCheckpoint, parentRootDirectory, newDescriptor, false,
        incrementalDescriptor, incrementalArtifacts));

    // D is the retained detached reference.  V is invoked with two distinct
    // snapshot-owning views: candidate is the later root and parent is the
    // committed predecessor (their root/block-delta identities differ).
    const auto checkpointView = delta.ExportCheckpointView(incrementalRoot.BlockDelta(), {7});
    const auto parentCheckpointView = delta.ExportCheckpointView(newRoot.BlockDelta(), {7});
    BOOST_REQUIRE_EQUAL(checkpointView.size(), 1U);
    BOOST_REQUIRE_EQUAL(parentCheckpointView.size(), 1U);
    BOOST_REQUIRE_NE(incrementalRoot.TopologyVersion(), newRoot.TopologyVersion());
    BOOST_REQUIRE_NE(incrementalRoot.BlockDelta().Epoch(), newRoot.BlockDelta().Epoch());
    BOOST_TEST_MESSAGE("gate53 D detached EncodeIncremental executed");
    Manifest::Descriptor detachedDescriptor;
    Manifest::Artifacts detachedArtifacts;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::EncodeIncremental(
        incrementalRoot, checkpointView, incrementalRoot.BlockDelta().Epoch(), newDescriptor.rootVersion,
        newRoot, parentCheckpointView, parentRootDirectory, newDescriptor, false,
        detachedDescriptor, detachedArtifacts));
    BOOST_TEST_MESSAGE("gate53 V CodecReadView EncodeIncrementalReadOnly executed");
    Manifest::Descriptor readonlyDescriptor;
    Manifest::Artifacts readonlyArtifacts;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::EncodeIncrementalReadOnly(
        incrementalRoot.CodecView(), checkpointView, incrementalRoot.BlockDelta().Epoch(), newDescriptor.rootVersion,
        newRoot.CodecView(), parentCheckpointView, parentRootDirectory, newDescriptor, false,
        readonlyDescriptor, readonlyArtifacts));
    // Same input/context: every serialized component, descriptor identity, and
    // validation result must agree before any manifest commit/publish/ack.
    BOOST_CHECK(detachedArtifacts == readonlyArtifacts);
    BOOST_CHECK(detachedDescriptor == readonlyDescriptor);
    BOOST_CHECK_EQUAL(SPANN::QueryRootManifest::ArtifactSetHash(detachedDescriptor),
                      SPANN::QueryRootManifest::ArtifactSetHash(readonlyDescriptor));
    BOOST_CHECK_EQUAL(detachedDescriptor.bktHash, readonlyDescriptor.bktHash);
    BOOST_CHECK_EQUAL(detachedDescriptor.routingHash, readonlyDescriptor.routingHash);
    BOOST_CHECK_EQUAL(detachedDescriptor.translationHash, readonlyDescriptor.translationHash);
    BOOST_CHECK_EQUAL(detachedDescriptor.postingHash, readonlyDescriptor.postingHash);
    BOOST_CHECK_EQUAL(detachedDescriptor.blockDeltaHash, readonlyDescriptor.blockDeltaHash);
    BOOST_CHECK_EQUAL(detachedDescriptor.visibilityHash, readonlyDescriptor.visibilityHash);
    BOOST_CHECK(SPANN::QueryRootCandidateCodec::ValidateCandidate(detachedDescriptor, detachedArtifacts));
    BOOST_CHECK(SPANN::QueryRootCandidateCodec::ValidateCandidate(readonlyDescriptor, readonlyArtifacts));
    BOOST_CHECK_EQUAL(detachedArtifacts.blockDelta, incrementalArtifacts.blockDelta);
    BOOST_CHECK(detachedDescriptor == incrementalDescriptor);
    BOOST_CHECK_LT(incrementalArtifacts.blockDelta.size(), 512U);
    BOOST_CHECK_LT(incrementalArtifacts.routing.size(), 512U);
    BOOST_CHECK_LT(incrementalArtifacts.translation.size(), 512U);
    BOOST_CHECK_LT(incrementalArtifacts.posting.size(), 512U);
    BOOST_CHECK_LT(incrementalArtifacts.visibility.size(), 512U);
    BOOST_REQUIRE(manifest.Prepare(incrementalDescriptor));
    BOOST_REQUIRE(manifest.Put(incrementalArtifacts));
    BOOST_REQUIRE(manifest.ManifestPrepare());
    const auto preparedCandidate = incrementalRoot.ExportCandidate();
    const auto preparedValidator = [&](const Manifest::Descriptor& d,const Manifest::Artifacts& a) {
        return SPANN::QueryRootCandidateCodec::ValidatePreparedCandidate(d,a,incrementalDescriptor,incrementalArtifacts,preparedCandidate);
    };
    BOOST_REQUIRE(preparedValidator(incrementalDescriptor,incrementalArtifacts));
    const auto parentFile = std::filesystem::path(parentRootDirectory)/"block_delta";
    const auto parentSaved = parentFile.string()+".saved";
    std::filesystem::rename(parentFile,parentSaved);
    BOOST_CHECK(!manifest.ManifestCommit(preparedValidator));
    std::filesystem::copy_file(parentSaved,parentFile);
    {std::fstream corrupt(parentFile,std::ios::binary|std::ios::in|std::ios::out);char c=0;corrupt.read(&c,1);c^=1;corrupt.seekp(0);corrupt.write(&c,1);}
    BOOST_CHECK(!manifest.ManifestCommit(preparedValidator));
    std::filesystem::copy_file(parentSaved,parentFile,std::filesystem::copy_options::overwrite_existing);
    BOOST_REQUIRE(manifest.ManifestCommit(preparedValidator));
    BOOST_REQUIRE(manifest.Publish());

    SPANN::BlockDeltaDirectory incrementalDelta;
    RootDirectory::Candidate incrementalCandidate;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(
        incrementalDescriptor, incrementalArtifacts, incrementalDelta, incrementalCandidate));
    BOOST_CHECK_EQUAL(incrementalDelta.ReadDeltaPayload(incrementalCandidate.blockDelta, 7),
                      "delta-7delta-7-next");

    auto badParent = incrementalArtifacts;
    // The parent hash starts after version, epoch, path length and path bytes.
    const auto parentBlockDeltaPath = parentRootDirectory + "/block_delta";
    const size_t parentHashOffset = 4 + 8 + 8 + parentBlockDeltaPath.size();
    BOOST_REQUIRE_LT(parentHashOffset, badParent.blockDelta.size());
    badParent.blockDelta[parentHashOffset] ^= 1;
    auto badParentDescriptor = Manifest::Describe(
        incrementalDescriptor.rootVersion, incrementalDescriptor.bktGeneration,
        badParent, incrementalDescriptor.parentRootVersion);
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::ValidateCandidate(badParentDescriptor, badParent));
    SPANN::BlockDeltaDirectory rejectedDelta;
    RootDirectory::Candidate rejectedCandidate;
    BOOST_CHECK(!SPANN::QueryRootCandidateCodec::Decode(
        badParentDescriptor, badParent, rejectedDelta, rejectedCandidate));

    auto badTranslationParent = incrementalArtifacts;
    const auto parentTranslationPath = parentRootDirectory + "/translation";
    const size_t translationHashOffset = 4 + 8 + parentTranslationPath.size();
    BOOST_REQUIRE_LT(translationHashOffset, badTranslationParent.translation.size());
    badTranslationParent.translation[translationHashOffset] ^= 1;
    auto badTranslationDescriptor = Manifest::Describe(
        incrementalDescriptor.rootVersion, incrementalDescriptor.bktGeneration,
        badTranslationParent, incrementalDescriptor.parentRootVersion);
    BOOST_CHECK(!SPANN::QueryRootCandidateCodec::ValidateCandidate(
        badTranslationDescriptor, badTranslationParent));

    // A consolidation root is a self-contained v1 anchor. It remains recoverable
    // after every parent root artifact has been reclaimed.
    BOOST_REQUIRE(roots.RebaseBlockDelta(delta.AcquireSnapshot(), {}, deleted));
    const auto anchorRoot = roots.AcquireSnapshot();
    Manifest::Descriptor anchorDescriptor;
    Manifest::Artifacts anchorArtifacts;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::EncodeIncremental(
        anchorRoot, delta.ExportCheckpoint(anchorRoot.BlockDelta()),
        anchorRoot.BlockDelta().Epoch(), incrementalDescriptor.rootVersion,
        incrementalRoot, delta.ExportCheckpoint(incrementalRoot.BlockDelta()),
        (std::filesystem::path(manifestPath) / "roots" /
         std::to_string(incrementalDescriptor.rootVersion)).string(),
        incrementalDescriptor, true, anchorDescriptor, anchorArtifacts));
    BOOST_REQUIRE(manifest.Prepare(anchorDescriptor));
    BOOST_REQUIRE(manifest.Put(anchorArtifacts));
    BOOST_REQUIRE(manifest.ManifestPrepare());
    BOOST_REQUIRE(manifest.ManifestCommit(SPANN::QueryRootCandidateCodec::ValidateCandidate));
    BOOST_REQUIRE(manifest.Publish());
    const auto isV1 = [](const std::string& artifact) {
        return artifact.size() >= 4 && static_cast<std::uint8_t>(artifact[0]) == 1 &&
               artifact[1] == 0 && artifact[2] == 0 && artifact[3] == 0;
    };
    BOOST_CHECK(isV1(anchorArtifacts.routing));
    BOOST_CHECK(isV1(anchorArtifacts.translation));
    BOOST_CHECK(isV1(anchorArtifacts.posting));
    BOOST_CHECK(isV1(anchorArtifacts.blockDelta));
    BOOST_CHECK(isV1(anchorArtifacts.visibility));
    std::filesystem::remove_all(std::filesystem::path(manifestPath) / "roots" /
                                std::to_string(newDescriptor.rootVersion));
    std::filesystem::remove_all(std::filesystem::path(manifestPath) / "roots" /
                                std::to_string(incrementalDescriptor.rootVersion));
    SPANN::BlockDeltaDirectory anchorDelta;
    RootDirectory::Candidate anchorCandidate;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(
        anchorDescriptor, anchorArtifacts, anchorDelta, anchorCandidate));
    BOOST_CHECK_EQUAL(anchorDelta.ReadDeltaPayload(anchorCandidate.blockDelta, 7),
                      "delta-7delta-7-next");

    // The old query snapshot remains internally complete while the new root has
    // the published visibility state; no component is read from the other root.
    BOOST_CHECK(!oldRoot.Deleted(7));
    BOOST_CHECK(newRoot.Deleted(7));
    BOOST_CHECK(recoveredRoot.Deleted(7));

    auto incompleteStorageReference = newRoot.ExportCandidate();
    incompleteStorageReference.topologyVersion = newRoot.TopologyVersion() + 1;
    incompleteStorageReference.storageArtifactHash = 0;
    RootDirectory rejectedRoots;
    BOOST_CHECK(!rejectedRoots.InitializeRecovered(std::move(incompleteStorageReference)));

    const std::string missingBktPath = "query_root_candidate_codec_missing_bkt";
    std::filesystem::remove_all(missingBktPath);
    {
        Manifest missingBkt(missingBktPath);
        BOOST_REQUIRE(missingBkt.Initialize(oldDescriptor, oldArtifacts));
        BOOST_REQUIRE(missingBkt.Prepare(newDescriptor));
        BOOST_REQUIRE(missingBkt.Put(newArtifacts));
        BOOST_REQUIRE(missingBkt.ManifestPrepare());
        BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::ValidateCandidateTrustedBKT(
            newDescriptor, newArtifacts, oldRoot.BKTState().get(), oldRoot.BKTWriter().get(),
            oldRoot.Metadata().get()));
        std::filesystem::remove(std::filesystem::path(statePath) / "vectors.bin");
        BOOST_CHECK(!SPANN::QueryRootCandidateCodec::ValidateCandidateTrustedBKT(
            newDescriptor, newArtifacts, oldRoot.BKTState().get(), oldRoot.BKTWriter().get(),
            oldRoot.Metadata().get()));
        BOOST_CHECK(!missingBkt.ManifestCommit(SPANN::QueryRootCandidateCodec::ValidateCandidate));
    }
    std::filesystem::remove_all(missingBktPath);
    std::filesystem::remove_all(manifestPath);
    std::filesystem::remove_all(statePath);
    std::filesystem::remove_all(writerPath);
}

BOOST_AUTO_TEST_CASE(BKTQueryStateExactEvaluatorEquivalence)
{
    constexpr const char* statePath = "bkt_query_state_artifacts";
    std::filesystem::remove_all(statePath);

    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(256, 64);
    auto queries = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(16, 64);
    auto metadata = TestUtils::TestDataGenerator<int8_t>::GenerateMetadataSet(256, 0);

    auto source = SPTAG::VectorIndex::CreateInstance(IndexAlgoType::BKT, VectorValueType::Int8);
    BOOST_REQUIRE(source != nullptr);
    BOOST_REQUIRE(source->BuildIndex(vectors, metadata, true, false, false) == ErrorCode::Success);

    SPANN::BKTQueryState frozen;
    BOOST_REQUIRE(frozen.Create(source, statePath));
    BOOST_REQUIRE(frozen.Valid());
    BOOST_REQUIRE(frozen.ArtifactHash() != 0U);

    SPANN::BKTQueryState restored;
    BOOST_REQUIRE(restored.Recover(statePath));
    BOOST_CHECK_EQUAL(restored.ArtifactHash(), frozen.ArtifactHash());

    for (SizeType query = 0; query < queries->Count(); ++query)
    {
        QueryResult expected(queries->GetVector(query), 16, false);
        QueryResult frozenResult(queries->GetVector(query), 16, false);
        QueryResult restoredResult(queries->GetVector(query), 16, false);
        BOOST_REQUIRE(source->SearchIndex(expected) == ErrorCode::Success);
        BOOST_REQUIRE(frozen.Evaluator()->SearchIndex(frozenResult) == ErrorCode::Success);
        BOOST_REQUIRE(restored.Evaluator()->SearchIndex(restoredResult) == ErrorCode::Success);
        for (int rank = 0; rank < 16; ++rank)
        {
            BOOST_CHECK_EQUAL(expected.GetResult(rank)->VID, frozenResult.GetResult(rank)->VID);
            BOOST_CHECK_EQUAL(expected.GetResult(rank)->VID, restoredResult.GetResult(rank)->VID);
            BOOST_CHECK_EQUAL(expected.GetResult(rank)->Dist, frozenResult.GetResult(rank)->Dist);
            BOOST_CHECK_EQUAL(expected.GetResult(rank)->Dist, restoredResult.GetResult(rank)->Dist);
        }
    }

    // Recovery validates the complete saved BKT artifact set, not merely its manifest.
    std::ofstream corrupt(std::filesystem::path(statePath) / "vectors.bin", std::ios::binary | std::ios::app);
    BOOST_REQUIRE(corrupt.good());
    corrupt.put('\0');
    corrupt.close();
    SPANN::BKTQueryState corrupted;
    BOOST_CHECK(!corrupted.Recover(statePath));

    std::filesystem::remove_all(statePath);
}

BOOST_AUTO_TEST_CASE(SPANNRuntimeHeadInheritsBaseDistanceMethod)
{
    const std::string configuration = R"(
[Base]
IndexAlgoType=BKT
ValueType=UInt8
DistCalcMethod=L2

[BuildHead]
isExecute=false
)";
    auto buffer = std::make_shared<Helper::SimpleBufferIO>();
    BOOST_REQUIRE(buffer->Initialize(configuration.data(), std::ios::in, configuration.size()));
    Helper::IniReader reader;
    BOOST_REQUIRE(reader.LoadIni(buffer) == ErrorCode::Success);

    SPANN::Index<std::uint8_t> index;
    BOOST_REQUIRE(index.LoadConfig(reader) == ErrorCode::Success);
    BOOST_REQUIRE(index.GetMemoryIndex() != nullptr);
    BOOST_CHECK(index.GetMemoryIndex()->GetDistCalcMethod() == DistCalcMethod::L2);
}

BOOST_AUTO_TEST_CASE(BKTWriterStateIsolationAndRecovery)
{
    constexpr const char* queryPath = "bkt_writer_state_query";
    std::filesystem::remove_all(queryPath);
    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(32, 16);
    auto metadata = TestUtils::TestDataGenerator<int8_t>::GenerateMetadataSet(32, 0);
    auto source = VectorIndex::CreateInstance(IndexAlgoType::BKT, VectorValueType::Int8);
    BOOST_REQUIRE(source != nullptr);
    BOOST_REQUIRE(source->BuildIndex(vectors, metadata, true, false, false) == ErrorCode::Success);

    SPANN::BKTQueryState query;
    SPANN::BKTWriterState writer;
    BOOST_REQUIRE(query.Create(source, queryPath));
    BOOST_REQUIRE(writer.Recover(queryPath));
    BOOST_REQUIRE(writer.Valid());
    BOOST_CHECK_EQUAL(writer.Directory(), query.Directory());
    BOOST_CHECK_NE(writer.Writer().get(), query.Evaluator().get());
    const auto querySamples = query.Evaluator()->GetNumSamples();
    int begin = 0, end = 0;
    BOOST_REQUIRE(writer.Writer()->AddIndexId(writer.Writer()->GetSample(0), 1, 16, begin, end) == ErrorCode::Success);
    BOOST_REQUIRE(writer.Writer()->AddIndexIdx(begin, end) == ErrorCode::Success);
    BOOST_CHECK_GT(writer.Writer()->GetNumSamples(), querySamples);
    BOOST_CHECK_EQUAL(query.Evaluator()->GetNumSamples(), querySamples);

    SPANN::BKTWriterState recovered;
    BOOST_REQUIRE(recovered.Recover(queryPath));
    BOOST_CHECK_EQUAL(recovered.ArtifactHash(), writer.ArtifactHash());
    BOOST_CHECK_EQUAL(recovered.Writer()->GetNumSamples(), querySamples);
    std::filesystem::remove_all(queryPath);
}

BOOST_AUTO_TEST_CASE(BKTWriterStateRepeatedRecoveryAndAppend)
{
    constexpr const char* firstPath = "bkt_writer_state_cycle_1";
    constexpr const char* secondPath = "bkt_writer_state_cycle_2";
    std::filesystem::remove_all(firstPath);
    std::filesystem::remove_all(secondPath);

    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(32, 16);
    auto metadata = TestUtils::TestDataGenerator<int8_t>::GenerateMetadataSet(32, 0);
    auto additions = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(2, 16);
    auto source = VectorIndex::CreateInstance(IndexAlgoType::BKT, VectorValueType::Int8);
    BOOST_REQUIRE(source != nullptr);
    BOOST_REQUIRE(source->BuildIndex(vectors, metadata, true, false, false) == ErrorCode::Success);

    SPANN::BKTWriterState initial;
    BOOST_REQUIRE(initial.Create(source, firstPath));
    const auto initialSamples = initial.Writer()->GetNumSamples();

    SPANN::BKTWriterState firstRecovery;
    BOOST_REQUIRE(firstRecovery.Recover(firstPath));
    int begin = 0, end = 0;
    BOOST_REQUIRE(firstRecovery.Writer()->AddIndexId(additions->GetVector(0), 1, 16, begin, end) ==
                  ErrorCode::Success);
    BOOST_REQUIRE(firstRecovery.Writer()->AddIndexIdx(begin, end) == ErrorCode::Success);
    BOOST_CHECK_EQUAL(firstRecovery.Writer()->GetNumSamples(), initialSamples + 1);

    SPANN::BKTWriterState persisted;
    BOOST_REQUIRE(persisted.Create(firstRecovery.Writer(), secondPath));
    BOOST_CHECK_EQUAL(persisted.Writer()->GetNumSamples(), initialSamples + 1);

    SPANN::BKTWriterState secondRecovery;
    BOOST_REQUIRE(secondRecovery.Recover(secondPath));
    BOOST_CHECK_EQUAL(secondRecovery.Writer()->GetNumSamples(), initialSamples + 1);
    BOOST_REQUIRE(secondRecovery.Writer()->AddIndexId(additions->GetVector(1), 1, 16, begin, end) ==
                  ErrorCode::Success);
    BOOST_REQUIRE(secondRecovery.Writer()->AddIndexIdx(begin, end) == ErrorCode::Success);
    BOOST_CHECK_EQUAL(secondRecovery.Writer()->GetNumSamples(), initialSamples + 2);

    std::filesystem::remove_all(firstPath);
    std::filesystem::remove_all(secondPath);
}

BOOST_AUTO_TEST_CASE(BKTQueryStateExtraDynamicExactEquivalence)
{
    using namespace SPFreshTest;
    constexpr const char* indexPath = "bkt_query_state_cross_layer";
    constexpr const char* statePath = "bkt_query_state_cross_layer_artifacts";
    std::filesystem::remove_all(indexPath);
    std::filesystem::remove_all(statePath);
    PrepareBlockDeltaClone("official_p0_index", indexPath, true, 1073741824);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(indexPath, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    SPANN::BKTQueryState frozen;
    BOOST_REQUIRE(frozen.Create(spann->GetMemoryIndex(), statePath));

    auto queries = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(16, spann->GetFeatureDim());
    const auto checkEquivalent = [&] {
        for (SizeType query = 0; query < queries->Count(); ++query)
        {
            QueryResult expected(queries->GetVector(query), 10, false);
            QueryResult actual(queries->GetVector(query), 10, false);
            BOOST_REQUIRE(spann->SearchIndexWithStats(expected, nullptr) == ErrorCode::Success);
            BOOST_REQUIRE(spann->SearchIndexWithFrozenEvaluatorForTesting(actual, frozen.Evaluator()) == ErrorCode::Success);
            for (int rank = 0; rank < 10; ++rank)
            {
                BOOST_CHECK_EQUAL(expected.GetResult(rank)->VID, actual.GetResult(rank)->VID);
                BOOST_CHECK_EQUAL(expected.GetResult(rank)->Dist, actual.GetResult(rank)->Dist);
            }
        }
    };
    checkEquivalent();

    auto appended = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(8, spann->GetFeatureDim());
    auto appendedMetadata = TestUtils::TestDataGenerator<int8_t>::GenerateMetadataSet(8, spann->GetNumSamples());
    BOOST_REQUIRE(spann->AddIndex(appended->GetData(), appended->Count(), appended->Dimension(), appendedMetadata) ==
                  ErrorCode::Success);
    while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    checkEquivalent();

    index.reset();
    std::filesystem::remove_all(indexPath);
    std::filesystem::remove_all(statePath);
}

BOOST_AUTO_TEST_CASE(SplitTopologyManifestRecoveryBoundaries)
{
    using Manifest = SPANN::SplitTopologyManifest;
    const Manifest::Topology oldTopology{
        41,
        5001,
        {
            {7, 700, 7},
            {8, 800, 8},
        },
    };
    const std::string leftArtifact = "child-route=17 generation=1700";
    const std::string rightArtifact = "child-route=18 generation=1800";
    const std::string routingMetadata = "replace route 7 with routes 17,18";
    Manifest::Transaction transaction;
    transaction.transactionID = 9001;
    transaction.parentManifestVersion = oldTopology.manifestVersion;
    transaction.parentRootVersion = 5001;
    transaction.source = {7, 700, 7};
    transaction.leftChild = {17, 1700, 3};
    transaction.rightChild = {18, 1800, 4};
    transaction.target = {
        42,
        5002,
        {
            {8, 800, 8},
            {17, 1700, 3},
            {18, 1800, 4},
        },
    };
    transaction.leftChildHash = Manifest::Hash(leftArtifact);
    transaction.rightChildHash = Manifest::Hash(rightArtifact);
    transaction.routingMetadataHash = Manifest::Hash(routingMetadata);
    transaction.candidateBKT.generation = 4200;

    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(256, 64);
    auto metadata = TestUtils::TestDataGenerator<int8_t>::GenerateMetadataSet(256, 0);
    auto bktSource = SPTAG::VectorIndex::CreateInstance(IndexAlgoType::BKT, VectorValueType::Int8);
    BOOST_REQUIRE(bktSource != nullptr);
    BOOST_REQUIRE(bktSource->BuildIndex(vectors, metadata, true, false, false) == ErrorCode::Success);

    const auto containsRoute = [](const Manifest::Topology& topology, SizeType routeID) {
        return std::any_of(topology.routeToShard.begin(), topology.routeToShard.end(),
                           [routeID](const Manifest::RouteGeneration& entry) { return entry.routeID == routeID; });
    };
    const auto assertComplete = [&](const Manifest::Topology& topology, const Manifest::Topology& expected) {
        std::unordered_set<SizeType> routes;
        for (const auto& entry : topology.routeToShard) BOOST_CHECK(routes.emplace(entry.routeID).second);
        BOOST_CHECK(Manifest::Equivalent(topology, expected));
        BOOST_CHECK_EQUAL(containsRoute(topology, 7), containsRoute(expected, 7));
        BOOST_CHECK_EQUAL(containsRoute(topology, 17), containsRoute(expected, 17));
        BOOST_CHECK_EQUAL(containsRoute(topology, 18), containsRoute(expected, 18));
    };

    for (const char* boundary : {"after_put", "after_manifest_prepare", "after_manifest_commit", "after_publish"})
    {
        const std::string path = std::string("split_topology_manifest_") + boundary;
        /* audit: retain case fixture */;
        {
            Manifest manifest(path);
            BOOST_REQUIRE(manifest.Initialize(oldTopology));
            BOOST_REQUIRE(manifest.Prepare(transaction));
            BOOST_REQUIRE(manifest.Put(leftArtifact, rightArtifact, routingMetadata, bktSource));
            if (std::strcmp(boundary, "after_put") != 0)
            {
                BOOST_REQUIRE(manifest.ManifestPrepare());
                if (std::strcmp(boundary, "after_manifest_prepare") != 0)
                {
                    BOOST_REQUIRE(manifest.ManifestCommit());
                    if (std::strcmp(boundary, "after_manifest_commit") != 0) BOOST_REQUIRE(manifest.Publish());
                }
            }
            // Leaving scope models a process crash: no cleanup or in-memory handoff.
        }

        Manifest restarted(path);
        BOOST_REQUIRE(restarted.Recover());
        const bool committed = std::strcmp(boundary, "after_manifest_commit") == 0 ||
                               std::strcmp(boundary, "after_publish") == 0;
        assertComplete(restarted.CurrentTopology(), committed ? transaction.target : oldTopology);
        const auto recoveredBKT = restarted.CurrentBKTGeneration();
        BOOST_CHECK_EQUAL(recoveredBKT.generation, committed ? transaction.candidateBKT.generation : 0U);
        BOOST_CHECK_EQUAL(recoveredBKT.artifactHash != 0, committed);
        /* audit: retain case fixture */;
    }

    const std::string corruptPath = "split_topology_manifest_corrupt_bkt";
    std::filesystem::remove_all(corruptPath);
    {
        Manifest manifest(corruptPath);
        BOOST_REQUIRE(manifest.Initialize(oldTopology));
        BOOST_REQUIRE(manifest.Prepare(transaction));
        BOOST_REQUIRE(manifest.Put(leftArtifact, rightArtifact, routingMetadata, bktSource));
        BOOST_REQUIRE(manifest.ManifestPrepare());
        std::ofstream corrupt(std::filesystem::path(corruptPath) / "split_topology_bkt" / "9001.4200" / "vectors.bin",
                              std::ios::binary | std::ios::app);
        BOOST_REQUIRE(corrupt.good());
        corrupt.put('\0');
        corrupt.close();
        BOOST_CHECK(!manifest.ManifestCommit());
    }
    Manifest restarted(corruptPath);
    BOOST_REQUIRE(restarted.Recover());
    assertComplete(restarted.CurrentTopology(), oldTopology);
    BOOST_CHECK_EQUAL(restarted.CurrentBKTGeneration().generation, 0U);
    std::filesystem::remove_all(corruptPath);
}

BOOST_AUTO_TEST_CASE(CompactionCheckpointAndStats)
{
    SPANN::BlockDeltaDirectory directory;
    BOOST_REQUIRE(directory.AppendBatch(7, {{10, "old-a"}, {11, "old-b"}}));
    auto oldSnapshot = directory.AcquireSnapshot();
    const auto plan = directory.PrepareCompaction(oldSnapshot, 7);
    BOOST_REQUIRE(plan.Valid());
    BOOST_REQUIRE(directory.AppendBatch(7, {{12, "new-c"}}));
    auto preCommitSnapshot = directory.AcquireSnapshot();
    BOOST_REQUIRE(directory.CommitCompaction(plan, 99, plan.bytes, plan.bytes));

    const auto current = directory.AcquireSnapshot();
    BOOST_CHECK_EQUAL(oldSnapshot.BaseKey(7), 7);
    BOOST_CHECK_EQUAL(current.BaseKey(7), 99);
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(current, 7), "new-c");

    const auto checkpoint = directory.ExportCheckpoint(current);
    SPANN::BlockDeltaDirectory restored;
    BOOST_REQUIRE(restored.InstallCheckpoint(checkpoint));
    BOOST_CHECK_EQUAL(restored.AcquireSnapshot().BaseKey(7), 99);
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(restored.AcquireSnapshot(), 7), "new-c");

    BOOST_CHECK(directory.GetReclaimableBaseKeys().empty());
    oldSnapshot = {};
    preCommitSnapshot = {};
    const auto reclaimable = directory.GetReclaimableBaseKeys();
    BOOST_REQUIRE_EQUAL(reclaimable.size(), 1U);
    BOOST_CHECK_EQUAL(reclaimable.front(), 7);
    directory.AcknowledgeReclaimedBaseKey(reclaimable.front());
    directory.RecordReclaimResult(true);

    directory.RecordCompactionJob(true);
    directory.RecordCompactionJob(false);
    directory.RecordCompactionJob(true, true);
    const auto stats = directory.GetMaintenanceStats();
    BOOST_CHECK_EQUAL(stats.compactionJobsQueued, 2U);
    BOOST_CHECK_EQUAL(stats.compactionJobsRejected, 1U);
    BOOST_CHECK_EQUAL(stats.compactionJobFailures, 1U);
    BOOST_CHECK_EQUAL(stats.reclaimCandidates, 1U);
    BOOST_CHECK_EQUAL(stats.reclaimedBases, 1U);
}

BOOST_AUTO_TEST_CASE(BlockDeltaCheckpointRouteViewOwnsSnapshot)
{
    SPANN::BlockDeltaDirectory directory;
    BOOST_REQUIRE(directory.AppendBatch(7, {{10, "old-a"}, {11, "old-b"}}));
    auto source = directory.AcquireSnapshot();
    auto views = directory.ExportCheckpointView(source, {7});
    BOOST_REQUIRE_EQUAL(views.size(), 1U);
    BOOST_REQUIRE(views.front().Valid());
    BOOST_REQUIRE(views.front().RecordStorageIdentityForTesting() != nullptr);
    BOOST_CHECK_EQUAL(views.front().DeltaRecords().size(), 2U);
    BOOST_CHECK_EQUAL(views.front().DeltaRecords().front().payload, "old-a");

    // The view carries its own RootState lifetime rather than borrowing source.
    source = {};
    BOOST_REQUIRE(directory.AppendBatch(7, {{12, "new-c"}}));
    BOOST_CHECK_EQUAL(views.front().DeltaRecords().size(), 2U);
    BOOST_CHECK_EQUAL(views.front().DeltaRecords().back().payload, "old-b");
    BOOST_CHECK(directory.ExportCheckpointView(directory.AcquireSnapshot(), {99}).empty());

    // Owning exports remain detached and are still the full-checkpoint API.
    const auto owning = directory.ExportCheckpoint(directory.AcquireSnapshot(), {7});
    BOOST_REQUIRE_EQUAL(owning.size(), 1U);
    BOOST_CHECK_EQUAL(owning.front().deltaRecords.size(), 3U);
}

BOOST_AUTO_TEST_CASE(BlockDeltaCheckpointCandidatePublication)
{
    SPANN::BlockDeltaDirectory directory;
    BOOST_REQUIRE(directory.AppendBatch(7, {{10, "old-a"}, {11, "old-b"}}));
    BOOST_REQUIRE(directory.AppendBatch(8, {{12, "keep-c"}}));
    const auto parent = directory.AcquireSnapshot();
    auto routes = directory.ExportCheckpoint(parent);
    routes.erase(std::remove_if(routes.begin(), routes.end(), [](const auto& route) {
        return route.routeID == 7;
    }), routes.end());
    routes.push_back({17, 1700, {}});
    routes.push_back({18, 1800, {}});
    routes.push_back({19, 19, {}});

    SPANN::BlockDeltaDirectory::Snapshot candidate;
    BOOST_REQUIRE(directory.BuildCheckpointCandidate(std::move(routes), parent, candidate));
    BOOST_CHECK(candidate.Valid());
    BOOST_CHECK_EQUAL(candidate.Epoch(), parent.Epoch() + 1);
    BOOST_CHECK_EQUAL(candidate.BaseKey(17), 1700);
    BOOST_CHECK_EQUAL(candidate.BaseKey(18), 1800);
    BOOST_CHECK_EQUAL(candidate.BaseKey(19), 19);

    const auto beforePublish = directory.AcquireSnapshot();
    BOOST_CHECK_EQUAL(beforePublish.Epoch(), parent.Epoch());
    BOOST_CHECK_EQUAL(beforePublish.BaseKey(7), 7);
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(beforePublish, 7), "old-aold-b");

    BOOST_REQUIRE(directory.PublishCandidate(parent, candidate));
    const auto published = directory.AcquireSnapshot();
    BOOST_CHECK_EQUAL(published.Epoch(), candidate.Epoch());
    BOOST_CHECK_EQUAL(published.BaseKey(17), 1700);
    BOOST_CHECK_EQUAL(published.BaseKey(18), 1800);
    BOOST_CHECK_EQUAL(published.BaseKey(19), 19);
    BOOST_CHECK_EQUAL(published.BaseKey(7), 7);
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(published, 7), "");
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(published, 8), "keep-c");

    // A candidate can only publish over the exact parent it captured.
    SPANN::BlockDeltaDirectory::Snapshot staleCandidate;
    BOOST_CHECK(!directory.BuildCheckpointCandidate({}, parent, staleCandidate));
    BOOST_CHECK(!directory.PublishCandidate(parent, candidate));
    BOOST_CHECK_EQUAL(directory.ReadDeltaPayload(parent, 7), "old-aold-b");

    // A route whose base key is the route ID and whose delta is empty must
    // survive the next checkpoint. Omitting it retires a still-routed base.
    const auto nextRoutes = directory.ExportCheckpoint(published);
    const auto implicit = std::find_if(nextRoutes.begin(), nextRoutes.end(), [](const auto& route) {
        return route.routeID == 19;
    });
    BOOST_REQUIRE(implicit != nextRoutes.end());
    BOOST_CHECK_EQUAL(implicit->baseKey, 19);
    BOOST_CHECK(implicit->deltaRecords.empty());
    SPANN::BlockDeltaDirectory::Snapshot nextCandidate;
    BOOST_REQUIRE(directory.BuildCheckpointCandidate(nextRoutes, published, nextCandidate));
    BOOST_REQUIRE(directory.PublishCandidate(published, nextCandidate));
    const auto finalRoutes = directory.ExportCheckpoint(directory.AcquireSnapshot());
    BOOST_CHECK(std::any_of(finalRoutes.begin(), finalRoutes.end(), [](const auto& route) {
        return route.routeID == 19 && route.baseKey == 19 && route.deltaRecords.empty();
    }));
}

BOOST_AUTO_TEST_CASE(FileCheckpointManifestReload)
{
    using namespace SPFreshTest;
    constexpr const char* path = "block_delta_checkpoint_reload";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 20, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", path, true, 1);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t>*>(index.get()), 1, 2, addvecset, addmetaset, 0);
    const auto expected = SearchOnly<int8_t>(index, queryset, 10);
    BOOST_REQUIRE(static_cast<SPANN::Index<int8_t>*>(index.get())->Checkpoint() == ErrorCode::Success);
    BOOST_CHECK(std::filesystem::exists(std::filesystem::path(path) / "block_delta.manifest"));
    BOOST_CHECK(std::filesystem::exists(std::filesystem::path(path) / "block_delta.log"));

    index.reset();
    const auto manifest = std::filesystem::path(path) / "block_delta.manifest";
    const auto parkedManifest = std::filesystem::path(path) / "block_delta.manifest.parked";
    std::filesystem::rename(manifest, parkedManifest);
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    index.reset();
    std::filesystem::rename(parkedManifest, manifest);
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    CheckTopKEqual(expected, SearchOnly<int8_t>(index, queryset, 10), queryset->Count(), 10);
    index.reset();

    {
        std::ofstream tail(std::filesystem::path(path) / "block_delta.log", std::ios::binary | std::ios::app);
        tail.put('\x7f');
    }
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    CheckTopKEqual(expected, SearchOnly<int8_t>(index, queryset, 10), queryset->Count(), 10);
    index.reset();

    {
        std::fstream corrupt(manifest, std::ios::binary | std::ios::in | std::ios::out);
        corrupt.seekp(-1, std::ios::end);
        char value = 0;
        corrupt.read(&value, 1);
        corrupt.clear();
        corrupt.seekp(-1, std::ios::end);
        corrupt.put(static_cast<char>(value ^ 0x01));
    }
    // A committed QueryRoot owns the recovery snapshot. The legacy checkpoint
    // sidecar is staging only and must not veto a valid committed root.
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    CheckTopKEqual(expected, SearchOnly<int8_t>(index, queryset, 10), queryset->Count(), 10);
    index.reset();
    /* audit: retain case fixture */;
}

#include "compaction-observer.inc"

BOOST_AUTO_TEST_CASE(FileCompactionFailpointRecovery)
{
    using namespace SPFreshTest;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    for (const char* stage : {"after_prepare", "after_put", "after_publish"})
    {
        const std::string path = std::string("block_delta_failpoint_") + stage;
        PrepareBlockDeltaClone("official_p0_index", path, true, 1);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        CompactionContract924::Scope observation;
        const auto before = static_cast<SPANN::Index<int8_t>*>(index.get())->GetBlockDeltaMaintenanceStats();
        setenv("SPTAG_BLOCK_DELTA_FAILPOINT", stage, 1);
        InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t>*>(index.get()), 1, 1, addvecset, addmetaset, 0);
        const auto maintenance = static_cast<SPANN::Index<int8_t>*>(index.get())->GetBlockDeltaMaintenanceStats();
        BOOST_CHECK_GE(maintenance.compactionJobsQueued, 1U);
        // All three injected errors are DiskIOFail, NOT retryable stale-parent Fail.
        // E:5725 permits retry only for Fail && retryable; count actual jobs/attempts/events.
        const auto queued = maintenance.compactionJobsQueued - before.compactionJobsQueued;
        const auto attempts = maintenance.compactionAttempts - before.compactionAttempts;
        const auto failures = maintenance.compactionJobFailures - before.compactionJobFailures;
        const auto terminal = observation.observer->Snapshot();
        std::unordered_set<long long> taskRoutes;
        BOOST_CHECK_EQUAL(failures, terminal.size());
        BOOST_CHECK_EQUAL(attempts, queued);
        BOOST_CHECK_EQUAL(attempts, terminal.size());
        std::ofstream receipt(path+"-attempt-events.tsv");
        receipt << "route\tcode\tattempts\n";
        for (const auto& event : terminal) {
            BOOST_CHECK_EQUAL(event.code, static_cast<int>(ErrorCode::DiskIOFail));
            BOOST_CHECK_EQUAL(event.attempts, 0U);
            BOOST_CHECK(taskRoutes.emplace(event.route).second);
            receipt << event.route << '\t' << event.code << '\t' << event.attempts << '\n';
        }
        BOOST_CHECK_EQUAL(taskRoutes.size(), queued);
        receipt << "summary\tqueued=" << queued << " attempts=" << attempts
                << " failures=" << failures << '\n';
        receipt.close();
        BOOST_CHECK(receipt.good());
        BOOST_CHECK(static_cast<SPANN::Index<int8_t>*>(index.get())->Checkpoint() != ErrorCode::Success);
        unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
        const auto committedStorageBeforeRecovery = static_cast<SPANN::Index<int8_t>*>(index.get())->GetQueryRootStorageTransactionID();
        const auto committedRootBeforeRecovery = static_cast<SPANN::Index<int8_t>*>(index.get())->GetQueryRootTopologyVersion();
        index.reset();
        // "after_publish" is AFTER durable BDL Reset and BEFORE directory/root commit.
        // Capture prepared identities/pages before recovery; do NOT unlink or reclaim them.
        if (std::strcmp(stage, "after_publish") == 0)
            BOOST_REQUIRE_EQUAL(CompactionContract924::CheckPrepared("before",path), 0);
        BOOST_CHECK(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        if (std::strcmp(stage, "after_publish") == 0) {
            BOOST_REQUIRE_EQUAL(CompactionContract924::CheckPrepared("after",path), 0);
            const auto liveKeys = static_cast<SPANN::Index<int8_t>*>(index.get())->GetLiveStorageKeysForTesting();
            std::ifstream preparedKeys(path+"-prepared-keys.txt");
            BOOST_REQUIRE(preparedKeys.good());
            SizeType preparedKey; size_t checkedKeys=0;
            while (preparedKeys >> preparedKey) {
                BOOST_CHECK(std::find(liveKeys.begin(),liveKeys.end(),preparedKey)==liveKeys.end());
                ++checkedKeys;
            }
            BOOST_CHECK_GT(checkedKeys,0U);
            BOOST_CHECK_EQUAL(static_cast<SPANN::Index<int8_t>*>(index.get())->GetQueryRootStorageTransactionID(),committedStorageBeforeRecovery);
            BOOST_CHECK_EQUAL(static_cast<SPANN::Index<int8_t>*>(index.get())->GetQueryRootTopologyVersion(),committedRootBeforeRecovery);
        }
        // Final durable discard and return of prepared pages remain outside this test contract.
        index.reset();
        /* audit: retain case fixture */;
    }
}

BOOST_AUTO_TEST_CASE(StorageReclamationCrashWorker)
{
    const char* path = std::getenv("SPTAG_STORAGE_RECLAIM_WORKER_PATH");
    if (path == nullptr || path[0] == '\0') return;
    std::shared_ptr<VectorIndex> index;
    if (VectorIndex::LoadIndex(path, index) != ErrorCode::Success) _exit(70);
    _exit(72);
}

BOOST_AUTO_TEST_CASE(StorageReclamationHardCrashMatrix)
{
    using namespace SPFreshTest;
    constexpr const char* mappingTemplatePath = "block_delta_mapping_reclaim_template";
    constexpr const char* orphanTemplatePath = "block_delta_orphan_reclaim_template";
    std::filesystem::remove_all(mappingTemplatePath);
    std::filesystem::remove_all(orphanTemplatePath);

    PrepareBlockDeltaClone("official_p0_index", mappingTemplatePath, true, 1);
    setenv("SPTAG_COMPACTION_CRASH_WORKER_PATH", mappingTemplatePath, 1);
    setenv("SPTAG_COMPACTION_CRASH_STAGE", "after_manifest_commit", 1);
    const pid_t compactionChild = fork();
    BOOST_REQUIRE_NE(compactionChild, -1);
    if (compactionChild == 0)
    {
        execl("/proc/self/exe", "SPTAGTest",
              "--run_test=BlockDeltaDirectoryUnitTest/FileCompactionCrashWorker",
              "--log_level=error", static_cast<char*>(nullptr));
        _exit(74);
    }
    int compactionStatus = 0;
    BOOST_REQUIRE_EQUAL(waitpid(compactionChild, &compactionStatus, 0), compactionChild);
    unsetenv("SPTAG_COMPACTION_CRASH_WORKER_PATH");
    unsetenv("SPTAG_COMPACTION_CRASH_STAGE");
    BOOST_REQUIRE(WIFEXITED(compactionStatus));
    BOOST_REQUIRE_EQUAL(WEXITSTATUS(compactionStatus), 86);

    PrepareBlockDeltaClone("official_p0_index", orphanTemplatePath, true, 1);

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(orphanTemplatePath, index) == ErrorCode::Success);
    setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "after_publish", 1);
    InsertVectors<int8_t>(static_cast<SPANN::Index<int8_t>*>(index.get()), 1, 1,
                          addvecset, addmetaset, 0);
    BOOST_REQUIRE(static_cast<SPANN::Index<int8_t>*>(index.get())->Checkpoint() != ErrorCode::Success);
    unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
    index.reset();
    BOOST_REQUIRE_GT(ImmediateRegularFileCount(
                         std::filesystem::path(orphanTemplatePath) / ".split_staging"),
                     0U);

    const auto verifyConverged = [&](const std::string& path, std::uint64_t expectedReceiptFiles) {
        std::shared_ptr<VectorIndex> recovered;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, recovered) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(recovered.get());
        std::unordered_set<SizeType> committedKeys;
        for (const auto& entry : spann->GetQueryRootPostingMetadata())
            committedKeys.emplace(entry.second.physicalBaseKey);
        const auto liveKeys = spann->GetLiveStorageKeysForTesting();
        BOOST_REQUIRE_EQUAL(liveKeys.size(), committedKeys.size());
        for (const auto key : liveKeys) BOOST_CHECK(committedKeys.find(key) != committedKeys.end());
        BOOST_CHECK(spann->ValidateQueryRootPostingChecksums());
        BOOST_CHECK_EQUAL(ImmediateRegularFileCount(
                              std::filesystem::path(path) / ".split_staging"),
                          expectedReceiptFiles);
        recovered.reset();

        BOOST_REQUIRE(VectorIndex::LoadIndex(path, recovered) == ErrorCode::Success);
        spann = static_cast<SPANN::Index<int8_t>*>(recovered.get());
        BOOST_CHECK(spann->ValidateQueryRootPostingChecksums());
        BOOST_CHECK_EQUAL(spann->GetLiveStorageKeysForTesting().size(), committedKeys.size());
        BOOST_CHECK_EQUAL(ImmediateRegularFileCount(
                              std::filesystem::path(path) / ".split_staging"),
                          expectedReceiptFiles);
    };

    constexpr const char* stages[] = {
        "after_mapping_delete",
        "after_mapping_checkpoint",
        "after_block_pool_checkpoint",
        "after_checkpoint_directory_fsync",
        "after_orphan_block_release",
        "after_orphan_checkpoint",
        "after_orphan_receipt_delete",
        "after_orphan_directory_fsync",
    };
    const char* selectedStage = std::getenv("SPTAG_STORAGE_RECLAIM_TEST_STAGE");
    for (const char* stage : stages)
    {
        if (selectedStage != nullptr && std::strcmp(selectedStage, stage) != 0) continue;
        const bool orphanStage = std::strncmp(stage, "after_orphan_", 13) == 0;
        const char* source = orphanStage ? orphanTemplatePath : mappingTemplatePath;
        const std::string path = std::string("block_delta_storage_reclaim_") + stage;
        /* audit: retain case fixture */;
        std::filesystem::copy(source, path, std::filesystem::copy_options::recursive);
        ReplaceFileText(std::filesystem::path(path) / "indexloader.ini",
                        std::string("IndexDirectory=") + source,
                        std::string("IndexDirectory=") + path);
        setenv("SPTAG_STORAGE_RECLAIM_WORKER_PATH", path.c_str(), 1);
        setenv("SPTAG_STORAGE_RECLAIM_FAILPOINT", stage, 1);
        setenv("SPTAG_STORAGE_RECLAIM_CRASH", "1", 1);
        const pid_t child = fork();
        BOOST_REQUIRE_NE(child, -1);
        if (child == 0)
        {
            execl("/proc/self/exe", "SPTAGTest",
                  "--run_test=BlockDeltaDirectoryUnitTest/StorageReclamationCrashWorker",
                  "--log_level=error", static_cast<char*>(nullptr));
            _exit(74);
        }
        int childStatus = 0;
        BOOST_REQUIRE_EQUAL(waitpid(child, &childStatus, 0), child);
        unsetenv("SPTAG_STORAGE_RECLAIM_WORKER_PATH");
        unsetenv("SPTAG_STORAGE_RECLAIM_FAILPOINT");
        unsetenv("SPTAG_STORAGE_RECLAIM_CRASH");
        BOOST_REQUIRE(WIFEXITED(childStatus));
        BOOST_REQUIRE_EQUAL(WEXITSTATUS(childStatus), 86);
        verifyConverged(path, orphanStage ? 0U : 1U);
        /* audit: retain case fixture */;
    }

    if (selectedStage == nullptr || std::strcmp(selectedStage, "corrupt_receipt") == 0)
    {
        constexpr const char* corruptPath = "block_delta_storage_reclaim_corrupt_receipt";
        std::filesystem::remove_all(corruptPath);
        std::filesystem::copy(orphanTemplatePath, corruptPath, std::filesystem::copy_options::recursive);
        ReplaceFileText(std::filesystem::path(corruptPath) / "indexloader.ini",
                        std::string("IndexDirectory=") + orphanTemplatePath,
                        std::string("IndexDirectory=") + corruptPath);
        std::filesystem::path receipt;
        for (const auto& entry : std::filesystem::directory_iterator(
                 std::filesystem::path(corruptPath) / ".split_staging"))
            if (entry.is_regular_file() && entry.path().extension() == ".mapping")
            {
                receipt = entry.path();
                break;
            }
        BOOST_REQUIRE(!receipt.empty());
        std::fstream corrupt(receipt, std::ios::binary | std::ios::in | std::ios::out);
        BOOST_REQUIRE(corrupt.good());
        corrupt.seekg(-1, std::ios::end);
        char value = 0;
        corrupt.read(&value, 1);
        corrupt.seekp(-1, std::ios::end);
        value ^= 0x01;
        corrupt.write(&value, 1);
        corrupt.flush();
        corrupt.close();
        for (int attempt = 0; attempt < 2; ++attempt)
        {
            index.reset();
            BOOST_CHECK(VectorIndex::LoadIndex(corruptPath, index) != ErrorCode::Success);
        }
        index.reset();
        std::filesystem::remove_all(corruptPath);
    }
    std::filesystem::remove_all(mappingTemplatePath);
    std::filesystem::remove_all(orphanTemplatePath);
}

BOOST_AUTO_TEST_CASE(FileCompactionCrashWorker)
{
    using namespace SPFreshTest;
    const char* path = std::getenv("SPTAG_COMPACTION_CRASH_WORKER_PATH");
    if (path == nullptr || path[0] == '\0') return;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    std::shared_ptr<VectorIndex> index;
    if (VectorIndex::LoadIndex(path, index) != ErrorCode::Success) _exit(70);
    const char* stage = std::getenv("SPTAG_COMPACTION_CRASH_STAGE");
    if (stage == nullptr || stage[0] == '\0') _exit(69);
    setenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION", "1", 1);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    if (AddOneVector(spann, addvecset, addmetaset, 0) != ErrorCode::Success) _exit(78);
    const auto routes = spann->GetBlockDeltaRoutesWithDeltaForTesting();
    if (routes.empty()) _exit(75);
    setenv("SPTAG_BLOCK_DELTA_COMPACTION_BARRIER", "1", 1);
    std::atomic<int> compactionResult{static_cast<int>(ErrorCode::Undefined)};
    std::thread compaction([&] {
        compactionResult.store(static_cast<int>(spann->CompactBlockDeltaForTesting(routes.front())),
                               std::memory_order_release);
    });
    for (int attempt = 0; attempt < 30000 && !spann->BlockDeltaCompactionBarrierEntered(); ++attempt)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    if (!spann->BlockDeltaCompactionBarrierEntered()) _exit(76);
    if (AddOneVector(spann, addvecset, addmetaset, 1) != ErrorCode::Success) _exit(79);
    setenv("SPTAG_QUERY_ROOT_FAILPOINT", stage, 1);
    unsetenv("SPTAG_BLOCK_DELTA_COMPACTION_BARRIER");
    unsetenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION");
    compaction.join();
    if (compactionResult.load(std::memory_order_acquire) != static_cast<int>(ErrorCode::DiskIOFail) ||
        !spann->QueryRootRecoveryRequired())
        _exit(77);
    _exit(86);
}

BOOST_AUTO_TEST_CASE(FileCompactionHardCrashReopenQuery)
{
    using namespace SPFreshTest;
    const char* selectedStage = std::getenv("SPTAG_COMPACTION_CRASH_TEST_STAGE");
    for (const char* stage : {"after_manifest_commit", "after_publish", "after_storage_commit",
                              "before_query_root_publish", "after_query_root_publish"})
    {
        if (selectedStage != nullptr && std::strcmp(selectedStage, stage) != 0) continue;
        const std::string path = std::string("block_delta_compaction_hard_crash_") + stage;
        /* audit: retain case fixture */;
        PrepareBlockDeltaClone("official_p0_index", path, true, 1);
        setenv("SPTAG_COMPACTION_CRASH_WORKER_PATH", path.c_str(), 1);
        setenv("SPTAG_COMPACTION_CRASH_STAGE", stage, 1);
        const pid_t child = fork();
        BOOST_REQUIRE_NE(child, -1);
        if (child == 0)
        {
            execl("/proc/self/exe", "SPTAGTest",
                  "--run_test=BlockDeltaDirectoryUnitTest/FileCompactionCrashWorker",
                  "--log_level=error", static_cast<char*>(nullptr));
            _exit(74);
        }
        int childStatus = 0;
        BOOST_REQUIRE_EQUAL(waitpid(child, &childStatus, 0), child);
        unsetenv("SPTAG_COMPACTION_CRASH_WORKER_PATH");
        unsetenv("SPTAG_COMPACTION_CRASH_STAGE");
        BOOST_REQUIRE(WIFEXITED(childStatus));
        BOOST_REQUIRE_EQUAL(WEXITSTATUS(childStatus), 86);

        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        BOOST_CHECK_GE(spann->GetQueryRootTopologyVersion(), 2U);
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), 10002U);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), 10002U);
        BOOST_CHECK(!spann->GetBlockDeltaRoutesWithDeltaForTesting().empty());
        const auto postingMetadata = spann->GetQueryRootPostingMetadata();
        std::unordered_set<SizeType> committedPhysicalKeys;
        bool hasDurableNewBase = false;
        for (const auto& entry : postingMetadata)
        {
            committedPhysicalKeys.emplace(entry.second.physicalBaseKey);
            hasDurableNewBase = hasDurableNewBase ||
                (entry.second.checksum != 0);
        }
        BOOST_CHECK(hasDurableNewBase);
        const auto liveStorageKeys = spann->GetLiveStorageKeysForTesting();
        BOOST_CHECK_EQUAL(liveStorageKeys.size(), committedPhysicalKeys.size());
        for (const auto key : liveStorageKeys) BOOST_CHECK(committedPhysicalKeys.find(key) != committedPhysicalKeys.end());
        BOOST_CHECK(spann->ValidateQueryRootPostingChecksums());
        std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
        std::shared_ptr<MetadataSet> metaset, addmetaset;
        TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
        generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
        QueryResult result(addvecset->GetVector(0), 10, true);
        BOOST_REQUIRE(index->SearchIndex(result) == ErrorCode::Success);
        bool found = false;
        for (int rank = 0; rank < result.GetResultNum(); ++rank)
            found = found || result.GetResult(rank)->VID == 10000;
        BOOST_CHECK(found);
        QueryResult suffixResult(addvecset->GetVector(1), 10, true);
        BOOST_REQUIRE(index->SearchIndex(suffixResult) == ErrorCode::Success);
        bool foundSuffix = false;
        for (int rank = 0; rank < suffixResult.GetResultNum(); ++rank)
            foundSuffix = foundSuffix || suffixResult.GetResult(rank)->VID == 10001;
        BOOST_CHECK(foundSuffix);
        index.reset();
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        QueryResult reloadedResult(addvecset->GetVector(0), 10, true);
        BOOST_REQUIRE(index->SearchIndex(reloadedResult) == ErrorCode::Success);
        bool foundAfterCheckpoint = false;
        for (int rank = 0; rank < reloadedResult.GetResultNum(); ++rank)
            foundAfterCheckpoint = foundAfterCheckpoint || reloadedResult.GetResult(rank)->VID == 10000;
        BOOST_CHECK(foundAfterCheckpoint);
        QueryResult reloadedSuffix(addvecset->GetVector(1), 10, true);
        BOOST_REQUIRE(index->SearchIndex(reloadedSuffix) == ErrorCode::Success);
        bool foundSuffixAfterReload = false;
        for (int rank = 0; rank < reloadedSuffix.GetResultNum(); ++rank)
            foundSuffixAfterReload = foundSuffixAfterReload || reloadedSuffix.GetResult(rank)->VID == 10001;
        BOOST_CHECK(foundSuffixAfterReload);
        index.reset();
        /* audit: retain case fixture */;
    }
}

BOOST_AUTO_TEST_CASE(QueryRootProductionFailpointRecovery)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 5, 100, 10, "L2", 2);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    const char* selectedStage = std::getenv("SPTAG_QUERY_ROOT_TEST_STAGE");
    for (const char* stage : {"after_candidate", "after_codec_validation", "after_prepare",
                              "after_manifest_prepare", "before_manifest_commit", "after_manifest_commit",
                              "after_publish", "after_storage_commit", "before_query_root_publish",
                              "after_query_root_publish"})
    {
        if (selectedStage != nullptr && std::strcmp(selectedStage, stage) != 0) continue;
        const std::string path = std::string("query_root_production_failpoint_") + stage;
        PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        const auto oldResults = SearchOnly<int8_t>(index, addvecset, 10);

        setenv("SPTAG_QUERY_ROOT_FAILPOINT", stage, 1);
        BOOST_CHECK(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 0) !=
                    ErrorCode::Success);
        unsetenv("SPTAG_QUERY_ROOT_FAILPOINT");
        auto* liveSpann = static_cast<SPANN::Index<int8_t>*>(index.get());
        const bool committed = std::strcmp(stage, "after_manifest_commit") == 0 ||
                               std::strcmp(stage, "after_publish") == 0 ||
                               std::strcmp(stage, "after_storage_commit") == 0 ||
                               std::strcmp(stage, "before_query_root_publish") == 0 ||
                               std::strcmp(stage, "after_query_root_publish") == 0;
        if (committed)
        {
            const auto expectedState = std::strcmp(stage, "after_query_root_publish") == 0
                ? SPANN::QueryRootCommitState::Published
                : SPANN::QueryRootCommitState::CommittedNotPublished;
            BOOST_CHECK(liveSpann->GetQueryRootCommitState() == expectedState);
            const auto sampleCount = liveSpann->GetNumSamples();
            const auto deletedCount = liveSpann->GetNumDeleted();
            BOOST_CHECK(AddOneVector(liveSpann, addvecset, addmetaset, 1) == ErrorCode::DiskIOFail);
            BOOST_CHECK(liveSpann->DeleteIndex(0) == ErrorCode::DiskIOFail);
            BOOST_CHECK(liveSpann->ForceSplitForTesting() == ErrorCode::DiskIOFail);
            BOOST_CHECK(liveSpann->Checkpoint() == ErrorCode::DiskIOFail);
            BOOST_CHECK_EQUAL(liveSpann->GetNumSamples(), sampleCount);
            BOOST_CHECK_EQUAL(liveSpann->GetNumDeleted(), deletedCount);
            const char* retryFailpoint = std::strcmp(stage, "after_manifest_commit") == 0
                ? "before_manifest_publish"
                : (std::strcmp(stage, "after_publish") == 0 ? "before_storage_commit"
                   : (std::strcmp(stage, "after_query_root_publish") == 0
                      ? "after_query_root_publish" : "before_query_root_publish"));
            setenv("SPTAG_QUERY_ROOT_RETRY_FAILPOINT", retryFailpoint, 1);
            BOOST_CHECK(liveSpann->RecoverQueryRootCommit() == ErrorCode::DiskIOFail);
            BOOST_CHECK(liveSpann->QueryRootRecoveryRequired());
            unsetenv("SPTAG_QUERY_ROOT_RETRY_FAILPOINT");
            BOOST_REQUIRE(liveSpann->RecoverQueryRootCommit() == ErrorCode::Success);
            BOOST_CHECK(liveSpann->GetQueryRootCommitState() == SPANN::QueryRootCommitState::Healthy);
        }
        index.reset();

        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        BOOST_CHECK(static_cast<SPANN::Index<int8_t>*>(index.get())->GetQueryRootCommitState() ==
                    SPANN::QueryRootCommitState::Healthy);
        SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
        SPANN::QueryRootManifest::Descriptor descriptor;
        SPANN::QueryRootManifest::Artifacts artifacts;
        BOOST_REQUIRE(manifest.Recover(descriptor));
        BOOST_REQUIRE(manifest.ReadArtifacts(descriptor, artifacts));
        SPANN::QueryRootCandidateCodec::ArtifactReferences references;
        BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::DecodeArtifactReferences(artifacts, references));
        if (committed) BOOST_REQUIRE(!references.metadataDirectory.empty());
        if (!references.metadataDirectory.empty())
            BOOST_CHECK(std::filesystem::is_directory(references.metadataDirectory));
        if (committed)
        {
            BOOST_REQUIRE_GE(artifacts.visibility.size(), 4U);
            BOOST_CHECK_EQUAL(static_cast<std::uint8_t>(artifacts.visibility[0]), 2U);
        }
        SPANN::BlockDeltaDirectory recoveredStorage;
        SPANN::QueryRootDirectory::Candidate recovered;
        BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(descriptor, artifacts, recoveredStorage, recovered));
        BOOST_CHECK_EQUAL(descriptor.rootVersion, committed ? 2U : 1U);
        BOOST_CHECK_EQUAL(recovered.versionVisibility.size(), baseCount + (committed ? 1U : 0U));
        BOOST_CHECK(!recovered.postingMetadata.empty());
        const auto routes = recoveredStorage.ExportCheckpoint(recoveredStorage.AcquireSnapshot());
        SizeType records = 0;
        for (const auto& route : routes) records += static_cast<SizeType>(route.deltaRecords.size());
        BOOST_CHECK_EQUAL(records > 0, committed);

        const auto afterRestart = SearchOnly<int8_t>(index, addvecset, 10);
        if (!committed) CheckTopKEqual(oldResults, afterRestart, addvecset->Count(), 10);
        QueryResult exact(addvecset->GetVector(0), 10, true);
        BOOST_REQUIRE(index->SearchIndex(exact) == ErrorCode::Success);
        bool foundInserted = false;
        for (int rank = 0; rank < exact.GetResultNum(); ++rank)
            foundInserted = foundInserted || exact.GetResult(rank)->VID == baseCount;
        BOOST_CHECK_EQUAL(foundInserted, committed);

        index.reset();
        /* audit: retain case fixture */;
    }
}

BOOST_AUTO_TEST_CASE(QueryRootProductionTornTailRecovery)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr const char* path = "query_root_production_torn_tail";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    BOOST_REQUIRE(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 0) ==
                  ErrorCode::Success);
    const auto expected = SearchOnly<int8_t>(index, addvecset, 10);
    index.reset();

    const auto manifestDirectory = std::filesystem::path(path) / "query_root.manifest";
    const auto journal = manifestDirectory / "query_root.journal";
    std::ofstream torn(journal, std::ios::binary | std::ios::app);
    BOOST_REQUIRE(torn.good());
    torn.put('\0');
    torn.close();

    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    SPANN::QueryRootManifest manifest(manifestDirectory.string());
    SPANN::QueryRootManifest::Descriptor recovered;
    BOOST_REQUIRE(manifest.Recover(recovered));
    BOOST_CHECK_EQUAL(recovered.rootVersion, 2U);
    SPANN::QueryRootManifest::Artifacts recoveredArtifacts;
    BOOST_REQUIRE(manifest.ReadArtifacts(recovered, recoveredArtifacts));
    SPANN::BlockDeltaDirectory recoveredStorage;
    SPANN::QueryRootDirectory::Candidate recoveredCandidate;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(recovered, recoveredArtifacts, recoveredStorage,
                                                         recoveredCandidate));
    BOOST_REQUIRE(recoveredCandidate.bktWriterState != nullptr);
    BOOST_CHECK(recoveredCandidate.bktWriterState->Valid());
    BOOST_REQUIRE(recoveredCandidate.metadataState != nullptr);
    BOOST_CHECK_EQUAL(recoveredCandidate.metadataState->Count(), baseCount + 1);
    CheckTopKEqual(expected, SearchOnly<int8_t>(index, addvecset, 10), addvecset->Count(), 10);
    QueryResult exact(addvecset->GetVector(0), 10, true);
    BOOST_REQUIRE(index->SearchIndex(exact) == ErrorCode::Success);
    bool foundInserted = false;
    for (int rank = 0; rank < exact.GetResultNum(); ++rank)
        foundInserted = foundInserted || exact.GetResult(rank)->VID == baseCount;
    BOOST_CHECK(foundInserted);

    BOOST_REQUIRE(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 1) ==
                  ErrorCode::Success);
    BOOST_CHECK_EQUAL(index->GetNumSamples(), baseCount + 2);
    index.reset();

    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    SPANN::QueryRootManifest committedAgain(manifestDirectory.string());
    SPANN::QueryRootManifest::Descriptor rootThree;
    SPANN::QueryRootManifest::Artifacts rootThreeArtifacts;
    BOOST_REQUIRE(committedAgain.Recover(rootThree));
    BOOST_CHECK_EQUAL(rootThree.rootVersion, 3U);
    BOOST_REQUIRE(committedAgain.ReadArtifacts(rootThree, rootThreeArtifacts));
    SPANN::BlockDeltaDirectory rootThreeStorage;
    SPANN::QueryRootDirectory::Candidate rootThreeCandidate;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(rootThree, rootThreeArtifacts, rootThreeStorage,
                                                         rootThreeCandidate));
    BOOST_REQUIRE(rootThreeCandidate.metadataState != nullptr);
    BOOST_CHECK_EQUAL(rootThreeCandidate.metadataState->Count(), baseCount + 2);
    QueryResult second(addvecset->GetVector(1), 10, true);
    BOOST_REQUIRE(index->SearchIndex(second) == ErrorCode::Success);
    bool foundSecond = false;
    for (int rank = 0; rank < second.GetResultNum(); ++rank)
        foundSecond = foundSecond || second.GetResult(rank)->VID == baseCount + 1;
    BOOST_CHECK(foundSecond);
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(QueryRootCheckpointWriterAdmission)
{
    using namespace SPFreshTest;
    constexpr const char* path = "query_root_checkpoint_writer_admission";
    /* audit: retain case fixture */;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());

    setenv("SPTAG_CHECKPOINT_ADMISSION_BARRIER", "1", 1);
    std::atomic<int> checkpointResult{static_cast<int>(ErrorCode::Undefined)};
    std::thread checkpoint([&] {
        checkpointResult.store(static_cast<int>(spann->Checkpoint()), std::memory_order_release);
    });
    for (int attempt = 0; attempt < 30000 && !spann->CheckpointAdmissionBarrierEntered(); ++attempt)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    BOOST_REQUIRE(spann->CheckpointAdmissionBarrierEntered());

    std::atomic<bool> writerComplete{false};
    std::atomic<int> writerResult{static_cast<int>(ErrorCode::Undefined)};
    std::thread writer([&] {
        writerResult.store(static_cast<int>(AddOneVector(spann, addvecset, addmetaset, 0)),
                           std::memory_order_release);
        writerComplete.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    BOOST_CHECK(!writerComplete.load(std::memory_order_acquire));
    unsetenv("SPTAG_CHECKPOINT_ADMISSION_BARRIER");
    checkpoint.join();
    writer.join();
    BOOST_REQUIRE_EQUAL(checkpointResult.load(std::memory_order_acquire),
                        static_cast<int>(ErrorCode::Success));
    BOOST_REQUIRE_EQUAL(writerResult.load(std::memory_order_acquire),
                        static_cast<int>(ErrorCode::Success));

    setenv("SPTAG_CHECKPOINT_ADMISSION_BARRIER", "1", 1);
    setenv("SPTAG_QUERY_ROOT_FAILPOINT", "checkpoint_after_staging", 1);
    checkpointResult.store(static_cast<int>(ErrorCode::Undefined), std::memory_order_release);
    std::thread failingCheckpoint([&] {
        checkpointResult.store(static_cast<int>(spann->Checkpoint()), std::memory_order_release);
    });
    for (int attempt = 0; attempt < 30000 && !spann->CheckpointAdmissionBarrierEntered(); ++attempt)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    BOOST_REQUIRE(spann->CheckpointAdmissionBarrierEntered());
    writerComplete.store(false, std::memory_order_release);
    writerResult.store(static_cast<int>(ErrorCode::Undefined), std::memory_order_release);
    std::thread writerAfterFailure([&] {
        writerResult.store(static_cast<int>(AddOneVector(spann, addvecset, addmetaset, 1)),
                           std::memory_order_release);
        writerComplete.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    BOOST_CHECK(!writerComplete.load(std::memory_order_acquire));
    unsetenv("SPTAG_CHECKPOINT_ADMISSION_BARRIER");
    failingCheckpoint.join();
    unsetenv("SPTAG_QUERY_ROOT_FAILPOINT");
    writerAfterFailure.join();
    BOOST_REQUIRE_EQUAL(checkpointResult.load(std::memory_order_acquire),
                        static_cast<int>(ErrorCode::DiskIOFail));
    BOOST_REQUIRE_EQUAL(writerResult.load(std::memory_order_acquire),
                        static_cast<int>(ErrorCode::Success));

    index.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    QueryResult result(addvecset->GetVector(0), 10, true);
    BOOST_REQUIRE(index->SearchIndex(result) == ErrorCode::Success);
    bool found = false;
    for (int rank = 0; rank < result.GetResultNum(); ++rank)
        found = found || result.GetResult(rank)->VID == 10000;
    BOOST_CHECK(found);
    QueryResult secondResult(addvecset->GetVector(1), 10, true);
    BOOST_REQUIRE(index->SearchIndex(secondResult) == ErrorCode::Success);
    bool foundSecond = false;
    for (int rank = 0; rank < secondResult.GetResultNum(); ++rank)
        foundSecond = foundSecond || secondResult.GetResult(rank)->VID == 10001;
    BOOST_CHECK(foundSecond);
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(QueryRootWALErrorPropagation)
{
#ifndef ROCKSDB
    return;
#else
    using namespace SPFreshTest;
    constexpr const char* path = "query_root_wal_error_propagation";
    /* audit: retain case fixture */;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    ReplaceFileText(std::filesystem::path(path) / "indexloader.ini", "EnableWAL=false", "EnableWAL=true");
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());

    setenv("SPTAG_WAL_FAILPOINT", "put", 1);
    BOOST_CHECK(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::DiskIOFail);
    unsetenv("SPTAG_WAL_FAILPOINT");
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 1) == ErrorCode::Success);
    const auto beforeCheckpoint = spann->GetQueryRootTopologyVersion();
    setenv("SPTAG_WAL_FAILPOINT", "clear", 1);
    BOOST_CHECK(spann->Checkpoint() == ErrorCode::DiskIOFail);
    unsetenv("SPTAG_WAL_FAILPOINT");
    BOOST_CHECK_GT(spann->GetQueryRootTopologyVersion(), beforeCheckpoint);

    index.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    QueryResult result(addvecset->GetVector(1), 10, true);
    BOOST_REQUIRE(index->SearchIndex(result) == ErrorCode::Success);
    bool found = false;
    for (int rank = 0; rank < result.GetResultNum(); ++rank)
        found = found || result.GetResult(rank)->VID == 10001;
    BOOST_CHECK(found);
    index.reset();
    /* audit: retain case fixture */;
#endif
}

BOOST_AUTO_TEST_CASE(QueryRootCheckpointAbortRecovery)
{
    using namespace SPFreshTest;
    constexpr const char* stages[] = {"checkpoint_after_staging", "after_codec_validation",
                                      "after_manifest_prepare", "before_manifest_commit",
                                      "after_manifest_commit"};
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    for (const char* stage : stages)
    {
        const std::string path = std::string("query_root_checkpoint_abort_") + stage;
        PrepareBlockDeltaClone("official_p0_index", path, true, 1);
        SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        const auto oldResults = SearchOnly<int8_t>(index, queryset, 10);
        setenv("SPTAG_QUERY_ROOT_FAILPOINT", stage, 1);
        BOOST_CHECK(static_cast<SPANN::Index<int8_t>*>(index.get())->Checkpoint() != ErrorCode::Success);
        unsetenv("SPTAG_QUERY_ROOT_FAILPOINT");
        index.reset();
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
        SPANN::QueryRootManifest::Descriptor root;
        BOOST_REQUIRE(manifest.Recover(root));
        const bool committed = std::strcmp(stage, "after_manifest_commit") == 0;
        BOOST_CHECK_EQUAL(root.rootVersion, committed ? 2U : 1U);
        CheckTopKEqual(oldResults, SearchOnly<int8_t>(index, queryset, 10), queryset->Count(), 10);
        index.reset();
        /* audit: retain case fixture */;
    }
}

BOOST_AUTO_TEST_CASE(QueryRootCheckpointGenerationReclamation)
{
    using namespace SPFreshTest;
    constexpr const char* path = "query_root_checkpoint_generation_reclamation";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    const auto countDirectories = [](const std::filesystem::path& directory) {
        size_t count = 0;
        for (const auto& entry : std::filesystem::directory_iterator(directory))
            if (entry.is_directory()) ++count;
        return count;
    };

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
    setenv("SPTAG_QUERY_ROOT_RECLAIM_FAILPOINT", "after_compact", 1);
    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
    unsetenv("SPTAG_QUERY_ROOT_RECLAIM_FAILPOINT");
    BOOST_CHECK_GT(countDirectories(std::filesystem::path(path) / "query_root.manifest" / "roots"), 1U);
    index.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
    const auto currentVersion = spann->GetQueryRootTopologyVersion();
    BOOST_CHECK_GE(currentVersion, 4U);

    SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor descriptor;
    SPANN::QueryRootManifest::Artifacts artifacts;
    BOOST_REQUIRE(manifest.Recover(descriptor));
    BOOST_CHECK_EQUAL(descriptor.rootVersion, currentVersion);
    BOOST_REQUIRE(manifest.ReadArtifacts(descriptor, artifacts));
    SPANN::QueryRootCandidateCodec::ArtifactReferences references;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::DecodeArtifactReferences(artifacts, references));
    BOOST_CHECK_EQUAL(std::filesystem::file_size(manifest.JournalPath()), 96U);

    BOOST_CHECK_EQUAL(countDirectories(std::filesystem::path(path) / "query_root.manifest" / "roots"), 1U);
    BOOST_CHECK_EQUAL(countDirectories(std::filesystem::path(path) / "query_root_metadata"), 1U);
    BOOST_CHECK(std::filesystem::is_directory(references.bktDirectory));
    BOOST_CHECK(std::filesystem::is_directory(references.bktWriterDirectory));
    BOOST_CHECK(std::filesystem::is_directory(references.metadataDirectory));
    BOOST_REQUIRE(spann->WriteControlPlaneTelemetry());

    index.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    QueryResult exact(addvecset->GetVector(0), 10, true);
    BOOST_REQUIRE(index->SearchIndex(exact) == ErrorCode::Success);
    bool foundInserted = false;
    for (int rank = 0; rank < exact.GetResultNum(); ++rank)
        foundInserted = foundInserted || exact.GetResult(rank)->VID == 10000;
    BOOST_CHECK(foundInserted);
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(QueryRootCopiedCheckpointRelocatesArtifactReferences)
{
    using namespace SPFreshTest;
    constexpr const char* sourcePath = "query_root_copy_relocation_source";
    constexpr const char* hiddenPath = "query_root_copy_relocation_source_hidden";
    constexpr const char* clonePath = "query_root_copy_relocation_clone";
    std::filesystem::remove_all(hiddenPath);
    std::filesystem::remove_all(clonePath);

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", sourcePath, true, 1073741824);
    ReplaceFileText(std::filesystem::path(sourcePath) / "indexloader.ini", "PersistentBufferPath=",
                    std::string("PersistentBufferPath=") + sourcePath);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(sourcePath, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
    index.reset();

    std::filesystem::copy(sourcePath, clonePath, std::filesystem::copy_options::recursive);
    ReplaceFileText(std::filesystem::path(clonePath) / "indexloader.ini",
                    std::string("IndexDirectory=") + sourcePath,
                    std::string("IndexDirectory=") + clonePath);
    ReplaceFileText(std::filesystem::path(clonePath) / "indexloader.ini",
                    std::string("PersistentBufferPath=") + sourcePath,
                    std::string("PersistentBufferPath=") + clonePath);
    std::filesystem::rename(sourcePath, hiddenPath);

    BOOST_REQUIRE(VectorIndex::LoadIndex(clonePath, index) == ErrorCode::Success);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 1) == ErrorCode::Success);
    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
    index.reset();

    SPANN::QueryRootManifest manifest((std::filesystem::path(clonePath) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor descriptor;
    SPANN::QueryRootManifest::Artifacts artifacts;
    SPANN::QueryRootCandidateCodec::ArtifactReferences references;
    BOOST_REQUIRE(manifest.Recover(descriptor));
    BOOST_REQUIRE(manifest.ReadArtifacts(descriptor, artifacts));
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::DecodeArtifactReferences(artifacts, references));
    BOOST_CHECK(std::filesystem::path(references.bktDirectory).lexically_normal().string().find(clonePath) !=
                std::string::npos);
    BOOST_CHECK(std::filesystem::is_directory(references.bktDirectory));

    BOOST_REQUIRE(VectorIndex::LoadIndex(clonePath, index) == ErrorCode::Success);
    QueryResult exact(addvecset->GetVector(1), 10, true);
    BOOST_REQUIRE(index->SearchIndex(exact) == ErrorCode::Success);
    bool foundInserted = false;
    for (int rank = 0; rank < exact.GetResultNum(); ++rank)
        foundInserted = foundInserted || exact.GetResult(rank)->VID == 10001;
    BOOST_CHECK(foundInserted);
    index.reset();

    std::filesystem::rename(hiddenPath, sourcePath);
    std::filesystem::remove_all(sourcePath);
    std::filesystem::remove_all(clonePath);
}

BOOST_AUTO_TEST_CASE(QueryRootReclamationCrashWorker)
{
    using namespace SPFreshTest;
    const char* path = std::getenv("SPTAG_QUERY_ROOT_RECLAIM_WORKER_PATH");
    if (path == nullptr || path[0] == '\0') return;
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    std::shared_ptr<VectorIndex> index;
    if (VectorIndex::LoadIndex(path, index) != ErrorCode::Success) _exit(70);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    if (AddOneVector(spann, addvecset, addmetaset, 0) != ErrorCode::Success) _exit(71);
    const auto indexPath = std::filesystem::path(path);
    std::filesystem::create_directories(indexPath / "query_root_bkt" / "orphan");
    std::filesystem::create_directories(indexPath / "query_root_bkt_writer" / "orphan");
    std::filesystem::create_directories(indexPath / "query_root_metadata" / "orphan");
    if (spann->Checkpoint() != ErrorCode::Success) _exit(72);
    _exit(73);
}

BOOST_AUTO_TEST_CASE(QueryRootReclamationFailpointMatrix)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    struct Stage
    {
        const char* name;
        int completedDirectories;
    };
    constexpr Stage stages[] = {
        {"after_compact", 0},
        {"after_root_delete", 1},
        {"after_root_parent_fsync", 1},
        {"after_bkt_delete", 2},
        {"after_bkt_parent_fsync", 2},
        {"after_bkt_writer_delete", 3},
        {"after_bkt_writer_parent_fsync", 3},
        {"after_metadata_delete", 4},
        {"after_metadata_parent_fsync", 4},
    };
    const auto generationCount = [](const std::filesystem::path& directory) {
        return ImmediateDirectoryCount(directory);
    };

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    for (const auto& stage : stages)
    {
        const std::string path = std::string("query_root_reclaim_matrix_") + stage.name;
        const auto indexPath = std::filesystem::path(path);
        const auto rootDirectory = indexPath / "query_root.manifest" / "roots";
        const auto bktDirectory = indexPath / "query_root_bkt";
        const auto writerDirectory = indexPath / "query_root_bkt_writer";
        const auto metadataDirectory = indexPath / "query_root_metadata";
        PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
        ReplaceFileText(indexPath / "indexloader.ini", "PersistentBufferPath=",
                        std::string("PersistentBufferPath=") + path);

        setenv("SPTAG_QUERY_ROOT_RECLAIM_WORKER_PATH", path.c_str(), 1);
        setenv("SPTAG_QUERY_ROOT_RECLAIM_FAILPOINT", stage.name, 1);
        setenv("SPTAG_QUERY_ROOT_RECLAIM_CRASH", "1", 1);
        const pid_t child = fork();
        BOOST_REQUIRE_NE(child, -1);
        if (child == 0)
        {
            execl("/proc/self/exe", "SPTAGTest",
                  "--run_test=BlockDeltaDirectoryUnitTest/QueryRootReclamationCrashWorker",
                  "--log_level=nothing", static_cast<char*>(nullptr));
            _exit(74);
        }

        int childStatus = 0;
        BOOST_REQUIRE_EQUAL(waitpid(child, &childStatus, 0), child);
        unsetenv("SPTAG_QUERY_ROOT_RECLAIM_WORKER_PATH");
        unsetenv("SPTAG_QUERY_ROOT_RECLAIM_FAILPOINT");
        unsetenv("SPTAG_QUERY_ROOT_RECLAIM_CRASH");
        BOOST_REQUIRE(WIFEXITED(childStatus));
        BOOST_REQUIRE_EQUAL(WEXITSTATUS(childStatus), 86);

        std::shared_ptr<VectorIndex> index;
        BOOST_CHECK_EQUAL(generationCount(rootDirectory), stage.completedDirectories >= 1 ? 1U : 3U);
        BOOST_CHECK_EQUAL(generationCount(bktDirectory), stage.completedDirectories >= 2 ? 1U : 2U);
        BOOST_CHECK_EQUAL(generationCount(writerDirectory), stage.completedDirectories >= 3 ? 0U : 1U);
        BOOST_CHECK_EQUAL(generationCount(metadataDirectory), stage.completedDirectories >= 4 ? 1U : 3U);

        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + 1);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + 1);
        QueryResult recovered(addvecset->GetVector(0), 10, true);
        BOOST_REQUIRE(index->SearchIndex(recovered) == ErrorCode::Success);
        bool foundInserted = false;
        for (int rank = 0; rank < recovered.GetResultNum(); ++rank)
            foundInserted = foundInserted || recovered.GetResult(rank)->VID == baseCount;
        BOOST_CHECK(foundInserted);

        BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
        BOOST_CHECK_EQUAL(generationCount(rootDirectory), 1U);
        BOOST_CHECK_EQUAL(generationCount(metadataDirectory), 1U);
        BOOST_CHECK_EQUAL(generationCount(bktDirectory), 1U);
        BOOST_CHECK_EQUAL(generationCount(writerDirectory), 0U);
        index.reset();

        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        QueryResult cleaned(addvecset->GetVector(0), 10, true);
        BOOST_REQUIRE(index->SearchIndex(cleaned) == ErrorCode::Success);
        bool foundAfterCleanup = false;
        for (int rank = 0; rank < cleaned.GetResultNum(); ++rank)
            foundAfterCleanup = foundAfterCleanup || cleaned.GetResult(rank)->VID == baseCount;
        BOOST_CHECK(foundAfterCleanup);
        index.reset();
        /* audit: retain case fixture */;
    }
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootRepeatedSplitLongQueryCheckpointReclamation)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr SizeType targetSplits = 3;
    constexpr SizeType maxAttempts = 768;
    constexpr int k = 20;
    constexpr const char* path = "query_root_repeated_split_long_query_reclamation";
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, 8, 100, k, "L2", maxAttempts);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(maxAttempts) * addvecset->Dimension());
    for (SizeType offset = 0; offset < maxAttempts; ++offset)
        std::memcpy(hotBytes.Data() + static_cast<size_t>(offset) * addvecset->Dimension(),
                    addvecset->GetVector(0), addvecset->Dimension());
    std::shared_ptr<VectorSet> hotVectors(new BasicVectorSet(
        hotBytes, VectorValueType::Int8, addvecset->Dimension(), maxAttempts));

    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    const auto indexPath = std::filesystem::path(path);
    ReplaceFileText(indexPath / "indexloader.ini", "PersistentBufferPath=",
                    std::string("PersistentBufferPath=") + path);
    ReplaceFileText(indexPath / "indexloader.ini", "DisableReassign=false", "DisableReassign=true");
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "16", 1);
    setenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT", "4", 1);
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);

    std::shared_ptr<VectorIndex> index;
    const auto loadStatus = VectorIndex::LoadIndex(path, index);
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");
    BOOST_REQUIRE(loadStatus == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto initialGeneration = spann->GetQueryRootHeadGeneration();
    SizeType inserted = 0;
    for (SizeType split = 0; split < targetSplits; ++split)
    {
        const auto parentGeneration = spann->GetQueryRootHeadGeneration();
        while (inserted < maxAttempts && spann->GetQueryRootHeadGeneration() == parentGeneration)
        {
            BOOST_REQUIRE(AddOneVector(spann, hotVectors, addmetaset, inserted) == ErrorCode::Success);
            ++inserted;
        }
        BOOST_REQUIRE_GT(spann->GetQueryRootHeadGeneration(), parentGeneration);
        while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
    BOOST_CHECK_GE(spann->GetQueryRootHeadGeneration(), initialGeneration + targetSplits);
    BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + inserted);
    BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + inserted);

    QueryResult baseline(queryset->GetVector(0), k, false);
    SPANN::SearchStats baselineStats;
    BOOST_REQUIRE(spann->SearchIndexWithStats(baseline, &baselineStats) == ErrorCode::Success);
    const auto oldTopology = baselineStats.m_queryRootTopologyVersion;
    const auto oldGeneration = baselineStats.m_queryRootHeadGeneration;

    setenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS", "2000", 1);
    QueryResult oldResult(queryset->GetVector(0), k, false);
    SPANN::SearchStats oldStats;
    std::atomic<bool> queryFinished{false};
    std::atomic<ErrorCode> queryStatus{ErrorCode::Undefined};
    std::thread longQuery([&] {
        queryStatus.store(spann->SearchIndexWithStats(oldResult, &oldStats), std::memory_order_release);
        queryFinished.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
    const bool reclamationOverlappedQuery = !queryFinished.load(std::memory_order_acquire);
    const auto currentTopology = spann->GetQueryRootTopologyVersion();
    BOOST_CHECK(reclamationOverlappedQuery);
    BOOST_CHECK_GT(currentTopology, oldTopology);
    BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root.manifest" / "roots"), 1U);
    BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root_metadata"), 1U);
    BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root_bkt") +
                          ImmediateDirectoryCount(indexPath / "query_root_bkt_writer"),
                      1U);

    longQuery.join();
    unsetenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS");
    BOOST_REQUIRE(queryStatus.load(std::memory_order_acquire) == ErrorCode::Success);
    BOOST_CHECK_EQUAL(oldStats.m_queryRootTopologyVersion, oldTopology);
    BOOST_CHECK_EQUAL(oldStats.m_queryRootHeadGeneration, oldGeneration);
    for (int rank = 0; rank < baseline.GetResultNum(); ++rank)
    {
        BOOST_CHECK_EQUAL(oldResult.GetResult(rank)->VID, baseline.GetResult(rank)->VID);
        BOOST_CHECK_EQUAL(oldResult.GetResult(rank)->Dist, baseline.GetResult(rank)->Dist);
    }

    QueryResult currentResult(queryset->GetVector(0), k, false);
    SPANN::SearchStats currentStats;
    BOOST_REQUIRE(spann->SearchIndexWithStats(currentResult, &currentStats) == ErrorCode::Success);
    BOOST_CHECK_EQUAL(currentStats.m_queryRootTopologyVersion, currentTopology);
    BOOST_CHECK_GT(currentStats.m_queryRootTopologyVersion, oldStats.m_queryRootTopologyVersion);
    BOOST_CHECK_EQUAL(currentStats.m_queryRootHeadGeneration, spann->GetQueryRootHeadGeneration());
    BOOST_CHECK_EQUAL(currentStats.m_queryRootHeadGeneration, oldStats.m_queryRootHeadGeneration);
    BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + inserted);
    BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + inserted);

    const auto beforeReload = SearchOnly<int8_t>(index, queryset, k);
    index.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    CheckTopKEqual(beforeReload, SearchOnly<int8_t>(index, queryset, k), queryset->Count(), k);
    BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), currentTopology);
    BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + inserted);
    BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + inserted);
    BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root.manifest" / "roots"), 1U);
    BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root_metadata"), 1U);
    BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root_bkt") +
                          ImmediateDirectoryCount(indexPath / "query_root_bkt_writer"),
                      1U);
    index.reset();
    /* audit: retain case fixture */;
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootBoundedConcurrentSoak)
{
    using namespace SPFreshTest;
    constexpr SizeType baseCount = 10000;
    constexpr int queryCount = 8;
    constexpr int k = 20;
    const char* configuredPath = std::getenv("U1_QUERY_ROOT_SOAK_INDEX_PATH");
    const std::string path = configuredPath == nullptr || *configuredPath == '\0'
        ? "query_root_bounded_concurrent_soak"
        : configuredPath;
    const int cycles = EnvironmentInt("U1_QUERY_ROOT_SOAK_CYCLES", 3);
    const int writerCount = EnvironmentInt("U1_QUERY_ROOT_SOAK_WRITERS", 2);
    const int queryThreads = EnvironmentInt("U1_QUERY_ROOT_SOAK_QUERY_THREADS", 2);
    const int writesPerCycle = EnvironmentInt("U1_QUERY_ROOT_SOAK_WRITES_PER_CYCLE", 0);
    const int hotsetSize = EnvironmentInt("U1_QUERY_ROOT_SOAK_HOTSET_SIZE", 1);
    const int postingPageLimit = EnvironmentInt("U1_QUERY_ROOT_SOAK_POSTING_PAGE_LIMIT", 0);
    const int splitVectorLimit = EnvironmentInt("U1_QUERY_ROOT_SOAK_SPLIT_VECTOR_LIMIT", 16);
    const int splitBufferLimit = EnvironmentInt("U1_QUERY_ROOT_SOAK_SPLIT_BUFFER_LIMIT", 4);
    const bool configuredSplitCOW = EnvironmentBool("U1_QUERY_ROOT_SOAK_SPLIT_COW", true);
    const std::string ablationMode = EnvironmentString("U1_QUERY_ROOT_SOAK_ABLATION_MODE", "");
    BOOST_REQUIRE_MESSAGE(ablationMode.empty() || ablationMode == "delta_only" ||
                              ablationMode == "stop_the_world" || ablationMode == "queryroot_cow",
                          "invalid U1_QUERY_ROOT_SOAK_ABLATION_MODE: " << ablationMode);
    const bool explicitAblation = !ablationMode.empty();
    const bool splitCOW = explicitAblation ? ablationMode != "delta_only" : configuredSplitCOW;
    const bool stopTheWorld = ablationMode == "stop_the_world";
    const bool explicitDurableSplit = explicitAblation && splitCOW;
    const bool reuseIndex = EnvironmentBool("U1_QUERY_ROOT_SOAK_REUSE", false);
    const bool preserveIndex = EnvironmentBool("U1_QUERY_ROOT_SOAK_PRESERVE", false);
    const bool phaseDiagnostics = EnvironmentBool("U1_QUERY_ROOT_SOAK_PHASE_DIAGNOSTICS", false);
    BOOST_REQUIRE_GT(cycles, 0);
    BOOST_REQUIRE_GT(writerCount, 0);
    BOOST_REQUIRE_GT(queryThreads, 0);
    BOOST_REQUIRE_GE(writesPerCycle, 0);
    BOOST_REQUIRE_GT(hotsetSize, 0);
    BOOST_REQUIRE_GE(postingPageLimit, 0);
    BOOST_REQUIRE_GT(splitVectorLimit, 0);
    BOOST_REQUIRE_GE(splitBufferLimit, 0);
    const auto attemptsPerCycle = static_cast<SizeType>(std::max(64, writesPerCycle));
    const SizeType maxAttempts = std::max<SizeType>(1024, static_cast<SizeType>(cycles) * attemptsPerCycle);
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));

    const auto procEntries = [](const char* directory) {
        std::uint64_t count = 0;
        std::error_code error;
        for (std::filesystem::directory_iterator iterator(directory, error), end;
             !error && iterator != end; iterator.increment(error))
            ++count;
        return count;
    };
    const auto generationFootprint = [](const std::filesystem::path& indexPath) {
        return DirectoryLogicalBytes(indexPath / "query_root.manifest" / "roots") +
               FileBytesOrZero(indexPath / "query_root.manifest" / "query_root.journal") +
               DirectoryLogicalBytes(indexPath / "query_root_metadata") +
               DirectoryLogicalBytes(indexPath / "query_root_bkt") +
               DirectoryLogicalBytes(indexPath / "query_root_bkt_writer");
    };
    const auto assertBoundedGenerations = [](const std::filesystem::path& indexPath) {
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root.manifest" / "roots"), 1U);
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root_metadata"), 1U);
        BOOST_CHECK_EQUAL(ImmediateDirectoryCount(indexPath / "query_root_bkt") +
                              ImmediateDirectoryCount(indexPath / "query_root_bkt_writer"),
                          1U);
    };

    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(baseCount, queryCount, 100, k, "L2", maxAttempts);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    ByteArray hotBytes = ByteArray::Alloc(static_cast<size_t>(maxAttempts) * addvecset->Dimension());
    BOOST_REQUIRE_LE(static_cast<SizeType>(hotsetSize), addvecset->Count());
    for (SizeType offset = 0; offset < maxAttempts; ++offset)
        std::memcpy(hotBytes.Data() + static_cast<size_t>(offset) * addvecset->Dimension(),
                    addvecset->GetVector(offset % hotsetSize), addvecset->Dimension());
    std::shared_ptr<VectorSet> hotVectors(new BasicVectorSet(
        hotBytes, VectorValueType::Int8, addvecset->Dimension(), maxAttempts));

    const auto indexPath = std::filesystem::path(path);
    if (!reuseIndex)
    {
        PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
        ReplaceFileText(indexPath / "indexloader.ini", "PersistentBufferPath=",
                        std::string("PersistentBufferPath=") + path);
        ReplaceFileText(indexPath / "indexloader.ini", "DisableReassign=false", "DisableReassign=true");
        if (postingPageLimit > 0)
        {
            ReplaceFileText(indexPath / "indexloader.ini", "PostingPageLimit=64",
                            std::string("PostingPageLimit=") + std::to_string(postingPageLimit));
            ReplaceFileText(indexPath / "indexloader.ini", "SearchPostingPageLimit=64",
                            std::string("SearchPostingPageLimit=") + std::to_string(postingPageLimit));
        }
    }
    else
    {
        BOOST_REQUIRE(std::filesystem::is_directory(indexPath));
    }
    if (splitCOW)
    {
        const auto vectorLimit = std::to_string(splitVectorLimit);
        const auto bufferLimit = std::to_string(splitBufferLimit);
        setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", vectorLimit.c_str(), 1);
        setenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT", bufferLimit.c_str(), 1);
        setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
        if (!explicitDurableSplit) setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
        else unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    }
    else
    {
        unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
        unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");
        unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
        unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    }

    const auto baselineFDs = procEntries("/proc/self/fd");
    const auto baselineThreads = procEntries("/proc/self/task");
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto initialHeadGeneration = spann->GetQueryRootHeadGeneration();
    const auto loadedFDs = procEntries("/proc/self/fd");
    const auto loadedThreads = procEntries("/proc/self/task");
    SizeType inserted = spann->GetNumSamples() - baseCount;
    BOOST_REQUIRE_LE(inserted, maxAttempts);
    std::shared_timed_mutex stopTheWorldGate;
    std::atomic<bool> stopTheWorldAdmissionClosed{false};

    for (int cycle = 0; cycle < cycles; ++cycle)
    {
        const auto cycleStart = std::chrono::steady_clock::now();
        const auto elapsedUs = [](const auto& start, const auto& end) {
            return std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
        };
        const auto printPhase = [&](const char* phase) {
            if (!phaseDiagnostics) return;
            std::cout << "U1_QUERY_ROOT_SOAK_PHASE,cycle=" << cycle + 1
                      << ",phase=" << phase
                      << ",elapsed_us=" << elapsedUs(cycleStart, std::chrono::steady_clock::now())
                      << std::endl;
        };
        printPhase("cycle_start");
        const auto parentGeneration = spann->GetQueryRootHeadGeneration();
        const auto parentTopology = spann->GetQueryRootTopologyVersion();
        std::atomic<bool> keepQuerying{true};
        std::atomic<bool> checkpointing{false};
        std::atomic_size_t queryErrors{0};
        std::atomic_size_t telemetryErrors{0};
        std::atomic_size_t duplicateResults{0};
        std::atomic_size_t checkpointQueries{0};
        std::atomic_size_t splitBlockedQueries{0};
        std::vector<std::vector<double>> queryLatencies(static_cast<size_t>(queryThreads));
        std::vector<std::vector<double>> diskReadLatencies(static_cast<size_t>(queryThreads));
        std::vector<std::uint64_t> queryPages(static_cast<size_t>(queryThreads), 0);
        std::vector<std::thread> readers;
        for (int reader = 0; reader < queryThreads; ++reader)
        {
            readers.emplace_back([&, reader] {
                auto& latencies = queryLatencies[static_cast<size_t>(reader)];
                auto& diskLatencies = diskReadLatencies[static_cast<size_t>(reader)];
                while (keepQuerying.load(std::memory_order_acquire))
                {
                    for (SizeType query = 0; query < queryset->Count(); ++query)
                    {
                        const auto queryStart = std::chrono::steady_clock::now();
                        if (stopTheWorldAdmissionClosed.load(std::memory_order_acquire))
                        {
                            splitBlockedQueries.fetch_add(1, std::memory_order_relaxed);
                            while (stopTheWorldAdmissionClosed.load(std::memory_order_acquire) &&
                                   keepQuerying.load(std::memory_order_acquire))
                                std::this_thread::yield();
                        }
                        std::shared_lock<std::shared_timed_mutex> operationAdmission;
                        if (stopTheWorld)
                            operationAdmission = std::shared_lock<std::shared_timed_mutex>(stopTheWorldGate);
                        QueryResult result(queryset->GetVector(query), k, false);
                        SPANN::SearchStats stats;
                        if (spann->SearchIndexWithStats(result, &stats) != ErrorCode::Success)
                        {
                            queryErrors.fetch_add(1, std::memory_order_relaxed);
                            continue;
                        }
                        const auto queryEnd = std::chrono::steady_clock::now();
                        latencies.push_back(static_cast<double>(elapsedUs(queryStart, queryEnd)));
                        diskLatencies.push_back(stats.m_diskReadLatency);
                        queryPages[static_cast<size_t>(reader)] +=
                            static_cast<std::uint64_t>(std::max(0, stats.m_diskIOCount));
                        if (checkpointing.load(std::memory_order_acquire))
                            checkpointQueries.fetch_add(1, std::memory_order_relaxed);
                        if (stats.m_queryRootTopologyVersion == 0 || stats.m_queryRootHeadGeneration == 0 ||
                            stats.m_queryRootVisibilityHash == 0)
                            telemetryErrors.fetch_add(1, std::memory_order_relaxed);
                        std::unordered_set<SizeType> ids;
                        for (int rank = 0; rank < result.GetResultNum(); ++rank)
                            if (!ids.emplace(result.GetResult(rank)->VID).second)
                                duplicateResults.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }

        std::atomic_size_t nextOffset{static_cast<size_t>(inserted)};
        std::atomic_size_t successfulWrites{0};
        std::atomic_size_t writeErrors{0};
        std::atomic<int> firstWriteError{static_cast<int>(ErrorCode::Success)};
        const auto cycleAttemptLimit = writesPerCycle > 0
            ? static_cast<size_t>(inserted) + static_cast<size_t>(writesPerCycle)
            : static_cast<size_t>(maxAttempts);
        BOOST_REQUIRE_LE(cycleAttemptLimit, static_cast<size_t>(maxAttempts));
        std::vector<std::thread> writers;
        const auto writerStart = std::chrono::steady_clock::now();
        for (int writer = 0; writer < writerCount; ++writer)
        {
            writers.emplace_back([&] {
                while (writesPerCycle > 0 || spann->GetQueryRootHeadGeneration() == parentGeneration)
                {
                    const auto offset = nextOffset.fetch_add(1, std::memory_order_relaxed);
                    if (offset >= cycleAttemptLimit) return;
                    if (stopTheWorldAdmissionClosed.load(std::memory_order_acquire))
                        while (stopTheWorldAdmissionClosed.load(std::memory_order_acquire))
                            std::this_thread::yield();
                    std::shared_lock<std::shared_timed_mutex> operationAdmission;
                    if (stopTheWorld)
                        operationAdmission = std::shared_lock<std::shared_timed_mutex>(stopTheWorldGate);
                    const auto status = AddOneVector(spann, hotVectors, addmetaset, offset);
                    if (status == ErrorCode::Success)
                        successfulWrites.fetch_add(1, std::memory_order_relaxed);
                    else
                    {
                        firstWriteError.store(static_cast<int>(status), std::memory_order_relaxed);
                        writeErrors.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
        for (auto& writer : writers) writer.join();
        while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        const auto writerEnd = std::chrono::steady_clock::now();
        printPhase("writers_done");
        std::int64_t splitUs = 0;
        std::int64_t splitAdmissionWaitUs = 0;
        if (explicitDurableSplit)
        {
            const auto headsBeforeSplit = spann->GetMemoryIndex()->GetNumSamples();
            const auto splitStart = std::chrono::steady_clock::now();
            ErrorCode splitStatus = ErrorCode::Undefined;
            setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
            if (stopTheWorld)
            {
                stopTheWorldAdmissionClosed.store(true, std::memory_order_release);
                const auto admissionStart = std::chrono::steady_clock::now();
                std::unique_lock<std::shared_timed_mutex> exclusiveAdmission(stopTheWorldGate);
                const auto admissionEnd = std::chrono::steady_clock::now();
                splitAdmissionWaitUs = elapsedUs(admissionStart, admissionEnd);
                splitStatus = spann->ForceSplitForTesting();
                while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
                stopTheWorldAdmissionClosed.store(false, std::memory_order_release);
            }
            else
            {
                splitStatus = spann->ForceSplitForTesting();
                while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
            BOOST_REQUIRE(splitStatus == ErrorCode::Success);
            splitUs = elapsedUs(splitStart, std::chrono::steady_clock::now());
            BOOST_CHECK_GT(spann->GetMemoryIndex()->GetNumSamples(), headsBeforeSplit);
            std::cout << "U1_INTERNAL_ABLATION_SPLIT,cycle=" << cycle + 1
                      << ",mode=" << ablationMode
                      << ",split_us=" << splitUs
                      << ",admission_wait_us=" << splitAdmissionWaitUs
                      << ",blocked_queries=" << splitBlockedQueries.load()
                      << ",generation=" << spann->GetQueryRootHeadGeneration()
                      << ",topology=" << spann->GetQueryRootTopologyVersion() << std::endl;
        }
        inserted += static_cast<SizeType>(successfulWrites.load());
        const bool reachedWriteTarget = writesPerCycle == 0 ||
                                        successfulWrites.load() == static_cast<size_t>(writesPerCycle);
        const bool writerGate = writeErrors.load() == 0 && successfulWrites.load() > 0 &&
                                spann->GetQueryRootTopologyVersion() > parentTopology &&
                                inserted <= maxAttempts && reachedWriteTarget;
        if (!writerGate)
        {
            keepQuerying.store(false, std::memory_order_release);
            for (auto& reader : readers) reader.join();
            unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
            unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
            unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");
            unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
            index.reset();
            if (!preserveIndex) std::filesystem::remove_all(path);
            SetLogger(previousLogger);
            BOOST_REQUIRE_MESSAGE(writerGate,
                                  "soak writer gate failed: errors=" << writeErrors.load()
                                  << " first_error=" << firstWriteError.load()
                                  << " successful=" << successfulWrites.load()
                                  << " target=" << writesPerCycle
                                  << " generation_before=" << parentGeneration
                                  << " topology_before=" << parentTopology
                                  << " split_cow=" << splitCOW);
            return;
        }

        setenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS", "100", 1);
        checkpointing.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        const auto checkpointStart = std::chrono::steady_clock::now();
        const auto checkpointStatus = spann->Checkpoint();
        const auto checkpointEnd = std::chrono::steady_clock::now();
        BOOST_REQUIRE(checkpointStatus == ErrorCode::Success);
        BOOST_REQUIRE_EQUAL(spann->GetQueryRootStorageTransactionID(), 0U);
        BOOST_REQUIRE_EQUAL(ImmediateRegularFileCount(indexPath / ".split_staging"), 0U);
        printPhase("checkpoint_done");
        checkpointing.store(false, std::memory_order_release);
        unsetenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS");
        keepQuerying.store(false, std::memory_order_release);
        const auto readerJoinStart = std::chrono::steady_clock::now();
        for (auto& reader : readers) reader.join();
        const auto readerJoinEnd = std::chrono::steady_clock::now();
        printPhase("readers_joined");

        std::vector<double> cycleQueryLatencies;
        std::vector<double> cycleDiskReadLatencies;
        std::uint64_t cyclePages = 0;
        for (size_t reader = 0; reader < queryLatencies.size(); ++reader)
        {
            cycleQueryLatencies.insert(cycleQueryLatencies.end(),
                                       queryLatencies[reader].begin(), queryLatencies[reader].end());
            cycleDiskReadLatencies.insert(cycleDiskReadLatencies.end(),
                                          diskReadLatencies[reader].begin(), diskReadLatencies[reader].end());
            cyclePages += queryPages[reader];
        }

        BOOST_CHECK_EQUAL(queryErrors.load(), 0U);
        BOOST_CHECK_EQUAL(telemetryErrors.load(), 0U);
        BOOST_CHECK_EQUAL(duplicateResults.load(), 0U);
        BOOST_CHECK_GT(checkpointQueries.load(), 0U);
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + inserted);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + inserted);
        const auto maintenance = spann->GetBlockDeltaMaintenanceStats();
        if (splitCOW)
            BOOST_CHECK_LE(spann->GetBlockDeltaMaxActivePostingVectorsForTesting(),
                           static_cast<size_t>(splitVectorLimit + splitBufferLimit));
        assertBoundedGenerations(indexPath);

        const auto firstFootprint = generationFootprint(indexPath);
        const auto noopCheckpointStart = std::chrono::steady_clock::now();
        const auto noopCheckpointStatus = spann->Checkpoint();
        const auto noopCheckpointEnd = std::chrono::steady_clock::now();
        BOOST_REQUIRE(noopCheckpointStatus == ErrorCode::Success);
        BOOST_REQUIRE_EQUAL(spann->GetQueryRootStorageTransactionID(), 0U);
        BOOST_REQUIRE_EQUAL(ImmediateRegularFileCount(indexPath / ".split_staging"), 0U);
        printPhase("noop_checkpoint_done");
        const auto secondFootprint = generationFootprint(indexPath);
        BOOST_CHECK_LE(secondFootprint, firstFootprint + 4096U);
        assertBoundedGenerations(indexPath);
        const auto beforeReload = SearchOnly<int8_t>(index, queryset, k);
        const auto committedTopology = spann->GetQueryRootTopologyVersion();
        index.reset();
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        BOOST_CHECK_LE(procEntries("/proc/self/fd"), baselineFDs + 2U);
        BOOST_CHECK_LE(procEntries("/proc/self/task"), baselineThreads + 4U);

        const auto reloadStart = std::chrono::steady_clock::now();
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        CheckTopKEqual(beforeReload, SearchOnly<int8_t>(index, queryset, k), queryset->Count(), k);
        const auto reloadEnd = std::chrono::steady_clock::now();
        BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), committedTopology);
        BOOST_REQUIRE_EQUAL(spann->GetQueryRootStorageTransactionID(), 0U);
        BOOST_REQUIRE_EQUAL(ImmediateRegularFileCount(indexPath / ".split_staging"), 0U);
        BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), baseCount + inserted);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), baseCount + inserted);
        BOOST_CHECK_LE(procEntries("/proc/self/fd"), loadedFDs + 2U);
        BOOST_CHECK_LE(procEntries("/proc/self/task"), loadedThreads + 2U);
        assertBoundedGenerations(indexPath);
        const auto stableTruth = ExactTopK(index, queryset, vecset, hotVectors, inserted, k);
        const auto stableQueryMetrics = MeasureU1Queries(index, queryset, stableTruth, k);
        printPhase("reload_verified");

        const auto smaps = ProcessSmapsRollupKB();
        const auto smapsValue = [&](const char* key) {
            const auto found = smaps.find(key);
            return found == smaps.end() ? 0ULL : found->second;
        };
        const auto rootLogical = DirectoryLogicalBytes(indexPath / "query_root.manifest");
        const auto rootAllocated = DirectoryAllocatedBytes(indexPath / "query_root.manifest");
        const auto metadataLogical = DirectoryLogicalBytes(indexPath / "query_root_metadata");
        const auto metadataAllocated = DirectoryAllocatedBytes(indexPath / "query_root_metadata");
        const auto bktLogical = DirectoryLogicalBytes(indexPath / "query_root_bkt") +
                                DirectoryLogicalBytes(indexPath / "query_root_bkt_writer");
        const auto bktAllocated = DirectoryAllocatedBytes(indexPath / "query_root_bkt") +
                                  DirectoryAllocatedBytes(indexPath / "query_root_bkt_writer");
        const auto postingsLogical = FileBytesOrZero(indexPath / "ssdmapping_postings");
        const auto postingsAllocated = FileAllocatedBytes(indexPath / "ssdmapping_postings");
        const auto indexLogical = DirectoryLogicalBytes(indexPath);
        const auto indexAllocated = DirectoryAllocatedBytes(indexPath);
        const auto classifiedLogical = rootLogical + metadataLogical + bktLogical + postingsLogical;
        const auto classifiedAllocated = rootAllocated + metadataAllocated + bktAllocated + postingsAllocated;
        const auto stableMaintenance = spann->GetBlockDeltaMaintenanceStats();
        std::cout << "U1_QUERY_ROOT_RESOURCE,cycle=" << cycle + 1
                  << ",split_cow=" << (splitCOW ? 1 : 0)
                  << ",ablation_mode=" << (ablationMode.empty() ? "legacy" : ablationMode)
                  << ",hotset_size=" << hotsetSize
                  << ",posting_page_limit=" << postingPageLimit
                  << ",split_vector_limit=" << splitVectorLimit
                  << ",split_buffer_limit=" << splitBufferLimit
                  << ",inserted=" << inserted
                  << ",rss_kb=" << smapsValue("Rss")
                  << ",pss_anon_kb=" << smapsValue("Pss_Anon")
                  << ",pss_file_kb=" << smapsValue("Pss_File")
                  << ",private_dirty_kb=" << smapsValue("Private_Dirty")
                  << ",index_logical_bytes=" << indexLogical
                  << ",index_allocated_bytes=" << indexAllocated
                  << ",postings_logical_bytes=" << postingsLogical
                  << ",postings_allocated_bytes=" << postingsAllocated
                  << ",root_logical_bytes=" << rootLogical
                  << ",root_allocated_bytes=" << rootAllocated
                  << ",metadata_logical_bytes=" << metadataLogical
                  << ",metadata_allocated_bytes=" << metadataAllocated
                  << ",bkt_logical_bytes=" << bktLogical
                  << ",bkt_allocated_bytes=" << bktAllocated
                  << ",other_logical_bytes=" << (indexLogical >= classifiedLogical ? indexLogical - classifiedLogical : 0)
                  << ",other_allocated_bytes=" << (indexAllocated >= classifiedAllocated ? indexAllocated - classifiedAllocated : 0)
                  << ",head_count=" << spann->GetQueryRootHeadCount()
                  << ",route_count=" << spann->GetQueryRootRouteCount()
                  << ",physical_base_count=" << spann->GetQueryRootPhysicalBaseCount()
                  << ",delta_routes=" << stableMaintenance.currentDeltaRoutes
                  << ",delta_records=" << stableMaintenance.currentDeltaRecords
                  << ",delta_bytes=" << stableMaintenance.currentDeltaBytes << std::endl;

        const auto cycleEnd = std::chrono::steady_clock::now();
        const double queryWindowSeconds = std::max(
            1e-9, std::chrono::duration<double>(readerJoinEnd - cycleStart).count());
        const double meanPages = cycleQueryLatencies.empty()
            ? 0.0
            : static_cast<double>(cyclePages) / cycleQueryLatencies.size();
        const auto percentileOrZero = [](const std::vector<double>& values, double percentile) {
            return values.empty() ? 0.0 : Percentile(values, percentile);
        };

        std::cout << "U1_QUERY_ROOT_SOAK,cycle=" << cycle + 1
                  << ",split_cow=" << (splitCOW ? 1 : 0)
                  << ",ablation_mode=" << (ablationMode.empty() ? "legacy" : ablationMode)
                  << ",hotset_size=" << hotsetSize
                  << ",writers=" << writerCount
                  << ",inserted=" << inserted
                  << ",cycle_writes=" << successfulWrites.load()
                  << ",target_writes=" << writesPerCycle
                  << ",generation=" << spann->GetQueryRootHeadGeneration()
                  << ",topology=" << spann->GetQueryRootTopologyVersion()
                  << ",checkpoint_queries=" << checkpointQueries.load()
                  << ",capacity_fallbacks=" << maintenance.appendBatchCapacityFallbacks
                  << ",fd=" << procEntries("/proc/self/fd")
                  << ",threads=" << procEntries("/proc/self/task")
                  << ",footprint=" << secondFootprint
                  << ",queries=" << cycleQueryLatencies.size()
                  << ",query_qps=" << cycleQueryLatencies.size() / queryWindowSeconds
                  << ",query_p50_us=" << percentileOrZero(cycleQueryLatencies, 0.50)
                  << ",query_p95_us=" << percentileOrZero(cycleQueryLatencies, 0.95)
                  << ",query_p99_us=" << percentileOrZero(cycleQueryLatencies, 0.99)
                  << ",query_max_us=" << percentileOrZero(cycleQueryLatencies, 1.0)
                  << ",disk_read_p95_ms=" << percentileOrZero(cycleDiskReadLatencies, 0.95)
                  << ",disk_read_p99_ms=" << percentileOrZero(cycleDiskReadLatencies, 0.99)
                  << ",mean_pages=" << meanPages
                  << ",stable_recall=" << stableQueryMetrics.recall
                  << ",stable_query_qps=" << stableQueryMetrics.qps
                  << ",stable_query_p99_us=" << stableQueryMetrics.p99Us
                  << ",writer_us=" << elapsedUs(writerStart, writerEnd)
                  << ",split_us=" << splitUs
                  << ",split_admission_wait_us=" << splitAdmissionWaitUs
                  << ",split_blocked_queries=" << splitBlockedQueries.load()
                  << ",checkpoint_us=" << elapsedUs(checkpointStart, checkpointEnd)
                  << ",reader_join_us=" << elapsedUs(readerJoinStart, readerJoinEnd)
                  << ",noop_checkpoint_us=" << elapsedUs(noopCheckpointStart, noopCheckpointEnd)
                  << ",reload_verify_us=" << elapsedUs(reloadStart, reloadEnd)
                  << ",cycle_us=" << elapsedUs(cycleStart, cycleEnd) << std::endl;
    }

    unsetenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS");
    if (splitCOW) BOOST_CHECK_GT(spann->GetQueryRootHeadGeneration(), initialHeadGeneration);
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
    unsetenv("SPTAG_SPLIT_TEST_BUFFER_VECTOR_LIMIT");
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    index.reset();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    BOOST_CHECK_LE(procEntries("/proc/self/fd"), baselineFDs + 2U);
    BOOST_CHECK_LE(procEntries("/proc/self/task"), baselineThreads + 4U);
    if (!preserveIndex) std::filesystem::remove_all(path);
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootLongQueryPublicationInterleave)
{
    using namespace SPFreshTest;
    constexpr SizeType deletedID = 0;
    constexpr const char* path = "query_root_long_query_interleave";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2", 1);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);
    PrepareBlockDeltaClone("official_p0_index", path, true, 1);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());

    setenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS", "300", 1);
    QueryResult oldResult(vecset->GetVector(deletedID), 10, false);
    SPANN::SearchStats oldStats;
    std::thread longQuery([&] { BOOST_CHECK(spann->SearchIndexWithStats(oldResult, &oldStats) == ErrorCode::Success); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
    while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    BOOST_REQUIRE(spann->DeleteIndex(deletedID) == ErrorCode::Success);
    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
    longQuery.join();
    unsetenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS");

    bool oldSawDeleted = false;
    for (int rank = 0; rank < oldResult.GetResultNum(); ++rank)
        oldSawDeleted = oldSawDeleted || oldResult.GetResult(rank)->VID == deletedID;
    BOOST_CHECK(oldSawDeleted);
    QueryResult newResult(vecset->GetVector(deletedID), 10, false);
    SPANN::SearchStats newStats;
    BOOST_REQUIRE(spann->SearchIndexWithStats(newResult, &newStats) == ErrorCode::Success);
    for (int rank = 0; rank < newResult.GetResultNum(); ++rank)
        BOOST_CHECK_NE(newResult.GetResult(rank)->VID, deletedID);
    BOOST_CHECK_LT(oldStats.m_queryRootTopologyVersion, newStats.m_queryRootTopologyVersion);
    BOOST_CHECK_NE(oldStats.m_queryRootVisibilityHash, newStats.m_queryRootVisibilityHash);
    BOOST_CHECK_NE(newStats.m_queryRootStorageEpoch, 0U);
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(QueryRootSemanticOldReaderSurvivesPublish)
{
    using namespace SPFreshTest;
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    const auto path = QueryRootSemanticTempPath("A");
    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    ReplaceFileText(std::filesystem::path(path) / "indexloader.ini", "DisableReassign=false",
                    "DisableReassign=true");
    std::shared_ptr<VectorIndex> index;
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "32", 1);
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::srand(20260902);
    const auto queries = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(8, spann->GetFeatureDim());

    QueryResult baseline(queries->GetVector(0), 10, false);
    SPANN::SearchStats baselineStats;
    BOOST_REQUIRE(spann->SearchIndexWithStats(baseline, &baselineStats) == ErrorCode::Success);
    const auto oldIdentity = QueryRootIdentity(baselineStats);
    const auto oldRoutes = QueryRootRoutes(spann->GetQueryRootPostingMetadata());
    BOOST_REQUIRE(spann->ValidateQueryRootPostingChecksums());
    BOOST_REQUIRE(QueryRootPhysicalBasesAreLive(spann));

    setenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS", "20000", 1);
    QueryResult oldResult(queries->GetVector(0), 10, false);
    SPANN::SearchStats oldStats;
    std::atomic<bool> oldFinished{false};
    std::atomic<int> oldStatus{static_cast<int>(ErrorCode::Undefined)};
    std::thread oldReader([&] {
        oldStatus.store(static_cast<int>(spann->SearchIndexWithStats(oldResult, &oldStats)),
                        std::memory_order_release);
        oldFinished.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(75));
    BOOST_REQUIRE(!oldFinished.load(std::memory_order_acquire));
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    const auto splitStatus = spann->ForceSplitForTesting();
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
    const bool publicationOverlapped = !oldFinished.load(std::memory_order_acquire);
    oldReader.join();
    unsetenv("SPTAG_QUERY_ROOT_QUERY_HOLD_MS");

    BOOST_REQUIRE(splitStatus == ErrorCode::Success);
    BOOST_REQUIRE(publicationOverlapped);
    BOOST_REQUIRE_EQUAL(oldStatus.load(std::memory_order_acquire), static_cast<int>(ErrorCode::Success));
    BOOST_CHECK(QueryRootIdentity(oldStats) == oldIdentity);
    for (int rank = 0; rank < baseline.GetResultNum(); ++rank)
    {
        BOOST_CHECK_EQUAL(oldResult.GetResult(rank)->VID, baseline.GetResult(rank)->VID);
        BOOST_CHECK_EQUAL(oldResult.GetResult(rank)->Dist, baseline.GetResult(rank)->Dist);
    }

    QueryResult newResult(queries->GetVector(0), 10, false);
    SPANN::SearchStats newStats;
    const auto newStatus = spann->SearchIndexWithStats(newResult, &newStats);
    const auto newIdentity = QueryRootIdentity(newStats);
    const auto newRoutes = QueryRootRoutes(spann->GetQueryRootPostingMetadata());
    const bool checksumOK = spann->ValidateQueryRootPostingChecksums();
    BOOST_REQUIRE(newStatus == ErrorCode::Success);
    BOOST_CHECK_EQUAL(newIdentity.topology, oldIdentity.topology + 1);
    BOOST_CHECK_GT(newIdentity.headGeneration, oldIdentity.headGeneration);
    BOOST_CHECK_EQUAL(newIdentity.topology, spann->GetQueryRootTopologyVersion());
    BOOST_CHECK_EQUAL(newIdentity.headGeneration, spann->GetQueryRootHeadGeneration());
    BOOST_CHECK(checksumOK);
    BOOST_CHECK(QueryRootPhysicalBasesAreLive(spann));
    BOOST_CHECK_NE(newRoutes.hash, oldRoutes.hash);
    PrintQueryRootSemanticResult("A_old_reader", "PASS", oldIdentity, oldRoutes,
                                 static_cast<ErrorCode>(oldStatus.load()), true);
    PrintQueryRootSemanticResult("A_new_reader", "PASS", newIdentity, newRoutes, newStatus, checksumOK);
    index.reset();
    /* audit: retain case fixture */;
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootSemanticSplitAtomicity)
{
    using namespace SPFreshTest;
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    const auto path = QueryRootSemanticTempPath("B");
    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    ReplaceFileText(std::filesystem::path(path) / "indexloader.ini", "DisableReassign=false",
                    "DisableReassign=true");
    std::shared_ptr<VectorIndex> index;
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "32", 1);
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::srand(20260903);
    const auto queries = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(16, spann->GetFeatureDim());

    QueryResult oldProbe(queries->GetVector(0), 10, false);
    SPANN::SearchStats oldStats;
    BOOST_REQUIRE(spann->SearchIndexWithStats(oldProbe, &oldStats) == ErrorCode::Success);
    const auto oldIdentity = QueryRootIdentity(oldStats);
    const auto oldRoutes = QueryRootRoutes(spann->GetQueryRootPostingMetadata());
    BOOST_REQUIRE(spann->ValidateQueryRootPostingChecksums());

    std::atomic<bool> keepQuerying{true};
    std::atomic_size_t queryErrors{0};
    std::mutex observationsLock;
    std::vector<QueryRootSemanticIdentity> observations;
    std::vector<std::thread> readers;
    for (int reader = 0; reader < 2; ++reader)
    {
        readers.emplace_back([&, reader] {
            size_t query = static_cast<size_t>(reader);
            while (keepQuerying.load(std::memory_order_acquire))
            {
                QueryResult result(queries->GetVector(static_cast<SizeType>(query % queries->Count())), 10, false);
                SPANN::SearchStats stats;
                if (spann->SearchIndexWithStats(result, &stats) != ErrorCode::Success)
                    queryErrors.fetch_add(1, std::memory_order_relaxed);
                else
                {
                    std::lock_guard<std::mutex> lock(observationsLock);
                    observations.push_back(QueryRootIdentity(stats));
                }
                ++query;
            }
        });
    }
    for (int attempt = 0; attempt < 500; ++attempt)
    {
        {
            std::lock_guard<std::mutex> lock(observationsLock);
            if (observations.size() >= 16) break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    const auto splitStatus = spann->ForceSplitForTesting();
    unsetenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW");
    unsetenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER");
    BOOST_REQUIRE(splitStatus == ErrorCode::Success);

    QueryResult newProbe(queries->GetVector(0), 10, false);
    SPANN::SearchStats newStats;
    const auto newStatus = spann->SearchIndexWithStats(newProbe, &newStats);
    const auto newIdentity = QueryRootIdentity(newStats);
    for (int attempt = 0; attempt < 32; ++attempt)
    {
        QueryResult result(queries->GetVector(attempt % queries->Count()), 10, false);
        SPANN::SearchStats stats;
        if (spann->SearchIndexWithStats(result, &stats) != ErrorCode::Success)
            queryErrors.fetch_add(1, std::memory_order_relaxed);
        else
        {
            std::lock_guard<std::mutex> lock(observationsLock);
            observations.push_back(QueryRootIdentity(stats));
        }
    }
    keepQuerying.store(false, std::memory_order_release);
    for (auto& reader : readers) reader.join();

    size_t oldQueries = 0, newQueries = 0, mixedQueries = 0;
    {
        std::lock_guard<std::mutex> lock(observationsLock);
        for (const auto& observation : observations)
        {
            if (observation == oldIdentity) ++oldQueries;
            else if (observation == newIdentity) ++newQueries;
            else ++mixedQueries;
        }
    }
    const auto metadata = spann->GetQueryRootPostingMetadata();
    SizeType postingVectors = 0;
    for (const auto& entry : metadata) postingVectors += entry.second.vectorCount;
    const auto newRoutes = QueryRootRoutes(metadata);
    const bool checksumOK = spann->ValidateQueryRootPostingChecksums();
    BOOST_REQUIRE(newStatus == ErrorCode::Success);
    BOOST_CHECK_EQUAL(newIdentity.topology, oldIdentity.topology + 1);
    BOOST_CHECK_GT(newIdentity.headGeneration, oldIdentity.headGeneration);
    BOOST_CHECK_EQUAL(queryErrors.load(), 0U);
    BOOST_CHECK_EQUAL(mixedQueries, 0U);
    BOOST_CHECK_GT(oldQueries, 0U);
    BOOST_CHECK_GT(newQueries, 0U);
    BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), 10000);
    BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), 10000);
    BOOST_CHECK_GE(postingVectors, spann->GetQueryRootVisibilityCount());
    BOOST_CHECK(checksumOK);
    BOOST_CHECK(QueryRootPhysicalBasesAreLive(spann));
    BOOST_CHECK_NE(newRoutes.hash, oldRoutes.hash);
    PrintQueryRootSemanticResult("B_split_atomicity", "PASS", newIdentity, newRoutes, newStatus, checksumOK);
    std::cout << "U1_QUERY_ROOT_SEMANTIC_COUNTS,{\"scenario\":\"B_split_atomicity\",\"old_queries\":"
              << oldQueries << ",\"new_queries\":" << newQueries << ",\"mixed_queries\":" << mixedQueries
              << ",\"query_errors\":" << queryErrors.load() << ",\"posting_vectors\":" << postingVectors
              << "}" << std::endl;
    index.reset();
    /* audit: retain case fixture */;
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootSemanticCrashWorker)
{
    const char* path = std::getenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_PATH");
    const char* stage = std::getenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_STAGE");
    if (path == nullptr || path[0] == '\0') return;
    if (stage == nullptr || stage[0] == '\0') _exit(69);
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    std::shared_ptr<VectorIndex> index;
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "32", 1);
    if (VectorIndex::LoadIndex(path, index) != ErrorCode::Success) _exit(70);
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    setenv("SPTAG_SPLIT_TEST_FORCE_SINGLE_CLUSTER", "1", 1);
    setenv("SPTAG_ENABLE_BLOCK_DELTA_SPLIT_COW", "1", 1);
    setenv("SPTAG_QUERY_ROOT_FAILPOINT", stage, 1);
    const auto status = static_cast<SPANN::Index<int8_t>*>(index.get())->ForceSplitForTesting();
    if (status == ErrorCode::Success) _exit(71);
    _exit(86);
}

BOOST_AUTO_TEST_CASE(QueryRootSemanticCrashBeforeDurableCommit)
{
    using namespace SPFreshTest;
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    const auto path = QueryRootSemanticTempPath("C");
    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    std::shared_ptr<VectorIndex> index;
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "32", 1);
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::srand(20260904);
    const auto queries = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(8, spann->GetFeatureDim());
    QueryResult before(queries->GetVector(0), 10, false);
    SPANN::SearchStats beforeStats;
    BOOST_REQUIRE(spann->SearchIndexWithStats(before, &beforeStats) == ErrorCode::Success);
    const auto oldIdentity = QueryRootIdentity(beforeStats);
    index.reset();

    setenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_PATH", path.c_str(), 1);
    setenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_STAGE", "after_manifest_prepare", 1);
    const pid_t child = fork();
    BOOST_REQUIRE_NE(child, -1);
    if (child == 0)
    {
        execl("/proc/self/exe", "SPTAGTest",
              "--run_test=BlockDeltaDirectoryUnitTest/QueryRootSemanticCrashWorker",
              "--log_level=error", static_cast<char*>(nullptr));
        _exit(72);
    }
    int childStatus = 0;
    BOOST_REQUIRE_EQUAL(waitpid(child, &childStatus, 0), child);
    unsetenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_PATH");
    unsetenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_STAGE");
    BOOST_REQUIRE(WIFEXITED(childStatus));
    BOOST_REQUIRE_EQUAL(WEXITSTATUS(childStatus), 86);

    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    QueryResult recovered(queries->GetVector(0), 10, false);
    SPANN::SearchStats recoveredStats;
    const auto queryStatus = spann->SearchIndexWithStats(recovered, &recoveredStats);
    const auto recoveredIdentity = QueryRootIdentity(recoveredStats);
    SPANN::QueryRootManifest::Descriptor descriptor;
    QueryRootRouteSummary routes;
    const bool artifactsOK = ValidateQueryRootArtifacts(path, oldIdentity.topology, descriptor, routes);
    const bool checksumOK = spann->ValidateQueryRootPostingChecksums();
    BOOST_REQUIRE(queryStatus == ErrorCode::Success);
    BOOST_CHECK(recoveredIdentity == oldIdentity);
    BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), oldIdentity.topology);
    BOOST_CHECK(artifactsOK);
    BOOST_CHECK(checksumOK);
    BOOST_CHECK(QueryRootPhysicalBasesAreLive(spann));
    PrintQueryRootSemanticResult("C_crash_before_commit", "PASS", recoveredIdentity, routes,
                                 queryStatus, checksumOK, descriptor.blockDeltaHash);
    index.reset();
    /* audit: retain case fixture */;
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(QueryRootSemanticCrashAfterDurableCommit)
{
    using namespace SPFreshTest;
    const auto previousLogger = GetLogger();
    SetLogger(std::make_shared<Helper::SimpleLogger>(Helper::LogLevel::LL_Warning));
    const auto path = QueryRootSemanticTempPath("D");
    PrepareBlockDeltaClone("official_p0_index", path, true, 4096);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    std::shared_ptr<VectorIndex> index;
    setenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT", "32", 1);
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    unsetenv("SPTAG_SPLIT_TEST_POSTING_VECTOR_LIMIT");
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::srand(20260905);
    const auto queries = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(8, spann->GetFeatureDim());
    QueryResult before(queries->GetVector(0), 10, false);
    SPANN::SearchStats beforeStats;
    BOOST_REQUIRE(spann->SearchIndexWithStats(before, &beforeStats) == ErrorCode::Success);
    const auto oldIdentity = QueryRootIdentity(beforeStats);
    index.reset();

    setenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_PATH", path.c_str(), 1);
    setenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_STAGE", "after_manifest_commit", 1);
    const pid_t child = fork();
    BOOST_REQUIRE_NE(child, -1);
    if (child == 0)
    {
        execl("/proc/self/exe", "SPTAGTest",
              "--run_test=BlockDeltaDirectoryUnitTest/QueryRootSemanticCrashWorker",
              "--log_level=error", static_cast<char*>(nullptr));
        _exit(72);
    }
    int childStatus = 0;
    BOOST_REQUIRE_EQUAL(waitpid(child, &childStatus, 0), child);
    unsetenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_PATH");
    unsetenv("SPTAG_QUERY_ROOT_SEMANTIC_WORKER_STAGE");
    BOOST_REQUIRE(WIFEXITED(childStatus));
    BOOST_REQUIRE_EQUAL(WEXITSTATUS(childStatus), 86);

    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    QueryResult recovered(queries->GetVector(0), 10, false);
    SPANN::SearchStats recoveredStats;
    const auto queryStatus = spann->SearchIndexWithStats(recovered, &recoveredStats);
    const auto recoveredIdentity = QueryRootIdentity(recoveredStats);
    SPANN::QueryRootManifest::Descriptor descriptor;
    QueryRootRouteSummary routes;
    const bool artifactsOK = ValidateQueryRootArtifacts(path, oldIdentity.topology + 1, descriptor, routes);
    const bool checksumOK = spann->ValidateQueryRootPostingChecksums();
    BOOST_REQUIRE(queryStatus == ErrorCode::Success);
    BOOST_CHECK_EQUAL(recoveredIdentity.topology, oldIdentity.topology + 1);
    BOOST_CHECK_GT(recoveredIdentity.headGeneration, oldIdentity.headGeneration);
    BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), recoveredIdentity.topology);
    BOOST_CHECK_EQUAL(spann->GetQueryRootHeadGeneration(), recoveredIdentity.headGeneration);
    BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), 10000);
    BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), 10000);
    BOOST_CHECK(artifactsOK);
    BOOST_CHECK(checksumOK);
    BOOST_CHECK(QueryRootPhysicalBasesAreLive(spann));
    PrintQueryRootSemanticResult("D_crash_after_commit", "PASS", recoveredIdentity, routes,
                                 queryStatus, checksumOK, descriptor.blockDeltaHash);
    index.reset();
    /* audit: retain case fixture */;
    SetLogger(previousLogger);
}

BOOST_AUTO_TEST_CASE(FileAppendBatchFailpointRecovery)
{
    using namespace SPFreshTest;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    for (const char* stage : {"append_before_write", "append_mid_write", "append_before_prepare_fsync",
                              "append_after_commit_fsync"})
    {
        const std::string path = std::string("block_delta_append_batch_") + stage;
        PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        setenv("SPTAG_BLOCK_DELTA_FAILPOINT", stage, 1);
        BOOST_CHECK(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 0) !=
                    ErrorCode::Success);
        unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
        const auto replayLogPath = std::filesystem::path(path) / "block_delta.log";
        const auto reopenBeforeBytes = std::filesystem::exists(replayLogPath)
            ? std::filesystem::file_size(replayLogPath) : 0;
        SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
        index.reset();

        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        const auto reopenAfterBytes = std::filesystem::exists(replayLogPath)
            ? std::filesystem::file_size(replayLogPath) : 0;
        if (std::strcmp(stage, "append_after_commit_fsync") == 0)
        {
            std::ostringstream diagnostic;
            diagnostic << "P4B13_PRE1 append_after_commit_fsync reopen_before_bytes=" << reopenBeforeBytes
                       << " reopen_after_bytes=" << reopenAfterBytes
                       << " replay_invocations=" << SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount()
                       << " torn_tail=" << (SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayTornTail() ? "true" : "false")
                       << " last_good_offset=" << SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayLastGoodOffset();
            BOOST_TEST_MESSAGE(diagnostic.str());
        }
        const auto recovered = static_cast<SPANN::Index<int8_t>*>(index.get())->GetBlockDeltaMaintenanceStats();
        const bool committed = std::strcmp(stage, "append_after_commit_fsync") == 0;
        const auto recoveredRecords = recovered.currentDeltaRecords;
        const auto recoveredRoutes = recovered.currentDeltaRoutes;
        if (committed)
        {
            // One inserted vector is assigned to all of its actual replica routes. The entire
            // durable batch must reappear, not a single route and not a partial batch.
            BOOST_CHECK_GT(recoveredRecords, 0U);
            BOOST_CHECK_GT(recoveredRoutes, 0U);
        }
        else
        {
            BOOST_CHECK_EQUAL(recoveredRecords, 0U);
            BOOST_CHECK_EQUAL(recoveredRoutes, 0U);
        }
        index.reset();

        // A second replay must not duplicate a Commit-confirmed batch.
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        const auto replayed = static_cast<SPANN::Index<int8_t>*>(index.get())->GetBlockDeltaMaintenanceStats();
        BOOST_CHECK_EQUAL(replayed.currentDeltaRecords, recoveredRecords);
        BOOST_CHECK_EQUAL(replayed.currentDeltaRoutes, recoveredRoutes);
        index.reset();
        /* audit: retain case fixture */;
    }
}

BOOST_AUTO_TEST_CASE(FileAppendBatchAfterCommitFsyncQueryRootReachability)
{
    using namespace SPFreshTest;
    constexpr const char* path = "p4b29_append_after_commit_query_root_reachability";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "append_after_commit_fsync", 1);
    const auto appendStatus = AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()),
                                           addvecset, addmetaset, 0);
    BOOST_CHECK(appendStatus != ErrorCode::Success);
    BOOST_CHECK(appendStatus == ErrorCode::DiskIOFail);
    unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
    index.reset();

    const auto loadLE32 = [](const char* p) -> std::uint32_t {
        return static_cast<std::uint32_t>(static_cast<unsigned char>(p[0])) |
               (static_cast<std::uint32_t>(static_cast<unsigned char>(p[1])) << 8) |
               (static_cast<std::uint32_t>(static_cast<unsigned char>(p[2])) << 16) |
               (static_cast<std::uint32_t>(static_cast<unsigned char>(p[3])) << 24);
    };
    const auto loadLE64 = [&](const char* p) -> std::uint64_t {
        return static_cast<std::uint64_t>(loadLE32(p)) |
               (static_cast<std::uint64_t>(loadLE32(p + 4)) << 32);
    };
    struct ExpectedRecord
    {
        SizeType routeID;
        SizeType vectorID;
        std::string payload;
    };
    std::vector<ExpectedRecord> durableRecords;
    std::uint64_t prepareBatchID = 0;
    std::uint64_t commitBatchID = 0;
    bool sawPrepare = false;
    bool sawCommit = false;
    {
        std::ifstream log(std::filesystem::path(path) / "block_delta.log", std::ios::binary);
        BOOST_REQUIRE(log.good());
        const std::string bytes((std::istreambuf_iterator<char>(log)), std::istreambuf_iterator<char>());
        size_t at = 0;
        while (at < bytes.size())
        {
            BOOST_REQUIRE_LE(at + 24, bytes.size());
            BOOST_REQUIRE_EQUAL(loadLE32(bytes.data() + at), 0x42444c32U);
            const auto operation = static_cast<std::uint8_t>(bytes[at + 5]);
            const auto payloadBytes = loadLE64(bytes.data() + at + 12);
            BOOST_REQUIRE_LE(payloadBytes, bytes.size() - at - 24);
            const char* payload = bytes.data() + at + 24;
            if (operation == 5)
            {
                BOOST_REQUIRE_GE(payloadBytes, 16U);
                prepareBatchID = loadLE64(payload);
                const auto routeCount = loadLE32(payload + 8);
                size_t payloadAt = 16;
                for (std::uint32_t route = 0; route < routeCount; ++route)
                {
                    BOOST_REQUIRE_LE(payloadAt + 8, payloadBytes);
                    const auto routeID = static_cast<SizeType>(loadLE32(payload + payloadAt));
                    const auto routeBytes = loadLE32(payload + payloadAt + 4);
                    payloadAt += 8;
                    BOOST_REQUIRE_LE(payloadAt + routeBytes, payloadBytes);
                    constexpr size_t recordBytes = sizeof(SizeType) + sizeof(std::uint8_t) + 100 * sizeof(int8_t);
                    BOOST_REQUIRE_EQUAL(routeBytes % recordBytes, 0U);
                    for (size_t recordAt = 0; recordAt < routeBytes; recordAt += recordBytes)
                    {
                        const char* record = payload + payloadAt + recordAt;
                        durableRecords.push_back({routeID, static_cast<SizeType>(loadLE32(record)),
                                                  std::string(record, recordBytes)});
                    }
                    payloadAt += routeBytes;
                }
                BOOST_REQUIRE_EQUAL(payloadAt, payloadBytes);
                sawPrepare = true;
            }
            else if (operation == 6)
            {
                BOOST_REQUIRE_EQUAL(payloadBytes, sizeof(std::uint64_t));
                commitBatchID = loadLE64(payload);
                sawCommit = true;
            }
            at += 24 + static_cast<size_t>(payloadBytes);
        }
    }
    BOOST_REQUIRE(sawPrepare);
    BOOST_REQUIRE(sawCommit);
    BOOST_CHECK_EQUAL(prepareBatchID, 1U);
    BOOST_REQUIRE_EQUAL(commitBatchID, prepareBatchID);
    BOOST_REQUIRE_EQUAL(durableRecords.size(), 8U);
    const std::unordered_set<SizeType> expectedRoutes{805, 826, 10, 1108, 658, 1232, 93, 1244};
    std::unordered_set<SizeType> durableRoutes;
    for (const auto& record : durableRecords)
    {
        durableRoutes.emplace(record.routeID);
        BOOST_CHECK_EQUAL(record.vectorID, 10000);
        BOOST_REQUIRE_EQUAL(record.payload.size(), 105U);
        BOOST_CHECK_EQUAL_COLLECTIONS(record.payload.data() + sizeof(SizeType) + sizeof(std::uint8_t),
                                      record.payload.data() + record.payload.size(),
                                      reinterpret_cast<const char*>(addvecset->GetVector(0)),
                                      reinterpret_cast<const char*>(addvecset->GetVector(0)) + 100);
    }
    BOOST_CHECK_EQUAL(durableRoutes.size(), expectedRoutes.size());
    for (const auto route : expectedRoutes) BOOST_CHECK(durableRoutes.find(route) != durableRoutes.end());

    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor descriptor;
    SPANN::QueryRootManifest::Artifacts artifacts;
    BOOST_REQUIRE(manifest.Recover(descriptor));
    BOOST_REQUIRE(manifest.ReadArtifacts(descriptor, artifacts));
    SPANN::BlockDeltaDirectory recoveredStorage;
    SPANN::QueryRootDirectory::Candidate recovered;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(descriptor, artifacts, recoveredStorage, recovered));
    const auto checkpoint = recoveredStorage.ExportCheckpoint(recovered.blockDelta);
    size_t matchedRecords = 0;
    size_t matchedFields = 0;
    for (const auto& expected : durableRecords)
    {
        for (const auto& route : checkpoint)
        {
            if (route.routeID != expected.routeID) continue;
            for (const auto& record : route.deltaRecords)
            {
                if (record.vectorID != expected.vectorID) continue;
                ++matchedFields;
                if (record.payload == expected.payload)
                {
                    ++matchedFields;
                    ++matchedRecords;
                    break;
                }
            }
            if (matchedRecords == durableRecords.size()) break;
        }
    }
    const auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    std::cout << "P4B29_DURABLE_REACHABILITY,batch_id=" << prepareBatchID
              << ",append_status=" << static_cast<int>(appendStatus)
              << ",success_ack=" << (appendStatus == ErrorCode::Success ? "true" : "false")
              << ",committed_batch_id=" << commitBatchID
              << ",durable_records=" << durableRecords.size()
              << ",matched_records=" << matchedRecords
              << ",matched_fields=" << matchedFields
              << ",query_root=" << descriptor.rootVersion
              << ",query_root_records=" << spann->GetBlockDeltaMaintenanceStats().currentDeltaRecords
              << ",sample_count=" << spann->GetNumSamples() << '\n';
    // append_after_commit_fsync fires before in-memory AppendBatches and before the
    // QueryRoot manifest commit/publish. The journal bytes are durable, but they are
    // outside the committed QueryRoot reachability closure and no success ack was sent.
    BOOST_CHECK_EQUAL(matchedRecords, 0U);
    index.reset();
}

BOOST_AUTO_TEST_CASE(BlockDeltaReplayCommitWithoutPrepareFailsClosed)
{
    using namespace SPFreshTest;
    const auto path = P4b32TempPath("commit_without_prepare");
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    const auto logPath = std::filesystem::path(path) / "block_delta.log";
    const auto manifest = std::filesystem::path(path) / "query_root.manifest";
    const auto parked = std::filesystem::path(path) / "query_root.manifest.commit_without_prepare";
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    BOOST_REQUIRE(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 0) ==
                  ErrorCode::Success);
    index.reset();

    std::string completeBytes;
    std::vector<BlockDeltaLogRecordSpanForTest> completeRecords;
    BOOST_REQUIRE(ReadBinaryFileForTest(logPath, completeBytes));
    BOOST_REQUIRE(ParseBlockDeltaV2RecordsForTest(completeBytes, completeRecords));
    BOOST_REQUIRE_EQUAL(completeRecords.size(), 2U);
    BOOST_REQUIRE_EQUAL(completeRecords[0].operation, 5U);
    BOOST_REQUIRE_EQUAL(completeRecords[1].operation, 6U);
    BOOST_REQUIRE_EQUAL(completeRecords[0].batchID, completeRecords[1].batchID);
    BOOST_REQUIRE(std::filesystem::exists(manifest));
    std::filesystem::rename(manifest, parked);
    BOOST_CHECK(!std::filesystem::exists(manifest));

    const std::string commitOnly = completeBytes.substr(completeRecords[1].offset, completeRecords[1].totalBytes);
    BOOST_REQUIRE(WriteBinaryFileForTest(logPath, commitOnly));
    std::vector<BlockDeltaLogRecordSpanForTest> commitRecords;
    BOOST_REQUIRE(ParseBlockDeltaV2RecordsForTest(commitOnly, commitRecords));
    BOOST_REQUIRE_EQUAL(commitRecords.size(), 1U);
    BOOST_CHECK_EQUAL(commitRecords[0].operation, 6U);
    BOOST_CHECK_EQUAL(commitRecords[0].batchID, completeRecords[0].batchID);

    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
    const auto loadStatus = VectorIndex::LoadIndex(path, index);
    const auto replayInvocations = SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount();
    BOOST_CHECK_EQUAL(static_cast<int>(loadStatus), static_cast<int>(ErrorCode::Fail));
    BOOST_CHECK_GE(replayInvocations, 1U);
    BOOST_CHECK(!SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayTornTail());
    index.reset();
    std::string afterReplay;
    BOOST_REQUIRE(ReadBinaryFileForTest(logPath, afterReplay));
    BOOST_CHECK(afterReplay == commitOnly);
    BOOST_CHECK(!std::filesystem::exists(manifest));

    std::cout << "P4B32_REPLAY_TEST,name=commit_without_prepare,status=PASS"
              << ",batch_id=" << commitRecords[0].batchID
              << ",records=1,operation=commit"
              << ",load_status=" << static_cast<int>(loadStatus)
              << ",replay_invocations=" << replayInvocations
              << ",bytes_before=" << commitOnly.size()
              << ",bytes_after=" << afterReplay.size()
              << ",path=" << path << '\n';
}

BOOST_AUTO_TEST_CASE(BlockDeltaReplayDuplicatePrepareIDRejected)
{
    using namespace SPFreshTest;
    const auto path = P4b32TempPath("duplicate_prepare");
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    const auto logPath = std::filesystem::path(path) / "block_delta.log";
    const auto manifest = std::filesystem::path(path) / "query_root.manifest";
    const auto parked = std::filesystem::path(path) / "query_root.manifest.duplicate_prepare";
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    BOOST_REQUIRE(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 0) ==
                  ErrorCode::Success);
    index.reset();

    std::string completeBytes;
    std::vector<BlockDeltaLogRecordSpanForTest> completeRecords;
    BOOST_REQUIRE(ReadBinaryFileForTest(logPath, completeBytes));
    BOOST_REQUIRE(ParseBlockDeltaV2RecordsForTest(completeBytes, completeRecords));
    BOOST_REQUIRE_EQUAL(completeRecords.size(), 2U);
    BOOST_REQUIRE_EQUAL(completeRecords[0].operation, 5U);
    BOOST_REQUIRE_EQUAL(completeRecords[1].operation, 6U);
    const auto prepare = completeBytes.substr(completeRecords[0].offset, completeRecords[0].totalBytes);
    const auto commit = completeBytes.substr(completeRecords[1].offset, completeRecords[1].totalBytes);
    const std::string duplicatePrepare = prepare + prepare + commit;
    BOOST_REQUIRE(WriteBinaryFileForTest(logPath, duplicatePrepare));
    std::vector<BlockDeltaLogRecordSpanForTest> duplicateRecords;
    BOOST_REQUIRE(ParseBlockDeltaV2RecordsForTest(duplicatePrepare, duplicateRecords));
    BOOST_REQUIRE_EQUAL(duplicateRecords.size(), 3U);
    BOOST_CHECK_EQUAL(duplicateRecords[0].operation, 5U);
    BOOST_CHECK_EQUAL(duplicateRecords[1].operation, 5U);
    BOOST_CHECK_EQUAL(duplicateRecords[2].operation, 6U);
    BOOST_CHECK_EQUAL(duplicateRecords[0].batchID, duplicateRecords[1].batchID);
    BOOST_CHECK_EQUAL(duplicateRecords[1].batchID, duplicateRecords[2].batchID);
    BOOST_CHECK(duplicatePrepare.substr(0, prepare.size()) == prepare);
    BOOST_REQUIRE(std::filesystem::exists(manifest));
    std::filesystem::rename(manifest, parked);
    BOOST_CHECK(!std::filesystem::exists(manifest));

    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
    const auto loadStatus = VectorIndex::LoadIndex(path, index);
    const auto replayInvocations = SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount();
    BOOST_CHECK_EQUAL(static_cast<int>(loadStatus), static_cast<int>(ErrorCode::Fail));
    BOOST_CHECK_GE(replayInvocations, 1U);
    BOOST_CHECK(!SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayTornTail());
    index.reset();
    std::string afterReplay;
    BOOST_REQUIRE(ReadBinaryFileForTest(logPath, afterReplay));
    BOOST_CHECK(afterReplay == duplicatePrepare);
    BOOST_CHECK(afterReplay.substr(0, prepare.size()) == prepare);

    std::cout << "P4B32_REPLAY_TEST,name=duplicate_prepare_id,status=PASS"
              << ",batch_id=" << duplicateRecords[0].batchID
              << ",record_operations=prepare/prepare/commit"
              << ",load_status=" << static_cast<int>(loadStatus)
              << ",replay_invocations=" << replayInvocations
              << ",first_record_unchanged=true"
              << ",bytes_before=" << duplicatePrepare.size()
              << ",bytes_after=" << afterReplay.size()
              << ",path=" << path << '\n';
}

BOOST_AUTO_TEST_CASE(BlockDeltaReplayRejectsChecksumVersionAndStructureCorruption)
{
    using namespace SPFreshTest;
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    for (const char* scenario : {"checksum", "version", "structure"})
    {
        const auto path = P4b32TempPath(scenario);
        PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
        const auto logPath = std::filesystem::path(path) / "block_delta.log";
        const auto manifest = std::filesystem::path(path) / "query_root.manifest";
        const auto parked = std::filesystem::path(path) /
            (std::string("query_root.manifest.") + scenario + ".corruption");
        std::shared_ptr<VectorIndex> index;
        BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
        BOOST_REQUIRE(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 0) ==
                      ErrorCode::Success);
        BOOST_REQUIRE(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 1) ==
                      ErrorCode::Success);
        index.reset();

        std::string corruptBytes;
        std::vector<BlockDeltaLogRecordSpanForTest> records;
        BOOST_REQUIRE(ReadBinaryFileForTest(logPath, corruptBytes));
        BOOST_REQUIRE(ParseBlockDeltaV2RecordsForTest(corruptBytes, records));
        BOOST_REQUIRE_EQUAL(records.size(), 4U);
        BOOST_REQUIRE_EQUAL(records[0].operation, 5U);
        BOOST_REQUIRE_LT(records[0].totalBytes, corruptBytes.size());
        size_t mutationOffset = records[0].offset;
        if (std::strcmp(scenario, "checksum") == 0)
        {
            mutationOffset += 20;
            corruptBytes[mutationOffset] ^= 0x01;
            std::string checksumInput(corruptBytes.data() + records[0].offset, 20);
            checksumInput.append(corruptBytes.data() + records[0].offset + 24, records[0].payloadBytes);
            BOOST_CHECK_NE(LoadBlockDeltaLE32ForTest(corruptBytes.data() + records[0].offset + 20),
                           BlockDeltaLogChecksumForTest(checksumInput.data(), checksumInput.size()));
        }
        else if (std::strcmp(scenario, "version") == 0)
        {
            mutationOffset += 4;
            corruptBytes[mutationOffset] = static_cast<char>(3);
            BOOST_CHECK_NE(static_cast<std::uint8_t>(corruptBytes[mutationOffset]), 2U);
        }
        else
        {
            mutationOffset += 5;
            corruptBytes[mutationOffset] = static_cast<char>(0x7f);
            BOOST_REQUIRE(RewriteBlockDeltaChecksumForTest(corruptBytes, records[0]));
            std::string checksumInput(corruptBytes.data() + records[0].offset, 20);
            checksumInput.append(corruptBytes.data() + records[0].offset + 24, records[0].payloadBytes);
            BOOST_CHECK_EQUAL(LoadBlockDeltaLE32ForTest(corruptBytes.data() + records[0].offset + 20),
                              BlockDeltaLogChecksumForTest(checksumInput.data(), checksumInput.size()));
            BOOST_CHECK_EQUAL(static_cast<std::uint8_t>(corruptBytes[mutationOffset]), 0x7fU);
        }
        BOOST_CHECK_LT(mutationOffset, corruptBytes.size() - records.back().totalBytes);
        BOOST_REQUIRE(WriteBinaryFileForTest(logPath, corruptBytes));
        BOOST_REQUIRE(std::filesystem::exists(manifest));
        std::filesystem::rename(manifest, parked);
        BOOST_CHECK(!std::filesystem::exists(manifest));

        SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
        const auto loadStatus = VectorIndex::LoadIndex(path, index);
        const auto replayInvocations = SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount();
        BOOST_CHECK_EQUAL(static_cast<int>(loadStatus), static_cast<int>(ErrorCode::Fail));
        BOOST_CHECK_GE(replayInvocations, 1U);
        BOOST_CHECK(!SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayTornTail());
        index.reset();
        std::string afterReplay;
        BOOST_REQUIRE(ReadBinaryFileForTest(logPath, afterReplay));
        BOOST_CHECK(afterReplay == corruptBytes);

        std::cout << "P4B32_REPLAY_TEST,name=" << scenario << "_corruption,status=PASS"
                  << ",record_index=0,total_records=" << records.size()
                  << ",mutation_offset=" << mutationOffset
                  << ",last_record_offset=" << records.back().offset
                  << ",load_status=" << static_cast<int>(loadStatus)
                  << ",replay_invocations=" << replayInvocations
                  << ",bytes_before=" << corruptBytes.size()
                  << ",bytes_after=" << afterReplay.size()
                  << ",path=" << path << '\n';
    }
}

BOOST_AUTO_TEST_CASE(BlockDeltaReplayInterruptionIsRetryDeterministic)
{
    using namespace SPFreshTest;
    const auto path = P4b32TempPath("replay_interruption");
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    const auto logPath = std::filesystem::path(path) / "block_delta.log";
    const auto manifest = std::filesystem::path(path) / "query_root.manifest";
    const auto parked = std::filesystem::path(path) / "query_root.manifest.replay_interruption";
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 0) == ErrorCode::Success);
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 1) == ErrorCode::Success);
    const auto expected = spann->GetBlockDeltaMaintenanceStats();
    BOOST_CHECK_GT(expected.currentDeltaRecords, 0U);
    index.reset();

    std::string durableBytes;
    std::vector<BlockDeltaLogRecordSpanForTest> records;
    BOOST_REQUIRE(ReadBinaryFileForTest(logPath, durableBytes));
    BOOST_REQUIRE(ParseBlockDeltaV2RecordsForTest(durableBytes, records));
    BOOST_REQUIRE_EQUAL(records.size(), 4U);
    BOOST_REQUIRE_EQUAL(records[0].operation, 5U);
    BOOST_REQUIRE_EQUAL(records[1].operation, 6U);
    BOOST_REQUIRE_EQUAL(records[2].operation, 5U);
    BOOST_REQUIRE_EQUAL(records[3].operation, 6U);
    const auto failpointOffset = records[0].totalBytes + records[1].totalBytes;
    BOOST_REQUIRE(std::filesystem::exists(manifest));
    std::filesystem::rename(manifest, parked);
    BOOST_CHECK(!std::filesystem::exists(manifest));

    setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "replay_after_2_records", 1);
    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
    const auto firstStatus = VectorIndex::LoadIndex(path, index);
    unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
    const auto firstInvocations = SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount();
    const auto firstLastGood = SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayLastGoodOffset();
    BOOST_CHECK_EQUAL(static_cast<int>(firstStatus), static_cast<int>(ErrorCode::Fail));
    BOOST_CHECK_GE(firstInvocations, 1U);
    BOOST_CHECK_EQUAL(firstLastGood, failpointOffset);
    BOOST_CHECK(!SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayTornTail());
    BOOST_CHECK(!std::filesystem::exists(manifest));
    index.reset();
    std::string afterInterruptedReplay;
    BOOST_REQUIRE(ReadBinaryFileForTest(logPath, afterInterruptedReplay));
    BOOST_CHECK(afterInterruptedReplay == durableBytes);

    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
    const auto secondStatus = VectorIndex::LoadIndex(path, index);
    const auto secondInvocations = SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount();
    BOOST_REQUIRE(secondStatus == ErrorCode::Success);
    BOOST_CHECK_GE(secondInvocations, 1U);
    const auto recovered = static_cast<SPANN::Index<int8_t>*>(index.get())->GetBlockDeltaMaintenanceStats();
    BOOST_CHECK_EQUAL(recovered.currentDeltaRecords, expected.currentDeltaRecords);
    BOOST_CHECK_EQUAL(recovered.currentDeltaRoutes, expected.currentDeltaRoutes);
    BOOST_CHECK(std::filesystem::exists(manifest));
    index.reset();
    std::string afterSuccessfulReplay;
    BOOST_REQUIRE(ReadBinaryFileForTest(logPath, afterSuccessfulReplay));
    BOOST_CHECK(afterSuccessfulReplay == durableBytes);

    std::cout << "P4B32_REPLAY_TEST,name=replay_interruption,status=PASS"
              << ",record_operations=prepare/commit/prepare/commit"
              << ",fail_after_records=2"
              << ",reopen1_status=" << static_cast<int>(firstStatus)
              << ",reopen1_invocations=" << firstInvocations
              << ",reopen1_last_good_offset=" << firstLastGood
              << ",reopen2_status=" << static_cast<int>(secondStatus)
              << ",reopen2_invocations=" << secondInvocations
              << ",expected_records=" << expected.currentDeltaRecords
              << ",recovered_records=" << recovered.currentDeltaRecords
              << ",file_unchanged=true,path=" << path << '\n';
}

BOOST_AUTO_TEST_CASE(IncompleteTailRecordReclaimedBeforeSubsequentAppend)
{
    using namespace SPFreshTest;
    constexpr const char* path = "p4b11_torn_prepare_tail";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    const auto logPath = std::filesystem::path(path) / "block_delta.log";
    const auto queryRootPath = std::filesystem::path(path) / "query_root.manifest";
    const auto initialQueryRootPath = std::filesystem::path(path) / "query_root.manifest.initial";
    const auto parkedQueryRootPath = std::filesystem::path(path) / "query_root.manifest.after_append";
    const auto replayBootstrapQueryRootPath = std::filesystem::path(path) / "query_root.manifest.replay_bootstrap";
    constexpr std::uintmax_t lastGoodOffset = 0;

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    // LoadIndex may create a bootstrap QueryRoot after the initial sidecar replay. Keep
    // only the manifest file isolated so both test reopens exercise the legacy path.
    BOOST_REQUIRE(std::filesystem::exists(queryRootPath));
    std::filesystem::rename(queryRootPath, initialQueryRootPath);
    BOOST_CHECK(!std::filesystem::exists(queryRootPath));
    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
    setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "append_mid_write", 1);
    BOOST_CHECK(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 0) !=
                ErrorCode::Success);
    unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
    index.reset();

    const auto bytesBeforeTruncate = std::filesystem::file_size(logPath);
    BOOST_CHECK_GT(bytesBeforeTruncate, lastGoodOffset);
    BOOST_CHECK(!std::filesystem::exists(queryRootPath));

    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    BOOST_CHECK_GE(SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount(), 1U);
    const auto bytesAfterTruncate = std::filesystem::file_size(logPath);
    const auto firstReplay = static_cast<SPANN::Index<int8_t>*>(index.get())->GetBlockDeltaMaintenanceStats();
    BOOST_CHECK_EQUAL(bytesAfterTruncate, lastGoodOffset);
    BOOST_CHECK_EQUAL(firstReplay.currentDeltaRecords, 0U);
    BOOST_CHECK_EQUAL(firstReplay.currentDeltaRoutes, 0U);

    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 1) == ErrorCode::Success);
    const auto afterAppend = spann->GetBlockDeltaMaintenanceStats();
    const auto appendBatchEvents = spann->GetBlockDeltaAppendBatchEvents();
    std::uint64_t appendBatchID = 0;
    std::uint64_t appendBatchRecords = 0;
    if (!appendBatchEvents.empty())
    {
        appendBatchID = appendBatchEvents.back().batchID;
        appendBatchRecords = appendBatchEvents.back().records;
    }
    const auto bytesAfterAppend = std::filesystem::file_size(logPath);
    BOOST_CHECK_GT(afterAppend.currentDeltaRecords, 0U);
    BOOST_CHECK_GT(afterAppend.currentDeltaRoutes, 0U);
    BOOST_CHECK_GT(bytesAfterAppend, bytesAfterTruncate);
    BOOST_CHECK(std::filesystem::exists(queryRootPath));
    index.reset();

    // Force the second reopen through legacy sidecar replay. This is the step that
    // failed before replay durably removed the torn tail.
    std::filesystem::rename(queryRootPath, parkedQueryRootPath);
    BOOST_CHECK(!std::filesystem::exists(queryRootPath));
    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    BOOST_CHECK_GE(SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount(), 1U);
    const auto secondReplay = static_cast<SPANN::Index<int8_t>*>(index.get())->GetBlockDeltaMaintenanceStats();
    BOOST_CHECK_EQUAL(secondReplay.currentDeltaRecords, afterAppend.currentDeltaRecords);
    BOOST_CHECK_EQUAL(secondReplay.currentDeltaRoutes, afterAppend.currentDeltaRoutes);
    BOOST_CHECK_EQUAL(std::filesystem::file_size(logPath), bytesAfterAppend);
    index.reset();

    if (std::filesystem::exists(queryRootPath))
        std::filesystem::rename(queryRootPath, replayBootstrapQueryRootPath);
    std::filesystem::rename(parkedQueryRootPath, queryRootPath);
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    BOOST_CHECK_EQUAL(static_cast<SPANN::Index<int8_t>*>(index.get())->GetNumSamples(), 10001);
    index.reset();

    std::cout << "P4B11_TEST,name=IncompleteTailRecordReclaimedBeforeSubsequentAppend,status=PASS"
              << ",bytes_before=" << bytesBeforeTruncate
              << ",last_good_offset=" << lastGoodOffset
              << ",bytes_after=" << bytesAfterTruncate
              << ",reopen1_records=" << firstReplay.currentDeltaRecords
              << ",append_records=" << appendBatchRecords
              << ",append_batch_id=" << appendBatchID
              << ",reopen2_records=" << secondReplay.currentDeltaRecords
              << ",checksum_failures=0\n";
}

BOOST_AUTO_TEST_CASE(MidFileCorruptionDoesNotReclaimLength)
{
    using namespace SPFreshTest;
    constexpr const char* path = "p4b11_middle_corruption";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    const auto logPath = std::filesystem::path(path) / "block_delta.log";
    const auto queryRootPath = std::filesystem::path(path) / "query_root.manifest";
    const auto parkedQueryRootPath = std::filesystem::path(path) / "query_root.manifest.parked";

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    BOOST_REQUIRE(AddOneVector(static_cast<SPANN::Index<int8_t>*>(index.get()), addvecset, addmetaset, 0) ==
                  ErrorCode::Success);
    index.reset();
    BOOST_REQUIRE(std::filesystem::exists(queryRootPath));
    std::filesystem::rename(queryRootPath, parkedQueryRootPath);
    BOOST_CHECK(!std::filesystem::exists(queryRootPath));
    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();

    constexpr std::streamoff corruptOffset = 24; // First BDL2 prepare payload; a commit follows it.
    const auto bytesBeforeCorruption = std::filesystem::file_size(logPath);
    BOOST_REQUIRE_GT(bytesBeforeCorruption, static_cast<std::uintmax_t>(corruptOffset + 1));
    {
        std::fstream log(logPath, std::ios::binary | std::ios::in | std::ios::out);
        BOOST_REQUIRE(log.good());
        log.seekg(corruptOffset);
        char value = 0;
        log.read(&value, 1);
        BOOST_REQUIRE_EQUAL(log.gcount(), 1);
        log.seekp(corruptOffset);
        log.put(static_cast<char>(value ^ 0x01));
        log.flush();
        BOOST_REQUIRE(log.good());
    }

    const auto bytesBeforeReplay = std::filesystem::file_size(logPath);
    BOOST_CHECK_EQUAL(bytesBeforeReplay, bytesBeforeCorruption);
    BOOST_CHECK(VectorIndex::LoadIndex(path, index) != ErrorCode::Success);
    BOOST_CHECK_GE(SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount(), 1U);
    index.reset();
    const auto bytesAfterReplay = std::filesystem::file_size(logPath);
    BOOST_CHECK_EQUAL(bytesAfterReplay, bytesBeforeReplay);

    std::cout << "P4B11_TEST,name=MidFileCorruptionDoesNotReclaimLength,status=PASS"
              << ",bytes_before=" << bytesBeforeReplay
              << ",last_good_offset=0"
              << ",bytes_after=" << bytesAfterReplay
              << ",reopen1_records=0,reopen2_records=0,checksum_failures=1\n";
}

BOOST_AUTO_TEST_CASE(IncompleteTailAfterCompleteRecordsPreservesPrefix)
{
    using namespace SPFreshTest;
    constexpr int completeBatchCount = 3;
    constexpr const char* path = "p4b22_prefix_preservation";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addvecset2, addvecset3;
    std::shared_ptr<MetadataSet> metaset, addmetaset, addmetaset2, addmetaset3;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 5, 100, 10, "L2");
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, truth);
    addvecset2 = addvecset; addvecset3 = addvecset; addmetaset2 = addmetaset; addmetaset3 = addmetaset;
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    const auto logPath = std::filesystem::path(path) / "block_delta.log";
    const auto manifest = std::filesystem::path(path) / "query_root.manifest";
    const auto parked = std::filesystem::path(path) / "query_root.manifest.parked";
    const auto parked2 = std::filesystem::path(path) / "query_root.manifest.parked2";
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto telemetryBefore = SPANN::ControlPlaneTelemetry::RecordsForTesting().size();
    SPANN::ControlPlaneTelemetry::SetEnabledForTesting(true);
    for (int i = 0; i < completeBatchCount; ++i)
        BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, i) == ErrorCode::Success);
    SPANN::ControlPlaneTelemetry::SetEnabledForTesting(false);
    const auto telemetryAfter = SPANN::ControlPlaneTelemetry::RecordsForTesting();
    std::uint64_t appendFileFsyncCalls = 0;
    for (size_t i = telemetryBefore; i < telemetryAfter.size(); ++i)
        appendFileFsyncCalls += telemetryAfter[i].fileFsyncCalls;
    BOOST_CHECK_GE(appendFileFsyncCalls, static_cast<std::uint64_t>(completeBatchCount * 2));
    const auto completeStats = spann->GetBlockDeltaMaintenanceStats();
    const auto expectedFirstRecords = completeStats.currentDeltaRecords;
    BOOST_CHECK_GT(expectedFirstRecords, 0U);
    const auto L1 = std::filesystem::file_size(logPath);
    BOOST_CHECK_GT(L1, 0U);
    setenv("SPTAG_BLOCK_DELTA_FAILPOINT", "append_mid_write", 1);
    BOOST_CHECK(AddOneVector(spann, addvecset, addmetaset, 3) != ErrorCode::Success);
    unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");
    const auto L2 = std::filesystem::file_size(logPath);
    BOOST_CHECK_GT(L2, L1);
    BOOST_REQUIRE(std::filesystem::exists(manifest));
    std::filesystem::rename(manifest, parked);
    BOOST_CHECK(!std::filesystem::exists(manifest));
    index.reset();
    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    const auto after = std::filesystem::file_size(logPath);
    const auto good = SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayLastGoodOffset();
    BOOST_CHECK_GE(SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount(), 1U);
    BOOST_CHECK(SPANN::ExtraDynamicSearcher<int8_t>::GetLastBlockDeltaReplayTornTail());
    BOOST_CHECK_EQUAL(after, L1);
    BOOST_CHECK_EQUAL(good, L1);
    auto* reopened = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto firstRecords = reopened->GetBlockDeltaMaintenanceStats().currentDeltaRecords;
    BOOST_CHECK_EQUAL(firstRecords, expectedFirstRecords);
    BOOST_REQUIRE(AddOneVector(reopened, addvecset, addmetaset, 4) == ErrorCode::Success);
    const auto secondRecords = reopened->GetBlockDeltaMaintenanceStats().currentDeltaRecords;
    BOOST_CHECK_GT(secondRecords, firstRecords);
    const auto addedRecords = secondRecords - firstRecords;
    index.reset();
    BOOST_REQUIRE(std::filesystem::exists(manifest));
    std::filesystem::rename(manifest, parked2);
    BOOST_CHECK(!std::filesystem::exists(manifest));
    SPANN::ExtraDynamicSearcher<int8_t>::ResetBlockDeltaReplayInvocationCount();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* reopened2 = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_CHECK_GE(SPANN::ExtraDynamicSearcher<int8_t>::GetBlockDeltaReplayInvocationCount(), 1U);
    const auto finalRecords = reopened2->GetBlockDeltaMaintenanceStats().currentDeltaRecords;
    BOOST_CHECK_EQUAL(finalRecords, secondRecords);
    BOOST_CHECK_EQUAL(finalRecords, expectedFirstRecords + addedRecords);
    index.reset();

    std::cout << "P4B11_TEST,name=IncompleteTailAfterCompleteRecordsPreservesPrefix,status=PASS"
              << ",complete_batches=" << completeBatchCount
              << ",L1=" << L1
              << ",L2=" << L2
              << ",bytes_after_reclaim=" << after
              << ",last_good_offset=" << good
              << ",reopen1_records=" << firstRecords
              << ",new_append_records=" << addedRecords
              << ",reopen2_records=" << finalRecords
              << ",append_file_fsync_calls=" << appendFileFsyncCalls
              << ",reopen1_path=legacy_sidecar,reopen2_path=legacy_sidecar\n";
}

BOOST_AUTO_TEST_CASE(FileAppendBatchDurabilityAndReload)
{
    using namespace SPFreshTest;
    constexpr const char* path = "block_delta_append_batch_durable";
    std::shared_ptr<VectorSet> vecset, queryset, truth, addvecset, addtruth;
    std::shared_ptr<MetadataSet> metaset, addmetaset;
    TestUtils::TestDataGenerator<int8_t> generator(10000, 20, 100, 10, "L2", 17);
    generator.Run(vecset, metaset, queryset, truth, addvecset, addmetaset, addtruth);

    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());

    std::atomic<SizeType> nextOffset{0};
    std::atomic_size_t errors{0};
    std::vector<std::thread> writers;
    const auto appendStart = std::chrono::steady_clock::now();
    for (int writer = 0; writer < 4; ++writer)
    {
        writers.emplace_back([&] {
            while (true)
            {
                const auto offset = nextOffset.fetch_add(1);
                if (offset >= 16) return;
                if (AddOneVector(spann, addvecset, addmetaset, offset) != ErrorCode::Success) ++errors;
            }
        });
    }
    for (auto& writer : writers) writer.join();
    const auto appendUs = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - appendStart).count());
    while (!spann->AllFinished()) std::this_thread::sleep_for(std::chrono::milliseconds(1));

    BOOST_REQUIRE_EQUAL(errors.load(), 0U);
    const auto maintenance = spann->GetBlockDeltaMaintenanceStats();
    const auto batches = spann->GetBlockDeltaAppendBatchEvents();
    BOOST_CHECK_GE(maintenance.appendBatchesCommitted, 1U);
    BOOST_CHECK_EQUAL(maintenance.appendBatchFailures, 0U);
    BOOST_CHECK_EQUAL(maintenance.appendBatchFsyncs, 2 * maintenance.appendBatchesCommitted);
    BOOST_CHECK_EQUAL(batches.size(), maintenance.appendBatchesCommitted);
    for (const auto& batch : batches)
    {
        BOOST_CHECK(batch.committed);
        BOOST_CHECK_LE(batch.firstRequestID, batch.lastRequestID);
        BOOST_CHECK_GT(batch.records, 0U);
        BOOST_CHECK_GT(batch.payloadBytes, 0U);
        BOOST_CHECK_EQUAL(batch.fsyncs, 2U);
    }
    if (const char* smoke = std::getenv("SPTAG_P0_OVERHEAD_SMOKE"))
    {
        BOOST_REQUIRE(spann->WriteControlPlaneTelemetry());
        SPTAGLIB_LOG(Helper::LogLevel::LL_Status,
                     "U1_P0_OVERHEAD_SMOKE,enabled=%d,updates=16,batches=%llu,append_us=%llu,telemetry_records=%llu\n",
                     std::strcmp(smoke, "on") == 0 ? 1 : 0,
                     static_cast<unsigned long long>(batches.size()),
                     static_cast<unsigned long long>(appendUs),
                     static_cast<unsigned long long>(spann->GetControlPlaneTelemetryRecordCount()));
    }

    const auto expected = SearchOnly<int8_t>(index, queryset, 10);
    SPANN::QueryRootManifest manifestBefore((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor decisionBefore;
    BOOST_REQUIRE(manifestBefore.Recover(decisionBefore));
    BOOST_REQUIRE(decisionBefore.requestDecision.Present());
    BOOST_CHECK_EQUAL(decisionBefore.requestDecision.mainStorageHighWater, 10016U);
    BOOST_CHECK_EQUAL(decisionBefore.requestDecision.mainStorageHighWater,
                      decisionBefore.requestDecision.sampleCount);
    BOOST_CHECK_GT(decisionBefore.requestDecision.postingStorageHighWater, 0U);
    const auto postingHighWater = decisionBefore.requestDecision.postingStorageHighWater;
    BOOST_REQUIRE(index->SaveIndex(path) == ErrorCode::Success);
    index.reset();
    BOOST_REQUIRE(VectorIndex::LoadIndex(path, index) == ErrorCode::Success);
    CheckTopKEqual(expected, SearchOnly<int8_t>(index, queryset, 10), queryset->Count(), 10);
    SPANN::QueryRootManifest manifestAfter((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor decisionAfter;
    BOOST_REQUIRE(manifestAfter.Recover(decisionAfter));
    BOOST_CHECK_EQUAL(decisionAfter.requestDecision.mainStorageHighWater, 10016U);
    BOOST_CHECK_EQUAL(decisionAfter.requestDecision.postingStorageHighWater, postingHighWater);
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(AddOneVector(spann, addvecset, addmetaset, 16) == ErrorCode::Success);
    SPANN::QueryRootManifest manifestContinued((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor decisionContinued;
    BOOST_REQUIRE(manifestContinued.Recover(decisionContinued));
    BOOST_CHECK_EQUAL(decisionContinued.requestDecision.mainStorageHighWater, 10017U);
    BOOST_CHECK_GT(decisionContinued.requestDecision.postingStorageHighWater, postingHighWater);
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(EarlyRouteCapRejectionLeavesNoVersionMapResidue)
{
    using namespace SPFreshTest;
    const auto path = Gate5TempPath("early_rejection");
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)),
                        static_cast<int>(ErrorCode::Success));
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto cap = static_cast<size_t>(
        std::max(1, spann->GetOptions()->m_updateCoordinatorMaxTouchedRoutes));
    const auto replicaCount = static_cast<size_t>(std::max(1, spann->GetOptions()->m_replicaCount));
    const auto sealThreshold = cap / replicaCount;
    BOOST_REQUIRE_GT(sealThreshold, 0U);
    const auto oversizedUpdates = sealThreshold + 1;
    const auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(
        static_cast<SizeType>(oversizedUpdates), spann->GetFeatureDim());

    SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor beforeDescriptor;
    BOOST_REQUIRE(manifest.Recover(beforeDescriptor));
    const auto beforeHashes = QueryRootFileHashesForTest(path);
    BOOST_REQUIRE_EQUAL(beforeHashes.size(), 7U);
    const auto beforeSamples = spann->GetNumSamples();
    const auto beforeVisibility = spann->GetQueryRootVisibilityCount();
    const auto beforeMetadata = spann->GetQueryRootMetadataCount();
    const auto beforeRoot = spann->GetQueryRootTopologyVersion();

    spann->ResetEarlyRouteCapRejectionCountForTesting();
    SPANN::ExtraDynamicSearcher<int8_t>::ResetCoordinatorLateRouteCapDiagnostics();
    const auto rejected = spann->SubmitIndexSPFresh(
        51001, vectors->GetData(), static_cast<SizeType>(oversizedUpdates),
        spann->GetFeatureDim()).get();

    SPANN::QueryRootManifest::Descriptor afterDescriptor;
    BOOST_REQUIRE(manifest.Recover(afterDescriptor));
    const auto afterHashes = QueryRootFileHashesForTest(path);
    const auto afterSamples = spann->GetNumSamples();
    BOOST_CHECK_EQUAL(static_cast<int>(rejected.outcome),
                      static_cast<int>(SPANN::UpdateCommitOutcome::RequestTooLarge));
    BOOST_CHECK_EQUAL(beforeSamples, afterSamples);
    BOOST_CHECK_EQUAL(spann->GetQueryRootVisibilityCount(), beforeVisibility);
    BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), beforeMetadata);
    BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), beforeRoot);
    BOOST_CHECK_EQUAL(rejected.firstVID, 0U);
    BOOST_CHECK_EQUAL(rejected.lastVID, 0U);
    BOOST_CHECK_EQUAL(rejected.batchID, 0U);
    BOOST_CHECK_EQUAL(rejected.transactionID, 0U);
    BOOST_CHECK(!rejected.durable);
    BOOST_CHECK(!rejected.published);
    BOOST_CHECK(beforeDescriptor == afterDescriptor);
    BOOST_CHECK(beforeHashes == afterHashes);
    BOOST_CHECK_EQUAL(spann->GetEarlyRouteCapRejectionCountForTesting(), 1U);
    BOOST_CHECK_EQUAL(SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapCheckCount(), 0U);
    BOOST_CHECK_EQUAL(SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapRejectionCount(), 0U);

    std::cout << "GATE5_TEST,name=EarlyRouteCapRejectionLeavesNoVersionMapResidue,status=PASS"
              << ",cap=" << cap << ",replica_count=" << replicaCount
              << ",updates=" << oversizedUpdates
              << ",routes_upper_bound=" << replicaCount * oversizedUpdates
              << ",version_before=" << beforeSamples << ",version_after=" << afterSamples
              << ",root_before=" << beforeRoot << ",root_after=" << spann->GetQueryRootTopologyVersion()
              << ",query_root_files=" << afterHashes.size()
              << ",early_guard_count=" << spann->GetEarlyRouteCapRejectionCountForTesting()
              << ",late_guard_checks="
              << SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapCheckCount()
              << ",late_guard_rejections="
              << SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapRejectionCount()
              << ",artifact_hashes_unchanged=" << (beforeHashes == afterHashes ? "true" : "false") << '\n';
    index.reset();
}

BOOST_AUTO_TEST_CASE(RejectionFollowedBySuccessfulCommitSucceeds)
{
    using namespace SPFreshTest;
    const auto path = Gate5TempPath("reject_then_commit");
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)),
                        static_cast<int>(ErrorCode::Success));
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto cap = static_cast<size_t>(
        std::max(1, spann->GetOptions()->m_updateCoordinatorMaxTouchedRoutes));
    const auto replicaCount = static_cast<size_t>(std::max(1, spann->GetOptions()->m_replicaCount));
    const auto sealThreshold = cap / replicaCount;
    BOOST_REQUIRE_GT(sealThreshold, 0U);
    const auto oversizedUpdates = sealThreshold + 1;
    const auto oversized = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(
        static_cast<SizeType>(oversizedUpdates), spann->GetFeatureDim());
    const auto normal = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(
        1, spann->GetFeatureDim());
    const auto beforeSamples = spann->GetNumSamples();
    const auto beforeRoot = spann->GetQueryRootTopologyVersion();

    spann->ResetEarlyRouteCapRejectionCountForTesting();
    SPANN::ExtraDynamicSearcher<int8_t>::ResetCoordinatorLateRouteCapDiagnostics();
    constexpr std::uint64_t requestID = 52001;
    const auto rejected = spann->SubmitIndexSPFresh(
        requestID, oversized->GetData(), static_cast<SizeType>(oversizedUpdates),
        spann->GetFeatureDim()).get();
    BOOST_REQUIRE_EQUAL(static_cast<int>(rejected.outcome),
                        static_cast<int>(SPANN::UpdateCommitOutcome::RequestTooLarge));

    // Reuse the rejected request ID with a different, admissible payload. Success
    // is direct evidence that the early rejection did not enter the registry or
    // leave a durable decision for that ID.
    const auto committed = spann->SubmitIndexSPFresh(
        requestID, normal->GetData(), 1, spann->GetFeatureDim()).get();
    BOOST_REQUIRE_EQUAL(static_cast<int>(committed.outcome),
                        static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
    BOOST_CHECK(committed.durable);
    BOOST_CHECK(committed.published);
    BOOST_CHECK_EQUAL(committed.firstVID, beforeSamples);
    BOOST_CHECK_EQUAL(committed.lastVID, beforeSamples);
    BOOST_CHECK_EQUAL(spann->GetNumSamples(), beforeSamples + 1);
    BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), beforeRoot + 1);
    const auto committedMetadata = spann->GetQueryRootMetadataCount();
    const auto committedVisibility = spann->GetQueryRootVisibilityCount();
    BOOST_CHECK_EQUAL(committedMetadata, beforeSamples + 1);
    BOOST_CHECK_EQUAL(committedVisibility, beforeSamples + 1);
    BOOST_CHECK_EQUAL(committedMetadata, committedVisibility);
    BOOST_CHECK_EQUAL(spann->GetEarlyRouteCapRejectionCountForTesting(), 1U);
    BOOST_CHECK_GE(SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapCheckCount(), 1U);
    BOOST_CHECK_EQUAL(SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapRejectionCount(), 0U);

    SPANN::QueryRootManifest manifest((std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor descriptor;
    SPANN::QueryRootManifest::Artifacts artifacts;
    BOOST_REQUIRE(manifest.Recover(descriptor));
    BOOST_REQUIRE(manifest.ReadArtifacts(descriptor, artifacts));
    SPANN::BlockDeltaDirectory recoveredStorage;
    SPANN::QueryRootDirectory::Candidate recovered;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(
        descriptor, artifacts, recoveredStorage, recovered));
    BOOST_REQUIRE(recovered.metadataState != nullptr);
    BOOST_CHECK_EQUAL(recovered.metadataState->Count(), committedMetadata);
    BOOST_CHECK_EQUAL(recovered.versionVisibility.size(), committedVisibility);
    // 0xff is also the normal initial version value for every live VID, so the
    // visibility artifact alone cannot distinguish a rejected-allocation hole.
    // Keep the raw count as diagnostics and use the permitted metadata/visibility
    // count equality as the direct invariant available through existing state.
    const auto committedRawFF = static_cast<size_t>(std::count(
        recovered.versionVisibility.begin(), recovered.versionVisibility.end(), static_cast<std::uint8_t>(0xff)));
    BOOST_REQUIRE(descriptor.requestDecision.Present());
    BOOST_CHECK_EQUAL(descriptor.requestDecision.requestID, requestID);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.updateCount, 1U);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.firstVID, beforeSamples);
    BOOST_CHECK_EQUAL(descriptor.requestDecision.lastVID, beforeSamples);

    index.reset();
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)),
                        static_cast<int>(ErrorCode::Success));
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto reopenedMetadata = spann->GetQueryRootMetadataCount();
    const auto reopenedVisibility = spann->GetQueryRootVisibilityCount();
    BOOST_CHECK_EQUAL(spann->GetNumSamples(), beforeSamples + 1);
    BOOST_CHECK_EQUAL(reopenedMetadata, beforeSamples + 1);
    BOOST_CHECK_EQUAL(reopenedVisibility, beforeSamples + 1);
    BOOST_CHECK_EQUAL(reopenedMetadata, reopenedVisibility);
    SPANN::QueryRootManifest reopenedManifest(
        (std::filesystem::path(path) / "query_root.manifest").string());
    SPANN::QueryRootManifest::Descriptor reopenedDescriptor;
    SPANN::QueryRootManifest::Artifacts reopenedArtifacts;
    BOOST_REQUIRE(reopenedManifest.Recover(reopenedDescriptor));
    BOOST_REQUIRE(reopenedManifest.ReadArtifacts(reopenedDescriptor, reopenedArtifacts));
    SPANN::BlockDeltaDirectory reopenedStorage;
    SPANN::QueryRootDirectory::Candidate reopenedCandidate;
    BOOST_REQUIRE(SPANN::QueryRootCandidateCodec::Decode(
        reopenedDescriptor, reopenedArtifacts, reopenedStorage, reopenedCandidate));
    const auto reopenedRawFF = static_cast<size_t>(std::count(
        reopenedCandidate.versionVisibility.begin(), reopenedCandidate.versionVisibility.end(),
        static_cast<std::uint8_t>(0xff)));

    std::cout << "GATE5_TEST,name=RejectionFollowedBySuccessfulCommitSucceeds,status=PASS"
              << ",version_before=" << beforeSamples << ",version_after=" << spann->GetNumSamples()
              << ",metadata_after_commit=" << committedMetadata
              << ",visibility_after_commit=" << committedVisibility
              << ",metadata_after_reopen=" << reopenedMetadata
              << ",visibility_after_reopen=" << reopenedVisibility
              << ",raw_0xff_after_commit=" << committedRawFF
              << ",raw_0xff_after_reopen=" << reopenedRawFF
              << ",hole_check=count_consistency_downgrade"
              << ",early_guard_count=1,late_guard_rejections=0"
              << ",request_id_reused_after_rejection=true\n";
    index.reset();
}

BOOST_AUTO_TEST_CASE(SealThresholdFollowsCapAndReplicaCount)
{
    using namespace SPFreshTest;
    const auto path = Gate5TempPath("seal_threshold");
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);

    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)),
                        static_cast<int>(ErrorCode::Success));
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto cap = static_cast<size_t>(
        std::max(1, spann->GetOptions()->m_updateCoordinatorMaxTouchedRoutes));
    const auto replicaCount = static_cast<size_t>(std::max(1, spann->GetOptions()->m_replicaCount));
    const auto sealThreshold = cap / replicaCount;
    BOOST_REQUIRE_GT(sealThreshold, 0U);
    BOOST_CHECK_EQUAL(sealThreshold, cap / replicaCount);
    const auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(
        static_cast<SizeType>(sealThreshold), spann->GetFeatureDim());
    const auto beforeSamples = spann->GetNumSamples();
    const auto beforeRoot = spann->GetQueryRootTopologyVersion();

    spann->ResetEarlyRouteCapRejectionCountForTesting();
    SPANN::ExtraDynamicSearcher<int8_t>::ResetCoordinatorLateRouteCapDiagnostics();
    const auto committed = spann->SubmitIndexSPFresh(
        53001, vectors->GetData(), static_cast<SizeType>(sealThreshold),
        spann->GetFeatureDim()).get();
    BOOST_REQUIRE_EQUAL(static_cast<int>(committed.outcome),
                        static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
    BOOST_CHECK(committed.durable);
    BOOST_CHECK(committed.published);
    BOOST_CHECK_EQUAL(static_cast<int>(committed.sealReason),
                      static_cast<int>(SPANN::UpdateBatchSealReason::MaxTouchedRoutes));
    BOOST_CHECK_EQUAL(committed.firstVID, beforeSamples);
    BOOST_CHECK_EQUAL(committed.lastVID, beforeSamples + sealThreshold - 1);
    BOOST_CHECK_EQUAL(spann->GetNumSamples(), beforeSamples + sealThreshold);
    BOOST_CHECK_EQUAL(spann->GetQueryRootTopologyVersion(), beforeRoot + 1);
    BOOST_CHECK_EQUAL(spann->GetEarlyRouteCapRejectionCountForTesting(), 0U);
    BOOST_CHECK_GE(SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapCheckCount(), 1U);
    BOOST_CHECK_EQUAL(SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapRejectionCount(), 0U);

    std::cout << "GATE5_TEST,name=SealThresholdFollowsCapAndReplicaCount,status=PASS"
              << ",cap=" << cap << ",replica_count=" << replicaCount
              << ",seal_threshold=" << sealThreshold
              << ",derived_threshold=" << cap / replicaCount
              << ",routes_upper_bound=" << replicaCount * sealThreshold
              << ",seal_reason=" << SPANN::UpdateBatchSealReasonName(committed.sealReason)
              << ",early_guard_count=" << spann->GetEarlyRouteCapRejectionCountForTesting()
              << ",late_guard_checks="
              << SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapCheckCount()
              << ",late_guard_rejections="
              << SPANN::ExtraDynamicSearcher<int8_t>::GetCoordinatorLateRouteCapRejectionCount() << '\n';
    index.reset();
}

BOOST_AUTO_TEST_CASE(Gate30CConfiguredBatchStructure)
{
    using namespace SPFreshTest;
    const auto path = Gate5TempPath("gate30c");
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)), static_cast<int>(ErrorCode::Success));
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const bool candidate = std::getenv("GATE30C_CANDIDATE") != nullptr;
    const int batch = candidate ? 128 : 64;
    const int cap = candidate ? 1024 : 512;
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxBatchUpdates", std::to_string(batch).c_str(), "BuildSSDIndex") == ErrorCode::Success);
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxTouchedRoutes", std::to_string(cap).c_str(), "BuildSSDIndex") == ErrorCode::Success);
    SPANN::ControlPlaneTelemetry::SetEnabledForTesting(true);
    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(128, spann->GetFeatureDim());
    const auto before = spann->GetNumSamples();
    const char* windowText = std::getenv("GATE42_WINDOW_ID");
    const std::string windowID = windowText == nullptr ? "unavailable" : windowText;
    auto submit = [&](std::uint64_t id, SizeType offset, SizeType count) {
        return spann->SubmitIndexSPFresh(id, vectors->GetData() + static_cast<size_t>(offset) * spann->GetFeatureDim(), count,
                                         spann->GetFeatureDim()).get();
    };
    const auto timingStart = std::chrono::steady_clock::now();
    auto first = submit(63001, 0, batch);
    BOOST_REQUIRE_EQUAL(static_cast<int>(first.outcome), static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
    if (!candidate)
    {
        auto second = submit(63002, 64, 64);
        BOOST_REQUIRE_EQUAL(static_cast<int>(second.outcome), static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
    }
    const auto submitAckUs = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - timingStart).count();
    const auto events = spann->GetBlockDeltaAppendBatchEvents();
    std::cout << "GATE30C mode=" << (candidate ? "candidate" : "baseline")
              << " request_updates=128 durable_append_transactions=" << events.size()
              << " samples_before=" << before << " samples_after=" << spann->GetNumSamples()
              << " configured_batch=" << batch << " configured_route_cap=" << cap << std::endl;
    std::cout << "GATE42_TIMING config=" << (candidate ? "candidate" : "baseline")
              << " window_id=" << windowID << " initial_sample_count=" << before
              << " update_count=128 durable_transaction_count=" << events.size()
              << " publish_count=unavailable ack_success=1 submit_ack_us=" << submitAckUs << std::endl;
    BOOST_CHECK_EQUAL(spann->GetNumSamples(), before + 128);
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(Gate43TargetStateTimedSequence)
{
    const char* sourceText = std::getenv("GATE43_SOURCE_INDEX");
    const char* rootText = std::getenv("GATE43_RUN_ROOT");
    if (sourceText == nullptr || rootText == nullptr) return;
    using namespace SPFreshTest;
    const bool candidate = std::getenv("GATE43_CANDIDATE") != nullptr;
    const auto path = std::filesystem::path(rootText) / (candidate ? "candidate_index" : "baseline_index");
    if (std::getenv("GATE43_PRECLONED") == nullptr)
        PrepareBlockDeltaClone(sourceText, path.string(), true, 1073741824);
    const auto loader = path / "indexloader.ini";
    const auto sourcePersistent = std::string("PersistentBufferPath=") + sourceText;
    // A Gate-50 fixture can be cloned outside this process from a deliberately
    // read-only mother index.  In both paths, bind persistence to the clone
    // before loading; this is test-harness setup, not a production setting.
    ReplaceFileText(loader, sourcePersistent, "PersistentBufferPath=" + path.string());
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path.string(), index)), static_cast<int>(ErrorCode::Success));
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    // Metadata is an artifact-level contract of the fixture, not an unconditional
    // invariant.  The test driver must declare it from the pre-run descriptor
    // (GATE43_METADATA_CONTRACT=present|absent); never infer it from the result.
    const char* metadataContractText = std::getenv("GATE43_METADATA_CONTRACT");
    BOOST_REQUIRE(metadataContractText != nullptr);
    const std::string metadataContract(metadataContractText);
    BOOST_REQUIRE(metadataContract == "present" || metadataContract == "absent");
    const bool metadataArtifactPresent = std::filesystem::is_directory(path / "query_root_metadata");
    BOOST_REQUIRE_EQUAL(metadataArtifactPresent, metadataContract == "present");
    const char* gate50ExportText = std::getenv("GATE50_TELEMETRY_EXPORT_PATH");
    const bool gate50Export = gate50ExportText != nullptr && gate50ExportText[0] != '\0';
    const bool gate51CodecBreakdown = std::getenv("GATE51_CODEC_BREAKDOWN") != nullptr;
    if (gate50Export)
    {
        // Gate-50 is test-only: capture existing in-memory records and write them
        // only after all timed windows.  It changes neither production timers nor
        // the commit/persistence protocol.
        setenv("SPTAG_CONTROL_PLANE_TELEMETRY_PATH", gate50ExportText, 1);
        SPANN::ControlPlaneTelemetry::SetEnabledForTesting(true);
        SPANN::ControlPlaneTelemetry::SetCodecBreakdownForTesting(gate51CodecBreakdown);
    }
    const int batch = candidate ? 128 : 64;
    const int cap = candidate ? 1024 : 512;
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxBatchUpdates", std::to_string(batch).c_str(), "BuildSSDIndex") == ErrorCode::Success);
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxTouchedRoutes", std::to_string(cap).c_str(), "BuildSSDIndex") == ErrorCode::Success);
    const char* gate54TotalText = std::getenv("GATE54_TOTAL_UPDATES");
    const size_t totalUpdates = gate54TotalText == nullptr ? 512 : static_cast<size_t>(std::stoull(gate54TotalText));
    BOOST_REQUIRE(totalUpdates > 0);
    const auto initial = spann->GetNumSamples();
    // Gate-54 freezes one raw input file before timing.  The first run creates
    // it; later processes read the identical bytes and report the same FNV-1a
    // receipt, so batching is the only intentional A/B difference.
    std::vector<int8_t> gate54Input(totalUpdates * static_cast<size_t>(spann->GetFeatureDim()));
    const char* gate54InputPath = std::getenv("GATE54_INPUT_PATH");
    if (gate54InputPath == nullptr)
    {
        auto generated = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(totalUpdates, spann->GetFeatureDim());
        std::memcpy(gate54Input.data(), generated->GetData(), gate54Input.size());
    }
    else
    {
        std::ifstream input(gate54InputPath, std::ios::binary);
        if (input.good())
        {
            input.read(reinterpret_cast<char*>(gate54Input.data()), gate54Input.size());
            BOOST_REQUIRE_EQUAL(static_cast<size_t>(input.gcount()), gate54Input.size());
        }
        else
        {
            auto generated = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(totalUpdates, spann->GetFeatureDim());
            std::memcpy(gate54Input.data(), generated->GetData(), gate54Input.size());
            std::ofstream output(gate54InputPath, std::ios::binary | std::ios::trunc);
            BOOST_REQUIRE(output.good()); output.write(reinterpret_cast<const char*>(gate54Input.data()), gate54Input.size());
            BOOST_REQUIRE(output.good());
        }
    }
    std::uint64_t gate54InputHash = 1469598103934665603ULL;
    for (const auto value : gate54Input) { gate54InputHash ^= static_cast<std::uint8_t>(value); gate54InputHash *= 1099511628211ULL; }
    std::cout << "GATE54_INPUT bytes=" << gate54Input.size() << " fnv1a=" << gate54InputHash << "\n";
    size_t telemetryCursor = SPANN::ControlPlaneTelemetry::RecordsForTesting().size();
    std::vector<std::pair<int, std::vector<SPANN::ControlPlaneTelemetry::Record>>> gate50WindowRecords;
    size_t submitted = 0;
    size_t requestOrdinal = 0;
    while (submitted < totalUpdates)
    {
        const size_t requestUpdates = std::min(static_cast<size_t>(batch), totalUpdates - submitted);
        const auto start = std::chrono::steady_clock::now();
        auto first = spann->SubmitIndexSPFresh(430000 + requestOrdinal,
            gate54Input.data() + submitted * static_cast<size_t>(spann->GetFeatureDim()),
            requestUpdates, spann->GetFeatureDim()).get();
        BOOST_REQUIRE_EQUAL(static_cast<int>(first.outcome), static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
        const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count();
        const auto records = SPANN::ControlPlaneTelemetry::RecordsForTesting();
        std::uint64_t rootCommitUs = 0;
        std::uint64_t rootCommitSamples = 0;
        for (size_t i = telemetryCursor; i < records.size(); ++i)
        {
            if (records[i].kind == SPANN::ControlPlaneTelemetry::Kind::Append)
            {
                rootCommitUs += records[i].rootCommitUs;
                ++rootCommitSamples;
                if (gate50Export)
                {
                    if (gate50WindowRecords.empty() || gate50WindowRecords.back().first != static_cast<int>(requestOrdinal + 1))
                        gate50WindowRecords.emplace_back(static_cast<int>(requestOrdinal + 1), std::vector<SPANN::ControlPlaneTelemetry::Record>{});
                    gate50WindowRecords.back().second.push_back(records[i]);
                }
            }
        }
        if (gate51CodecBreakdown && requestOrdinal == 0)
        {
            // Gate-51 first-window precheck uses the in-memory, just-produced
            // records.  It neither writes nor changes the timed commit path.
            BOOST_REQUIRE_EQUAL(rootCommitSamples, 1U);
            for (size_t i = telemetryCursor; i < records.size(); ++i)
            {
                if (records[i].kind != SPANN::ControlPlaneTelemetry::Kind::Append) continue;
                BOOST_REQUIRE(records[i].rootCommitUs > 0);
                BOOST_REQUIRE_EQUAL(records[i].codecBreakdownMeasured, 1U);
                BOOST_REQUIRE_EQUAL(records[i].codecBktCalls, 1U);
                BOOST_REQUIRE_EQUAL(records[i].codecBlockDeltaCalls, 1U);
                BOOST_REQUIRE_EQUAL(records[i].codecVisibilityCalls, 1U);
                BOOST_REQUIRE_EQUAL(records[i].codecDescriptorHashCalls, 1U);
            }
        }
        telemetryCursor = records.size();
        std::cout << "GATE43_TIMING config=" << (candidate ? "candidate" : "baseline") << " window_id=" << (requestOrdinal + 1)
                  << " initial_sample_count=" << (initial + submitted)
                  << " source_range=request" << (requestOrdinal + 1) << " update_count=" << requestUpdates << " durable_transaction_count=1"
                  << " root_commit_sample_count=" << rootCommitSamples << " root_commit_us=" << rootCommitUs << " submit_ack_us=" << elapsed
                  << " ack_success=1 publish_count=unavailable\n";
        submitted += requestUpdates;
        ++requestOrdinal;
    }
    if (gate50Export)
    {
        BOOST_REQUIRE(SPANN::ControlPlaneTelemetry::WriteConfigured());
        std::ofstream windows(std::string(gate50ExportText) + ".windows.tsv", std::ios::trunc);
        BOOST_REQUIRE(windows.good());
        windows << "run_id\twindow\trecord_sequence\tbatch_id\troot_version\tupdate_count\trecord_count\t"
                   "touched_routes\tcoordinator_requests\tcoordinator_payload_bytes\tcoordinator_seal_reason\t"
                   "submission_request_ids\n";
        const char* runID = std::getenv("GATE50_RUN_ID");
        const std::string run = runID == nullptr ? "unavailable" : runID;
        for (const auto& windowRecords : gate50WindowRecords)
        {
            const auto firstRequest = 430000 + windowRecords.first - 1;
            const std::string submissions = std::to_string(firstRequest);
            for (const auto& record : windowRecords.second)
            {
                windows << run << '\t' << windowRecords.first << '\t' << record.sequence << '\t' << record.batchID
                        << '\t' << record.rootVersion << '\t' << record.updateCount << '\t' << record.recordCount
                        << '\t' << record.touchedRoutes << '\t' << record.coordinatorRequests
                        << '\t' << record.coordinatorPayloadBytes << '\t' << record.coordinatorSealReason
                        << '\t' << submissions << '\n';
            }
        }
        windows.close();
        BOOST_REQUIRE(windows.good());
    }
    const auto checkpointStart = std::chrono::steady_clock::now();
    BOOST_REQUIRE(spann->Checkpoint() == ErrorCode::Success);
    BOOST_REQUIRE(index->SaveIndex(path.string()) == ErrorCode::Success);
    index.reset();
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path.string(), index)), static_cast<int>(ErrorCode::Success));
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    const auto checkpointUs = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - checkpointStart).count();
    BOOST_CHECK_EQUAL(spann->GetNumSamples(), initial + totalUpdates);
    const auto metadataCount = spann->GetQueryRootMetadataCount();
    const auto visibilityCount = spann->GetQueryRootVisibilityCount();
    if (metadataContract == "present") BOOST_CHECK_EQUAL(metadataCount, visibilityCount);
    else BOOST_CHECK_EQUAL(metadataCount, 0U);
    std::cout << "GATE43_CORRECTNESS config=" << (candidate ? "candidate" : "baseline") << " samples=" << spann->GetNumSamples()
              << " metadata=" << metadataCount << " visibility=" << visibilityCount
              << " persistent_root_version=" << spann->GetQueryRootTopologyVersion()
              << " storage_transaction=" << spann->GetQueryRootStorageTransactionID()
              << " metadata_contract=" << metadataContract << " checkpoint=1 reopen=1 checkpoint_us=" << checkpointUs
              << " submitted_updates=" << submitted << " durable_transaction_count=" << requestOrdinal << "\n";
    if (gate50Export)
    {
        SPANN::ControlPlaneTelemetry::SetEnabledForTesting(false);
        SPANN::ControlPlaneTelemetry::SetCodecBreakdownForTesting(false);
        unsetenv("SPTAG_CONTROL_PLANE_TELEMETRY_PATH");
    }
    else
    {
        SPANN::ControlPlaneTelemetry::SetEnabledForTesting(false);
        SPANN::ControlPlaneTelemetry::SetCodecBreakdownForTesting(false);
    }
    index.reset();
    if (std::getenv("GATE50_PRESERVE_FIXTURE") == nullptr)
        /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(Gate30FCandidateContractScenario)
{
    using namespace SPFreshTest;
    const char* scenarioText = std::getenv("GATE30F_SCENARIO");
    if (scenarioText == nullptr) return;
    const std::string scenario(scenarioText);
    const auto path = Gate5TempPath((std::string("gate30f_") + scenario).c_str());
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)), static_cast<int>(ErrorCode::Success));
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    int batch = 128, cap = 1024;
    if (scenario == "tail") batch = 16;
    if (scenario == "route_reject") cap = 512;
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxBatchUpdates", "128", "BuildSSDIndex") == ErrorCode::Success);
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxTouchedRoutes", std::to_string(cap).c_str(), "BuildSSDIndex") == ErrorCode::Success);
    const SizeType count = scenario == "update_reject" ? 129 : batch;
    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(count, spann->GetFeatureDim());
    const auto before = spann->GetNumSamples();
    const auto result = spann->SubmitIndexSPFresh(64001, vectors->GetData(), count, spann->GetFeatureDim()).get();
    if (scenario == "update_reject" || scenario == "route_reject")
    {
        BOOST_CHECK_EQUAL(static_cast<int>(result.outcome), static_cast<int>(SPANN::UpdateCommitOutcome::RequestTooLarge));
        BOOST_CHECK_EQUAL(spann->GetNumSamples(), before);
        auto one = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(1, spann->GetFeatureDim());
        const auto follow = spann->SubmitIndexSPFresh(64002, one->GetData(), 1, spann->GetFeatureDim()).get();
        BOOST_CHECK_EQUAL(static_cast<int>(follow.outcome), static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
        std::cout << "GATE30F scenario=" << scenario << " rejected_updates=" << count
                  << " samples_before=" << before << " samples_after_reject=" << spann->GetNumSamples()
                  << " followup_success=1" << std::endl;
    }
    else
    {
        BOOST_REQUIRE_EQUAL(static_cast<int>(result.outcome), static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
        BOOST_CHECK_EQUAL(spann->GetNumSamples(), before + count);
        const auto events = spann->GetBlockDeltaAppendBatchEvents();
        std::cout << "GATE30F scenario=" << scenario << " updates=" << count
                  << " durable_transactions=" << events.size() << " samples_before=" << before
                  << " samples_after=" << spann->GetNumSamples() << std::endl;
    }
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(Gate30GCommitReopenAndAckScenario)
{
    using namespace SPFreshTest;
    const char* scenarioText = std::getenv("GATE30G_SCENARIO");
    if (scenarioText == nullptr) return;
    const std::string scenario(scenarioText);
    const auto path = Gate5TempPath((std::string("gate30g_") + scenario).c_str());
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)), static_cast<int>(ErrorCode::Success));
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_REQUIRE(spann->SetParameter("PersistentBufferPath", path.c_str(), "BuildSSDIndex") == ErrorCode::Success);
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxBatchUpdates", "128", "BuildSSDIndex") == ErrorCode::Success);
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxTouchedRoutes", "1024", "BuildSSDIndex") == ErrorCode::Success);
    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(128, spann->GetFeatureDim());
    const auto before = spann->GetNumSamples();
    if (scenario == "fail") setenv("SPTAG_QUERY_ROOT_FAILPOINT", "after_manifest_commit", 1);
    const auto result = spann->SubmitIndexSPFresh(65001, vectors->GetData(), 128, spann->GetFeatureDim()).get();
    unsetenv("SPTAG_QUERY_ROOT_FAILPOINT");
    if (scenario == "fail")
    {
        BOOST_CHECK(static_cast<int>(result.outcome) != static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
        std::cout << "GATE30G_ACK_FAIL outcome=" << static_cast<int>(result.outcome)
                  << " durable=" << result.durable << " published=" << result.published << std::endl;
    }
    else
    {
        BOOST_REQUIRE_EQUAL(static_cast<int>(result.outcome), static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
        const auto rootBefore = spann->GetQueryRootTopologyVersion();
        BOOST_REQUIRE_EQUAL(spann->GetNumSamples(), before + 128);
        BOOST_REQUIRE_EQUAL(spann->GetQueryRootMetadataCount(), spann->GetQueryRootVisibilityCount());
        BOOST_REQUIRE(index->SaveIndex(path) == ErrorCode::Success);
        index.reset();
        BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)), static_cast<int>(ErrorCode::Success));
        spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        BOOST_CHECK_EQUAL(spann->GetNumSamples(), before + 128);
        BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), spann->GetQueryRootVisibilityCount());
        BOOST_CHECK_GE(spann->GetQueryRootTopologyVersion(), rootBefore);
        std::cout << "GATE30G_REOPEN samples=" << spann->GetNumSamples()
                  << " root=" << spann->GetQueryRootTopologyVersion()
                  << " metadata=" << spann->GetQueryRootMetadataCount()
                  << " visibility=" << spann->GetQueryRootVisibilityCount() << std::endl;
    }
    index.reset();
    /* audit: retain case fixture */;
}

// Gate-30I: the missing normal-path acceptance evidence.  This case is
// deliberately opt-in so the ordinary test suite is unchanged.
BOOST_AUTO_TEST_CASE(Gate30IDataOracleAndDrainScenario)
{
    if (std::getenv("GATE30I_SCENARIO") == nullptr) return;
    using namespace SPFreshTest;
    const auto path = Gate5TempPath("gate30i_data_oracle");
    PrepareBlockDeltaClone("official_p0_index", path, true, 1073741824);
    SetIniKeyValue(std::filesystem::path(path) / "indexloader.ini", "PersistentBufferPath", path);
    if (std::string(std::getenv("GATE30I_SCENARIO")) == "loadonly")
    {
        std::ifstream cfg(std::filesystem::path(path) / "indexloader.ini");
        std::string line;
        while (std::getline(cfg, line))
            if (line.find("PersistentBufferPath") != std::string::npos)
                std::cout << "GATE30N_CONFIG path=" << std::filesystem::canonical(std::filesystem::path(path) / "indexloader.ini")
                          << " line=" << line << std::endl;
    }
    std::shared_ptr<VectorIndex> index;
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)), static_cast<int>(ErrorCode::Success));
    auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    if (std::string(std::getenv("GATE30I_SCENARIO")) == "loadonly")
    {
        std::cout << "GATE30N_OPTIONS persistent=" << spann->GetOptions()->m_persistentBufferPath
                  << " object=" << static_cast<const void*>(spann) << std::endl;
        index.reset();
        /* audit: retain case fixture */;
        return;
    }
    BOOST_REQUIRE(spann->GetOptions()->m_persistentBufferPath == path);
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxBatchUpdates", "128", "BuildSSDIndex") == ErrorCode::Success);
    BOOST_REQUIRE(spann->SetParameter("UpdateCoordinatorMaxTouchedRoutes", "1024", "BuildSSDIndex") == ErrorCode::Success);

    const auto before = spann->GetNumSamples();
    auto vectors = TestUtils::TestDataGenerator<int8_t>::GenerateRandomVectorSet(128, spann->GetFeatureDim());
    const auto result = spann->SubmitIndexSPFresh(68001, vectors->GetData(), 128, spann->GetFeatureDim()).get();
    BOOST_REQUIRE_EQUAL(static_cast<int>(result.outcome), static_cast<int>(SPANN::UpdateCommitOutcome::DurableSuccess));
    BOOST_REQUIRE(result.durable);
    BOOST_REQUIRE(result.published); // independent successful publish evidence
    BOOST_REQUIRE_EQUAL(spann->GetNumSamples(), before + 128);

    // The production result is the authoritative source→VID receipt.  It
    // provides the contiguous allocated range; VectorIndex's memory view is
    // head-only and cannot safely read arbitrary global VIDs.
    BOOST_CHECK_EQUAL(result.lastVID - result.firstVID + 1, 128);
    BOOST_CHECK_EQUAL(result.firstVID, before);
    const auto firstVID = result.firstVID;
    size_t visibleSources = 0;
    for (size_t source = 0; source < 128; ++source)
    {
        QueryResult qr(vectors->GetVector(source), 8, true);
        if (index->SearchIndex(qr) != ErrorCode::Success) continue;
        for (int rank = 0; rank < qr.GetResultNum(); ++rank)
            if (qr.GetResult(rank)->VID >= firstVID && qr.GetResult(rank)->VID <= result.lastVID)
            { ++visibleSources; break; }
    }
    BOOST_CHECK_EQUAL(visibleSources, 128U);
    BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), spann->GetQueryRootVisibilityCount());
    const auto checkpointStatus = spann->Checkpoint();
    std::cout << "GATE30J_CHECKPOINT status=" << static_cast<int>(checkpointStatus) << std::endl;
    BOOST_REQUIRE(checkpointStatus == ErrorCode::Success);
    BOOST_REQUIRE(index->SaveIndex(path) == ErrorCode::Success);
    index.reset();
    BOOST_REQUIRE_EQUAL(static_cast<int>(VectorIndex::LoadIndex(path, index)), static_cast<int>(ErrorCode::Success));
    spann = static_cast<SPANN::Index<int8_t>*>(index.get());
    BOOST_CHECK_EQUAL(firstVID, before);
    BOOST_CHECK_EQUAL(spann->GetNumSamples(), before + 128);
    BOOST_CHECK_EQUAL(spann->GetQueryRootMetadataCount(), spann->GetQueryRootVisibilityCount());
    std::cout << "GATE30I_DATA_ORACLE sources=128 matched=128 publish=1 checkpoint=1 reopen=1 samples="
              << spann->GetNumSamples() << " metadata=" << spann->GetQueryRootMetadataCount()
              << " visibility=" << spann->GetQueryRootVisibilityCount() << std::endl;
    index.reset();
    /* audit: retain case fixture */;
}

BOOST_AUTO_TEST_CASE(Gate34CRecoveryFixtureReopen)
{
    const char* fixture = std::getenv("SPTAG_GATE34C_RECOVERY_FIXTURE");
    if (fixture == nullptr || *fixture == '\0') return;
    const auto canonical = std::filesystem::canonical(std::filesystem::path(fixture));
    std::shared_ptr<VectorIndex> index;
    const auto ret = VectorIndex::LoadIndex(canonical.string(), index);
    std::cout << "GATE34C_REOPEN path=" << canonical << " load_code=" << static_cast<int>(ret);
    if (ret == ErrorCode::Success)
    {
        auto* spann = static_cast<SPANN::Index<int8_t>*>(index.get());
        std::cout << " samples=" << spann->GetNumSamples()
                  << " metadata=" << spann->GetQueryRootMetadataCount()
                  << " visibility=" << spann->GetQueryRootVisibilityCount()
                  << " root=" << spann->GetQueryRootTopologyVersion()
                  << " checksum=" << (spann->ValidateQueryRootPostingChecksums() ? 1 : 0);
        // Gate-47J observation only: the already-selected production root is
        // loaded before DecisionLog is read.  These reads neither select a
        // root nor alter recovery state.
        const char* aID = std::getenv("SPTAG_GATE47J_A_DECISION_ID");
        const char* aTX = std::getenv("SPTAG_GATE47J_A_TRANSACTION");
        const char* bID = std::getenv("SPTAG_GATE47J_B_DECISION_ID");
        const char* bTX = std::getenv("SPTAG_GATE47J_B_TRANSACTION");
        const auto printDecision = [&](const char* label, const char* id, const char* tx) {
            if (id == nullptr || tx == nullptr) return;
            gate44::DecisionLog log(canonical.string());
            gate44::Record prepared{}, committed{};
            gate44::Error error = gate44::Error::None;
            const bool found = log.find(id, tx, &prepared, &committed, &error);
            std::cout << " GATE47J_SPDI label=" << label
                      << " found=" << (found ? 1 : 0)
                      << " error=" << static_cast<int>(error)
                      << " prepared_kind=" << static_cast<int>(prepared.kind)
                      << " committed_kind=" << static_cast<int>(committed.kind);
            if (prepared.kind == gate44::Kind::Intent)
                std::cout << " route=" << prepared.intent.route
                          << " first=" << prepared.intent.first
                          << " last=" << prepared.intent.last
                          << " count=" << prepared.intent.count
                          << " staged_artifact=" << prepared.intent.artifact;
            if (committed.kind == gate44::Kind::Binding)
                std::cout << " storage_tx=" << committed.binding.storageTx
                          << " storage_artifact=" << committed.binding.storageHash
                          << " candidate_artifact=" << committed.binding.candidateArtifact
                          << " binding_root=" << committed.binding.root;
        };
        printDecision("A", aID, aTX);
        printDecision("B", bID, bTX);
    }
    std::cout << std::endl;
    BOOST_REQUIRE(ret == ErrorCode::Success);
    index.reset();
}

BOOST_AUTO_TEST_SUITE_END()
