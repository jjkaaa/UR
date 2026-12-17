#ifndef _SPTAG_SPANN_EXTRAFILECONTROLLER_H_
#define _SPTAG_SPANN_EXTRAFILECONTROLLER_H_
#define USE_ASYNC_IO

#include "inc/Helper/KeyValueIO.h"
#include "inc/Core/Common/Dataset.h"
#include "inc/Core/Common/LabelSet.h"
#include "inc/Core/Common/FineGrainedLock.h"
#include "inc/Core/VectorIndex.h"
#include "inc/Helper/ThreadPool.h"
#include "inc/Helper/ConcurrentSet.h"
#include "inc/Helper/AsyncFileReader.h"
#include "inc/Core/SPANN/Options.h"
#include <cstdlib>
#include <memory>
#include <atomic>
#include <mutex>
#include <shared_mutex>
#include <list>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#include <filesystem>
#include <fstream>
#include <charconv>
#include <cerrno>
#include <cstring>
#include <cstdio>

#include <fcntl.h>
#include <unistd.h>
namespace SPTAG::SPANN {
    typedef std::int64_t AddressType;
    class FileIO : public Helper::KeyValueIO {
        class BlockController {
        private:
            char m_filePath[1024];
            std::shared_ptr <Helper::DiskIO> m_fileHandle = nullptr;

            Helper::Concurrent::ConcurrentQueue<AddressType> m_blockAddresses;
            Helper::Concurrent::ConcurrentQueue<AddressType> m_blockAddresses_reserve;
            COMMON::LabelSet m_available;

	        std::atomic<int64_t> read_complete_vec = 0;
	        std::atomic<int64_t> read_submit_vec = 0;
	        std::atomic<int64_t> write_complete_vec = 0;
	        std::atomic<int64_t> write_submit_vec = 0;
	        std::atomic<int64_t> read_bytes_vec = 0;
	        std::atomic<int64_t> write_bytes_vec = 0;
	        std::atomic<int64_t> read_blocks_time_vec = 0;

            float m_growthThreshold = 0.05;
            AddressType m_growthBlocks = 0;
            AddressType m_maxBlocks = 0;
            int m_batchSize = 64;
            // Gate-75: keep the historical batch depth for writes and every
            // non-query ReadBlocks overload.  The PageBuffer query path can
            // opt into a larger bounded AIO submission depth.
            int m_queryReadBatchSize = 64;
            bool m_gate75MultiGetDepthEnabled = false;
            std::atomic<int64_t> m_gate75MultiGetCalls = 0;
            std::atomic<int64_t> m_gate75MultiGetOverBaseCalls = 0;
            std::atomic<int64_t> m_gate75MultiGetMaxPhysicalRequests = 0;
            int m_preIOCompleteCount = 0;
            int64_t m_preIOBytes = 0;
            bool m_disableCheckpoint = false;

            std::chrono::high_resolution_clock::time_point m_startTime;
            std::chrono::time_point<std::chrono::high_resolution_clock> m_preTime = std::chrono::high_resolution_clock::now();

            std::atomic<int64_t> m_batchReadTimes = 0;
            std::atomic<int64_t> m_batchReadTimeouts = 0;

            std::mutex m_expandLock;
            std::atomic<AddressType> m_totalAllocatedBlocks = 0;

        private:
            bool ExpandFile(AddressType blocksToAdd);
            bool NeedsExpansion(int psize);

            // static void Start(void* args);

            // static void FileIoLoop(void *arg);

            // static void FileIoCallback(bool success, void *cb_arg);

            // static void Stop(void* args);

        public:
            bool TestExpandFile(AddressType blocksToAdd) { return ExpandFile(blocksToAdd); }
            bool Initialize(SPANN::Options& p_opt, AddressType testStartBlocks = -1,
                            AddressType testGrowthBlocks = -1, AddressType testMaxBlocks = -1);

            bool GetBlocks(AddressType* p_data, int p_size);

            bool ReleaseBlocks(AddressType* p_data, int p_size);

            bool ReadBlocks(AddressType* p_data, std::string* p_value, const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest>* reqs);

            bool ReadBlocks(AddressType *p_data, Helper::PageBuffer<std::uint8_t> &p_value, const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest> *reqs);

            bool ReadBlocks(const std::vector<AddressType*>& p_data, std::vector<std::string>* p_value, const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest>* reqs);

            bool ReadBlocks(const std::vector<AddressType*>& p_data, std::vector<Helper::PageBuffer<std::uint8_t>>& p_value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs);

            bool WriteBlocks(AddressType* p_data, int p_size, const std::string& p_value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs);

            bool IOStatistics();

            bool ShutDown();
            bool ShutDownReadOnly();

            int RemainBlocks() {
                return (int)(m_blockAddresses.unsafe_size());
            }

            int ReserveBlocks() {
                return (int)(m_blockAddresses_reserve.unsafe_size());
            }

            int TotalBlocks() {
                return (int)(m_totalAllocatedBlocks.load());
            }

            bool SyncData() const
            {
                const int fd = open(m_filePath, O_RDONLY);
                if (fd < 0) return false;
                const bool fsynced = fsync(fd) == 0;
                const bool synced = (close(fd) == 0) && fsynced;
                return synced;
            }

            ErrorCode Checkpoint(std::string prefix) {
                std::string filename = prefix + "_blockpool";
                const char* readOnly = std::getenv("SPTAG_SEARCH_ONLY_READ_ONLY");
                if (readOnly != nullptr && std::string(readOnly) == "1") {
                    const char* recovery = std::getenv("SPTAG_SEARCH_ONLY_RECOVERY_DIR");
                    const char* phase = std::getenv("SPTAG_SEARCH_ONLY_RECOVERY_PHASE");
                    if (recovery != nullptr && phase != nullptr && std::string(phase) == "1") {
                        const auto slash = filename.find_last_of(FolderSep);
                        filename = std::string(recovery) + FolderSep + filename.substr(slash == std::string::npos ? 0 : slash + 1);
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status, "RECOVERY_WRITE_ALLOWED\npath=%s\noperation=BlockPoolCheckpoint\nphase=LoadIndexRecovery\n", filename.c_str());
                    } else {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Status, "READ_ONLY_WRITE_BLOCKED\npath=%s\noperation=BlockPoolCheckpoint\nphase=SearchOrExit\n", filename.c_str());
                        return ErrorCode::DiskIOFail;
                    }
                }
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::Checkpoint - Starting block pool save...\n");

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::Checkpoint - Reload reserved blocks...\n");
                AddressType currBlockAddress = 0;
                int reloadCount = 0;

                while (m_blockAddresses_reserve.try_pop(currBlockAddress)) {
                    m_blockAddresses.push(currBlockAddress);
                    ++reloadCount;
                }
                AddressType blocks = RemainBlocks();
                AddressType totalBlocks = m_totalAllocatedBlocks.load();

                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::Checkpoint - Reloaded blocks: %d\n", reloadCount);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::Checkpoint - Total allocated blocks: %llu\n", static_cast<unsigned long long>(totalBlocks));
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::Checkpoint - Remaining free blocks: %llu\n", static_cast<unsigned long long>(blocks));
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::Checkpoint - Saving to file: %s\n", filename.c_str());

                auto ptr = f_createIO();
                if (ptr == nullptr || !ptr->Initialize(filename.c_str(), std::ios::binary | std::ios::out)) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "FileIO::BlockController::Checkpoint - Failed to open file: %s\n", filename.c_str());
                    return ErrorCode::FailedCreateFile;
                }
                IOBINARY(ptr, WriteBinary, sizeof(AddressType), reinterpret_cast<char*>(&blocks));
                IOBINARY(ptr, WriteBinary, sizeof(AddressType), reinterpret_cast<char*>(&totalBlocks));
                for (auto it = m_blockAddresses.unsafe_begin(); it != m_blockAddresses.unsafe_end(); it++) {
                    IOBINARY(ptr, WriteBinary, sizeof(AddressType), reinterpret_cast<const char*>(&(*it)));
                }

                ptr.reset();
                if (!SyncFile(filename)) return ErrorCode::DiskIOFail;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::Checkpoint - Save Finish!\n");
                return ErrorCode::Success;
            }

	        ErrorCode LoadBlockPool(std::string prefix, AddressType startNumBlocks, bool allowInit, int blockSize, int blockCapacity) {
	            std::string blockfile = prefix + "_blockpool";
                if (allowInit && !fileexists(blockfile.c_str())) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::LoadBlockPool: initializing fresh pool (no existing file found: %s)\n", blockfile.c_str());
                    m_available.Initialize(startNumBlocks, blockSize, blockCapacity);
                    for(AddressType i = 0; i < startNumBlocks; i++) {
                        m_blockAddresses.push(i);
                        m_available.Insert(i);
                    }
                    m_totalAllocatedBlocks.store(startNumBlocks);

                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::LoadBlockPool: initialized with %llu blocks (%.2f GB)\n", 
                        static_cast<unsigned long long>(startNumBlocks), static_cast<float>(startNumBlocks >> (30 - PageSizeEx)));
                } else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO::BlockController::Load blockpool from %s\n", blockfile.c_str());
                    auto ptr = f_createIO();
                    if (ptr == nullptr || !ptr->Initialize(blockfile.c_str(), std::ios::binary | std::ios::in)) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot open the blockpool file: %s\n", blockfile.c_str());
    		            return ErrorCode::Fail;
                    }

                    AddressType blocks = 0;
                    AddressType totalAllocated = 0;

                    // Read block count
                    IOBINARY(ptr, ReadBinary, sizeof(AddressType), reinterpret_cast<char*>(&blocks));
                    IOBINARY(ptr, ReadBinary, sizeof(AddressType), reinterpret_cast<char*>(&totalAllocated));

                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                        "FileIO::BlockController::LoadBlockPool: reading %llu free blocks into pool (%.2f GB), total allocated: %llu blocks\n",
                        static_cast<unsigned long long>(blocks),
                        static_cast<float>(blocks >> (30 - PageSizeEx)),
                        static_cast<unsigned long long>(totalAllocated));

                    m_available.Initialize(totalAllocated, blockSize, blockCapacity);
                    AddressType currBlockAddress = 0;
                    for (AddressType i = 0; i < blocks; ++i) {
                        IOBINARY(ptr, ReadBinary, sizeof(AddressType), reinterpret_cast<char*>(&currBlockAddress));
                        if (!m_available.Insert(currBlockAddress))
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Warning, "LoadBlockPool: Double release blockid:%lld\n",
                                         currBlockAddress);
                            continue;
                        }
                        m_blockAddresses.push(currBlockAddress);
                    }

                    m_totalAllocatedBlocks.store(totalAllocated);

                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                        "FileIO::BlockController::LoadBlockPool: block pool initialized. Available: %llu, Total allocated: %llu\n",
                        static_cast<unsigned long long>(blocks),
                        static_cast<unsigned long long>(totalAllocated));
    	        }
		        /*
		        int i = 0;
                        for (auto it = m_blockAddresses.unsafe_begin(); it != m_blockAddresses.unsafe_end(); it++) {
		            std::cout << *it << " ";
		            i++;
		            if (i == 10) break;
		        }
		        std::cout << std::endl;
                */
                return ErrorCode::Success;
            } 
        };

        struct CacheCounters
        {
            int64_t query{};
            int64_t query_hits{};
            int64_t put{};
            int64_t evict{};
        };

        struct CacheEntry
        {
            std::string value;
            std::list<SizeType>::iterator iter;
        };

        class LRUCache {
            int64_t capacity;
            int64_t limit;
            int64_t size;
            std::list<SizeType> keys;  // Page Address
            std::unordered_map<SizeType, CacheEntry> cache;    // Page Address -> Page Address in Cache
            FileIO* fileIO;
            Helper::RequestQueue processIocp;
            std::vector<Helper::AsyncReadRequest> reqs;
            Helper::PageBuffer<std::uint8_t> pageBuffer;
            std::atomic<int64_t> query_counter{};
            std::atomic<int64_t> query_hits_counter{};
            std::atomic<int64_t> put_counter{};
            std::atomic<int64_t> evict_counter{};

        public:
            LRUCache(int64_t capacity, int64_t limit, FileIO* fileIO) {
                this->capacity = capacity;
                this->limit = min(capacity, (limit << PageSizeEx));
                this->size = 0;
                this->fileIO = fileIO;
                this->reqs.resize(limit);
                this->pageBuffer.ReservePageBuffer(limit << PageSizeEx);
                for (uint64_t i = 0; i < limit; i++) {
                    auto& req = this->reqs[i];
                    req.m_buffer = (char *)(this->pageBuffer.GetBuffer() + (i << PageSizeEx));
                    req.m_extension = &processIocp;

#ifdef _MSC_VER
                    memset(&(req.myres.m_col), 0, sizeof(OVERLAPPED));
                    req.myres.m_col.m_data = (void*)(&req);
#else
                    memset(&(req.myiocb), 0, sizeof(struct iocb));
                    req.myiocb.aio_buf = reinterpret_cast<uint64_t>(req.m_buffer);
                    req.myiocb.aio_data = reinterpret_cast<uintptr_t>(&req);
#endif
                }
            }

            ~LRUCache() {}

            bool evict(SizeType key, void* value, int vsize, std::unordered_map<SizeType, CacheEntry>::iterator& it) {
                if (value != nullptr) {
                    ++evict_counter;
                    std::string valstr((char*)value, vsize);
                    if (fileIO->Put(key, valstr, MaxTimeout, &reqs, false) != ErrorCode::Success) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "LRUCache: evict key:%d value size:%d to file failed\n", key, vsize);
                        return false;
                    }
                }

                size -= it->second.value.size();
                keys.erase(it->second.iter);
                cache.erase(it);
                return true;
            }

            bool get(SizeType key, Helper::PageBuffer<std::uint8_t>& buffer) {
                ++query_counter;
                auto it = cache.find(key);
                if (it == cache.end()) {
                    return false;
                }

                size_t data_size = it->second.value.size();
                buffer.ReservePageBuffer(data_size);
                memcpy(buffer.GetBuffer(), it->second.value.data(), data_size);
                buffer.SetAvailableSize(data_size);
                ++query_hits_counter;
                return true;
            }

            bool get(SizeType key, std::string& value) {
                ++query_counter;
                auto it = cache.find(key);
                if (it == cache.end()) {
                    return false;
                }

                size_t data_size = it->second.value.size();
                value.resize(data_size);
                memcpy(value.data(), it->second.value.data(), data_size);
                ++query_hits_counter;
                return true;
            }

            bool put(SizeType key, void* value, int put_size) {
                ++put_counter;
                auto it = cache.find(key);
                if (it != cache.end()) {
                    if (put_size > limit) {
                        evict(key, it->second.value.data(), it->second.value.size(), it);
                        return false;
                    }
                    keys.splice(keys.begin(), keys, it->second.iter);
                    it->second.iter = keys.begin();

                    int delta_size = put_size - (int)(it->second.value.size());
                    while ((int)(capacity - size) < delta_size && (keys.size() > 1)) {
                        auto last = keys.back();
                        auto lastit = cache.find(last);
                        if (!evict(last, lastit->second.value.data(), lastit->second.value.size(), lastit)) {
                            evict(key, it->second.value.data(), it->second.value.size(), it);
                            return false;
                        }
                    }
                    it->second.value.resize(put_size);
                    memcpy(it->second.value.data(), (char*)value, put_size);
                    size += delta_size;
                    return true;
                }
                if (put_size > limit) {
                    return false;
                }
                while (put_size > (int)(capacity - size) && (!keys.empty())) {
                    auto last = keys.back();
                    auto lastit = cache.find(last);
                    if (!evict(last, lastit->second.value.data(), lastit->second.value.size(), lastit)) {
                        return false;
                    }
                }
                auto keys_it = keys.insert(keys.begin(), key);
                cache.insert({key, {std::string((char *)value, put_size), keys_it}});
                size += put_size;
                return true;
            }

            bool del(SizeType key) {
                auto it = cache.find(key);
                if (it == cache.end()) {
                    return false; // If the key does not exist, return false
                }
                evict(key, nullptr, 0, it);
                return true;
            }

            bool merge(SizeType key, void *value, int merge_size, std::function<bool(const void* val, const int size)> checksum)
            {
                ++put_counter;
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "LRUCache: merge size: %lld\n", merge_size);
                auto it = cache.find(key);
                if (it == cache.end()) {
                    // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "LRUCache: merge key not found\n");
                    ErrorCode ret;
                    if ((ret = fileIO->Get(key, pageBuffer, MaxTimeout, &reqs, false)) != ErrorCode::Success || 
                        !checksum(pageBuffer.GetBuffer(), pageBuffer.GetAvailableSize())) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "LRUCache: merge key %d not found in file or checksum issue = %d\n", key, (int)(ret == ErrorCode::Success));
                        return false;  // If the key does not exist, return false
                    }
                    std::string valstr(pageBuffer.GetAvailableSize() + merge_size, '\0');
                    memcpy(valstr.data(), pageBuffer.GetBuffer(), pageBuffer.GetAvailableSize());
                    memcpy(valstr.data() + pageBuffer.GetAvailableSize(), value, merge_size);
                    while (valstr.size() > (int)(capacity - size) && (!keys.empty()))
                    {
                        auto last = keys.back();
                        auto lastit = cache.find(last);
                        if (!evict(last, lastit->second.value.data(), lastit->second.value.size(), lastit))
                        {
                            return false;
                        }
                    }
                    auto keys_it = keys.insert(keys.begin(), key);
                    cache.insert({key, {valstr, keys_it}});
                    size += valstr.size();
                    return true;
                }

                if (merge_size + it->second.value.size() > limit) {
                    evict(key, it->second.value.data(), it->second.value.size(), it);
                    // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "LRUCache: merge size exceeded\n");
                    return false;
                }
                keys.splice(keys.begin(), keys, it->second.iter);
                it->second.iter = keys.begin();
                while((int)(capacity - size) < merge_size && (keys.size() > 1)) {
                    auto last = keys.back();
                    auto lastit = cache.find(last);
                    if (!evict(last, lastit->second.value.data(), lastit->second.value.size(), lastit)) {
                        evict(key, it->second.value.data(), it->second.value.size(), it);
                        return false;
                    }
                }
                it->second.value.append((char*)value, merge_size);
                size += merge_size;
                // SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "LRUCache: merge success\n");
                return true;
            }

            CacheCounters get_stat() {
                return CacheCounters{query_counter.load(), query_hits_counter.load(), put_counter.load(), evict_counter.load()};
            }
            
            bool flush() {
                for (auto it = cache.begin(); it != cache.end(); it++) {
                    if (fileIO->Put(it->first, it->second.value, MaxTimeout, &reqs, false) != ErrorCode::Success) {
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "LRUCache: evict key:%d value size:%d to file failed\n", it->first, (int)(it->second.value.size()));
                        return false;
                    }
                }
                cache.clear();
                keys.clear();
                size = 0;
                return true;
            }
            
            int64_t GetApproximateMemoryUsage() const
            {
                return static_cast<int64_t>(size);
            }
        }; 

        class ShardedLRUCache {
            int shards;
            std::vector<LRUCache*> caches;
            std::unique_ptr<std::shared_timed_mutex[]> m_rwMutexs;

        public:
            ShardedLRUCache(int shards, int64_t capacity, int64_t limit, FileIO* fileIO) : shards(shards) {
                caches.resize(shards);
                m_rwMutexs.reset(new std::shared_timed_mutex[shards]);
                for (int i = 0; i < shards; i++) {
                    caches[i] = new LRUCache(capacity / shards, limit, fileIO);
                }
                if (capacity % shards != 0) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Warning, "LRUCache: capacity is not divisible by shards\n");
                }
            }

            ~ShardedLRUCache() {
                for (int i = 0; i < shards; i++) {
                    delete caches[i];
                }
            }

            bool get(SizeType key, Helper::PageBuffer<std::uint8_t> &buffer)
            {
                SizeType cid = hash(key);
                std::shared_lock<std::shared_timed_mutex> lock(m_rwMutexs[cid]);
                return caches[cid]->get(key, buffer);
            }

            bool get(SizeType key, std::string &value)
            {
                SizeType cid = hash(key);
                std::shared_lock<std::shared_timed_mutex> lock(m_rwMutexs[cid]);
                return caches[cid]->get(key, value);
            }

            bool put(SizeType key, void* value, int put_size) {
                return caches[hash(key)]->put(key, value, put_size);
            }

            bool del(SizeType key) {
                return caches[hash(key)]->del(key);
            }

            bool merge(SizeType key, void *value, int merge_size,
                       std::function<bool(const void *val, const int size)> checksum)
            {
                return caches[hash(key)]->merge(key, value, merge_size, checksum);
            }

            bool flush() {
                for (int i = 0; i < shards; i++) {
                	std::unique_lock<std::shared_timed_mutex> lock(m_rwMutexs[i]);
                    if (!caches[i]->flush()) return false;
                }
                return true;
            }

            std::shared_timed_mutex& getlock(SizeType key)
            {
                return m_rwMutexs[hash(key)];
            }
            
            SizeType hash(SizeType key) const {
                return key % shards;
            }
            
            CacheCounters get_stat() {
                CacheCounters result;
                for (int i = 0; i < shards; i++) {
                    auto stat = caches[i]->get_stat();
                    result.query += stat.query;
                    result.query_hits += stat.query_hits;
                    result.put += stat.put;
                    result.evict += stat.evict;
                }

                return result;
            }

            int64_t GetApproximateMemoryUsage() const
            {
                int64_t result = 0;
                for (int i = 0; i < shards; i++)
                {
                    result += caches[i]->GetApproximateMemoryUsage();
                }
                return result;
            }
        };

    public:
        FileIO(SPANN::Options& p_opt) {
            m_mappingPath = p_opt.m_indexDirectory + FolderSep + p_opt.m_ssdMappingFile;
            m_blockLimit = max(p_opt.m_postingPageLimit, p_opt.m_searchPostingPageLimit) + p_opt.m_bufferLength + 1;
            m_bufferLimit = 1024;
            m_shutdownCalled = true;
            {
                std::lock_guard<std::mutex> lock(m_stagedMappingLock);
                for (const auto& transaction : m_stagedMappings)
                    for (const auto& entry : transaction.second)
                    {
                        auto* mapping = entry.second;
                        const int blocks = static_cast<int>((mapping[0] + PageSize - 1) >> PageSizeEx);
                        if (blocks > 0) m_pBlockController.ReleaseBlocks(mapping + 1, blocks);
                        delete[] mapping;
                    }
                m_stagedMappings.clear();
            }

            m_pShardedLRUCache = nullptr;
            int64_t capacity = static_cast<int64_t>(p_opt.m_cacheSize) << 30;
            if (capacity > 0) {
                m_pShardedLRUCache = new ShardedLRUCache(p_opt.m_cacheShards, capacity, m_blockLimit, this);
                SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO: Using LRU Cache with capacity %d GB, limit %d pages, shards %d\n", p_opt.m_cacheSize, m_blockLimit, p_opt.m_cacheShards);
            }

            if (p_opt.m_recovery) {
                std::string recoverpath = p_opt.m_persistentBufferPath + FolderSep + p_opt.m_ssdMappingFile;
                if (fileexists(recoverpath.c_str())) {
                    Load(recoverpath, 1024 * 1024, MaxSize);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Load block mapping successfully from %s!\n", recoverpath.c_str());
                }
                else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Cannot recover block mapping from %s!\n", recoverpath.c_str());
                    return;
                }
            }
            else {
                if (fileexists(m_mappingPath.c_str())) {
                    Load(m_mappingPath, 1024 * 1024, MaxSize);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Load block mapping successfully from %s!\n", m_mappingPath.c_str());
		    /*
                    for (int i = 0; i < 10; i++) {
                        std::cout << "i=" << i << ": ";
                        for (int j = 0; j < 10; j++) {
                            std::cout << m_pBlockMapping[i][j] << " ";
                        }
                        std::cout << std::endl;
                    }
                    for (int i = m_pBlockMapping.R() - 10; i < m_pBlockMapping.R(); i++) {
                        std::cout << "i=" << i << ": ";
                        for (int j = 0; j < 10; j++) {
                            std::cout << m_pBlockMapping[i][j] << " ";
                        }
                        std::cout << std::endl;
                    }
		    */
                }
                else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Initialize block mapping successfully!\n");
                    m_pBlockMapping.Initialize(0, 1, 1024 * 1024, MaxSize);
                }
            }
            for (int i = 0; i < m_bufferLimit; i++) {
                m_buffer.push((uintptr_t)(new AddressType[m_blockLimit]));
            }
            m_compactionThreadPool = std::make_shared<Helper::ThreadPool>();
            m_compactionThreadPool->init(1);

            if (!m_pBlockController.Initialize(p_opt)) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to Initialize FileIO!\n");
                return;
            }

            m_shutdownCalled = false;
        }

        // Test-only entry: exercises the production BlockController with a
        // small block-count budget. It is not used by normal construction.
        static bool RunBlockControllerCapacityFixture(const std::string& directory,
                                                       AddressType startBlocks,
                                                       AddressType growthBlocks,
                                                       AddressType maxBlocks,
                                                       const std::string& scenario,
                                                       std::string& receipt);

        ~FileIO() {
            ShutDown();
        }

        bool Available() override
        {
            return !m_shutdownCalled;
        }

        void ShutDown() override {
            if (m_shutdownCalled) {
                return;
            }
            m_shutdownCalled = true;
            ReleaseUnpersistedStaged();
            while (!m_key_reserve.empty())
            {
                SizeType cleanKey = 0xffffffff;
                if (m_key_reserve.try_pop(cleanKey))
                {
                    At(cleanKey) = 0xffffffffffffffff;
                }
            }
            const bool readOnly = [] { const char* value = std::getenv("SPTAG_SEARCH_ONLY_READ_ONLY"); return value != nullptr && std::string(value) == "1"; }();
            const bool recoveryPhase = [] { const char* value = std::getenv("SPTAG_SEARCH_ONLY_RECOVERY_PHASE"); return value != nullptr && std::string(value) == "1"; }();
            if (readOnly) SPTAGLIB_LOG(Helper::LogLevel::LL_Status, "READ_ONLY_EXIT=1\nPERSISTENCE_SUPPRESSED=1\n");
            if ((!readOnly || recoveryPhase) && !m_mappingPath.empty()) Save(m_mappingPath);
            // TODO: Should we add a lock here?
            for (int i = 0; i < m_pBlockMapping.R(); i++) {
                if (At(i) != 0xffffffffffffffff) {
                    //SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "delete at %d for addr: %llu\n", i, At(i));
                    delete[]((AddressType*)At(i));
                    At(i) = 0xffffffffffffffff;
                }
            }
            while (!m_buffer.empty()) {
                uintptr_t ptr = 0xffffffffffffffff;
                if (m_buffer.try_pop(ptr)) delete[]((AddressType*)ptr);
            }
	        if (readOnly && !recoveryPhase) m_pBlockController.ShutDownReadOnly(); else m_pBlockController.ShutDown();
            if (m_pShardedLRUCache) {
                delete m_pShardedLRUCache;
                m_pShardedLRUCache = nullptr;
            }
        }

        inline uintptr_t& At(SizeType key) {
            return *(m_pBlockMapping[key]);
        }

        bool GetPhysicalPageIDs(SizeType key, std::vector<std::int64_t>& pages) override
        {
            pages.clear();
            if (key < 0 || key >= m_pBlockMapping.R() || At(key) == 0xffffffffffffffff) return false;
            const auto* postingSize = reinterpret_cast<const AddressType*>(At(key));
            if (*postingSize < 0) return false;
            const int blocks = static_cast<int>((*postingSize + PageSize - 1) >> PageSizeEx);
            pages.reserve(blocks);
            for (int block = 1; block <= blocks; ++block) pages.push_back(postingSize[block]);
            return true;
        }

        bool GetLiveKeys(std::vector<SizeType>& keys) const override
        {
            keys.clear();
            std::shared_lock<std::shared_mutex> lock(m_updateMutex);
            keys.reserve(static_cast<size_t>(m_pBlockMapping.R()));
            for (SizeType key = 0; key < m_pBlockMapping.R(); ++key)
            {
                const auto address = *(m_pBlockMapping[key]);
                if (address != 0xffffffffffffffff &&
                    *reinterpret_cast<const AddressType*>(address) >= 0)
                    keys.push_back(key);
            }
            return true;
        }
        
        ErrorCode Get(const SizeType key, std::string* value, const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest>* reqs, bool useCache) {
            SizeType r = m_pBlockMapping.R();
            if (key >= r) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Key OverFlow! Key:%d R:%d\n", key, r);
                return ErrorCode::Key_OverFlow;
            }
            AddressType* addr = (AddressType*)(At(key));
            if (((uintptr_t)addr) == 0xffffffffffffffff) {
                 SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Key NotFound! Key:%d\n", key);
                return ErrorCode::Key_NotFound;
            }

            int size = (int)(addr[0]);
            if (size < 0) return ErrorCode::Posting_SizeError;

            if (useCache && m_pShardedLRUCache) {
                if (m_pShardedLRUCache->get(key, *value)) {
                    return ErrorCode::Success;
                }
            }
            
            auto result = m_pBlockController.ReadBlocks((AddressType*)At(key), value, timeout, reqs);
            return result ? ErrorCode::Success : ErrorCode::Fail;
        }

        ErrorCode Get(const SizeType key, std::string* value, const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest>* reqs) override {
            return Get(key, value, timeout, reqs, true);
        }

        ErrorCode Get(const std::string& key, std::string* value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) override {
            return Get(std::stoi(key), value, timeout, reqs, true);
        }

        ErrorCode Get(const SizeType key, Helper::PageBuffer<std::uint8_t> &value,
                      const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest> *reqs, bool useCache = true) override
        {
            SizeType r = m_pBlockMapping.R();
            if (key >= r)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Key OverFlow! Key:%d R:%d\n", key, r);
                return ErrorCode::Key_OverFlow;
            }
            AddressType *addr = (AddressType *)(At(key));
            if (((uintptr_t)addr) == 0xffffffffffffffff)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Key NotFound! Key:%d\n", key);
                return ErrorCode::Key_NotFound;
            }

            int size = (int)(addr[0]);
            if (size < 0) return ErrorCode::Posting_SizeError;

            if (useCache && m_pShardedLRUCache)
            {
                if (m_pShardedLRUCache->get(key, value))
                {
                    return ErrorCode::Success;
                }
            }

            auto result = m_pBlockController.ReadBlocks((AddressType *)At(key), value, timeout, reqs);
            return result ? ErrorCode::Success : ErrorCode::Fail;
        }

        ErrorCode MultiGet(const std::vector<SizeType>& keys, std::vector<Helper::PageBuffer<std::uint8_t>>& values,
            const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest>* reqs) override {
            std::vector<AddressType*> blocks;
            SizeType r;
            int i = 0;
            for (SizeType key : keys) {
                r = m_pBlockMapping.R();
                if (key < r) {
                    if (m_pShardedLRUCache && m_pShardedLRUCache->get(key, values[i]))
                    {
                        blocks.push_back(nullptr);
                    } else {
                        AddressType* addr = (AddressType*)(At(key));
                        blocks.push_back(addr);
                    }
                }
                else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to read key:%d total key number:%d\n", key, r);
                }
                i++;
            }
            auto result = m_pBlockController.ReadBlocks(blocks, values, timeout, reqs);
            return result ? ErrorCode::Success : ErrorCode::Fail;
        }


        ErrorCode MultiGet(const std::vector<SizeType>& keys, std::vector<std::string>* values,
            const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) {
            std::vector<AddressType*> blocks;
            SizeType r;
            values->resize(keys.size());
            int i = 0;
            for (SizeType key : keys) {
                r = m_pBlockMapping.R();
                if (key < r) {
                    if (m_pShardedLRUCache && m_pShardedLRUCache->get(key, (*values)[i])) {
                        blocks.push_back(nullptr);
                    }
                    else {
                        AddressType* addr = (AddressType*)(At(key));
                        blocks.push_back(addr);
                    }
                }
                else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to read key:%d total key number:%d\n", key, r);
                }
                i++;
            }
            auto result = m_pBlockController.ReadBlocks(blocks, values, timeout, reqs);
            return result ? ErrorCode::Success : ErrorCode::Fail;
        }

        ErrorCode MultiGet(const std::vector<std::string>& keys, std::vector<std::string>* values, 
            const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest>* reqs) override {
            std::vector<SizeType> int_keys;
            for (const auto& key : keys) {
                int_keys.push_back(std::stoi(key));
            }
            return MultiGet(int_keys, values, timeout, reqs);
        }

        /*
        ErrorCode Scan(const SizeType start_key, const int record_count, std::vector<ByteArray> &values, const std::chrono::microseconds &timeout = (std::chrono::microseconds::max)(), std::vector<Helper::AsyncReadRequest>* reqs = nullptr) {
            std::vector<SizeType> keys;
            std::vector<AddressType*> blocks;
            SizeType curr_key = start_key;
            while(keys.size() < record_count && curr_key < m_pBlockMapping.R()) {
                if (At(curr_key) == 0xffffffffffffffff) {
                    curr_key++;
                    continue;
                }
                keys.push_back(curr_key);
                blocks.push_back((AddressType*)At(curr_key));
                curr_key++;
            }
            auto result = m_pBlockController.ReadBlocks(blocks, values, timeout, reqs);
            return result ? ErrorCode::Success : ErrorCode::Fail;
        }
        */

        ErrorCode Put(const SizeType key, const std::string& value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs, bool useCache) {
            int blocks = (int)(((value.size() + PageSize - 1) >> PageSizeEx));
            if (blocks >= m_blockLimit) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to put key:%d value:%lld since value too long!\n", key, value.size());
                return ErrorCode::Posting_OverFlow;
            }
            // Calculate whether more mapping blocks are needed
            int delta = key + 1 - m_pBlockMapping.R();
            if (delta > 0) {
                // std::lock_guard<std::mutex> lock(m_updateMutex);
                m_updateMutex.lock();
                delta = key + 1 - m_pBlockMapping.R();
                if (delta > 0) {
                    m_pBlockMapping.AddBatch(delta);
                }
                m_updateMutex.unlock();
            }

            std::shared_timed_mutex *lock = nullptr;
            if (useCache && m_pShardedLRUCache)
            {
                lock = &(m_pShardedLRUCache->getlock(key));
                lock->lock();
            
                if (m_pShardedLRUCache->put(key, (void *)(value.data()), (SPTAG::SizeType)(value.size())))
                {
                    if (At(key) == 0xffffffffffffffff)
                    {
                        uintptr_t tmpblocks = 0xffffffffffffffff;
                        if (m_buffer.unsafe_size() > m_bufferLimit)
                        {
                            while (!m_buffer.try_pop(tmpblocks));
                        }
                        else
                        {
                            tmpblocks = (uintptr_t)(new AddressType[m_blockLimit]);
                        }
                        // The 0th element of the block address list represents the data size; set it to -1.
                        memset((AddressType *)tmpblocks, -1, sizeof(AddressType) * m_blockLimit);
                        At(key) = tmpblocks;
                    }
                    int64_t *postingSize = (int64_t *)At(key);
                    int oldblocks = (*postingSize < 0) ? 0 : ((*postingSize + PageSize - 1) >> PageSizeEx);
                    if (blocks - oldblocks > 0)
                    {
                        if (!m_pBlockController.GetBlocks(postingSize + oldblocks + 1, blocks - oldblocks))
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Put] Not enough blocks in the pool can be allocated!\n");
                            if (lock) lock->unlock();
                            return ErrorCode::DiskIOFail;
                        }
                    }
                    else if (blocks - oldblocks < 0)
                    {
                        if (!m_pBlockController.ReleaseBlocks(postingSize + blocks + 1, oldblocks - blocks))
                        {
                            SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Put] Release blocks back to the pool failed!\n");
                            if (lock) lock->unlock();
                            return ErrorCode::DiskIOFail;
                        }
                    }
                    *postingSize = (int64_t)(value.size());
                    lock->unlock();
                    return ErrorCode::Success;
                }
            }
            uintptr_t tmpblocks = 0xffffffffffffffff;
            // If this key has not been assigned mapping blocks yet, allocate a batch.
            if (At(key) == 0xffffffffffffffff) {
                // If there are spare blocks in m_buffer, use them directly; otherwise, allocate a new batch.
                if (m_buffer.unsafe_size() > m_bufferLimit) {
                    while (!m_buffer.try_pop(tmpblocks));
                }
                else {
                    tmpblocks = (uintptr_t)(new AddressType[m_blockLimit]);
                }
                // The 0th element of the block address list represents the data size; set it to -1.
                memset((AddressType*)tmpblocks, -1, sizeof(AddressType) * m_blockLimit);
            } else {
                tmpblocks = At(key);
            }
            int64_t* postingSize = (int64_t*)tmpblocks;
            // If postingSize is less than 0, it means the mapping block is newly allocated—directly
            if (*postingSize < 0) {
                if (!m_pBlockController.GetBlocks(postingSize + 1, blocks))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "[Put] Not enough blocks in the pool can be allocated!\n");
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }
                *postingSize = value.size();
                if (!m_pBlockController.WriteBlocks(postingSize + 1, blocks, value, timeout, reqs))
                {
                    m_pBlockController.ReleaseBlocks(postingSize + 1, blocks);
                    memset(postingSize + 1, -1, sizeof(AddressType) * blocks);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Put] Write new block failed!\n");
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }            
                At(key) = tmpblocks;
            }
            else {
                uintptr_t partialtmpblocks = 0xffffffffffffffff;
                // Take a batch of mapping blocks from the buffer, and return a batch back later.
                while (!m_buffer.try_pop(partialtmpblocks));
                // Acquire a new batch of disk blocks and write data directly.
                // To ensure the effectiveness of the checkpoint, new blocks must be allocated for writing here.
                if (!m_pBlockController.GetBlocks((AddressType*)partialtmpblocks + 1, blocks))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Put] Not enough blocks in the pool can be allocated!\n");
                    m_buffer.push(partialtmpblocks);
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }
                *((int64_t*)partialtmpblocks) = value.size();
                if (!m_pBlockController.WriteBlocks((AddressType*)partialtmpblocks + 1, blocks, value, timeout, reqs))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Put] Write new block failed!\n");
                    m_pBlockController.ReleaseBlocks((AddressType*)partialtmpblocks + 1, blocks);
                    m_buffer.push(partialtmpblocks);
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }

                // Release the original blocks
                m_pBlockController.ReleaseBlocks(postingSize + 1, (*postingSize + PageSize - 1) >> PageSizeEx);
                while (InterlockedCompareExchange(&At(key), partialtmpblocks, (uintptr_t)postingSize) != (uintptr_t)postingSize) {
                    postingSize = (int64_t*)At(key);
                }
                m_buffer.push((uintptr_t)postingSize);
            }
            if (lock) lock->unlock();
            return ErrorCode::Success;
        }

        ErrorCode Put(const SizeType key, const std::string& value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) override {
            return Put(key, value, timeout, reqs, true);
        }

        ErrorCode StagePut(std::uint64_t transactionID, SizeType key, const std::string& value,
                           const std::chrono::microseconds& timeout,
                           std::vector<Helper::AsyncReadRequest>* reqs) override
        {
            const int blocks = static_cast<int>((value.size() + PageSize - 1) >> PageSizeEx);
            if (blocks <= 0 || blocks >= m_blockLimit) return ErrorCode::Posting_OverFlow;

            std::lock_guard<std::mutex> lock(m_stagedMappingLock);
            auto& transaction = m_stagedMappings[transactionID];
            if (transaction.find(key) != transaction.end()) return ErrorCode::Key_OverFlow;

            auto* mapping = new AddressType[m_blockLimit];
            std::memset(mapping, -1, sizeof(AddressType) * m_blockLimit);
            if (!m_pBlockController.GetBlocks(mapping + 1, blocks))
            {
                delete[] mapping;
                return ErrorCode::DiskIOFail;
            }
            mapping[0] = static_cast<AddressType>(value.size());
            if (!m_pBlockController.WriteBlocks(mapping + 1, blocks, value, timeout, reqs))
            {
                m_pBlockController.ReleaseBlocks(mapping + 1, blocks);
                delete[] mapping;
                return ErrorCode::DiskIOFail;
            }
            transaction.emplace(key, mapping);
            return ErrorCode::Success;
        }

        ErrorCode CommitStaged(std::uint64_t transactionID) override
        {
            std::lock_guard<std::mutex> stagedLock(m_stagedMappingLock);
            const auto found = m_stagedMappings.find(transactionID);
            if (found == m_stagedMappings.end() || found->second.empty()) return ErrorCode::Undefined;

            std::unique_lock<std::shared_mutex> updateLock(m_updateMutex);
            SizeType required = m_pBlockMapping.R();
            for (const auto& entry : found->second)
            {
                if (entry.first < 0 ||
                    (entry.first < m_pBlockMapping.R() && At(entry.first) != 0xffffffffffffffff))
                    return ErrorCode::Key_OverFlow;
                required = std::max(required, entry.first + 1);
            }
            if (required > m_pBlockMapping.R()) m_pBlockMapping.AddBatch(required - m_pBlockMapping.R());
            for (const auto& entry : found->second) At(entry.first) = reinterpret_cast<uintptr_t>(entry.second);
            m_stagedMappings.erase(found);
            return ErrorCode::Success;
        }

        ErrorCode RollbackStaged(std::uint64_t transactionID) override
        {
            std::lock_guard<std::mutex> lock(m_stagedMappingLock);
            const auto found = m_stagedMappings.find(transactionID);
            if (found == m_stagedMappings.end()) return ErrorCode::Undefined;
            for (const auto& entry : found->second)
            {
                auto* mapping = entry.second;
                const int blocks = static_cast<int>((mapping[0] + PageSize - 1) >> PageSizeEx);
                if (blocks > 0) m_pBlockController.ReleaseBlocks(mapping + 1, blocks);
                delete[] mapping;
            }
            m_stagedMappings.erase(found);
            const auto artifact = m_stagedPersistencePaths.find(transactionID);
            if (artifact != m_stagedPersistencePaths.end())
            {
                std::error_code error;
                std::filesystem::remove(artifact->second, error);
                m_stagedPersistencePaths.erase(artifact);
            }
            return ErrorCode::Success;
        }

        ErrorCode PrepareStagedPersistence(std::uint64_t transactionID, const std::string& prefix) override
        {
            std::lock_guard<std::mutex> lock(m_stagedMappingLock);
            const auto found = m_stagedMappings.find(transactionID);
            if (found == m_stagedMappings.end() || found->second.empty() ||
                !m_pBlockController.SyncData() || !WriteStagedArtifact(transactionID, found->second, prefix))
                return ErrorCode::DiskIOFail;

            // The checkpoint records the allocated child pages in the block pool,
            // but leaves their logical keys absent from the live mapping.
            if (Checkpoint(prefix) != ErrorCode::Success)
            {
                std::error_code error;
                std::filesystem::remove(StagedArtifactPath(transactionID, prefix), error);
                return ErrorCode::DiskIOFail;
            }
            m_stagedPersistencePaths[transactionID] = StagedArtifactPath(transactionID, prefix);
            return ErrorCode::Success;
        }

        ErrorCode RestoreStagedPersistence(std::uint64_t transactionID, const std::string& prefix) override
        {
            std::unordered_map<SizeType, AddressType*> restored;
            const auto path = StagedArtifactPath(transactionID, prefix);
            if (!ReadStagedArtifact(transactionID, path, restored)) return ErrorCode::DiskIOFail;

            std::lock_guard<std::mutex> stagedLock(m_stagedMappingLock);
            if (m_stagedMappings.find(transactionID) != m_stagedMappings.end())
            {
                ReleaseStagedMappings(restored);
                return ErrorCode::Key_OverFlow;
            }
            std::shared_lock<std::shared_mutex> updateLock(m_updateMutex);
            bool allActive = true;
            for (const auto& entry : restored)
            {
                if (entry.first < 0 || entry.first >= m_pBlockMapping.R() ||
                    At(entry.first) == 0xffffffffffffffff)
                {
                    allActive = false;
                    continue;
                }
                const auto* live = reinterpret_cast<const AddressType*>(At(entry.first));
                const auto blocks = static_cast<size_t>((entry.second[0] + PageSize - 1) >> PageSizeEx);
                if (!std::equal(entry.second, entry.second + blocks + 1, live))
                {
                    ReleaseStagedMappings(restored);
                    return ErrorCode::Key_OverFlow;
                }
            }
            if (allActive)
            {
                ReleaseStagedMappings(restored);
                m_activatedStagedTransactions.emplace(transactionID);
                m_stagedPersistencePaths[transactionID] = path;
                return ErrorCode::Success;
            }
            for (const auto& entry : restored)
                if (entry.first < m_pBlockMapping.R() && At(entry.first) != 0xffffffffffffffff)
                {
                    ReleaseStagedMappings(restored);
                    return ErrorCode::Key_OverFlow;
                }
            m_stagedMappings.emplace(transactionID, std::move(restored));
            m_stagedPersistencePaths[transactionID] = path;
            return ErrorCode::Success;
        }

        ErrorCode ActivateStagedPersistence(std::uint64_t transactionID, const std::string& prefix) override
        {
            bool needsRestore = false;
            {
                std::lock_guard<std::mutex> lock(m_stagedMappingLock);
                // Do not auto-activate on construction. Only Index recovery, after
                // it validated a committed root reference, may call this method.
                if (m_activatedStagedTransactions.find(transactionID) != m_activatedStagedTransactions.end())
                    return ErrorCode::Success;
                needsRestore = m_stagedMappings.find(transactionID) == m_stagedMappings.end();
            }
            if (needsRestore)
            {
                const auto restored = RestoreStagedPersistence(transactionID, prefix);
                if (restored != ErrorCode::Success)
                {
                    const auto savedErrno = errno;
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "staged_activation_failure,stage=restore,transaction=%llu,path=%s,code=%d,errno=%d\n",
                                 static_cast<unsigned long long>(transactionID),
                                 StagedArtifactPath(transactionID, prefix).c_str(), static_cast<int>(restored), savedErrno);
                    return ErrorCode::DiskIOFail;
                }
            }
            {
                std::lock_guard<std::mutex> lock(m_stagedMappingLock);
                if (m_activatedStagedTransactions.find(transactionID) != m_activatedStagedTransactions.end())
                    return ErrorCode::Success;
            }
            const auto committed = CommitStaged(transactionID);
            if (committed != ErrorCode::Success)
            {
                const auto savedErrno = errno;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "staged_activation_failure,stage=commit_staged,transaction=%llu,path=%s,code=%d,errno=%d\n",
                             static_cast<unsigned long long>(transactionID),
                             StagedArtifactPath(transactionID, prefix).c_str(), static_cast<int>(committed), savedErrno);
                return ErrorCode::DiskIOFail;
            }
            const auto checkpoint = Checkpoint(prefix);
            if (checkpoint != ErrorCode::Success)
            {
                const auto savedErrno = errno;
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                             "staged_activation_failure,stage=checkpoint,transaction=%llu,path=%s,code=%d,errno=%d\n",
                             static_cast<unsigned long long>(transactionID), prefix.c_str(), static_cast<int>(checkpoint), savedErrno);
                return ErrorCode::DiskIOFail;
            }
            std::lock_guard<std::mutex> lock(m_stagedMappingLock);
            // Keep the verified mapping artifact as an activation receipt. A
            // committed QueryRoot continues to bind its hash, and restart can
            // distinguish an already checkpointed mapping from an unactivated one.
            m_activatedStagedTransactions.emplace(transactionID);
            m_stagedPersistencePaths[transactionID] = StagedArtifactPath(transactionID, prefix);
            return ErrorCode::Success;
        }

        bool GetStagedPersistenceHash(std::uint64_t transactionID, const std::string& prefix,
                                      std::uint64_t& hash) const override
        {
            const auto path = StagedArtifactPath(transactionID, prefix);
            std::unordered_map<SizeType, AddressType*> mappings;
            if (!ReadStagedArtifact(transactionID, path, mappings)) return false;
            ReleaseStagedMappings(mappings);
            std::ifstream input(path, std::ios::binary);
            if (!input.good()) return false;
            const std::string bytes((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
            if (!input.good() && !input.eof()) return false;
            hash = Hash(bytes);
            return hash != 0;
        }

        ErrorCode RetireStagedPersistence(std::uint64_t transactionID, const std::string& prefix) override
        {
            const auto path = StagedArtifactPath(transactionID, prefix);
            {
                std::lock_guard<std::mutex> lock(m_stagedMappingLock);
                if (m_stagedMappings.find(transactionID) != m_stagedMappings.end())
                    return ErrorCode::Undefined;
                m_activatedStagedTransactions.erase(transactionID);
                m_stagedPersistencePaths.erase(transactionID);
            }
            std::error_code error;
            const bool existed = std::filesystem::exists(path, error);
            error.clear();
            if (existed && !std::filesystem::remove(path, error)) return ErrorCode::DiskIOFail;
            return !error && SyncDirectory(std::filesystem::path(path).parent_path().string())
                       ? ErrorCode::Success
                       : ErrorCode::DiskIOFail;
        }

        ErrorCode ReclaimOrphanedStagedPersistence(std::uint64_t keepTransactionID,
                                                    const std::string& prefix) override
        {
            const auto directory = std::filesystem::path(prefix) / ".split_staging";
            std::error_code error;
            if (!std::filesystem::exists(directory, error))
                return error ? ErrorCode::DiskIOFail : ErrorCode::Success;
            if (!std::filesystem::is_directory(directory, error) || error) return ErrorCode::DiskIOFail;

            for (std::filesystem::directory_iterator iterator(directory, error), end;
                 !error && iterator != end; iterator.increment(error))
            {
                if (!iterator->is_regular_file(error) || error) return ErrorCode::DiskIOFail;
                const auto path = iterator->path();
                if (path.extension() != ".mapping") continue;
                const auto stem = path.stem().string();
                std::uint64_t transactionID = 0;
                const auto parsed = std::from_chars(stem.data(), stem.data() + stem.size(), transactionID);
                if (parsed.ec != std::errc{} || parsed.ptr != stem.data() + stem.size())
                    return ErrorCode::DiskIOFail;

                bool activated = false;
                {
                    std::lock_guard<std::mutex> lock(m_stagedMappingLock);
                    activated = m_activatedStagedTransactions.find(transactionID) !=
                                m_activatedStagedTransactions.end();
                }
                // Only an artifact which this live controller has durably marked
                // activated may be retired here.  Prepared/unknown receipts have
                // no authenticated disposition and remain protected for recovery.
                if (activated && transactionID != keepTransactionID)
                {
                    const auto retired = RetireStagedPersistence(transactionID, prefix);
                    if (retired != ErrorCode::Success) return retired;
                    std::fprintf(stderr,
                                 "GATE47L_STAGED_DISPOSITION path=%s transaction_id=%llu "
                                 "selected_storage_transaction=%llu spdi_state=activated "
                                 "manifest_reference=controller_activation identity_match=known "
                                 "action=retire reason=not_current_root block_release=1 checkpoint=1 delete=1\n",
                                 path.string().c_str(),
                                 static_cast<unsigned long long>(transactionID),
                                 static_cast<unsigned long long>(keepTransactionID));
                    std::fflush(stderr);
                    continue;
                }

                // A staged receipt has no destructive disposition authority in
                // the current protocol.  In particular, the fact that it is
                // not the selected root's storage transaction does not prove
                // that no durable manifest can reference it, nor does it
                // convert a prepared decision into discarded.  Preserve it
                // before *any* block release, checkpoint, or unlink.  Keep
                // the existing mapping decode so malformed receipts still
                // propagate the same I/O/validation failure instead of being
                // silently treated as reclaimable.
                std::unordered_map<SizeType, AddressType*> mappings;
                if (!ReadStagedArtifact(transactionID, path.string(), mappings)) return ErrorCode::DiskIOFail;
                ReleaseStagedMappings(mappings);

                // Default-off receipt.  FileIO has no authenticated manifest
                // descriptor or durable discarded record, so those fields are
                // deliberately reported as unavailable rather than inferred
                // from a file name or the selected transaction.
                const char* dispositionDiagnostics = std::getenv("SPTAG_STAGED_DISPOSITION_DIAGNOSTICS");
                if (dispositionDiagnostics != nullptr && std::strcmp(dispositionDiagnostics, "1") == 0)
                {
                    std::fprintf(stderr,
                                 "GATE47L_STAGED_DISPOSITION path=%s transaction_id=%llu "
                                 "selected_storage_transaction=%llu spdi_state=unavailable "
                                 "manifest_reference=unavailable identity_match=unavailable "
                                 "action=preserve reason=%s block_release=0 checkpoint=0 delete=0\n",
                                 path.string().c_str(),
                                 static_cast<unsigned long long>(transactionID),
                                 static_cast<unsigned long long>(keepTransactionID),
                                 transactionID == keepTransactionID && keepTransactionID != 0
                                     ? "selected_storage_receipt"
                                     : "no_durable_discarded_disposition");
                    std::fflush(stderr);
                }
            }
            return error ? ErrorCode::DiskIOFail : ErrorCode::Success;
        }

        ErrorCode Put(const std::string &key, const std::string& value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) override {
            return Put(std::stoi(key), value, timeout, reqs, true);
        }

        ErrorCode Check(const SizeType key, int size, std::vector<std::uint8_t> *visited) override
        {
            SizeType r = m_pBlockMapping.R();

            if (key >= r || At(key) == 0xffffffffffffffff)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Check] Key range error: key: %d, mapping size: %d\n", key, r);
                return ErrorCode::Key_OverFlow;
            }

            int64_t *postingSize = (int64_t *)At(key);
            if ((*postingSize) != size)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Check] Key %d failed: postingSize %d is not match real size %d\n", key, (int)(*postingSize), size);
                return ErrorCode::Posting_SizeError;
            }

            int blocks = ((*postingSize + PageSize - 1) >> PageSizeEx);
            for (int i = 1; i <= blocks; i++)
            {
                if (postingSize[i] < 0 || postingSize[i] >= m_pBlockController.TotalBlocks())
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "[Check] Key %d failed: error block id %d (should be 0 ~ %d)\n", key,
                                 (int)(postingSize[i]), m_pBlockController.TotalBlocks());
                    return ErrorCode::Block_IDError;
                }
                if (visited == nullptr) continue;

                if (postingSize[i] >= visited->size()) 
                {
                	SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Check] Key %d failed: BLOCK %lld exceed total block size %zu!\n", key,
                                postingSize[i], visited->size());
                    continue;
                }
                
                if (visited->at(postingSize[i]) > 0)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Check] Key %d failed: Block %lld double used!\n", key, postingSize[i]);
                    return ErrorCode::Block_IDError;
                }
                else
                {
                    InterlockedExchange8((char*)(&(visited->at(postingSize[i]))), 1);
                }
            }
            return ErrorCode::Success;
        }

        int64_t GetApproximateMemoryUsage() const override
        {
            int64_t result = m_pBlockMapping.BufferSize();
            if (m_pShardedLRUCache)
            {
                result += m_pShardedLRUCache->GetApproximateMemoryUsage();
            }

            return result;
        }
        
        ErrorCode Merge(const SizeType key, const std::string &value, const std::chrono::microseconds &timeout,
                        std::vector<Helper::AsyncReadRequest> *reqs,
                        std::function<bool(const void *val, const int size)> checksum)
        {
            SizeType r = m_pBlockMapping.R();
            if (key >= r)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Key range error: key: %d, mapping size: %d\n", key, r);
                return ErrorCode::Key_OverFlow;
            }

            std::shared_timed_mutex *lock = nullptr;
            if (m_pShardedLRUCache)
            {
                lock = &(m_pShardedLRUCache->getlock(key));
                lock->lock();
            }

            int64_t* postingSize = (int64_t*)At(key);
            if (((uintptr_t)postingSize) == 0xffffffffffffffff || *postingSize < 0)
            {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Merge] Key %d failed: postingSize < 0\n", key);
                if (lock) lock->unlock();
                return ErrorCode::Key_NotFound;
                //return Put(key, value, timeout, reqs);
            }

            auto newSize = *postingSize + value.size();
            int newblocks = ((newSize + PageSize - 1) >> PageSizeEx);
            if (newblocks >= m_blockLimit) {
                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                    "[Merge] Key %d failed: new size %lld bytes requires %d blocks (limit: %d)\n",
                    key, static_cast<long long>(newSize), newblocks, m_blockLimit);

                SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                    "[Merge] Original size: %lld bytes, Merge size: %lld bytes\n",
                    static_cast<long long>(*postingSize), static_cast<long long>(value.size()));
                if (lock) lock->unlock();
                return ErrorCode::Posting_OverFlow;
            }
            if (m_pShardedLRUCache && m_pShardedLRUCache->merge(key, (void *)(value.data()), value.size(), checksum))
            {
                int oldblocks = ((*postingSize + PageSize - 1) >> PageSizeEx);
                int allocblocks = newblocks - oldblocks;
                if (allocblocks > 0 && !m_pBlockController.GetBlocks(postingSize + 1 + oldblocks, allocblocks))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Merge] Not enough blocks in the pool can be allocated!\n");
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }
                *postingSize = newSize;
                if (lock) lock->unlock();
                return ErrorCode::Success;
            }

            postingSize = (int64_t *)At(key);
            auto sizeInPage = (*postingSize) % PageSize;    // Actual size of the last block
            int oldblocks = (*postingSize >> PageSizeEx);
            int allocblocks = newblocks - oldblocks;
            // If the last block is not full, we need to read it first, then append the new data, and write it back.
            if (sizeInPage != 0) {
                std::string newValue;
                AddressType readreq[] = { sizeInPage, *(postingSize + 1 + oldblocks) };
                if (!m_pBlockController.ReadBlocks(readreq, &newValue, timeout, reqs))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Merge] Cannot read original posting!\n");
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }
                //std::string lastblock = before.substr(before.size() - sizeInPage);
                //PrintPostingDiff(lastblock, newValue, "0");
                newValue += value;

                uintptr_t tmpblocks = 0xffffffffffffffff;
                while (!m_buffer.try_pop(tmpblocks));
                memcpy((AddressType*)tmpblocks, postingSize, sizeof(AddressType) * (oldblocks + 1));
                if (!m_pBlockController.GetBlocks((AddressType *)tmpblocks + 1 + oldblocks, allocblocks))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Merge] Not enough blocks in the pool can be allocated!\n");
                    m_buffer.push(tmpblocks);
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }   
                if (!m_pBlockController.WriteBlocks((AddressType *)tmpblocks + 1 + oldblocks, allocblocks, newValue,
                                                    timeout, reqs))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                "[Merge] Write new block failed!\n");
                    m_pBlockController.ReleaseBlocks((AddressType *)tmpblocks + 1 + oldblocks, allocblocks);
                    m_buffer.push(tmpblocks);
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }
                *((int64_t *)tmpblocks) = newSize;

                // This is also to ensure checkpoint correctness, so we release the partially used block and allocate a new one.
                m_pBlockController.ReleaseBlocks(postingSize + 1 + oldblocks, 1);
                while (InterlockedCompareExchange(&At(key), tmpblocks, (uintptr_t)postingSize) != (uintptr_t)postingSize) {
                    postingSize = (int64_t*)At(key);
                }
                m_buffer.push((uintptr_t)postingSize);
            }
            else {  // Otherwise, directly allocate a new batch of blocks to append after the current ones.
                if (!m_pBlockController.GetBlocks(postingSize + 1 + oldblocks, allocblocks))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error,
                                 "[Merge] Not enough blocks in the pool can be allocated!\n");
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }
                             
                if (!m_pBlockController.WriteBlocks(postingSize + 1 + oldblocks, allocblocks, value, timeout, reqs))
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "[Merge] Write new block failed!\n");
                    m_pBlockController.ReleaseBlocks(postingSize + 1 + oldblocks, allocblocks);
                    if (lock) lock->unlock();
                    return ErrorCode::DiskIOFail;
                }
                *postingSize = newSize;
            }
            if (lock) lock->unlock();
            return ErrorCode::Success;
        }


        ErrorCode Delete(SizeType key) override {
            SizeType r = m_pBlockMapping.R();
            if (key >= r) return ErrorCode::Key_OverFlow;

            std::shared_timed_mutex *lock = nullptr;
            if (m_pShardedLRUCache)
            {
                lock = &(m_pShardedLRUCache->getlock(key));
                lock->lock();
                m_pShardedLRUCache->del(key);
            }

            int64_t* postingSize = (int64_t*)At(key);
            if (((uintptr_t)postingSize) == 0xffffffffffffffff || *postingSize < 0)
            {
                if (lock) lock->unlock();
                return ErrorCode::Key_NotFound;
            }

            int blocks = ((*postingSize + PageSize - 1) >> PageSizeEx);
            m_pBlockController.ReleaseBlocks(postingSize + 1, blocks);
            m_buffer.push((uintptr_t)postingSize);
            //m_key_reserve.push(key);
            /*
            while (m_key_reserve.unsafe_size() > m_bufferLimit)
            {
                SizeType cleanKey = 0;
                if (m_key_reserve.try_pop(cleanKey))
                {
                    At(cleanKey) = 0xffffffffffffffff;
                }
            }
            */
            At(key) = 0xffffffffffffffff;
            if (lock) lock->unlock();
            return ErrorCode::Success;
        }

        ErrorCode Delete(const std::string &key) {
            return Delete(std::stoi(key));
        }

        void ForceCompaction() {
            Save(m_mappingPath);
        }

        void GetStat() {
            int remainBlocks = m_pBlockController.RemainBlocks();
            int reserveBlocks = m_pBlockController.ReserveBlocks();
            int totalBlocks = m_pBlockController.TotalBlocks();
            int remainGB = ((long long)(remainBlocks + reserveBlocks) >> (30 - PageSizeEx));
            // int remainGB = remainBlocks >> 20 << 2;
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Total %d blocks, Remain %d blocks, Reserve %d blocks, totally %d GB\n", totalBlocks, remainBlocks, reserveBlocks, remainGB);
            if (m_pShardedLRUCache) {
                auto cache_stat = m_pShardedLRUCache->get_stat();
                if (cache_stat.query + cache_stat.put)
                {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "LRUCache query: %lld/%lld (%f), put: %lld/%lld (%f)\n",
                        cache_stat.query_hits,
                        cache_stat.query,
                        cache_stat.query ? cache_stat.query_hits / (float) cache_stat.query : 0.0,
                        cache_stat.evict,
                        cache_stat.put,
                        cache_stat.put ? cache_stat.evict / (float) cache_stat.put : 0.0
                    );
                }
            }
            m_pBlockController.IOStatistics();
        }

        ErrorCode Load(std::string path, SizeType blockSize, SizeType capacity) {
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Load mapping From %s\n", path.c_str());
            auto ptr = f_createIO();
            if (ptr == nullptr || !ptr->Initialize(path.c_str(), std::ios::binary | std::ios::in)) return ErrorCode::FailedOpenFile;

            SizeType CR, mycols;
            IOBINARY(ptr, ReadBinary, sizeof(SizeType), (char*)&CR);
            IOBINARY(ptr, ReadBinary, sizeof(SizeType), (char*)&mycols);
            if (mycols > m_blockLimit) m_blockLimit = mycols;

            m_pBlockMapping.Initialize(CR, 1, blockSize, capacity);
            for (int i = 0; i < CR; i++) {
                auto* mapping = new AddressType[m_blockLimit];
                std::memset(mapping, -1, sizeof(AddressType) * m_blockLimit);
                IOBINARY(ptr, ReadBinary, sizeof(AddressType) * mycols, reinterpret_cast<char*>(mapping));
                if (mapping[0] < 0)
                {
                    delete[] mapping;
                    At(i) = 0xffffffffffffffff;
                }
                else
                {
                    At(i) = reinterpret_cast<uintptr_t>(mapping);
                }
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Load mapping (%d,%d) Finish!\n", CR, mycols);
            return ErrorCode::Success;
        }
        
        ErrorCode Save(std::string path) {
            const char* readOnly = std::getenv("SPTAG_SEARCH_ONLY_READ_ONLY");
            if (readOnly != nullptr && std::string(readOnly) == "1") {
                const char* recovery = std::getenv("SPTAG_SEARCH_ONLY_RECOVERY_DIR");
                const char* phase = std::getenv("SPTAG_SEARCH_ONLY_RECOVERY_PHASE");
                if (recovery != nullptr && phase != nullptr && std::string(phase) == "1") {
                    const auto slash = path.find_last_of(FolderSep);
                    path = std::string(recovery) + FolderSep + path.substr(slash == std::string::npos ? 0 : slash + 1);
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status, "RECOVERY_WRITE_ALLOWED\npath=%s\noperation=SaveMapping\nphase=LoadIndexRecovery\n", path.c_str());
                } else {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Status, "READ_ONLY_WRITE_BLOCKED\npath=%s\noperation=SaveMapping\nphase=SearchOrExit\n", path.c_str());
                    return ErrorCode::DiskIOFail;
                }
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Save mapping To %s\n", path.c_str());
            if (m_pShardedLRUCache) {
                if (!m_pShardedLRUCache->flush()) {
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "Fail to flush cache when saving mapping!\n");
                    return ErrorCode::Fail;
                }
            }

            auto ptr = f_createIO();
            if (ptr == nullptr || !ptr->Initialize(path.c_str(), std::ios::binary | std::ios::out)) return ErrorCode::FailedCreateFile;

            SizeType CR = m_pBlockMapping.R();
            IOBINARY(ptr, WriteBinary, sizeof(SizeType), (char*)&CR);
            IOBINARY(ptr, WriteBinary, sizeof(SizeType), (char*)&m_blockLimit);
            std::vector<AddressType> empty(m_blockLimit, 0xffffffffffffffff);
            for (int i = 0; i < CR; i++) {
                if (At(i) == 0xffffffffffffffff) {
                    IOBINARY(ptr, WriteBinary, sizeof(AddressType) * m_blockLimit, (char*)(empty.data()));
                }
                else {
                    int64_t* postingSize = (int64_t*)At(i);
                    IOBINARY(ptr, WriteBinary, sizeof(AddressType) * m_blockLimit, (char*)postingSize);
                }
            }
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "Save mapping (%d,%d) Finish!\n", CR, m_blockLimit);
	    /*
            for (int i = 0; i < 10; i++) {
                std::cout << "i=" << i << ": ";
                for (int j = 0; j < 10; j++) {
                    std::cout << m_pBlockMapping[i][j] << " ";
                }
                std::cout << std::endl;
            }
            for (int i = m_pBlockMapping.R() - 10; i < m_pBlockMapping.R(); i++) {
                std::cout << "i=" << i << ": ";
                for (int j = 0; j < 10; j++) {
                    std::cout << m_pBlockMapping[i][j] << " ";
                }
                std::cout << std::endl;
            }
	    */
            ptr.reset();
            return SyncFile(path) ? ErrorCode::Success : ErrorCode::DiskIOFail;
        }

        ErrorCode Checkpoint(std::string prefix) override {
            return CheckpointStorage(prefix, false);
        }

        ErrorCode CheckpointReclaimedStorage(std::string prefix) override {
            return CheckpointStorage(prefix, true);
        }

        int64_t GetNumBlocks() override
        {
            return m_pBlockController.TotalBlocks();
        }

    private:
        ErrorCode CheckpointStorage(const std::string& prefix, bool reclaiming) {
            std::string filename = prefix + FolderSep + m_mappingPath.substr(m_mappingPath.find_last_of(FolderSep) + 1);
            SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "FileIO: saving block mapping to %s\n", filename.c_str());
            if (Save(filename) != ErrorCode::Success) return ErrorCode::DiskIOFail;
            if (reclaiming && StorageReclaimFailpoint("after_mapping_checkpoint")) return ErrorCode::DiskIOFail;
            const auto result = m_pBlockController.Checkpoint(filename + "_postings");
            if (result != ErrorCode::Success) return ErrorCode::DiskIOFail;
            if (reclaiming && StorageReclaimFailpoint("after_block_pool_checkpoint")) return ErrorCode::DiskIOFail;
            if (!SyncDirectory(prefix)) return ErrorCode::DiskIOFail;
            return reclaiming && StorageReclaimFailpoint("after_checkpoint_directory_fsync")
                       ? ErrorCode::DiskIOFail
                       : ErrorCode::Success;
        }
        std::string m_mappingPath;
        SizeType m_blockLimit;
        COMMON::Dataset<uintptr_t> m_pBlockMapping;
        SizeType m_bufferLimit;
        Helper::Concurrent::ConcurrentQueue<uintptr_t> m_buffer;
        Helper::Concurrent::ConcurrentQueue<SizeType> m_key_reserve;
        std::mutex m_stagedMappingLock;
        std::unordered_map<std::uint64_t, std::unordered_map<SizeType, AddressType*>> m_stagedMappings;
        std::unordered_map<std::uint64_t, std::string> m_stagedPersistencePaths;
        std::unordered_set<std::uint64_t> m_activatedStagedTransactions;

        std::shared_ptr<Helper::ThreadPool> m_compactionThreadPool;
        BlockController m_pBlockController;
        ShardedLRUCache *m_pShardedLRUCache{nullptr};

        bool m_shutdownCalled;
        mutable std::shared_mutex m_updateMutex;

        static bool StorageReclaimFailpoint(const char* stage)
        {
            const char* configured = std::getenv("SPTAG_STORAGE_RECLAIM_FAILPOINT");
            if (configured == nullptr || std::strcmp(configured, stage) != 0) return false;
            const char* crash = std::getenv("SPTAG_STORAGE_RECLAIM_CRASH");
            if (crash != nullptr && std::strcmp(crash, "1") == 0) _exit(86);
            return true;
        }

        static bool SyncFile(const std::string& path)
        {
            const int fd = open(path.c_str(), O_RDONLY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced;
        }

        static bool SyncDirectory(const std::string& directory)
        {
            const int fd = open(directory.c_str(), O_RDONLY | O_DIRECTORY);
            if (fd < 0) return false;
            const bool fsynced = fsync(fd) == 0;
            const bool synced = (close(fd) == 0) && fsynced;
            return synced;
        }

        static void U32(std::string& bytes, std::uint32_t value)
        {
            for (int shift = 0; shift < 4; ++shift) bytes.push_back(static_cast<char>(value >> (shift * 8)));
        }

        static void U64(std::string& bytes, std::uint64_t value)
        {
            for (int shift = 0; shift < 8; ++shift) bytes.push_back(static_cast<char>(value >> (shift * 8)));
        }

        static bool ReadU32(const std::string& bytes, size_t& at, std::uint32_t& value)
        {
            if (at + 4 > bytes.size()) return false;
            value = 0;
            for (int shift = 0; shift < 4; ++shift) value |= static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[at++])) << (shift * 8);
            return true;
        }

        static bool ReadU64(const std::string& bytes, size_t& at, std::uint64_t& value)
        {
            if (at + 8 > bytes.size()) return false;
            value = 0;
            for (int shift = 0; shift < 8; ++shift) value |= static_cast<std::uint64_t>(static_cast<unsigned char>(bytes[at++])) << (shift * 8);
            return true;
        }

        static std::uint64_t Hash(const std::string& bytes)
        {
            std::uint64_t value = 1469598103934665603ULL;
            for (const char byte : bytes)
            {
                value ^= static_cast<unsigned char>(byte);
                value *= 1099511628211ULL;
            }
            return value;
        }

        static std::string StagedArtifactPath(std::uint64_t transactionID, const std::string& prefix)
        {
            return prefix + FolderSep + ".split_staging" + FolderSep + std::to_string(transactionID) + ".mapping";
        }

        bool WriteStagedArtifact(std::uint64_t transactionID, const std::unordered_map<SizeType, AddressType*>& mappings,
                                 const std::string& prefix) const
        {
            std::string bytes("FSTG", 4);
            U32(bytes, 1);
            U64(bytes, transactionID);
            U32(bytes, static_cast<std::uint32_t>(mappings.size()));
            for (const auto& entry : mappings)
            {
                const int blocks = static_cast<int>((entry.second[0] + PageSize - 1) >> PageSizeEx);
                if (entry.first < 0 || blocks <= 0 || blocks >= m_blockLimit) return false;
                U64(bytes, static_cast<std::uint64_t>(entry.first));
                U64(bytes, static_cast<std::uint64_t>(entry.second[0]));
                U32(bytes, static_cast<std::uint32_t>(blocks));
                for (int block = 1; block <= blocks; ++block) U64(bytes, static_cast<std::uint64_t>(entry.second[block]));
            }
            U64(bytes, Hash(bytes));
            const auto path = StagedArtifactPath(transactionID, prefix);
            const auto directory = std::filesystem::path(path).parent_path();
            std::error_code error;
            std::filesystem::create_directories(directory, error);
            if (error) return false;
            const auto temporary = path + ".tmp";
            std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
            if (!output.good()) return false;
            output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
            output.flush();
            output.close();
            if (!output.good() || !SyncFile(temporary)) return false;
            std::filesystem::rename(temporary, path, error);
            return !error && SyncFile(path) && SyncDirectory(directory.string());
        }

        bool ReadStagedArtifact(std::uint64_t transactionID, const std::string& path,
                                std::unordered_map<SizeType, AddressType*>& mappings) const
        {
            std::ifstream input(path, std::ios::binary);
            if (!input.good()) return false;
            const std::string bytes((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
            if (bytes.size() < 4 + 4 + 8 + 4 + 8 || bytes.compare(0, 4, "FSTG") != 0) return false;
            size_t at = 4;
            std::uint32_t version = 0, count = 0;
            std::uint64_t encodedTransaction = 0;
            if (!ReadU32(bytes, at, version) || !ReadU64(bytes, at, encodedTransaction) || !ReadU32(bytes, at, count) ||
                version != 1 || encodedTransaction != transactionID || count == 0) return false;
            for (std::uint32_t item = 0; item < count; ++item)
            {
                std::uint64_t key = 0, size = 0;
                std::uint32_t blocks = 0;
                if (!ReadU64(bytes, at, key) || !ReadU64(bytes, at, size) || !ReadU32(bytes, at, blocks) ||
                    key > static_cast<std::uint64_t>(std::numeric_limits<SizeType>::max()) ||
                    blocks == 0 || blocks >= m_blockLimit || size == 0 ||
                    blocks != (size + PageSize - 1) / PageSize || mappings.find(static_cast<SizeType>(key)) != mappings.end())
                {
                    ReleaseStagedMappings(mappings);
                    return false;
                }
                auto* mapping = new AddressType[m_blockLimit];
                std::memset(mapping, -1, sizeof(AddressType) * m_blockLimit);
                mapping[0] = static_cast<AddressType>(size);
                for (std::uint32_t block = 1; block <= blocks; ++block)
                {
                    std::uint64_t address = 0;
                    if (!ReadU64(bytes, at, address) || address > static_cast<std::uint64_t>(std::numeric_limits<AddressType>::max()))
                    {
                        delete[] mapping;
                        ReleaseStagedMappings(mappings);
                        return false;
                    }
                    mapping[block] = static_cast<AddressType>(address);
                }
                mappings.emplace(static_cast<SizeType>(key), mapping);
            }
            std::uint64_t expected = 0;
            const size_t checksumAt = at;
            if (!ReadU64(bytes, at, expected) || at != bytes.size() || expected != Hash(bytes.substr(0, checksumAt)))
            {
                ReleaseStagedMappings(mappings);
                return false;
            }
            return true;
        }

        void ReleaseStagedMappings(std::unordered_map<SizeType, AddressType*>& mappings) const
        {
            for (const auto& entry : mappings) delete[] entry.second;
            mappings.clear();
        }

        void ReleaseUnpersistedStaged()
        {
            std::lock_guard<std::mutex> lock(m_stagedMappingLock);
            for (auto iterator = m_stagedMappings.begin(); iterator != m_stagedMappings.end(); )
            {
                if (m_stagedPersistencePaths.find(iterator->first) != m_stagedPersistencePaths.end()) { ++iterator; continue; }
                for (const auto& entry : iterator->second)
                {
                    const int blocks = static_cast<int>((entry.second[0] + PageSize - 1) >> PageSizeEx);
                    if (blocks > 0) m_pBlockController.ReleaseBlocks(entry.second + 1, blocks);
                    delete[] entry.second;
                }
                iterator = m_stagedMappings.erase(iterator);
            }
        }
    };
}
#endif
