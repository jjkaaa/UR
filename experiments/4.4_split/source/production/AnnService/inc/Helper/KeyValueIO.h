#ifndef _SPTAG_HELPER_KEYVALUEIO_H_
#define _SPTAG_HELPER_KEYVALUEIO_H_

#include "inc/Core/Common.h"
#include "inc/Helper/DiskIO.h"
#include <vector>
#include <chrono>

namespace SPTAG
{
    namespace Helper
    {
        class KeyValueIO {
        public:
            KeyValueIO() {}

            virtual ~KeyValueIO() {}

            virtual void ShutDown() = 0;

            virtual ErrorCode Get(const std::string& key, std::string* value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) { return ErrorCode::Undefined; }

            virtual ErrorCode Get(const SizeType key, std::string* value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) = 0;

            virtual ErrorCode Get(const SizeType key, Helper::PageBuffer<std::uint8_t> &value, const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest> *reqs, bool useCache = true) { return ErrorCode::Undefined; }

            virtual ErrorCode MultiGet(const std::vector<SizeType>& keys, std::vector<SPTAG::Helper::PageBuffer<std::uint8_t>>& values, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) { return ErrorCode::Undefined; }

            virtual ErrorCode MultiGet(const std::vector<SizeType>& keys, std::vector<std::string>* values, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) = 0;

            virtual ErrorCode MultiGet(const std::vector<std::string>& keys, std::vector<std::string>* values, const std::chrono::microseconds &timeout, std::vector<Helper::AsyncReadRequest>* reqs) { return ErrorCode::Undefined; }            

            // Optional diagnostic hook. Returned values are physical 4 KiB page IDs, not reads.
            virtual bool GetPhysicalPageIDs(SizeType key, std::vector<std::int64_t>& pages) { return false; }

            // Enumerate logical keys that currently own a live physical mapping.
            // Recovery uses this only before request admission is opened.
            virtual bool GetLiveKeys(std::vector<SizeType>& keys) const { return false; }
 
            virtual ErrorCode Put(const std::string& key, const std::string& value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) { return ErrorCode::Undefined; }

            virtual ErrorCode Put(const SizeType key, const std::string& value, const std::chrono::microseconds& timeout, std::vector<Helper::AsyncReadRequest>* reqs) = 0;

            // Split candidates must write child postings without installing a live
            // logical-key mapping. Backends that do not provide this transaction
            // contract remain ineligible for block-delta split publication.
            virtual ErrorCode StagePut(std::uint64_t transactionID, SizeType key, const std::string& value,
                                       const std::chrono::microseconds& timeout,
                                       std::vector<Helper::AsyncReadRequest>* reqs)
            {
                return ErrorCode::Undefined;
            }

            virtual ErrorCode CommitStaged(std::uint64_t transactionID) { return ErrorCode::Undefined; }
            virtual ErrorCode RollbackStaged(std::uint64_t transactionID) { return ErrorCode::Undefined; }

            // Persist a staged mapping without making its logical keys visible. A
            // committed QueryRoot may later restore and activate this exact
            // transaction after its manifest fsync.
            virtual ErrorCode PrepareStagedPersistence(std::uint64_t transactionID, const std::string& prefix)
            {
                return ErrorCode::Undefined;
            }
            virtual ErrorCode RestoreStagedPersistence(std::uint64_t transactionID, const std::string& prefix)
            {
                return ErrorCode::Undefined;
            }
            virtual ErrorCode ActivateStagedPersistence(std::uint64_t transactionID, const std::string& prefix)
            {
                return ErrorCode::Undefined;
            }
            virtual bool GetStagedPersistenceHash(std::uint64_t transactionID, const std::string& prefix,
                                                  std::uint64_t& hash) const
            {
                return false;
            }
            virtual ErrorCode RetireStagedPersistence(std::uint64_t transactionID, const std::string& prefix)
            {
                return ErrorCode::Undefined;
            }
            virtual ErrorCode ReclaimOrphanedStagedPersistence(std::uint64_t keepTransactionID,
                                                                const std::string& prefix)
            {
                return ErrorCode::Undefined;
            }

            virtual ErrorCode Merge(const SizeType key, const std::string &value,
                                    const std::chrono::microseconds &timeout,
                                    std::vector<Helper::AsyncReadRequest> *reqs,
                                    std::function<bool(const void *val, const int size)> checksum) = 0;

            virtual ErrorCode Delete(SizeType key) = 0;

            virtual ErrorCode DeleteRange(SizeType start, SizeType end) {return ErrorCode::Undefined;}

            virtual void ForceCompaction() {}

            virtual void GetStat() {}

            virtual int64_t GetNumBlocks() { return 0; }
            
            virtual bool Available() { return false; }

            virtual ErrorCode Check(const SizeType key, int size, std::vector<std::uint8_t> *visited)
            {
                return ErrorCode::Undefined;
            }

            virtual int64_t GetApproximateMemoryUsage() const
            {
                return 0;
            }

            virtual ErrorCode Checkpoint(std::string prefix) {return ErrorCode::Undefined;}

            // Recovery-only checkpoint after removing mappings that are not
            // reachable from the committed QueryRoot.
            virtual ErrorCode CheckpointReclaimedStorage(std::string prefix) { return Checkpoint(prefix); }

            virtual ErrorCode StartToScan(SizeType& key, std::string* value) {return ErrorCode::Undefined;}

            virtual ErrorCode NextToScan(SizeType& key, std::string* value) {return ErrorCode::Undefined;}
        };
    }
}

#endif
