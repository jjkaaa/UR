#include "inc/Helper/KeyValueIO.h"
#include <atomic>
#include <cstdlib>
#include <cstring>

namespace SPTAG {
    namespace SPANN {
        // concurrently safe with RocksDBIO
        class PersistentBuffer
        {
        public:
            PersistentBuffer(std::shared_ptr<Helper::KeyValueIO> db) : db(db), _size(0) { }

            ~PersistentBuffer() {}

            inline int GetNewAssignmentID() { return _size++; }

            inline ErrorCode PutAssignment(std::string& assignment, int* assignmentID = nullptr)
            {
                const char* failpoint = std::getenv("SPTAG_WAL_FAILPOINT");
                if (failpoint != nullptr && std::strcmp(failpoint, "put") == 0)
                    return ErrorCode::DiskIOFail;
                const int id = GetNewAssignmentID();
                const auto result = db->Put(id, assignment, MaxTimeout, nullptr);
                if (result != ErrorCode::Success)
                {
                    --_size;
                    return result;
                }
                if (assignmentID != nullptr) *assignmentID = id;
                return ErrorCode::Success;
            }

            inline bool StartToScan(std::string& assignment)
            {
                SizeType newSize = 0;
                if (db->StartToScan(newSize, &assignment) != ErrorCode::Success) return false;
                _size = newSize+1;
                return true;
            }

            inline bool NextToScan(std::string& assignment)
            {
                SizeType newSize = 0;
                if (db->NextToScan(newSize, &assignment) != ErrorCode::Success) return false;
                _size = newSize+1;
                return true;
            }

            inline ErrorCode ClearPreviousRecord()
            {
                const char* failpoint = std::getenv("SPTAG_WAL_FAILPOINT");
                if (failpoint != nullptr && std::strcmp(failpoint, "clear") == 0)
                    return ErrorCode::DiskIOFail;
                const auto result = db->DeleteRange(0, _size.load());
                if (result != ErrorCode::Success) return result;
                _size = 0;
                return ErrorCode::Success;
            }

            inline int StopPB()
            {
                db->ShutDown();
                return 0;
            }

        private:
            std::shared_ptr<Helper::KeyValueIO> db;
            std::atomic_int _size;
        };
    }
}
