#pragma once
#include <array>
#include <cstdint>
#include <string>
#include <vector>
namespace smallcp {
struct Read {std::uint64_t generation,begin_ns,end_ns,request_id,split_id,root_version;int pid,tid;std::string directory;std::array<std::uint64_t,6>sizes,capacities;};
struct Snapshot {std::uint64_t generation,generated,recorded,dropped,invalid,uninitialized;std::vector<Read>reads;};
bool initialized();void initialize();void reset();Snapshot snapshot();
// Test bridge compiled into the archive; calls the production manifest reader,
// not the observation callback directly. No index loading or mutation.
bool read_fixture(const std::string&,const std::array<std::string,6>&);
}
extern "C" void smallcp_observe_read(const char*,std::uint64_t,std::uint64_t,const std::uint64_t*,const std::uint64_t*);

extern "C" void smallcp_observe_error() __attribute__((weak));
