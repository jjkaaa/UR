#include "smallcp_observation.h"
#include "inc/Core/SPANN/Split44Observe.h"
#include "inc/Core/SPANN/QueryRootManifest.h"
#include <atomic>
#include <algorithm>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <cstring>
#include <sys/syscall.h>
#include <unistd.h>
namespace {
// Shared lifecycle lock on writes; exclusive only for initialize/snapshot/reset.
// Each writer owns a bounded thread bucket. No global exclusive event-log lock.
constexpr size_t MAX_THREADS=32,MAX_PER_THREAD=65536,MAX_TOTAL=131072;
struct Bucket {std::vector<smallcp::Read> rows;};
std::array<Bucket,MAX_THREADS>buckets;std::shared_mutex lifecycle;
std::atomic<unsigned> next_slot{0};std::atomic<std::uint64_t>generated{0},recorded{0},dropped{0},invalid{0},uninitialized{0};
bool ready=false;std::uint64_t generation=0;
thread_local int slot_id=-1;
}
namespace smallcp {
bool initialized(){std::shared_lock<std::shared_mutex>g(lifecycle);return ready;}
void initialize(){std::unique_lock<std::shared_mutex>g(lifecycle);if(ready)throw std::logic_error("smallcp already initialized");ready=true;generation=1;}
void reset(){std::unique_lock<std::shared_mutex>g(lifecycle);if(!ready)throw std::logic_error("smallcp reset before initialization");for(auto&b:buckets)b.rows.clear();++generation;generated=0;recorded=0;dropped=0;invalid=0;uninitialized=0;}
Snapshot snapshot(){std::unique_lock<std::shared_mutex>g(lifecycle);if(!ready)throw std::logic_error("smallcp read before initialization");Snapshot s{generation,generated.load(),recorded.load(),dropped.load(),invalid.load(),uninitialized.load(),{}};s.reads.reserve(s.recorded);for(auto&b:buckets)s.reads.insert(s.reads.end(),b.rows.begin(),b.rows.end());return s;}
bool read_fixture(const std::string&path,const std::array<std::string,6>&values){using M=SPTAG::SPANN::QueryRootManifest;M::Artifacts a{values[0],values[1],values[2],values[3],values[4],values[5]};auto d=M::Describe(1,1,a,0,M::Descriptor::RequestDecision{});M m(path);M::Artifacts actual;return m.ReadArtifacts(d,actual)&&actual==a;}
}
extern "C" void smallcp_observe_read(const char*directory,std::uint64_t begin,std::uint64_t end,const std::uint64_t*sizes,const std::uint64_t*caps){
 try{std::shared_lock<std::shared_mutex>g(lifecycle);if(!ready){uninitialized++;if(smallcp_observe_error)smallcp_observe_error();return;}auto ordinal=generated.fetch_add(1);if(!directory||!sizes||!caps||begin>end||strnlen(directory,4097)>4096){invalid++;if(smallcp_observe_error)smallcp_observe_error();return;}for(size_t i=0;i<6;i++)if(sizes[i]>caps[i]){invalid++;if(smallcp_observe_error)smallcp_observe_error();return;}
 if(slot_id<0){auto n=next_slot.fetch_add(1);if(n>=MAX_THREADS){dropped++;if(smallcp_observe_error)smallcp_observe_error();return;}slot_id=int(n);buckets[n].rows.reserve(256);}if(ordinal>=MAX_TOTAL||buckets[slot_id].rows.size()>=MAX_PER_THREAD){dropped++;if(smallcp_observe_error)smallcp_observe_error();return;}
 smallcp::Read row;row.generation=generation;row.request_id=Split44::request;row.split_id=Split44::split;const std::string basename=std::filesystem::path(directory).filename().string();if(basename.empty()||basename.find_first_not_of("0123456789")!=std::string::npos){invalid++;if(smallcp_observe_error)smallcp_observe_error();return;}row.root_version=std::stoull(basename);row.directory=directory;row.begin_ns=begin;row.end_ns=end;row.pid=int(getpid());row.tid=int(syscall(SYS_gettid));std::copy(sizes,sizes+6,row.sizes.begin());std::copy(caps,caps+6,row.capacities.begin());buckets[slot_id].rows.push_back(std::move(row));recorded++;
 }catch(...){invalid++;if(smallcp_observe_error)smallcp_observe_error();}}
