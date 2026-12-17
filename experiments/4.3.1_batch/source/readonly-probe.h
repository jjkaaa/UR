#pragma once
// Test-only C++ explicit-instantiation access. No #define private, layout casts,
// added production members or changes to frozen headers/archive. All reads use
// the original object's locks; pointer lifetime ends before owner teardown.
#include "inc/Core/SPANN/ExtraDynamicSearcher.h"
namespace Probe937 {
template<int I>struct Tag{friend auto field(Tag<I>);};
template<int I,auto Member>struct Expose{friend auto field(Tag<I>){return Member;}};
using C8=SPTAG::SPANN::UpdateCommitCoordinator<std::vector<int8_t>>;
using CU=SPTAG::SPANN::UpdateCommitCoordinator<std::vector<uint8_t>>;
using I8=SPTAG::SPANN::Index<int8_t>;using IU=SPTAG::SPANN::Index<uint8_t>;
using E8=SPTAG::SPANN::ExtraDynamicSearcher<int8_t>;using EU=SPTAG::SPANN::ExtraDynamicSearcher<uint8_t>;
using BD=SPTAG::SPANN::BlockDeltaDirectory;
template struct Expose<0,&C8::m_lock>;template struct Expose<1,&C8::m_queue>;template struct Expose<2,&C8::m_queueUpdates>;template struct Expose<3,&C8::m_queueBytes>;template struct Expose<4,&C8::m_active>;
template struct Expose<10,&CU::m_lock>;template struct Expose<11,&CU::m_queue>;template struct Expose<12,&CU::m_queueUpdates>;template struct Expose<13,&CU::m_queueBytes>;template struct Expose<14,&CU::m_active>;
template struct Expose<20,&I8::m_updateCoordinator>;template struct Expose<21,&I8::m_updateCoordinatorLock>;
template struct Expose<22,&IU::m_updateCoordinator>;template struct Expose<23,&IU::m_updateCoordinatorLock>;
template struct Expose<30,&E8::m_blockDeltaDirectory>;template struct Expose<31,&EU::m_blockDeltaDirectory>;
template struct Expose<40,&BD::m_writeLock>;template struct Expose<41,&BD::m_stats>;
struct Row{uint64_t start=0,end=0,requests=0,updates=0,bytes=0,active=0;BD::MaintenanceStats stats;};
template<class T>Row sample(SPTAG::SPANN::Index<T>&index){Row r;r.start=nowNs();
 if constexpr(std::is_same_v<T,int8_t>){C8*c;{std::lock_guard<std::mutex>g(index.*field(Tag<21>{}));c=(index.*field(Tag<20>{})).get();}if(c){std::lock_guard<std::mutex>g(c->*field(Tag<0>{}));r.requests=(c->*field(Tag<1>{})).size();r.updates=c->*field(Tag<2>{});r.bytes=c->*field(Tag<3>{});r.active=c->*field(Tag<4>{});}
 auto extra=std::dynamic_pointer_cast<E8>(index.GetDiskIndex());if(extra){auto*d=(extra.get()->*field(Tag<30>{})).get();if(d){std::shared_lock<std::shared_mutex>g(d->*field(Tag<40>{}));r.stats=d->*field(Tag<41>{});}}}
 else{CU*c;{std::lock_guard<std::mutex>g(index.*field(Tag<23>{}));c=(index.*field(Tag<22>{})).get();}if(c){std::lock_guard<std::mutex>g(c->*field(Tag<10>{}));r.requests=(c->*field(Tag<11>{})).size();r.updates=c->*field(Tag<12>{});r.bytes=c->*field(Tag<13>{});r.active=c->*field(Tag<14>{});}
 auto extra=std::dynamic_pointer_cast<EU>(index.GetDiskIndex());if(extra){auto*d=(extra.get()->*field(Tag<31>{})).get();if(d){std::shared_lock<std::shared_mutex>g(d->*field(Tag<40>{}));r.stats=d->*field(Tag<41>{});}}}
 r.end=nowNs();return r;
}
}

namespace Probe937 {
template struct Expose<50,&C8::m_registry>;
template struct Expose<51,&CU::m_registry>;
}
namespace Probe987 {
using namespace Probe937;
template<class C>std::map<uint64_t,uint64_t> read(C*c,const std::vector<uint64_t>&ids){
 std::map<uint64_t,uint64_t> result;
 if constexpr(std::is_same_v<C,C8>){std::lock_guard<std::mutex>g(c->*field(Tag<0>{}));const auto&registry=c->*field(Tag<50>{});for(auto id:ids){auto i=registry.find(id);if(i!=registry.end())result[id]=std::chrono::duration_cast<std::chrono::nanoseconds>(i->second->acceptedAt.time_since_epoch()).count();}}
 else {std::lock_guard<std::mutex>g(c->*field(Tag<10>{}));const auto&registry=c->*field(Tag<51>{});for(auto id:ids){auto i=registry.find(id);if(i!=registry.end())result[id]=std::chrono::duration_cast<std::chrono::nanoseconds>(i->second->acceptedAt.time_since_epoch()).count();}}
 return result;
}
template<class T>std::map<uint64_t,uint64_t> accepted(SPTAG::SPANN::Index<T>&index,const std::vector<uint64_t>&ids){
 if constexpr(std::is_same_v<T,int8_t>){C8*c;{std::lock_guard<std::mutex>g(index.*field(Tag<21>{}));c=(index.*field(Tag<20>{})).get();}return c?read(c,ids):std::map<uint64_t,uint64_t>{};}
 else{CU*c;{std::lock_guard<std::mutex>g(index.*field(Tag<23>{}));c=(index.*field(Tag<22>{})).get();}return c?read(c,ids):std::map<uint64_t,uint64_t>{};}
}
}
