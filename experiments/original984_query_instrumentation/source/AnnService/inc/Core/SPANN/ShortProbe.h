#pragma once
#include "ApiStageTrace.h"
#include <atomic>
namespace SPTAG::SPANN::ShortProbe {
inline std::atomic<bool> on{false};
inline bool enabled(){return on.load(std::memory_order_relaxed)&&ApiStageTrace::Enabled();}
inline void owner(unsigned code,const void*ptr,uint64_t root,long count){if(enabled()){ApiStageTrace::Value(code,root);ApiStageTrace::Value(code+1,reinterpret_cast<uintptr_t>(ptr));ApiStageTrace::Value(code+2,count);}}
struct Interval {unsigned code;uint64_t start;explicit Interval(unsigned c):code(c),start(enabled()?ApiStageTrace::Now():0){}~Interval(){if(start)ApiStageTrace::Interval(code,start,ApiStageTrace::Now());}};
struct Tail {uint64_t start=0;~Tail(){if(start)ApiStageTrace::Interval(311,start,ApiStageTrace::Now());}};
struct Release {unsigned code;uint64_t begin=0;explicit Release(unsigned c):code(c){}~Release(){if(begin)ApiStageTrace::Interval(code,begin,ApiStageTrace::Now());}};
struct Death {uint64_t begin=0,root=0,ptr=0;~Death(){if(begin){ApiStageTrace::Value(356,root);ApiStageTrace::Value(357,ptr);ApiStageTrace::Interval(355,begin,ApiStageTrace::Now());}}};
}
