#pragma once
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <unistd.h>
#include <sys/syscall.h>
// Default-off, rare lifecycle/resize diagnostics. No request-path synchronous log.
namespace pipeann::parallel_audit {
inline void emit(const char*event,uint64_t a=0,uint64_t b=0,uint64_t c=0,
                 uint64_t d=0,uint64_t e=0,uint64_t f=0) {
 const char*enabled=std::getenv("ODIN_PARALLEL_AUDIT");if(!enabled||enabled[0]!='1')return;
 auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
 std::fprintf(stderr,"ODIN_PARALLEL_AUDIT %s %llu %ld %llu %llu %llu %llu %llu %llu\n",event,
  (unsigned long long)ns,(long)::syscall(SYS_gettid),(unsigned long long)a,(unsigned long long)b,
  (unsigned long long)c,(unsigned long long)d,(unsigned long long)e,(unsigned long long)f);
}
}
