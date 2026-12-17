#pragma once
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <chrono>
#include <array>
#include <unistd.h>
#include <sys/syscall.h>
namespace pipeann::cache_audit {
enum Counter { BEGIN, HIT, INSTALL, WRITE, REFRESH, INCARNATION, RETRY, ABORT, INVALIDATE, DEREF, NCOUNTERS };
struct Event {uint64_t ns,seq,kind,key,before,after,old_state,new_state;};
struct Log {
 const char*dir=std::getenv("ODIN_CACHE_AUDIT_DIR");uint64_t tid=::syscall(SYS_gettid);
 uint64_t counts[NCOUNTERS]{},attempted=0,retained=0,written=0,dropped=0,errors=0,first_drop_ns=0,limit=16384;
 std::array<Event,256> pending{};size_t used=0;FILE*fp=nullptr;bool closed=false;
 Log(){if(dir){if(auto x=std::getenv("ODIN_CACHE_LOG_LIMIT"))limit=std::strtoull(x,nullptr,10);char path[4096];std::snprintf(path,sizeof(path),"%s/t%llu.bin",dir,(unsigned long long)tid);fp=std::fopen(path,"wbx");if(!fp)++errors;}}
 static uint64_t now(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
 void flush(){if(!used)return;size_t n=fp?std::fwrite(pending.data(),sizeof(Event),used,fp):0;written+=n;if(n!=used)++errors;used=0;}
 void count(Counter c){if(dir&&!closed)++counts[c];}
 void event(Counter c,uint64_t key,uint64_t before,uint64_t after,const void*old,const void*current){
  if(!dir||closed)return;++attempted;auto stamp=now();if(retained>=limit){++dropped;if(!first_drop_ns)first_drop_ns=stamp;return;}
  pending[used++]={stamp,attempted,(uint64_t)c,key,before,after,(uint64_t)old,(uint64_t)current};++retained;if(used==pending.size())flush();
 }
 void close(){if(closed)return;closed=true;if(!dir)return;flush();if(fp&&std::fclose(fp))++errors;fp=nullptr;
  char path[4096],tmp[4096];std::snprintf(path,sizeof(path),"%s/t%llu.stats",dir,(unsigned long long)tid);std::snprintf(tmp,sizeof(tmp),"%s.tmp",path);
  FILE*s=std::fopen(tmp,"wx");if(!s)return;
  std::fprintf(s,"finalized=1\ntid=%llu\nattempted=%llu\nretained=%llu\nwritten=%llu\ndropped=%llu\nio_errors=%llu\nfirst_drop_ns=%llu\nlimit=%llu\nevent_size=64\nnormal_operations_are_aggregates=1\n",(unsigned long long)tid,(unsigned long long)attempted,(unsigned long long)retained,(unsigned long long)written,(unsigned long long)dropped,(unsigned long long)errors,(unsigned long long)first_drop_ns,(unsigned long long)limit);
  for(unsigned i=0;i<NCOUNTERS;i++)std::fprintf(s,"counter_%u=%llu\n",i,(unsigned long long)counts[i]);
  if(std::fclose(s)==0)std::rename(tmp,path);
 }
 ~Log(){close();}
};
inline thread_local Log log;
inline void count(Counter c){log.count(c);}
inline void event(Counter c,uint64_t k,uint64_t b,uint64_t a,const void*o,const void*n){log.event(c,k,b,a,o,n);}
inline void finish_thread(){log.close();}
}
