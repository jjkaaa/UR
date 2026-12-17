#pragma once
#include <atomic>
#include <cstdint>
#include <cstddef>
extern "C" void split44_event(const char*,std::uint64_t,std::uint64_t,std::uint64_t,long long,long long,long long) __attribute__((weak));
extern "C" void split44_admission(std::uint64_t,bool) __attribute__((weak));
extern "C" void split44_records(const char*,std::uint64_t,long long,const char*,std::size_t,std::size_t,const int*,std::size_t) __attribute__((weak));
extern "C" void split44_query(const char*,std::uint64_t) __attribute__((weak));
namespace Split44 {
inline thread_local std::uint64_t request=0,split=0;
inline std::atomic<std::uint64_t> sequence{0};
inline void event(const char*k,std::uint64_t root=0,long long route=-1,long long n=0,long long aux=0){if(split44_event)split44_event(k,split,request,root,route,n,aux);}
struct Request {std::uint64_t old; explicit Request(std::uint64_t id):old(request){request=id;}~Request(){request=old;}};
struct Scope {std::uint64_t old,id;Scope(std::uint64_t root,long long route,long long n):old(split),id(old?old:++sequence){split=id;event(old?"nested_split_enter":"split_begin",root,route,n);if(!old&&split44_admission)split44_admission(id,true);}~Scope(){if(!old&&split44_admission)split44_admission(id,false);event(old?"nested_split_exit":"split_end");split=old;}};
inline void records(const char*k,long long route,const char*p,std::size_t bytes,std::size_t stride,const int*indices=nullptr,std::size_t count=0){if(split44_records)split44_records(k,split,route,p,bytes,stride,indices,count);}
struct Phase {const char*end;std::uint64_t root;long long route;bool done=false;Phase(const char*b,const char*e,std::uint64_t r,long long p):end(e),root(r),route(p){event(b,r,p);}void Finish(){if(!done){event(end,root,route,0,0);done=true;}}~Phase(){if(!done)event(end,root,route,0,1);}};
struct QueryHeld {std::uint64_t root;explicit QueryHeld(std::uint64_t r):root(r){if(split44_query)split44_query("bound",root);}~QueryHeld(){if(split44_query)split44_query("held_until_before_snapshot_destruction",root);}};
}
