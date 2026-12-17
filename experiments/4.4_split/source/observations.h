#pragma once
#include "inc/Core/SPANN/Split44Observe.h"
#include <atomic>
#include <chrono>
#include <vector>
#include <string>
#include <array>
#include <map>
#include <mutex>
#include <fstream>
#include <stdexcept>
#include <shared_mutex>
#include <memory>
#include <algorithm>
#include <cstring>
#include <cmath>
#include <sys/syscall.h>
#include <unistd.h>
#include <fcntl.h>
using U=std::uint64_t;
inline U ns(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
inline void need(bool b,const std::string&m){if(!b)throw std::runtime_error(m);}
struct E {std::string kind;U t,sid,request,root;long long route,n,aux;int pid,tid;};
struct Blob {std::string kind;U sid;long long route;std::string bytes;};
struct Slot {std::vector<E> events;std::vector<Blob> blobs;size_t blob_bytes=0;};
inline std::array<Slot,32> slots;inline std::atomic<unsigned> slot_next{0};inline std::atomic<U> generated{0},recorded{0},dropped{0};inline std::atomic<bool> fatal{false},collecting{false},closed{false};
extern "C" void smallcp_observe_error(){fatal.store(true,std::memory_order_relaxed);}
inline std::shared_mutex admission_gate;inline bool pause_mode=false;inline std::atomic<U> last_split_end{0};
inline Slot* slot(){static thread_local int id=-1;if(id<0){auto n=slot_next.fetch_add(1);if(n>=slots.size()){fatal=true;return nullptr;}id=int(n);slots[id].events.reserve(65536);slots[id].blobs.reserve(256);}return &slots[id];}
extern "C" void split44_event(const char*k,U sid,U req,U root,long long route,long long n,long long aux){
 if(!collecting)return;generated++;try{auto*s=slot();if(!s||s->events.size()>=65536){dropped++;fatal=true;return;}s->events.push_back({k,ns(),sid,req,root,route,n,aux,int(getpid()),int(syscall(SYS_gettid))});recorded++;if(std::string(k)=="split_end")last_split_end=s->events.back().t;}catch(...){dropped++;fatal=true;}}
extern "C" void split44_records(const char*k,U sid,long long route,const char*p,size_t bytes,size_t stride,const int*idx,size_t count){
 if(!collecting)return;try{auto*s=slot();size_t length=idx?stride*count:bytes;if(!s||!stride||bytes%stride||s->blob_bytes+length>32*1024*1024){fatal=true;dropped++;return;}std::string b;if(idx){b.reserve(length);for(size_t i=0;i<count;i++){if(idx[i]<0||size_t(idx[i])*stride+stride>bytes){fatal=true;return;}b.append(p+size_t(idx[i])*stride,stride);}}else b.assign(p,bytes);s->blob_bytes+=b.size();s->blobs.push_back({k,sid,route,std::move(b)});}catch(...){fatal=true;dropped++;}}
extern "C" void split44_admission(U sid,bool enter){
 static thread_local std::unique_ptr<std::unique_lock<std::shared_mutex>> guard;
 if(!collecting||!pause_mode)return;
 if(enter){closed=true;Split44::event("admission_close_before_lock");guard=std::make_unique<std::unique_lock<std::shared_mutex>>(admission_gate);Split44::event("admission_exclusive_acquired");}
 else{Split44::event("admission_resume_before_unlock");closed=false;guard.reset();Split44::event("admission_resume_after_unlock");}}
struct Q {U a=0,pass=0,native=0,e=0,root=0,bound=0,held=0,operation=0;int pid=0,tid=0,thread=0,id=0,code=0,returned=0;bool waited=false;};
inline thread_local Q* current_query=nullptr;
extern "C" void split44_query(const char*k,U root){if(!current_query)return;if(std::strcmp(k,"bound")==0){current_query->root=root;current_query->bound=ns();}else current_query->held=ns();}
struct FileCount {std::string path;size_t bytes;};inline std::vector<FileCount> file_counts;
inline void write_new(const std::string&p,const std::string&b){int fd=::open(p.c_str(),O_WRONLY|O_CREAT|O_EXCL,0664);need(fd>=0,"exclusive output open: "+p);size_t written=0;try{while(written<b.size()){auto n=::write(fd,b.data()+written,b.size()-written);need(n>0,"log write: "+p);written+=n;}int rc=::close(fd);fd=-1;need(rc==0,"log close: "+p);}catch(...){if(fd>=0)::close(fd);throw;}file_counts.push_back({p,b.size()});}
inline std::string flush_observations(const std::string&out){
 std::vector<E> all;std::map<U,std::vector<std::string>>parents,children;std::string binary,blobcsv="kind,split_id,route,offset,bytes\n";
 for(auto&s:slots){all.insert(all.end(),s.events.begin(),s.events.end());for(auto&b:s.blobs){blobcsv+=b.kind+","+std::to_string(b.sid)+","+std::to_string(b.route)+","+std::to_string(binary.size())+","+std::to_string(b.bytes.size())+"\n";binary+=b.bytes;need(b.bytes.size()%105==0,"record stride");auto&v=b.kind=="parent_live"?parents[b.sid]:children[b.sid];for(size_t i=0;i<b.bytes.size();i+=105)v.push_back(b.bytes.substr(i,105));}}
 std::sort(all.begin(),all.end(),[](auto&a,auto&b){return a.t<b.t;});std::string csv="event,time_ns,pid,tid,request_id,split_id,root,route,n,aux\n";
 std::map<U,int>begins,ends;for(auto&e:all){csv+=e.kind+","+std::to_string(e.t)+","+std::to_string(e.pid)+","+std::to_string(e.tid)+","+std::to_string(e.request)+","+std::to_string(e.sid)+","+std::to_string(e.root)+","+std::to_string(e.route)+","+std::to_string(e.n)+","+std::to_string(e.aux)+"\n";if(e.kind=="split_begin")begins[e.sid]++;if(e.kind=="split_end")ends[e.sid]++;}
 write_new(out+"/events.csv",csv);write_new(out+"/split-records.bin",binary);write_new(out+"/split-records.csv",blobcsv);
 std::string coverage="split_id,parent_records,child_records,exact_record_multiset_match\n";
 for(auto&kv:parents){auto a=kv.second,b=children[kv.first];std::sort(a.begin(),a.end());std::sort(b.begin(),b.end());coverage+=std::to_string(kv.first)+","+std::to_string(a.size())+","+std::to_string(b.size())+","+(a==b?"1":"0")+"\n";}
 write_new(out+"/split-coverage.csv",coverage);
 need(!fatal&&dropped==0&&generated==recorded,"bounded observation log loss");need(begins==ends,"split begin/end pairing");for(auto&kv:begins){need(kv.second==1,"nested split counted twice");need(parents.count(kv.first)&&children.count(kv.first),"missing split record coverage");auto a=parents[kv.first],b=children[kv.first];std::sort(a.begin(),a.end());std::sort(b.begin(),b.end());need(a==b,"split parent/child bytes");}
 return std::to_string(begins.size());
}
inline void close_counts(const std::string&out){std::string t="path,start_bytes,end_bytes,written_bytes,generated_bytes,errors,dropped,unwritten\n";for(auto&f:file_counts)t+=f.path+",0,"+std::to_string(f.bytes)+","+std::to_string(f.bytes)+","+std::to_string(f.bytes)+",0,0,0\n";write_new(out+"/logging-statistics.csv",t);}
