#pragma once
#include "inc/Core/SPANN/Index.h"
#include <functional>
#include <future>
#include <thread>
#include <fstream>
#include <map>
#include <set>
#include <cmath>
using U=std::uint64_t;
using Result=SPTAG::SPANN::UpdateCommitResult;
using Outcome=SPTAG::SPANN::UpdateCommitOutcome;
using Future=std::shared_future<Result>;
inline U nowNs(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
inline void require(bool x,const std::string&s){if(!x)throw std::runtime_error(s);}
inline U hashBytes(const void*p,std::size_t n){U h=1469598103934665603ULL;auto*b=(const unsigned char*)p;for(size_t i=0;i<n;i++){h^=b[i];h*=1099511628211ULL;}return h;}
struct Attempt {U submit=0,start=0,observed=0,batch=0,tx=0,root=0,first=0,last=0,payload=0;int outcome=-1;bool durable=false,published=false;};
struct Logical {U id=0,arrival=0,final=0,nextDue=0,payload=0;bool active=false,terminal=false;std::string status="unsubmitted";std::vector<Attempt>attempts;Future future;Result result;};
struct Batch {U id=0,begin=0,end=0,updates=0,requests=0,routesBefore=0,routesAfter=0,maxUpdates=0,maxRoutes=0,rootUs=0,root=0,first=0,last=0,rootBeginUs=0,rootEndUs=0;int seal=0,outcome=-1,codec=-1,codecCalls=0;};
struct Store {std::mutex mu;std::vector<Logical>logical;std::map<U,Batch>batches;std::atomic<bool>hookError{false};void init(size_t n){logical.resize(n);for(size_t i=0;i<n;i++)logical[i].id=i+1;}};
struct Policy {unsigned maxAttempts=4;U backoffBase=1000000,backoffCap=8000000,requestDeadline=5000000000ULL,runDeadline=30000000000ULL;};
inline bool mayRetry(const Result&r){return !r.durable&&!r.published&&(r.outcome==Outcome::PendingRetryable||r.outcome==Outcome::AbortedRetryable||r.outcome==Outcome::QueueFull);}
class Engine {
 Store&store;Policy policy;
public:
 U begin=0,admissionEnd=0,end=0,completed=0,attemptCount=0,logicalStarted=0,succeeded=0;size_t maxOpen=0;bool failed=false;size_t next=0;
 explicit Engine(Store&s,Policy p={}):store(s),policy(p){}
 void run(size_t window,const std::function<Future(U)>&submit,const std::function<U(U)>&payload,const std::function<void()>&progress={},const std::function<void(Logical&)>&observe={}){
  require(window>0,"nonzero window");begin=nowNs();size_t finished=0,lastProgress=0;bool failureClosed=false;std::set<size_t>open;
  auto send=[&](Logical&r){U h=payload(r.id),t=nowNs();{std::lock_guard<std::mutex>g(store.mu);require(!r.active,"overlapping attempts");if(r.attempts.empty()){r.arrival=t;r.payload=h;logicalStarted++;}require(h==r.payload,"retry input changed");r.attempts.push_back({});attemptCount++;auto&a=r.attempts.back();a.submit=t;a.payload=h;r.status="inflight";}try{r.future=submit(r.id);}catch(...){std::promise<Result>p;Result v;v.requestID=r.id;v.outcome=Outcome::Failed;p.set_value(v);r.future=p.get_future().share();}r.active=true;};
  while(finished<store.logical.size()){
   std::vector<size_t>turn(open.begin(),open.end());
   for(size_t i:turn){auto&r=store.logical[i];if(!r.active)continue;
    if(r.future.wait_for(std::chrono::nanoseconds(0))!=std::future_status::ready){if(nowNs()-r.arrival>=policy.requestDeadline){failed=true;r.status="deadline_inflight";}continue;}
    Result v;try{v=r.future.get();}catch(...){v.outcome=Outcome::Failed;v.requestID=r.id;}require(v.requestID==r.id,"response logical identity");U t=nowNs();
    {std::lock_guard<std::mutex>g(store.mu);auto&a=r.attempts.back();a.observed=t;a.outcome=int(v.outcome);a.durable=v.durable;a.published=v.published;a.tx=v.transactionID;a.root=v.rootVersion;a.first=v.firstVID;a.last=v.lastVID;if(!a.batch)a.batch=v.batchID;r.active=false;r.result=v;
     if(v.outcome==Outcome::DurableSuccess&&v.durable&&v.published){r.status=t-r.arrival>policy.requestDeadline?"success_late":"success";r.terminal=true;r.final=t;finished++;succeeded++;if(t-r.arrival>policy.requestDeadline)failed=true;}
     else{U gap=std::min(policy.backoffCap,policy.backoffBase*(U(1)<<(std::min<size_t>(r.attempts.size()-1,20))));if(!failed&&mayRetry(v)&&r.attempts.size()<policy.maxAttempts&&t-r.arrival+gap<policy.requestDeadline){r.status="retry_wait";r.nextDue=t+gap;}
      else{r.status=mayRetry(v)?(r.attempts.size()>=policy.maxAttempts?"retry_exhausted":"deadline_exhausted"):(v.outcome==Outcome::CommitUnknown||v.durable||v.published?"requires_recovery":"failed");r.terminal=true;r.final=t;failed=true;finished++;}}
    }
    if(observe)observe(r);if(r.terminal)open.erase(i);
   }
   if(failed&&!failureClosed){failureClosed=true;for(size_t i=next;i<store.logical.size();i++){auto&r=store.logical[i];r.status="not_admitted";r.terminal=true;r.final=nowNs();finished++;}next=store.logical.size();for(auto it=open.begin();it!=open.end();){auto&r=store.logical[*it];if(!r.active){r.status="cancelled_after_failure";r.terminal=true;r.final=nowNs();finished++;it=open.erase(it);}else ++it;}}
   if(nowNs()-begin>=policy.runDeadline){failed=true;for(size_t i:open){auto&r=store.logical[i];r.status=r.active?"incomplete_inflight":"not_admitted";r.final=nowNs();r.terminal=true;finished++;}for(size_t i=next;i<store.logical.size();i++){auto&r=store.logical[i];r.status="not_admitted";r.final=nowNs();r.terminal=true;finished++;}break;}
   if(!failed){for(size_t i:open){auto&r=store.logical[i];if(!r.active&&nowNs()>=r.nextDue)send(r);}while(next<store.logical.size()&&open.size()<window){size_t i=next++;send(store.logical[i]);open.insert(i);}maxOpen=std::max(maxOpen,open.size());if(next==store.logical.size()&&!admissionEnd)admissionEnd=nowNs();}
   completed=finished;if(progress&&finished>=lastProgress+8){progress();lastProgress=finished;}if(finished<store.logical.size())std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  completed=finished;end=nowNs();if(!admissionEnd)admissionEnd=end;if(progress)progress();
 }

};
inline void writeRequests(Store&s,const std::string&out){std::lock_guard<std::mutex>g(s.mu);std::ofstream r(out+"/requests.tsv"),a(out+"/attempts.tsv"),b(out+"/batches.tsv");r<<"request\tupdates\tstatus\tfirst_call_ns\tfinal_observed_ns\tattempts\tretries\toutcome\tdurable\tpublished\tvid\troot\tpayload_fnv\n";a<<"request\tattempt\tsubmit_ns\tbatch_start_ns\tobserved_ns\tbatch\ttransaction\troot\tfirstVID\tlastVID\toutcome\tdurable\tpublished\tpayload_fnv\n";b<<"batch\tstart_ns\tend_ns\tupdates\trequests\troutes_before\troutes_after\tmax_updates\tmax_routes\tseal\toutcome\tcodec\tcodec_calls\troot_commit_us\troot\tfirstVID\tlastVID\troot_begin_us\troot_end_us\n";for(auto&x:s.logical){r<<x.id<<"\t1\t"<<x.status<<'\t'<<x.arrival<<'\t'<<x.final<<'\t'<<x.attempts.size()<<'\t'<<(x.attempts.empty()?0:x.attempts.size()-1)<<'\t'<<(x.attempts.empty()||x.status=="incomplete_inflight"?-1:int(x.result.outcome))<<'\t'<<x.result.durable<<'\t'<<x.result.published<<'\t'<<x.result.firstVID<<'\t'<<x.result.rootVersion<<'\t'<<x.payload<<'\n';for(size_t k=0;k<x.attempts.size();k++){auto&t=x.attempts[k];a<<x.id<<'\t'<<k+1<<'\t'<<t.submit<<'\t'<<t.start<<'\t'<<t.observed<<'\t'<<t.batch<<'\t'<<t.tx<<'\t'<<t.root<<'\t'<<t.first<<'\t'<<t.last<<'\t'<<t.outcome<<'\t'<<t.durable<<'\t'<<t.published<<'\t'<<t.payload<<'\n';}}for(auto&v:s.batches){auto&t=v.second;b<<t.id<<'\t'<<t.begin<<'\t'<<t.end<<'\t'<<t.updates<<'\t'<<t.requests<<'\t'<<t.routesBefore<<'\t'<<t.routesAfter<<'\t'<<t.maxUpdates<<'\t'<<t.maxRoutes<<'\t'<<t.seal<<'\t'<<t.outcome<<'\t'<<t.codec<<'\t'<<t.codecCalls<<'\t'<<t.rootUs<<'\t'<<t.root<<'\t'<<t.first<<'\t'<<t.last<<'\t'<<t.rootBeginUs<<'\t'<<t.rootEndUs<<'\n';}require(r&&a&&b,"request outputs");}
