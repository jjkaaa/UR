#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <string>
#include <algorithm>
namespace fifo958 {
using U=uint64_t;
inline U now(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
inline void need(bool b,const std::string&s){if(!b)throw std::runtime_error(s);}
struct Request {U id=0,tag=0,arrival=0,enqueued=0,begin=0,returned=0,observed=0;int code=-999;std::string error,status="pending";};
struct Sample {U time=0,client_inflight=0,adapter_waiting=0,adapter_active=0,completed_unobserved=0;std::string event;};
struct Summary {U requested=0,admitted=0,success=0,failed=0,cancelled=0,not_admitted=0,late=0,over5s=0,max_latency=0,max_open=0,max_queued=0,backpressure_waits=0,begin=0,end=0;bool stopped=false;};
struct Config {U window=256,queue_capacity=256,request_deadline_ns=30000000000ULL,run_limit_ns=43200000000000ULL;};
// Input ownership is outside the scheduler: the caller keeps all payloads until native close.
// Exactly one consumer calls the native API; no cancellation of an API already in progress.
inline Summary run(U count,const Config&cfg,const std::function<U(U)>&tag,
 const std::function<int(const Request&)>&native,const std::function<void(const Request&)>&record,
 const std::function<void(const Sample&)>&sample={},const std::function<void(const std::string&)>&test_event={}){
 need(count&&cfg.window&&cfg.queue_capacity,"nonzero bounded contract");
 struct Shared {std::mutex mu;std::condition_variable cv;std::deque<std::shared_ptr<Request>>q,done;std::shared_ptr<Request>active;bool end=false;}s;
 Summary z;z.requested=count;z.begin=now();U open=0,next=1;std::deque<std::shared_ptr<Request>>order;std::shared_ptr<Request>pending;std::exception_ptr observerError;
 auto emit=[&](const char*event){if(sample){std::lock_guard<std::mutex>g(s.mu);sample({now(),open,U(s.q.size()),s.active?1u:0u,U(s.done.size()),event});}};
 std::thread worker([&]{for(;;){std::shared_ptr<Request>r;{std::unique_lock<std::mutex>g(s.mu);s.cv.wait(g,[&]{return s.end||!s.q.empty();});if(s.q.empty()){if(s.end)break;else continue;}r=s.q.front();s.q.pop_front();s.active=r;r->begin=now();s.cv.notify_all();}
  try{r->code=native(*r);if(r->code)r->error="native nonzero";}catch(const std::exception&e){r->code=-1000;r->error=e.what();}catch(...){r->code=-1001;r->error="unknown native exception";}r->returned=now();
  {std::lock_guard<std::mutex>g(s.mu);s.active.reset();s.done.push_back(r);s.cv.notify_all();}
 }});
 auto stop=[&]{if(z.stopped)return;z.stopped=true;if(test_event)test_event("stop_admission");std::deque<std::shared_ptr<Request>>cancel;
  {std::lock_guard<std::mutex>g(s.mu);cancel.swap(s.q);s.cv.notify_all();}
  if(pending){cancel.push_back(pending);pending.reset();}
  for(auto&r:cancel){r->status="cancelled_unexecuted";r->observed=now();z.cancelled++;open--;try{record(*r);}catch(...){observerError=std::current_exception();}}
  // Future ungenerated requests have no invented arrival timestamp.
  z.not_admitted=count-(next-1);emit("stop_admission");
 };
 try{
  for(;;){
   std::deque<std::shared_ptr<Request>>ready;
   {std::lock_guard<std::mutex>g(s.mu);ready.swap(s.done);}
   for(auto&r:ready){r->observed=now();open--;U latency=r->observed-r->arrival;z.max_latency=std::max(z.max_latency,latency);if(latency>5000000000ULL)z.over5s++;
    if(r->code==0){z.success++;r->status=latency>cfg.request_deadline_ns?"success_late":"success";if(latency>cfg.request_deadline_ns){z.late++;stop();}}
    else{z.failed++;r->status="failed";stop();}record(*r);emit("observed_native_return");
   }
   // order contains only bounded active/completed requests; pop observed/cancelled entries.
   while(!order.empty()&&(order.front()->observed||order.front()->status=="cancelled_unexecuted"))order.pop_front();
   U t=now();if(!z.stopped&&((!order.empty()&&t-order.front()->arrival>=cfg.request_deadline_ns)||t-z.begin>=cfg.run_limit_ns))stop();
   if(!z.stopped){
    while(next<=count&&open<cfg.window){
     if(!pending){pending=std::make_shared<Request>();pending->id=next++;pending->tag=tag(pending->id);pending->arrival=now();order.push_back(pending);open++;z.admitted++;z.max_open=std::max(z.max_open,open);}
     bool queued=false;{std::lock_guard<std::mutex>g(s.mu);if(s.q.size()<cfg.queue_capacity){pending->enqueued=now();s.q.push_back(pending);z.max_queued=std::max(z.max_queued,U(s.q.size()));queued=true;s.cv.notify_all();}}
     if(!queued){z.backpressure_waits++;if(test_event)test_event("queue_full");break;}
     pending.reset();emit("enqueue");
    }
    // If the window is full with one pending enqueue, reattempt once queue space becomes available.
    if(pending){bool queued=false;{std::lock_guard<std::mutex>g(s.mu);if(s.q.size()<cfg.queue_capacity){pending->enqueued=now();s.q.push_back(pending);z.max_queued=std::max(z.max_queued,U(s.q.size()));queued=true;s.cv.notify_all();}}if(queued){pending.reset();emit("enqueue_after_backpressure");}}
   }
   if(!open&&(z.stopped||next>count))break;
   std::unique_lock<std::mutex>g(s.mu);auto wake=std::chrono::steady_clock::time_point(std::chrono::nanoseconds(z.begin+cfg.run_limit_ns));if(!order.empty()&&!z.stopped)wake=std::min(wake,std::chrono::steady_clock::time_point(std::chrono::nanoseconds(order.front()->arrival+cfg.request_deadline_ns)));
   // Event driven: no scan of all logical requests, no zero-time future polling.
   if(z.stopped)s.cv.wait(g,[&]{return !s.done.empty();});else s.cv.wait_until(g,wake,[&]{return !s.done.empty()||(pending&&s.q.size()<cfg.queue_capacity);});
  }
 }catch(...){observerError=std::current_exception();stop();}
 // An observer failure still must not destroy buffers/index while native insert is running.
 {std::lock_guard<std::mutex>g(s.mu);s.end=true;s.cv.notify_all();}worker.join();
 if(observerError)std::rethrow_exception(observerError);
 z.end=now();need(z.success+z.failed+z.cancelled+z.not_admitted==count,"request accounting");need(z.max_open<=cfg.window&&z.max_queued<=cfg.queue_capacity,"bounded queues");return z;
}
}
