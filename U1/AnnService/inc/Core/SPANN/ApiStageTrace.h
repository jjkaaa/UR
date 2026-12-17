#pragma once
#include <atomic>
#include <array>
#include <chrono>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <exception>
#include <cstdint>
#include <fcntl.h>
#include <unistd.h>
#include <sys/syscall.h>
namespace SPTAG::SPANN {
class ApiStageTrace {
public:
 struct E {uint64_t seq,t0,t1,id,parent,request,batch,tid,value;uint32_t code;int32_t status;uint32_t kind,pad;};
 static_assert(sizeof(E)==88,"wire size");
 static uint64_t Now(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
 static bool Enabled(){return on.load(std::memory_order_relaxed);}
 static uint64_t Tid(){thread_local uint64_t t=::syscall(SYS_gettid);return t;}
 static bool Init(const char* path,uint64_t cap=536870912,size_t slots=8192,int testFD=-1,bool holdForTest=false){
  if(Enabled()||slots==0||slots>8192||cap<88)return false;
  fd=testFD>=0?testFD:open(path,O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC|O_NOFOLLOW,0600);if(fd<0)return false;
  limit=cap;capacity=slots;hold=holdForTest;rd=wr=count=bytes=sequence=0;bad=false;closing=false;nextID=0;
  on=true;worker=std::thread([]{Loop();});return true;
 }
 static bool Healthy(){return !bad.load();}
 struct Context {uint64_t old,oldBatch;Context(uint64_t r,uint64_t b=0):old(req),oldBatch(batch){if(Enabled()){req=r;batch=b;}}~Context(){req=old;batch=oldBatch;}};
 struct Span {
  uint64_t id=0,parent=0,begin=0;uint32_t code=0;int32_t status=-1;int exceptions=0;
  Span(uint32_t c):code(c){if(!Enabled())return;exceptions=std::uncaught_exceptions();id=++nextID;parent=span;begin=Now();span=id;Push({0,begin,0,id,parent,req,batch,Tid(),0,c,-1,1,0});}
  void Status(int s){status=s;}
  ~Span(){if(!id)return;auto end=Now();Push({0,begin,end,id,parent,req,batch,Tid(),0,code,std::uncaught_exceptions()>exceptions?-2:status,2,0});span=parent;}
 };
 static void Interval(uint32_t code,uint64_t begin,uint64_t end){if(!Enabled())return;Push({0,begin,end,++nextID,span,req,batch,Tid(),0,code,-1,3,0});}
 static void Value(uint32_t code,uint64_t v,int s=-1){if(!Enabled())return;Push({0,Now(),0,0,span,req,batch,Tid(),v,code,s,4,0});}
 static bool Finish(int status){
  if(!Enabled())return false;Value(219,bad.load()?1:0,status);auto t=Now();Push({0,t,t,0,0,req,batch,Tid(),0,0,status,9,0});
  {std::lock_guard<std::mutex> g(mu);closing=true;}cv.notify_all();worker.join();if(fsync(fd)!=0)Fail();if(close(fd)!=0)Fail();fd=-1;on=false;return !bad.load();
 }
private:
 static void Fail(){if(!bad.exchange(true)){const char m[]="API_TRACE_FAILURE\n"; (void)::write(2,m,sizeof(m)-1);}}
 static void Push(E e){if(!Enabled())return;{std::lock_guard<std::mutex>g(mu);if(bad||closing||count>=capacity){Fail();return;}e.seq=++sequence;ring[wr]=e;wr=(wr+1)%capacity;++count;}cv.notify_one();}
 static void Loop(){std::array<E,256> out;for(;;){size_t n=0;{std::unique_lock<std::mutex>g(mu);cv.wait(g,[]{return closing||(!hold&&count);});if(!count&&closing)break;while(count&&n<out.size()){out[n++]=ring[rd];rd=(rd+1)%capacity;--count;}}size_t len=n*sizeof(E);if(bytes+len>limit){Fail();continue;}size_t p=0;while(p<len){auto k=write(fd,reinterpret_cast<char*>(out.data())+p,len-p);if(k<0&&errno==EINTR)continue;if(k<=0){Fail();break;}p+=k;}bytes+=p;}}
 inline static std::atomic<bool>on{false},bad{false};inline static std::atomic<uint64_t>nextID{0};
 inline static thread_local uint64_t req=0,batch=0,span=0;
 inline static std::array<E,8192>ring{};inline static size_t rd=0,wr=0,count=0,capacity=8192;
 inline static uint64_t sequence=0,bytes=0,limit=0;inline static bool closing=false,hold=false;inline static int fd=-1;
 inline static std::mutex mu;inline static std::condition_variable cv;inline static std::thread worker;
};
}
