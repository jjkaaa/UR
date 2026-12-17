#include "buffered-log.h"
#include "retry-engine.h"
#include <iostream>
#include <filesystem>
extern "C" void smallcp_observe_read(const char*,uint64_t,uint64_t,const uint64_t*,const uint64_t*){}
int main(int argc,char**argv){try{
 require(argc==3,"B output");U b=std::stoull(argv[1]);require(b==128||b==256||b==512||b==1024,"B");
 U issued=0,completed=0,peak=0,batches=0,tail=0;
 for(U base=0;base<100000;base+=10000){Store s;s.init(10000,base);Policy p;p.maxAttempts=1;Engine e(s,p);
 std::vector<std::pair<U,std::shared_ptr<std::promise<Result>>>> pending;
 auto flush=[&](){if(pending.empty())return;batches++;tail=pending.size();for(auto&v:pending){Result r;r.requestID=v.first;r.outcome=Outcome::DurableSuccess;r.durable=r.published=true;v.second->set_value(r);}pending.clear();};
 e.run(2048,[&](U id){require(id==++issued,"unique ordered schedule");auto p=std::make_shared<std::promise<Result>>();auto f=p->get_future().share();pending.emplace_back(id,p);if(pending.size()==b||id==base+10000)flush();return f;},[](U id){return id;});
 require(!e.failed&&e.succeeded==10000&&pending.empty()&&e.maxOpen<=2048,"drain/count/inflight");completed+=e.succeeded;peak=std::max<U>(peak,e.maxOpen);
 for(auto&r:s.logical)require(r.terminal&&!r.active&&r.attempts.size()==1&&r.status=="success","single terminal");
 }
 require(issued==100000&&completed==100000&&tail==10000%b,"tail preserved");
 {Store s;s.init(5000);Policy p;p.maxAttempts=1;Engine e(s,p);U calls=0;
 e.run(2048,[&](U id){calls++;Result r;r.requestID=id;r.outcome=id==1?Outcome::Failed:Outcome::DurableSuccess;r.durable=r.published=id!=1;std::promise<Result>v;v.set_value(r);return v.get_future().share();},[](U id){return id;});
 require(e.failed&&calls==2048&&e.succeeded==2047,"failure blocks refill and drains accepted");for(auto&r:s.logical)require(r.terminal&&!r.active,"failure pending zero");}
 buffered20m::File f(argv[2]);f<<"{\"PASS\":true,\"index_calls\":0,\"B\":"<<b<<",\"issued\":"<<issued<<",\"completed\":"<<completed<<",\"peak\":"<<peak<<",\"batches\":"<<batches<<",\"tail\":"<<tail<<"}\n";f.close();buffered20m::finish(std::filesystem::path(argv[2]).parent_path().string());
 return 0;
 }catch(std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
