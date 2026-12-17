// Test adapter only. Frozen production headers, archive and original ELF are not edited.
#include "/home/hadoop/SPANN-source-pristine-u1/u1_retryable_admission_fix921_20261118/source/SPFreshTest.audit.cpp"
#include <fcntl.h>
#include <sys/syscall.h>
#include <unistd.h>
namespace Retry921 {
using Index = SPTAG::SPANN::Index<int8_t>;
std::mutex mutex; std::condition_variable cv;
std::mutex barrierMutex; bool u0=false, goU=false, c2=false, goC2=false, uDone=false;
bool reached=false, released=false; unsigned sequence=0;
std::atomic<unsigned> executorEnter{0},executorExit{0};
std::atomic<bool> armed{false}; std::atomic<uint64_t> compactionRoot{0};
Index* subject=nullptr; int route=-1; int64_t compactedBase=-1;
bool enabled(){auto s=getenv("U1_RETRY921_ENABLE");return s && std::string(s)=="1";}
bool pauseEnabled(){auto s=getenv("U1_RETRY921_C1_PAUSE");return s && std::string(s)=="1";}
void writeAll(int fd,const char* p,size_t n){while(n){auto k=write(fd,p,n);if(k<0&&errno==EINTR)continue;if(k<=0)throw std::runtime_error("adapter receipt write failed");p+=k;n-=k;}}
void durable(const std::string& name,const std::string& value){int fd=open(name.c_str(),O_CREAT|O_TRUNC|O_WRONLY|O_CLOEXEC,0600);if(fd<0)throw std::runtime_error("adapter receipt open failed");try{writeAll(fd,value.data(),value.size());if(fsync(fd))throw std::runtime_error("receipt fsync");}catch(...){close(fd);throw;}if(close(fd))throw std::runtime_error("receipt close");}
void event(const std::string& text){if(!enabled())return;std::lock_guard<std::mutex> g(mutex);auto now=std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();std::string s=std::to_string(++sequence)+"\t"+std::to_string(now)+"\t"+std::to_string(syscall(SYS_gettid))+"\t"+text+"\n";int fd=open("events.tsv",O_CREAT|O_APPEND|O_WRONLY|O_CLOEXEC,0600);if(fd<0)throw std::runtime_error("event open");try{writeAll(fd,s.data(),s.size());if(fsync(fd))throw std::runtime_error("event fsync");}catch(...){close(fd);throw;}if(close(fd))throw std::runtime_error("event close");}
uint64_t nowNs(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
void observe(const std::string& point,const std::string& extra=""){
 if(!enabled())return;
 const auto begin=nowNs();const int state=subject?int(subject->GetQueryRootCommitState()):-1;const auto end=nowNs();
 event("STATE point="+point+" sample_begin_ns="+std::to_string(begin)+" sample_end_ns="+std::to_string(end)+" commit_state="+std::to_string(state)+" healthy="+std::to_string(state==0)+" executor_enter="+std::to_string(executorEnter.load())+" executor_exit="+std::to_string(executorExit.load())+" "+extra);
}
void completeResult(const SPTAG::SPANN::UpdateCommitResult& r,uint64_t observed){
 observe("U_COMPLETE","future_observed_ns="+std::to_string(observed)+" requestID="+std::to_string(r.requestID)+" outcome="+std::to_string(int(r.outcome))+" rootVersion="+std::to_string(r.rootVersion)+" batchID="+std::to_string(r.batchID)+" transactionID="+std::to_string(r.transactionID)+" firstVID="+std::to_string(r.firstVID)+" lastVID="+std::to_string(r.lastVID)+" durable="+std::to_string(r.durable)+" published="+std::to_string(r.published)+" sealReason="+std::to_string(int(r.sealReason)));
}
struct UnusedOldJoinOnExit {std::thread& c;std::thread& u;~UnusedOldJoinOnExit(){{std::lock_guard<std::mutex>g(mutex);released=true;}cv.notify_all();if(c.joinable())c.join();if(u.joinable())u.join();}};
std::vector<int8_t> targetVector;
std::vector<int8_t> vector(){if(!targetVector.empty())return targetVector;std::vector<int8_t> v(100);for(int i=0;i<100;i++)v[i]=int8_t((i*17+41)%251-125);return v;}
void clone(){SPFreshTest::PrepareBlockDeltaClone("official_p0_index","case",true,1073741824);auto path=std::filesystem::absolute("case");SPFreshTest::SetIniKeyValue(path/"indexloader.ini","IndexDirectory",path.string());SPFreshTest::SetIniKeyValue(path/"indexloader.ini","PersistentBufferPath",path.string());}
SPTAG::SPANN::UpdateCommitResult append(uint64_t id){auto v=vector();return subject->SubmitIndexSPFresh(id,v.data(),1,100).get();}
void open(){std::shared_ptr<SPTAG::VectorIndex> ignored;} // No implicit Load here.
int chooseRoute(){auto routes=subject->GetBlockDeltaRoutesWithDeltaForTesting();for(int r:routes){std::vector<SPTAG::SizeType> ids;std::shared_ptr<SPTAG::VectorSet> vs;if(subject->GetPostingDebug(r,ids,vs)!=SPTAG::ErrorCode::Success)continue;if(std::find(ids.begin(),ids.end(),10000)!=ids.end())return r;}throw std::runtime_error("seed route not found");}
std::string posting(){std::vector<SPTAG::SizeType> ids;std::shared_ptr<SPTAG::VectorSet> vs;if(subject->GetPostingDebug(route,ids,vs)!=SPTAG::ErrorCode::Success)throw std::runtime_error("posting read failed");std::string result;for(size_t i=0;i<ids.size();i++){int32_t id=ids[i];result.append(reinterpret_cast<char*>(&id),4);result.append(reinterpret_cast<const char*>(vs->GetVector(i)),100);}return result;}
// Quiescent physical base check: use physical slot from root metadata, never logical route as slot.
// Newly appended records can reside in block_delta; that authenticated artifact is checked separately.
bool physicalBaseContains(int vid){
 auto slot=subject->GetQueryRootPostingMetadata().at(route).physicalBaseKey;
 std::ifstream f("case/ssdmapping",std::ios::binary);int32_t rows=0,cols=0;
 f.read((char*)&rows,4);f.read((char*)&cols,4);
 if(!f||slot<0||slot>=rows||cols<=1||cols>65536)throw std::runtime_error("physical mapping header/slot");
 f.seekg(8+int64_t(slot)*cols*8);int64_t bytes=0;f.read((char*)&bytes,8);
 if(!f||bytes<0||bytes>64*1024*1024||bytes%105)throw std::runtime_error("physical base size");
 int fd=::open("case/ssdmapping_postings",O_RDONLY|O_CLOEXEC);if(fd<0)throw std::runtime_error("physical file open");
 std::string data;data.reserve(bytes);while(data.size()<size_t(bytes)){int64_t page=-1;f.read((char*)&page,8);if(!f||page<0){::close(fd);throw std::runtime_error("physical page");}char buf[4096];size_t n=std::min<size_t>(4096,bytes-data.size());if(pread(fd,buf,n,page*4096)!=ssize_t(n)){::close(fd);throw std::runtime_error("physical pread");}data.append(buf,n);}::close(fd);
 auto v=vector();bool hit=false;for(size_t i=0;i<data.size();i+=105){int32_t found;memcpy(&found,data.data()+i,4);if(found==vid&&!memcmp(data.data()+i+5,v.data(),100))hit=true;}
 event("PHYSICAL_BASE root="+std::to_string(subject->GetQueryRootTopologyVersion())+" route="+std::to_string(route)+" slot="+std::to_string(slot)+" bytes="+std::to_string(bytes)+" vid="+std::to_string(vid)+" found="+std::to_string(hit));return hit;
}
bool queryContains(int vid){auto v=vector();SPTAG::QueryResult q(v.data(),10,false);SPTAG::SPANN::SearchStats stats;auto rc=subject->SearchIndexWithStats(q,&stats);bool hit=false;for(int i=0;i<q.GetResultNum();i++)if(q.GetResult(i)->VID==vid && q.GetResult(i)->Dist==0)hit=true;event("QUERY rc="+std::to_string(int(rc))+" root="+std::to_string(stats.m_queryRootTopologyVersion)+" vid="+std::to_string(vid)+" found="+std::to_string(hit));return rc==SPTAG::ErrorCode::Success&&hit;}
uint64_t u64(const std::string&s,size_t& p,size_t n){if(p+n>s.size())throw std::runtime_error("truncated staged mapping");uint64_t x=0;for(size_t i=0;i<n;i++)x|=uint64_t(uint8_t(s[p++]))<<(8*i);return x;}
struct Staged {int key;uint64_t size;std::vector<uint64_t> pages;};
std::vector<Staged> staged(uint64_t tx){std::ifstream f("case/.split_staging/"+std::to_string(tx)+".mapping",std::ios::binary);std::string s((std::istreambuf_iterator<char>(f)),{});if(s.size()<28 || s.substr(0,4)!="FSTG")throw std::runtime_error("staged artifact missing");size_t p=4;if(u64(s,p,4)!=1||u64(s,p,8)!=tx)throw std::runtime_error("staged identity");auto n=u64(s,p,4);if(!n||n>64)throw std::runtime_error("staged count");std::vector<Staged> out;for(uint64_t i=0;i<n;i++){Staged e;e.key=int(u64(s,p,8));e.size=u64(s,p,8);auto pages=u64(s,p,4);if(!pages||pages>4096)throw std::runtime_error("staged pages");for(uint64_t j=0;j<pages;j++)e.pages.push_back(u64(s,p,8));out.push_back(std::move(e));}if(p+8!=s.size())throw std::runtime_error("staged trailing bytes");uint64_t h=1469598103934665603ULL;for(size_t i=0;i<p;i++){h^=uint8_t(s[i]);h*=1099511628211ULL;}if(u64(s,p,8)!=h)throw std::runtime_error("staged checksum");return out;}
bool savedMappingMatches(const Staged& e){std::ifstream f("case/ssdmapping",std::ios::binary);int32_t rows=0,cols=0;f.read(reinterpret_cast<char*>(&rows),4);f.read(reinterpret_cast<char*>(&cols),4);if(!f||rows<0||cols<=0||cols>65536||e.key<0||e.key>=rows||e.pages.size()+1>size_t(cols))return false;f.seekg(8+int64_t(e.key)*cols*8);int64_t bytes=0;f.read(reinterpret_cast<char*>(&bytes),8);if(!f||bytes!=int64_t(e.size))return false;for(auto page:e.pages){int64_t address=-1;f.read(reinterpret_cast<char*>(&address),8);if(!f||address!=int64_t(page))return false;}return true;}
void capturePending(uint64_t root,uint64_t head,uint64_t tx){auto entries=staged(tx);auto live=subject->GetLiveStorageKeysForTesting();for(auto&e:entries)if(std::find(live.begin(),live.end(),e.key)!=live.end())throw std::runtime_error("staged key already active at capture");gate44::DecisionLog log(std::filesystem::absolute("case").string());gate44::Record intent{};gate44::Error err;if(!log.read(&intent,&err)||intent.kind!=gate44::Kind::Intent)throw std::runtime_error("prepared intent not found");durable("prepared-identity.txt",intent.intent.id+" "+intent.intent.compactionTx+"\n");std::string out=std::to_string(root)+" "+std::to_string(head)+" "+std::to_string(tx)+" "+std::to_string(route)+" "+std::to_string(entries.front().key)+"\n";durable("capture-identity.txt",out);event("PENDING_BEFORE_EXIT root="+std::to_string(root)+" storage_tx="+std::to_string(tx)+" entries="+std::to_string(entries.size())+" active_keys=0");}
}
namespace Retry921 {
void pauseAt(bool& arrived,bool& go,const std::string& point){
 observe(point);
 std::unique_lock<std::mutex> l(barrierMutex);arrived=true;cv.notify_all();
 if(!cv.wait_for(l,std::chrono::seconds(30),[&]{return go;}))throw std::runtime_error(point+" release timeout");
}
void waitAt(bool& flag,const char* reason){std::unique_lock<std::mutex>l(barrierMutex);if(!cv.wait_for(l,std::chrono::seconds(15),[&]{return flag;}))throw std::runtime_error(reason);}
void release(bool& flag,const char* name){{std::lock_guard<std::mutex>g(barrierMutex);event(name);flag=true;}cv.notify_all();}
void memory(const std::string& point){
 auto meta=subject->GetMetadata();auto writer=subject->GetMemoryIndex();
 event("MEMORY point="+point+" root="+std::to_string(subject->GetQueryRootTopologyVersion())+" samples_vid_highwater="+std::to_string(subject->GetNumSamples())+" mutable_metadata="+std::to_string(meta?meta->Count():-1)+" bound_visibility="+std::to_string(subject->GetQueryRootVisibilityCount())+" bound_metadata="+std::to_string(subject->GetQueryRootMetadataCount())+" head_writer_samples_different_ID_domain="+std::to_string(writer?writer->GetNumSamples():-1));
}
struct ReleaseAndJoin {std::thread& c;std::thread& u;~ReleaseAndJoin(){ {std::lock_guard<std::mutex>g(barrierMutex);released=goU=goC2=true;}cv.notify_all();if(c.joinable())c.join();if(u.joinable())u.join();}};
}
extern "C" void u1_protocol_audit_hook(const char* site,unsigned long long root,unsigned long long head,unsigned long long tx){
 using namespace Retry921;if(!enabled()||!armed.load())return;bool c=root==compactionRoot.load();
 event(std::string(c?"C_":"P_")+site+" candidate="+std::to_string(root)+" observed_current="+std::to_string(subject?subject->GetQueryRootTopologyVersion():0)+" head="+std::to_string(head)+" storage_tx="+std::to_string(tx));
 if(c&&pauseEnabled()&&std::string(site)=="C1")pauseAt(reached,released,"C1_PAUSED");
 if(c&&pauseEnabled()&&std::string(site)=="C2")pauseAt(c2,goC2,"C2_PAUSED");
 if(c&&std::string(site)=="C3"){observe("C3_PUBLISHED");compactedBase=subject->GetQueryRootPostingMetadata().at(route).physicalBaseKey;}
}
extern "C" void u1_perf_batch_event(const void* opaque,int stage,unsigned long long libraryNs,int outcome){
 using namespace Retry921;if(!enabled()||!armed.load()||!opaque)return;
 auto ctx=static_cast<const SPTAG::SPANN::UpdateCommitBatchContext*>(opaque);if(ctx->requests.empty())return;auto id=ctx->requests.front().requestID;if(id!=910002&&id!=910003)return;
 if(stage==0)++executorEnter;else if(stage==1)++executorExit;else return;
 observe(stage==0?"EXECUTOR_ENTER":"EXECUTOR_EXIT","requestID="+std::to_string(id)+" library_ns="+std::to_string(libraryNs)+" batchID="+std::to_string(ctx->batchID)+" reported_outcome="+std::to_string(outcome));
 if(id==910002&&stage==0&&pauseEnabled()){
  if(getenv("U1_RETRY921_OUTSIDE")){observe("U0_OBSERVED_OUTSIDE");{std::lock_guard<std::mutex>g(barrierMutex);u0=true;}cv.notify_all();}
  else pauseAt(u0,goU,"U0_PAUSED");
 }
}
BOOST_AUTO_TEST_SUITE(U1Retry921)
BOOST_AUTO_TEST_CASE(DefaultOffNoIndex){using namespace Retry921;unsetenv("U1_RETRY921_ENABLE");armed=true;compactionRoot=9;u1_protocol_audit_hook("C1",9,1,1);BOOST_CHECK(!reached);BOOST_CHECK_EQUAL(sequence,0U);armed=false;}
BOOST_AUTO_TEST_CASE(ControlNoIndex){using namespace Retry921;if(!enabled()||!pauseEnabled())return;compactionRoot=9;armed=true;std::exception_ptr e;
 std::thread c([&]{try{u1_protocol_audit_hook("C1",9,1,1);u1_protocol_audit_hook("C2",9,1,1);}catch(...){e=std::current_exception();}});std::thread u;ReleaseAndJoin guard{c,u};waitAt(reached,"synthetic C1");
 SPTAG::SPANN::UpdateCommitBatchContext ctx;ctx.batchID=2;ctx.transactionID=2;ctx.requests.push_back({910002,1,1,0,0});
 u=std::thread([&]{u1_perf_batch_event(&ctx,0,nowNs(),-1);u1_perf_batch_event(&ctx,1,nowNs(),7);SPTAG::SPANN::UpdateCommitResult r;r.requestID=910002;r.batchID=2;r.transactionID=2;completeResult(r,nowNs());});
 waitAt(u0,"synthetic U0");release(released,"SYNTHETIC_C1_RELEASE");waitAt(c2,"synthetic C2");release(goU,"SYNTHETIC_U0_RELEASE");u.join();release(goC2,"SYNTHETIC_C2_RELEASE");c.join();if(e)std::rethrow_exception(e);BOOST_CHECK(c2);armed=false;}
BOOST_AUTO_TEST_CASE(DeterministicWindow){using namespace Retry921;if(!enabled()||!pauseEnabled())return;
 setenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION","1",1);clone();if(const char*q=getenv("U1_ASYNC933_QUEUE"))SPFreshTest::SetIniKeyValue(std::filesystem::absolute("case/indexloader.ini"),"AsyncAppendQueueSize",q);
 std::shared_ptr<SPTAG::VectorIndex>owner;BOOST_REQUIRE(SPTAG::VectorIndex::LoadIndex("case",owner)==SPTAG::ErrorCode::Success);subject=dynamic_cast<Index*>(owner.get());BOOST_REQUIRE(subject);
 if(const char*q=getenv("U1_ASYNC933_QUEUE")){BOOST_REQUIRE_EQUAL(subject->GetOptions()->m_asyncAppendQueueSize,std::stoi(q));event("ACTUAL_QUEUE value="+std::to_string(subject->GetOptions()->m_asyncAppendQueueSize));}
 auto seed=append(910001);BOOST_REQUIRE(seed.durable&&seed.published);route=chooseRoute();auto oldBase=subject->GetQueryRootPostingMetadata().at(route).physicalBaseKey;compactionRoot=subject->GetQueryRootTopologyVersion()+1;armed=true;
 std::exception_ptr ce,ue;SPTAG::ErrorCode cr=SPTAG::ErrorCode::Undefined;std::optional<SPTAG::SPANN::UpdateCommitResult>ur;
 std::thread u;std::thread c([&]{try{cr=subject->CompactBlockDeltaForTesting(route);}catch(...){ce=std::current_exception();}});ReleaseAndJoin guard{c,u};waitAt(reached,"C1 not reached");
 auto v=vector();event("U_SUBMIT_BEGIN requestID=910002");auto future=subject->SubmitIndexSPFresh(910002,v.data(),1,100);event("U_SUBMIT_RETURNED requestID=910002");
 u=std::thread([&,future]{try{auto r=future.get();auto ns=nowNs();ur=r;completeResult(r,ns);{std::lock_guard<std::mutex>g(barrierMutex);uDone=true;}cv.notify_all();}catch(...){ue=std::current_exception();{std::lock_guard<std::mutex>g(barrierMutex);uDone=true;}cv.notify_all();}});
 waitAt(u0,"U0 not reached");memory("U0_PAUSED");auto beforeCount=subject->GetNumSamples();auto beforeMeta=subject->GetMetadata()?subject->GetMetadata()->Count():-1;
 if(getenv("U1_RETRY921_OUTSIDE"))release(goU,"OUTSIDE_U0_RELEASE_C1_HELD");
 release(released,"C1_RELEASE");waitAt(c2,"C2 not reached");observe("C2_CONFIRMED");BOOST_REQUIRE(int(subject->GetQueryRootCommitState())!=0);
 if(getenv("U1_RETRY921_OUTSIDE"))release(goC2,"OUTSIDE_C2_RELEASE");
 release(goU,"U0_RELEASE");observe("U_RELEASE_AFTER");waitAt(uDone,"U did not return inside C2; invalid target window");u.join();if(ue)std::rethrow_exception(ue);BOOST_REQUIRE(ur.has_value());observe(getenv("U1_RETRY921_OUTSIDE")?"U_RETURN_OUTSIDE":"U_RETURN_C2_STILL_HELD");memory(getenv("U1_RETRY921_OUTSIDE")?"U_RETURN_OUTSIDE":"U_RETURN_C2_HELD");
 auto afterCount=subject->GetNumSamples();auto afterMeta=subject->GetMetadata()?subject->GetMetadata()->Count():-1;
 event("U_MEMORY_DELTA vid_slots="+std::to_string(afterCount-beforeCount)+" metadata_slots="+std::to_string(afterMeta-beforeMeta));
 release(goC2,"C2_RELEASE");observe("C_RELEASE_AFTER");c.join();if(ce)std::rethrow_exception(ce);BOOST_REQUIRE(cr==SPTAG::ErrorCode::Success);
 event("P_SUBMIT_BEGIN requestID=910002 attempt=2 parent="+std::to_string(subject->GetQueryRootTopologyVersion()));auto prime=append(910002);completeResult(prime,nowNs());observe("P_COMPLETE");memory("AFTER_PRIME");
 // Rejection is a valid observation, never an assertion requiring U to succeed.
 const int outcome=int(ur->outcome);std::string cat=(outcome==7||outcome==8)?"R3":outcome==1?((afterCount!=beforeCount||afterMeta!=beforeMeta)?"R2":(prime.durable&&prime.published)?"R1":"R5"):(ur->durable&&ur->published)?"R4":"R5";
 event("CLASSIFICATION value="+cat+" check_site=UNKNOWN_direct_event_not_available oldbase="+std::to_string(oldBase)+" newbase="+std::to_string(compactedBase));
 auto check=[&](const std::string& phase){memory(phase);event("STORAGE phase="+phase+" route="+std::to_string(route)+" base="+std::to_string(subject->GetQueryRootPostingMetadata().at(route).physicalBaseKey));BOOST_CHECK(physicalBaseContains(10000));BOOST_CHECK(queryContains(10000));if(prime.durable&&prime.published){BOOST_CHECK(queryContains(prime.firstVID));physicalBaseContains(prime.firstVID);}if(ur->durable&&ur->published){BOOST_CHECK(queryContains(ur->firstVID));physicalBaseContains(ur->firstVID);}else event("U_NO_COMMITTED_VID firstVID="+std::to_string(ur->firstVID)+" lastVID="+std::to_string(ur->lastVID)+" do_not_attribute_prime_VID_to_U=1");BOOST_CHECK(subject->ValidateQueryRootPostingChecksums());};
 check("BEFORE_CLOSE");armed=false;subject=nullptr;owner.reset();event("CLOSED no_explicit_QueryRoot_Checkpoint=1");
 auto load=SPTAG::VectorIndex::LoadIndex("case",owner);event("RELOAD_RETURN rc="+std::to_string(int(load)));BOOST_REQUIRE(load==SPTAG::ErrorCode::Success);subject=dynamic_cast<Index*>(owner.get());BOOST_REQUIRE(subject);check("AFTER_RELOAD");subject=nullptr;owner.reset();event("END reload_count=1");
}
BOOST_AUTO_TEST_SUITE_END()
