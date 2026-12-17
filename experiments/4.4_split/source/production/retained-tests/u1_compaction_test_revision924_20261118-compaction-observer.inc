// Test-only logger observer. No Index, QueryRoot or storage owner is retained.
namespace CompactionContract924 {
struct Event { int code; long long route; unsigned attempts; };
class Observer : public SPTAG::Helper::Logger {
 std::shared_ptr<SPTAG::Helper::Logger> previous;
 std::mutex mutex;
 std::vector<Event> events;
 public:
 explicit Observer(std::shared_ptr<SPTAG::Helper::Logger> p):previous(std::move(p)){}
 void Logging(const char* title,SPTAG::Helper::LogLevel level,const char* file,int line,const char* func,const char* format,...) override {
  va_list ap;va_start(ap,format);va_list copy;va_copy(copy,ap);int n=vsnprintf(nullptr,0,format,copy);va_end(copy);
  if(n<0){va_end(ap);return;}std::vector<char> buffer(size_t(n)+1);vsnprintf(buffer.data(),buffer.size(),format,ap);va_end(ap);
  Event e{};
  if(sscanf(buffer.data(),"async_status_failure source=BlockDeltaCompactionWorker stage=CompactBlockDelta code=%d worker=block_delta_compaction_worker operation_id=%lld attempts=%u",&e.code,&e.route,&e.attempts)==3){std::lock_guard<std::mutex> g(mutex);events.push_back(e);}
  previous->Logging(title,level,file,line,func,"%s",buffer.data());
 }
 std::vector<Event> Snapshot(){std::lock_guard<std::mutex>g(mutex);return events;}
};
struct Scope {
 std::shared_ptr<SPTAG::Helper::Logger> previous;
 std::shared_ptr<Observer> observer;
 Scope():previous(SPTAG::GetLogger()),observer(std::make_shared<Observer>(previous)){SPTAG::SetLogger(observer);}
 ~Scope(){SPTAG::SetLogger(previous);}
};
// The subprocess only parses small files and mapped extents; never invokes LoadIndex.
inline int CheckPrepared(const std::string& mode,const std::string& path){
 const std::string script="/home/hadoop/SPANN-source-pristine-u1/u1_compaction_test_revision924_20261118/staged_check.py";
 const std::string absolute=std::filesystem::absolute(path).string();const std::string prefix=std::filesystem::absolute(path+"-prepared").string();
 const pid_t child=fork();if(child<0)return -1;
 if(child==0){execl("/usr/bin/python3","python3",script.c_str(),mode.c_str(),absolute.c_str(),prefix.c_str(),static_cast<char*>(nullptr));_exit(127);}
 int status=0;pid_t done;do{done=waitpid(child,&status,0);}while(done<0&&errno==EINTR);
 return done==child&&WIFEXITED(status)?WEXITSTATUS(status):-1;
}
}
