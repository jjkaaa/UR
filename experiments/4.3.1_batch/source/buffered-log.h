#pragma once
// Library-external measurement writer. Bounded buffers; no per-record fsync.
#include <algorithm>
#include <cstdint>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <ostream>
#include <set>
#include <stdexcept>
#include <string>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>
#include <filesystem>
#include <cstdlib>
namespace buffered20m {
inline std::string outputPath(const std::string&path){
 const char*business=std::getenv("U1_BUSINESS_OUTPUT_DIR");const char*logs=std::getenv("U1_MEASUREMENT_LOG_DIR");
 if(!business&&!logs)return path;
 if(!business||!logs)throw std::runtime_error("incomplete measurement output separation");
 std::filesystem::path f(path);
 if(f.parent_path()==std::filesystem::path(business)&&f.extension()==".tsv")return(std::filesystem::path(logs)/f.filename()).string();
 return path;
}
inline uint64_t tick(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
struct Counts {uint64_t generated_B=0,dropped_B=0,opens=0,bytes=0,writes=0,full_buffer_flushes=0,write_wall_ns=0,write_over1ms=0,max_write_wall_ns=0,errors=0,high_water_B=0;};
class Buffer;
inline std::mutex registry_mu;
inline std::map<std::string,std::shared_ptr<Counts>>counts;
inline std::set<Buffer*>active;
class Buffer:public std::streambuf {
 std::array<char,256*1024>data{};int fd=-1;uint64_t position=0;std::shared_ptr<Counts>c;bool bad=false;
 bool send(const char*p,size_t n){
  while(n){auto start=tick();ssize_t done=::write(fd,p,n);auto elapsed=tick()-start;c->write_wall_ns+=elapsed;c->writes++;c->max_write_wall_ns=std::max(c->max_write_wall_ns,elapsed);if(elapsed>1000000)c->write_over1ms++;
   if(done<0&&errno==EINTR)continue;
   if(done<=0){bad=true;c->errors++;return false;}c->bytes+=done;position+=done;p+=done;n-=done;
  }return true;
 }
 bool drain(){size_t n=pptr()-pbase();c->generated_B+=n;c->high_water_B=std::max<uint64_t>(c->high_water_B,n);bool ok=!bad&&(n==0||send(pbase(),n));setp(data.data(),data.data()+data.size());return ok;}
protected:
 int sync()override{return fd>=0&&drain()?0:-1;}
 int_type overflow(int_type ch)override{
  if(fd<0||!drain()){if(!traits_type::eq_int_type(ch,traits_type::eof()))c->dropped_B++;return traits_type::eof();}c->full_buffer_flushes++;
  if(!traits_type::eq_int_type(ch,traits_type::eof())){*pptr()=traits_type::to_char_type(ch);pbump(1);}return traits_type::not_eof(ch);
 }
 std::streamsize xsputn(const char*p,std::streamsize n)override{
  auto original=n;while(n>0){auto room=epptr()-pptr();if(!room){if(traits_type::eq_int_type(overflow(traits_type::eof()),traits_type::eof())){c->dropped_B+=n;return original-n;}room=epptr()-pptr();}auto k=std::min<std::streamsize>(room,n);memcpy(pptr(),p,k);pbump(static_cast<int>(k));p+=k;n-=k;}return original;
 }
 pos_type seekoff(off_type off,std::ios_base::seekdir way,std::ios_base::openmode)override{
  return off==0&&way==std::ios_base::cur?pos_type(position+(pptr()-pbase())):pos_type(off_type(-1));
 }
public:
 Buffer(const std::string&path,std::ios_base::openmode mode){
  int flags=O_WRONLY|O_CREAT|(mode&std::ios_base::app?O_APPEND:O_TRUNC);fd=::open(path.c_str(),flags,0644);
  {std::lock_guard<std::mutex>g(registry_mu);auto&v=counts[path];if(!v)v=std::make_shared<Counts>();c=v;c->opens++;active.insert(this);}
  if(fd<0){bad=true;c->errors++;}else if(mode&std::ios_base::app){struct stat st;if(fstat(fd,&st)){bad=true;c->errors++;}else position=st.st_size;}
  setp(data.data(),data.data()+data.size());
 }
 bool opened()const{return fd>=0&&!bad;}
 bool close(){if(fd<0)return !bad;bool ok=drain();if(::close(fd)){bad=true;c->errors++;ok=false;}fd=-1;return ok&&!bad;}
 ~Buffer(){close();std::lock_guard<std::mutex>g(registry_mu);active.erase(this);}
};
class File:public std::ostream {
 Buffer buf;
public:
 explicit File(const std::string&path,std::ios_base::openmode mode=std::ios_base::out):std::ostream(nullptr),buf(outputPath(path),mode){rdbuf(&buf);if(!buf.opened())setstate(std::ios_base::badbit);}
 ~File(){buf.close();}
 void close(){if(!buf.close())setstate(std::ios_base::badbit);}
 bool is_open()const{return buf.opened();}
};
inline void finish(const std::string&out){
 // Every native producer and query thread must already be joined by caller.
 std::vector<Buffer*>current;{std::lock_guard<std::mutex>g(registry_mu);current.assign(active.begin(),active.end());}
 for(auto*p:current)if(!p->close())throw std::runtime_error("buffered output close failed");
 std::ofstream report(out+"/logging-statistics.tsv");report<<"path\topens\tbytes\twrite_calls\tbuffer_full_flushes\tsynchronous_write_wall_ns\twrite_wall_over1ms\tmax_write_wall_ns\terrors\tbuffer_high_water_B\tgenerated_bytes_at_drain\tdropped_before_buffer_bytes\tunwritten_bytes\n";
 for(auto&v:counts){auto&c=*v.second;if(c.errors)throw std::runtime_error("measurement output error");report<<v.first<<'\t'<<c.opens<<'\t'<<c.bytes<<'\t'<<c.writes<<'\t'<<c.full_buffer_flushes<<'\t'<<c.write_wall_ns<<'\t'<<c.write_over1ms<<'\t'<<c.max_write_wall_ns<<'\t'<<c.errors<<'\t'<<c.high_water_B<<'\t'<<c.generated_B<<'\t'<<c.dropped_B<<'\t'<<c.generated_B-c.bytes<<'\n';}
 report.close();if(!report)throw std::runtime_error("writer statistics close failed");
 std::ofstream end(out+"/END");end<<tick()<<'\n';end.close();if(!end)throw std::runtime_error("END close failed");
}
}
