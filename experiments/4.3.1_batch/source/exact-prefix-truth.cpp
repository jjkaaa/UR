// Exact integer squared-L2 over immutable source prefixes. No ANN index used.
#include "mapped-input.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <queue>
#include <vector>
#include <omp.h>
using Pair=std::pair<uint32_t,uint32_t>; // squared distance, global source ID
using Top=std::array<Pair,10>;
uint64_t now(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
void need(bool v,const char*s){if(!v)throw std::runtime_error(s);}
std::pair<uint32_t,uint32_t>header(const std::string&p){std::ifstream f(p,std::ios::binary);uint32_t x[2];f.read((char*)x,8);need(bool(f),"header");return{x[0],x[1]};}
int main(int argc,char**argv){try{
 need(argc==8,"initial.u8bin updates.u8bin queries.u8bin ids.u32bin out threads append_prefix_count");
 std::string initial=argv[1],updates=argv[2],queries=argv[3],ids=argv[4],out=argv[5];int threads=std::stoi(argv[6]);need(threads>=1&&threads<=16,"threads1..16");
 need(std::filesystem::is_directory(out),"central output parent required");
 auto a=header(initial),b=header(updates),q=header(queries),qi=header(ids);need(a.second==128&&b.second==128&&q.second==128&&qi.second==1&&qi.first>0,"shape");
 MappedInput<uint8_t>A(initial,8),B(updates,8),Q(queries,8);MappedInput<uint32_t>I(ids,8);
 need(A.size()==uint64_t(a.first)*128&&B.size()==uint64_t(b.first)*128&&Q.size()==uint64_t(q.first)*128&&I.size()==qi.first,"exact extents");
 uint64_t limit=std::stoull(argv[7]);need(limit<=b.first,"bounded append prefix");b.first=uint32_t(limit);
 std::vector<Top>before(qi.first),after(qi.first);std::vector<uint64_t>ties0(qi.first),ties1(qi.first);std::atomic<uint64_t>done{0};std::mutex mu;
 std::ofstream progress(out+"/progress.tsv");progress<<"monotonic_ns\tcompleted_queries\ttotal_queries\n";uint64_t start=now();omp_set_num_threads(threads);
 #pragma omp parallel for schedule(dynamic,1)
 for(uint32_t row=0;row<qi.first;row++){
  uint32_t id=I[row];if(id>=q.first)std::terminate();const uint8_t*query=Q.data()+uint64_t(id)*128;
  std::priority_queue<Pair>heap;std::map<uint32_t,uint64_t>counts;
  auto scan=[&](const MappedInput<uint8_t>&data,uint32_t n,uint32_t offset){
   for(uint32_t i=0;i<n;i++){const uint8_t*v=data.data()+uint64_t(i)*128;uint32_t distance=0;
    #pragma omp simd reduction(+:distance)
    for(int d=0;d<128;d++){int diff=int(query[d])-int(v[d]);distance+=diff*diff;}
    Pair candidate={distance,offset+i};
    if(heap.size()<10){heap.push(candidate);counts[distance]++;}
    else if(distance<=heap.top().first){counts[distance]++;if(candidate<heap.top()){heap.pop();heap.push(candidate);}}
    if(heap.size()==10)while(!counts.empty()&&counts.rbegin()->first>heap.top().first)counts.erase(std::prev(counts.end()));
   }
  };
  auto capture=[&](Top&v,uint64_t&ties){need(heap.size()==10,"top10 complete");auto copy=heap;for(int j=9;j>=0;j--){v[j]=copy.top();copy.pop();}ties=counts.at(v[9].first);};
  scan(A,a.first,0);capture(before[row],ties0[row]);scan(B,b.first,a.first);capture(after[row],ties1[row]);
  uint64_t n=++done;if(n%10==0||n==qi.first){std::lock_guard<std::mutex>g(mu);progress<<now()<<'\t'<<n<<'\t'<<qi.first<<'\n';progress.flush();}
 }
 for(int terminal=0;terminal<2;terminal++){
  auto&v=terminal?after:before;auto&ties=terminal?ties1:ties0;std::string prefix=out+(terminal?"/terminal":"/initial");
  std::ofstream idsout(prefix+".u32bin",std::ios::binary),distout(prefix+"-squared-L2.u32bin",std::ios::binary),table(prefix+".tsv");uint32_t hdr[2]={qi.first,10};idsout.write((char*)hdr,8);distout.write((char*)hdr,8);
  table<<"local_query_id\tsource_query_id\tprefix_records\tcutoff_squared_L2\tall_ties_at_cutoff\tIDs_sorted_by_distance_then_ID\tdistances\n";
  for(uint32_t row=0;row<qi.first;row++){
   table<<row<<'\t'<<I[row]<<'\t'<<uint64_t(a.first)+(terminal?b.first:0)<<'\t'<<v[row][9].first<<'\t'<<ties[row]<<'\t';
   for(int j=0;j<10;j++){uint32_t id=v[row][j].second,d=v[row][j].first;idsout.write((char*)&id,4);distout.write((char*)&d,4);if(j)table<<',';table<<id;}table<<'\t';for(int j=0;j<10;j++){if(j)table<<',';table<<v[row][j].first;}table<<'\n';
  }
  idsout.close();distout.close();table.close();need(idsout&&distout&&table,"truth outputs");
 }
 std::ofstream report(out+"/result.json");report<<"{\"queries\":"<<qi.first<<",\"initial_records\":"<<a.first<<",\"terminal_records\":"<<uint64_t(a.first)+b.first<<",\"threads\":"<<threads<<",\"distance\":\"exact integer squared-L2 UInt8; int32 differences uint32 sum<=8323200\",\"tie_rule\":\"ascending (distance,global source ID); cutoff tie counts also saved\",\"start_ns\":"<<start<<",\"end_ns\":"<<now()<<",\"END\":true}\n";report.close();need(bool(report),"truth result");std::ofstream(out+"/END")<<now()<<'\n';return 0;
 }catch(const std::exception&e){std::cerr<<"FIRST_ERROR "<<e.what()<<'\n';return 1;}}
