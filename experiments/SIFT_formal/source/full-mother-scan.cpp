#include "inc/Core/SPANN/Index.h"
#include <sys/mman.h>
#include <fcntl.h>
#include <unistd.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>
#include <chrono>
extern "C" void smallcp_observe_read(const char*,uint64_t,uint64_t,const uint64_t*,const uint64_t*){}
using namespace SPTAG;using I=SPANN::Index<uint8_t>;
namespace A{struct Tag{friend auto field(Tag);};template<auto M>struct X{friend auto field(Tag){return M;}};template struct X<&I::m_queryRoots>;}
void need(bool x,const char*m){if(!x)throw std::runtime_error(m);}
uint64_t now(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
int main(int argc,char**argv){try{need(argc==5,"index original.u8bin out expectedN");const uint64_t N=std::stoull(argv[4]);std::string out=argv[3];std::filesystem::create_directories(out);int fd=open(argv[2],O_RDONLY);need(fd>=0,"source open");const size_t bytes=8+N*128;auto*raw=(uint8_t*)mmap(nullptr,bytes,PROT_READ,MAP_PRIVATE,fd,0);need(raw!=MAP_FAILED,"source mmap");uint32_t h[2];memcpy(h,raw,8);need(h[0]==N&&h[1]==128,"source header");std::ofstream profiles(out+"/search-profile.tsv"),states(out+"/states.tsv"),coverage(out+"/content.tsv"),routes(out+"/routes.tsv");profiles<<"load\tbefore_internal\tbefore_posting\tset_internal_code\tset_posting_code\tafter_internal\tafter_posting\tbase_posting\n";states<<"load\troot\troot_metadata_present\troot_metadata_count\tlegacy_metadata_present\tlegacy_metadata_count\tlogical_visible\tsamples\n";coverage<<"id\tcoordinates_match\tfirst_location\n";routes<<"head\troute\troot\tbase\treturn_enum\trecords\n";std::vector<uint8_t>seen(N,0);uint64_t unique=0,replicas=0,headRecords=0,routeCount=0;
for(int pass=0;pass<2;pass++){
 std::shared_ptr<VectorIndex>owner;need(VectorIndex::LoadIndex(argv[1],owner)==ErrorCode::Success,"load");auto*s=dynamic_cast<I*>(owner.get());need(s&&s->GetNumSamples()==N&&s->GetQueryRootVisibilityCount()==N,"logical count");auto bi=s->GetParameter("SearchInternalResultNum","BuildSSDIndex"),bp=s->GetParameter("SearchPostingPageLimit","BuildSSDIndex");auto c1=s->SetParameter("SearchInternalResultNum","128","BuildSSDIndex"),c2=s->SetParameter("SearchPostingPageLimit","128","BuildSSDIndex");auto ai=s->GetParameter("SearchInternalResultNum","BuildSSDIndex"),ap=s->GetParameter("SearchPostingPageLimit","BuildSSDIndex"),base=s->GetParameter("PostingPageLimit","BuildSSDIndex");profiles<<pass<<'\t'<<bi<<'\t'<<bp<<'\t'<<int(c1)<<'\t'<<int(c2)<<'\t'<<ai<<'\t'<<ap<<'\t'<<base<<'\n';profiles.flush();need(c1==ErrorCode::Success&&c2==ErrorCode::Success&&ai=="128"&&ap=="128"&&base=="64","strict128/128 without changing build capacity");
 {auto dir=s->*field(A::Tag{});need(bool(dir),"root directory");auto root=dir->AcquireSnapshot();auto meta=root.Metadata();auto legacy=s->GetMetadata();states<<pass<<'\t'<<root.TopologyVersion()<<'\t'<<bool(meta)<<'\t';if(meta)states<<meta->Count();states<<'\t'<<bool(legacy)<<'\t';if(legacy)states<<legacy->Count();states<<'\t'<<root.VisibilityCount()<<'\t'<<s->GetNumSamples()<<'\n';states.flush();
 if(pass==0){auto head=root.HeadIndex();need(bool(head),"root head object");std::set<SizeType>scannedRoutes;auto check=[&](SizeType id,const void*vector,const char*location){need(id>=0&&uint64_t(id)<N&&!root.Deleted(id),"visible source ID range");need(memcmp(vector,raw+8+uint64_t(id)*128,128)==0,"full content byte mismatch");if(!seen[id]){seen[id]=1;unique++;coverage<<id<<"\t1\t"<<location<<'\n';}};
 for(SizeType hid=0;hid<head->GetNumSamples();hid++){
  if(!head->ContainSample(hid))continue;
  auto global=root.Translate(hid);need(global<N,"head global translation");check((SizeType)global,head->GetSample(hid),"head");headRecords++;
  auto route=root.RouteForHead(hid);need(route>=0&&root.HasRoute(route),"live head route binding");if(!scannedRoutes.insert(route).second)continue;std::vector<SizeType>ids;std::shared_ptr<VectorSet>vectors;auto code=s->GetPostingDebug(route,ids,vectors);routes<<hid<<'\t'<<route<<'\t'<<root.TopologyVersion()<<'\t'<<root.PhysicalBaseKey(route)<<'\t'<<int(code)<<'\t'<<ids.size()<<'\n';if(code!=ErrorCode::Success){routes.flush();std::cerr<<"FIRST_ROUTE_FAILURE head="<<hid<<" route="<<route<<" enum="<<int(code)<<" root="<<root.TopologyVersion()<<" base="<<root.PhysicalBaseKey(route)<<'\n';throw std::runtime_error("valid root posting read failed");}need(vectors&&vectors->Count()==ids.size(),"posting shape");for(size_t j=0;j<ids.size();j++){check(ids[j],vectors->GetVector(j),"posting");replicas++;}routeCount++;
  if(routeCount%1000==0){std::ofstream progress(out+"/progress.json");progress<<"{\"stage\":\"full_content_scan\",\"unique_IDs\":"<<unique<<",\"expected\":"<<N<<",\"routes_completed\":"<<routeCount<<",\"last_business_progress_ns\":"<<now()<<"}\n";coverage.flush();routes.flush();}
 }
 need(unique==N,"complete deduplicated initial coverage");for(auto v:seen)need(v==1,"missing source ID");}}
 owner.reset();
}
munmap(raw,bytes);close(fd);profiles.close();states.close();coverage.close();routes.close();need(profiles&&states&&coverage&&routes,"output complete");std::ofstream result(out+"/result.json");result<<"{\"unique_IDs\":"<<unique<<",\"expected\":"<<N<<",\"posting_records_checked\":"<<replicas<<",\"head_records_checked\":"<<headRecords<<",\"routes\":"<<routeCount<<",\"all_coordinates_match\":true,\"load_close_reload_close\":true}\n";result.close();need(bool(result),"result");std::ofstream(out+"/END")<<now()<<'\n';return 0;
}catch(const std::exception&e){std::cerr<<"FIRST_ERROR "<<e.what()<<'\n';return 1;}}
