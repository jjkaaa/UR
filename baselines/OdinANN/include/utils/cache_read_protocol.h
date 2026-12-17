#pragma once
#include "ssd_index_defs.h"
inline void cancel_cached_request(IORequest&req){for(auto&t:req.cache_reads)pipeann::cache.abort_read(t);req.cache_reads.clear();}
inline bool complete_cached_request(int fd,IORequest&req,std::vector<uint64_t>*refs){
 std::vector<uint64_t>acquired;
 for(size_t i=0;i<req.cache_reads.size();++i){
  auto&t=req.cache_reads[i];uint64_t key=t.key;
  auto result=pipeann::cache.finish_read(t,(uint8_t*)req.buf+i*SECTOR_LEN,refs!=nullptr);
  if(result==pipeann::PageCache::Fill::Retry){
   for(auto k:acquired)pipeann::cache.deref(pipeann::PageCacheKey::from_raw(k));
   cancel_cached_request(req);return false;
  }
  if(refs)acquired.push_back(key);
 }
 if(refs)refs->insert(refs->end(),acquired.begin(),acquired.end());req.cache_reads.clear();return true;
}
inline bool prepare_cached_request(int fd,IORequest&req,std::vector<uint64_t>*refs=nullptr){
 if(!req.cache_reads.empty())throw std::logic_error("outstanding cache read reused");
 for(;;){
  bool hit=true;req.finished=false;
  try{for(uint64_t i=0;i<req.len;i+=SECTOR_LEN){auto token=pipeann::cache.begin_read(pipeann::PageCacheKey(fd,(req.offset+i)/SECTOR_LEN),(uint8_t*)req.buf+i);hit=hit&&token.hit;req.cache_reads.push_back(std::move(token));}}
  catch(...){cancel_cached_request(req);throw;}
  if(!hit)return false;
  if(complete_cached_request(fd,req,refs)){req.finished=true;return true;}
 }
}
