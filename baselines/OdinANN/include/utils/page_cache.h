#ifndef PAGE_CACHE_H_
#define PAGE_CACHE_H_
#include <cstring>
#include <cstdint>
#include <memory>
#include <limits>
#include <stdexcept>
#include "utils.h"
#include "utils/libcuckoo/cuckoohash_map.hh"
#include "utils/cache_audit.h"
namespace pipeann {
union PageCacheKey {
 struct {uint32_t block_no;int fd;};uint64_t raw;
 PageCacheKey(int f,uint32_t b):block_no(b),fd(f){}
 static PageCacheKey from_raw(uint64_t r){return PageCacheKey(r);}
 private:explicit PageCacheKey(uint64_t r):raw(r){}
};
// All mutable State fields are accessed only under the map's existing key lock.
// A token holds the incarnation alive, so its identity cannot suffer pointer ABA.
struct CachePageState {
 std::unique_ptr<uint8_t[]>buf{new uint8_t[SECTOR_LEN]};
 uint64_t refs=0,pending=0,version=0;bool valid=false;
 void advance(){if(version==std::numeric_limits<uint64_t>::max())throw std::overflow_error("cache page version exhausted");++version;}
};
struct CacheReadToken {
 std::shared_ptr<CachePageState>state;uint64_t key=0,version=0;bool hit=false;
};
struct PageCacheItem {std::shared_ptr<CachePageState>state;};
struct PageCache {
 enum class Fill { Installed, Current, NewIncarnation, Retry };
 bool get(PageCacheKey key,uint8_t*value,bool ref=false){
  bool hit=false;cache.update_fn(key.raw,[&](PageCacheItem&v){if(v.state->valid){std::memcpy(value,v.state->buf.get(),SECTOR_LEN);if(ref)++v.state->refs;hit=true;}});return hit;
 }
 // Authoritative write publication; reader completion never calls this method.
 bool put(PageCacheKey key,uint8_t*value,bool ref=false){
  cache_audit::count(cache_audit::WRITE);
  return cache.upsert(key.raw,[&](PageCacheItem&v,libcuckoo::UpsertContext c){
   if(c==libcuckoo::UpsertContext::NEWLY_INSERTED)v.state=std::make_shared<CachePageState>();
   auto&s=*v.state;s.advance();std::memcpy(s.buf.get(),value,SECTOR_LEN);s.valid=true;if(ref)++s.refs;
  });
 }
 CacheReadToken begin_read(PageCacheKey key,uint8_t*value){
  CacheReadToken token;cache_audit::count(cache_audit::BEGIN);
  cache.upsert(key.raw,[&](PageCacheItem&v,libcuckoo::UpsertContext c){
   if(c==libcuckoo::UpsertContext::NEWLY_INSERTED)v.state=std::make_shared<CachePageState>();
   auto&s=*v.state;++s.pending;token={v.state,key.raw,s.version,s.valid};
   if(s.valid){std::memcpy(value,s.buf.get(),SECTOR_LEN);cache_audit::count(cache_audit::HIT);}
  });return token;
 }
 // Identity/version test, conditional install OR copy-current, and ref acquisition
 // are ONE atomic callback. No unlocked check followed by unconditional put.
 Fill finish_read(CacheReadToken&token,uint8_t*value,bool ref){
  if(!token.state)throw std::logic_error("cache token already completed");
  Fill result=Fill::Retry;auto old=token.state;auto ver=token.version;
  cache.uprase_fn(token.key,[&](PageCacheItem&v,libcuckoo::UpsertContext c){
   if(c==libcuckoo::UpsertContext::NEWLY_INSERTED)return true; // retired; do not resurrect old bytes
   auto&s=*v.state;bool same=v.state==old;
   if(same){if(!s.pending)throw std::logic_error("cache pending underflow");--s.pending;}
   if(s.valid){
    std::memcpy(value,s.buf.get(),SECTOR_LEN);
    result=same?Fill::Current:Fill::NewIncarnation;
    if(!same||s.version!=ver){auto counter=same?cache_audit::REFRESH:cache_audit::INCARNATION;cache_audit::count(counter);cache_audit::event(counter,token.key,ver,s.version,old.get(),v.state.get());}
   }else if(same&&s.version==ver){
    s.advance();std::memcpy(s.buf.get(),value,SECTOR_LEN);s.valid=true;result=Fill::Installed;cache_audit::count(cache_audit::INSTALL);
   }
   if(result!=Fill::Retry&&ref)++s.refs;
   return s.refs==0&&s.pending==0;
  });
  if(result==Fill::Retry){cache_audit::count(cache_audit::RETRY);cache_audit::event(cache_audit::RETRY,token.key,ver,0,old.get(),nullptr);}
  token.state.reset();return result;
 }
 void abort_read(CacheReadToken&token){
  if(!token.state)return;auto old=token.state;cache_audit::count(cache_audit::ABORT);
  cache.uprase_fn(token.key,[&](PageCacheItem&v,libcuckoo::UpsertContext c){
   if(c==libcuckoo::UpsertContext::NEWLY_INSERTED)return true;
   if(v.state==old){if(!v.state->pending)throw std::logic_error("cache abort underflow");--v.state->pending;}
   return v.state->refs==0&&v.state->pending==0;
  });token.state.reset();
 }
 bool deref(PageCacheKey key){
  cache_audit::count(cache_audit::DEREF);bool valid=true;
  cache.uprase_fn(key.raw,[&](PageCacheItem&v,libcuckoo::UpsertContext c){
   if(c==libcuckoo::UpsertContext::NEWLY_INSERTED){valid=false;return true;}
   if(!v.state->refs)throw std::logic_error("cache ref underflow");--v.state->refs;
   return v.state->refs==0&&v.state->pending==0;
  });return valid;
 }
 // Legacy page_ref stores keys, so pinned completed readers/writers must NOT be
 // retired. Pending reads use identity tokens and can safely see invalidation.
 bool invalidate(PageCacheKey key){
  bool accepted=false;cache.uprase_fn(key.raw,[&](PageCacheItem&v,libcuckoo::UpsertContext c){
   if(c==libcuckoo::UpsertContext::NEWLY_INSERTED){accepted=true;return true;}
   if(v.state->refs)return false;
   cache_audit::count(cache_audit::INVALIDATE);cache_audit::event(cache_audit::INVALIDATE,key.raw,v.state->version,0,v.state.get(),nullptr);accepted=true;return true;
  });return accepted;
 }
 void clear(){auto table=cache.lock_table();for(auto&v:table)if(v.second.state->refs||v.second.state->pending)throw std::logic_error("cache clear requires quiescence");table.clear();}
 struct Snapshot{uint64_t entries=0,refs=0,pending=0;};
 Snapshot snapshot(){Snapshot s;auto table=cache.lock_table();for(auto&v:table){++s.entries;s.refs+=v.second.state->refs;s.pending+=v.second.state->pending;}return s;}
 libcuckoo::cuckoohash_map<uint64_t,PageCacheItem>cache;
};
inline PageCache cache;
}
#endif
