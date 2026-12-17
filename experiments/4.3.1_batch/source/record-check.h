#pragma once
#include <set>
#include <cstring>
#include <stdexcept>
#include <string>
inline void checkEffectiveRecord(int id,unsigned long long count,const void*actual,const void*expected,std::set<int>&seen,int route,size_t position){
 auto context=" route="+std::to_string(route)+" position="+std::to_string(position)+" id="+std::to_string(id);
 if(id<0||static_cast<unsigned long long>(id)>=count)throw std::runtime_error("ID_OUT_OF_RANGE"+context);
 if(!seen.insert(id).second)throw std::runtime_error("SAME_EFFECTIVE_POSTING_DUPLICATE"+context);
 if(memcmp(actual,expected,128))throw std::runtime_error("CONTENT_MISMATCH"+context);
}
