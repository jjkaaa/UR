#pragma once
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdexcept>
#include <string>
#include <cstdint>
template<class T>struct MappedInput {
 int fd=-1;void*ptr=MAP_FAILED;size_t bytes=0,skip=0;
 explicit MappedInput(const std::string&path,size_t prefix=0):skip(prefix){
  fd=::open(path.c_str(),O_RDONLY);if(fd<0)throw std::runtime_error("map open "+path);
  struct stat st;if(fstat(fd,&st)||st.st_size<static_cast<off_t>(prefix)||(st.st_size-prefix)%sizeof(T))throw std::runtime_error("map extent "+path);
  bytes=st.st_size;ptr=mmap(nullptr,bytes,PROT_READ,MAP_PRIVATE,fd,0);if(ptr==MAP_FAILED)throw std::runtime_error("mmap "+path);
 }
 MappedInput(const MappedInput&)=delete;MappedInput&operator=(const MappedInput&)=delete;
 ~MappedInput(){if(ptr!=MAP_FAILED)munmap(ptr,bytes);if(fd>=0)::close(fd);}
 const T*data()const{return reinterpret_cast<const T*>(static_cast<const char*>(ptr)+skip);}
 size_t size()const{return(bytes-skip)/sizeof(T);}const T&operator[](size_t i)const{if(i>=size())throw std::out_of_range("mapped input");return data()[i];}
};
