#pragma once
#include <cstdlib>
#include <mutex>
#include <atomic>
#include <string>
namespace trajectory995 {
inline unsigned long long step(){const char*p=std::getenv("U1_995_RECALL_STEP");return p?std::stoull(p):0;}
inline bool continuous(){const char*p=std::getenv("U1_995_CONTINUOUS");return p&&std::string(p)=="1";}
inline std::mutex queryMutex;
inline std::atomic<bool> pause{false};
inline unsigned long long arrived=0, completed=0;
}
