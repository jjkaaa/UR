#include <fstream>
#include <vector>
#include <queue>
#include <algorithm>
#include <string>
#include <iostream>
#include <cstdint>
#include <stdexcept>
template<class T>std::vector<T>load(const char*p){std::ifstream f(p,std::ios::binary|std::ios::ate);if(!f)throw std::runtime_error("file");auto n=f.tellg();std::vector<T>x(size_t(n)/sizeof(T));f.seekg(0);f.read((char*)x.data(),n);if(!f)throw std::runtime_error("read");return x;}
template<class T>void run(char**a){auto base=load<T>(a[1]),queries=load<T>(a[2]);int dim=std::stoi(a[4]);std::ifstream tasks(a[5]);std::ofstream out(a[6]);unsigned n,q;out<<"count\tquery";for(int k=0;k<10;k++)out<<"\tvid"<<k;out<<'\n';while(tasks>>n>>q){if(size_t(n)*dim>base.size()||size_t(q+1)*dim>queries.size())throw std::runtime_error("bounds");std::priority_queue<std::pair<uint64_t,unsigned>>best;for(unsigned v=0;v<n;v++){uint64_t sum=0;for(int k=0;k<dim;k++){int d=int(base[v*dim+k])-int(queries[q*dim+k]);sum+=uint64_t(d*d);}std::pair<uint64_t,unsigned>p{sum,v};if(best.size()<10)best.push(p);else if(p<best.top()){best.pop();best.push(p);}}std::vector<std::pair<uint64_t,unsigned>>sorted;while(!best.empty()){sorted.push_back(best.top());best.pop();}std::sort(sorted.begin(),sorted.end());out<<n<<'\t'<<q;for(auto&p:sorted)out<<'\t'<<p.second;out<<'\n';}if(!out)throw std::runtime_error("write");}
int main(int n,char**a){try{if(n!=7)throw std::runtime_error("argc");if(std::string(a[3])=="i8")run<int8_t>(a);else if(std::string(a[3])=="u8")run<uint8_t>(a);else throw std::runtime_error("type");return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
