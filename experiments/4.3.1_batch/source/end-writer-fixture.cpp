#include "buffered-log.h"
#include <filesystem>
#include <iostream>
int main(int argc,char**argv){
 if(argc!=2)return 64;std::string out=argv[1];
 {buffered20m::File f(out+"/END");f<<"independent normal close\n";f.close();buffered20m::finish(out);}
 std::cout<<"Exact original buffered writer + original finish; no ANN calls\n";
 return 0;
}
