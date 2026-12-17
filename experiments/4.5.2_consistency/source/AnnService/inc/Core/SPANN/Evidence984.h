#pragma once
#include <cstdint>
extern "C" void u1_evidence_binding(const char*,std::uint64_t,const void*,const void*,int,long long) __attribute__((weak));
extern "C" void u1_evidence_query_begin(std::uint64_t,const void*) __attribute__((weak));
extern "C" bool u1_evidence_componentwise() __attribute__((weak));
extern "C" void u1_evidence_component_step(int) __attribute__((weak));
extern "C" bool u1_evidence_partial_write(std::uint64_t,const char*,std::uint64_t) __attribute__((weak));
extern "C" void u1_evidence_artifact_half(std::uint64_t,const char*,std::uint64_t,std::uint64_t) __attribute__((weak));
extern "C" void u1_evidence_lease_stage(int,const char*) __attribute__((weak));

extern "C" void u1_evidence_query_release(std::uint64_t) __attribute__((weak));
