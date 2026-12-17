#include "adapter.cpp"
BOOST_AUTO_TEST_SUITE(U1AppendFailure933)
BOOST_AUTO_TEST_CASE(PrepareFailureFencesCheckpointUntilRecovery) {
 using namespace SPTAG;using namespace Post931;
 if (!enabled()) return;
 const auto path=std::filesystem::absolute("case");
 SPFreshTest::PrepareBlockDeltaClone("official_p0_index",path.string(),true,1073741824);
 for(auto key:{"IndexDirectory","PersistentBufferPath"})SPFreshTest::SetIniKeyValue(path/"indexloader.ini",key,path.string());
 if(const char*q=getenv("U1_ASYNC933_QUEUE"))SPFreshTest::SetIniKeyValue(path/"indexloader.ini","AsyncAppendQueueSize",q);
 setenv("SPTAG_BLOCK_DELTA_DISABLE_AUTO_COMPACTION","1",1);
 std::shared_ptr<VectorIndex> index;req(VectorIndex::LoadIndex(path.string(),index)==ErrorCode::Success,"normal failure fixture load");subject=static_cast<Index*>(index.get());
 const auto root=subject->GetQueryRootTopologyVersion();auto v=vector();
 setenv("SPTAG_BLOCK_DELTA_FAILPOINT","append_before_prepare_fsync",1);
 auto r=subject->SubmitIndexSPFresh(932100,v.data(),1,100).get();unsetenv("SPTAG_BLOCK_DELTA_FAILPOINT");result("prepare_failed",r);state("prepare_failed");
 req(!r.durable&&!r.published,"failed Prepare never acknowledged durable");
 req(subject->GetQueryRootTopologyVersion()==root,"failed Prepare leaves committed root unchanged");
 req(int(subject->GetQueryRootCommitState())!=0,"mutated but uncommitted append has explicit fence");
 const auto n=subject->GetNumSamples();req(n==10001,"failure occurred after allocation");
 auto next=subject->SubmitIndexSPFresh(932101,v.data(),1,100).get();result("fenced_next",next);
 req(!next.durable&&!next.published&&subject->GetNumSamples()==n,"fenced next request does not allocate");
 req(subject->Checkpoint()!=ErrorCode::Success,"Checkpoint refuses uncommitted mutation");
 req(subject->RecoverQueryRootCommit()!=ErrorCode::Success,"pending recovery cannot invent complete root decision");
 subject=nullptr;index.reset();
 req(VectorIndex::LoadIndex(path.string(),index)==ErrorCode::Success,"normal reopen after failed Prepare");subject=static_cast<Index*>(index.get());state("restored_valid_root");
 req(subject->GetQueryRootTopologyVersion()==root&&subject->GetNumSamples()==10000&&subject->GetMetadata()->Count()==10000,"recovery restores exact prior root allocation");
 snapshot("restored_valid_root");auto valid=subject->SubmitIndexSPFresh(932100,v.data(),1,100).get();result("retry_after_reopen",valid);
 req(valid.durable&&valid.published&&valid.firstVID==10000&&valid.lastVID==10000,"same ID valid after controlled recovery");readExpected(false,10000);
 req(subject->Checkpoint()==ErrorCode::Success,"Checkpoint after valid retry");snapshot("after_checkpoint");subject=nullptr;index.reset();event("END failure fence");
}
BOOST_AUTO_TEST_SUITE_END()
