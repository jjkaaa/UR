from pathlib import Path
import shutil,difflib,json,hashlib
P=Path(__file__).resolve().parent;R=P.parent;S=R/'u1_final_experiment_freeze934_20261119/source/AnnService';D=P/'source/AnnService';shutil.copytree(S,D,dirs_exist_ok=True)
def patch(rel,fn):
 p=D/rel;old=p.read_text();new=fn(old);assert new!=old;p.write_text(new)
def once(s,a,b):assert s.count(a)==1,(a[:70],s.count(a));return s.replace(a,b,1)
header='''#pragma once
#include <cstdint>
extern "C" void u1_evidence_binding(const char*,std::uint64_t,const void*,const void*,int,long long) __attribute__((weak));
extern "C" void u1_evidence_query_begin(std::uint64_t,const void*) __attribute__((weak));
extern "C" bool u1_evidence_componentwise() __attribute__((weak));
extern "C" void u1_evidence_component_step(int) __attribute__((weak));
extern "C" bool u1_evidence_partial_write(std::uint64_t,const char*,std::uint64_t) __attribute__((weak));
extern "C" void u1_evidence_artifact_half(std::uint64_t,const char*,std::uint64_t,std::uint64_t) __attribute__((weak));
extern "C" void u1_evidence_lease_stage(int,const char*) __attribute__((weak));
'''
(D/'inc/Core/SPANN/Evidence984.h').write_text(header)
def block(s):
 s='#include "Evidence984.h"\n'+s
 s=once(s,'std::uint64_t Epoch() const { return m_root == nullptr ? 0 : m_root->epoch; }','std::uint64_t Epoch() const { return m_root == nullptr ? 0 : m_root->epoch; }\n            const void* EvidenceIdentity() const { return m_root.get(); }')
 a='''return found == m_root->shards[mapped->second]->baseVersions.end() ? routeID : found->second;'''
 b='''const auto base = found == m_root->shards[mapped->second]->baseVersions.end() ? routeID : found->second;
                if (::u1_evidence_binding) ::u1_evidence_binding("storage_mapping",0,m_root.get(),m_root.get(),routeID,base);
                return base;''';s=once(s,a,b)
 a='''std::unique_lock<std::shared_mutex> lock(m_writeLock);
            // A registration that loses the retirement race'''
 b='''for (const auto key:keys) if (::u1_evidence_lease_stage) ::u1_evidence_lease_stage(key,"register_attempt_before_lock");
            std::unique_lock<std::shared_mutex> lock(m_writeLock);
            for (const auto key:keys) if (::u1_evidence_lease_stage) ::u1_evidence_lease_stage(key,"register_lock_acquired");
            // A registration that loses the retirement race''';s=once(s,a,b)
 s=once(s,'for (const auto key : keys) if (m_reclaimedBases.count(key) != 0) return {};','for (const auto key : keys) if (m_reclaimedBases.count(key) != 0) { if (::u1_evidence_lease_stage) ::u1_evidence_lease_stage(key,"register_rejected_deleted"); return {}; }')
 s=once(s,'if (!remove(key)) return ReclaimResult::Failed;','if (!remove(key)) return ReclaimResult::Failed;\n            if (::u1_evidence_lease_stage) ::u1_evidence_lease_stage(key,"remove_callback_succeeded_locked");')
 return s
patch('inc/Core/SPANN/BlockDeltaDirectory.h',block)
def root(s):
 a='''bool Valid() const { return m_root != nullptr; }'''
 b=a+'''
            const void* EvidenceObject(int layer) const {
                if (!m_root) return nullptr;
                switch(layer){case 0:return m_root.get();case 1:return m_root->bktQueryState&&m_root->bktQueryState->Valid()?m_root->bktQueryState->Evaluator().get():m_root->headIndex.get();case 2:return m_root->headRouting.get();case 3:return m_root->translation.get();case 4:return m_root->postingMetadata.get();case 5:return m_root->blockDelta.EvidenceIdentity();case 6:return m_root->versionVisibility.get();default:return nullptr;}
            }
''';assert s.count(a)==2;left,_,right=s.rpartition(a);s=left+b+right
 s=once(s,'const auto found = m_root->headRouting->find(headID);','if (::u1_evidence_binding) ::u1_evidence_binding("routing",TopologyVersion(),m_root.get(),m_root->headRouting.get(),headID,-1);\n                const auto found = m_root->headRouting->find(headID);')
 s=once(s,'return (*m_root->translation)[headID];','const auto value=(*m_root->translation)[headID];\n                if (::u1_evidence_binding) ::u1_evidence_binding("translation",TopologyVersion(),m_root.get(),m_root->translation.get(),headID,value);\n                return value;')
 a='''return found == m_root->postingMetadata->end() ? nullptr : &found->second;''';b='''if (::u1_evidence_binding) ::u1_evidence_binding("posting_metadata",TopologyVersion(),m_root.get(),m_root->postingMetadata.get(),routeID,found==m_root->postingMetadata->end()?-1:found->second.physicalBaseKey);
                return found == m_root->postingMetadata->end() ? nullptr : &found->second;''';s=once(s,a,b)
 a='''bool Deleted(SizeType vectorID) const
            {
                return''';b='''bool Deleted(SizeType vectorID) const
            {
                if (m_root && ::u1_evidence_binding) ::u1_evidence_binding("visibility",TopologyVersion(),m_root.get(),m_root->versionVisibility.get(),vectorID,-1);
                return''';s=once(s,a,b)
 return s
patch('inc/Core/SPANN/QueryRoot.h',root)
patch('inc/Core/SPANN/Index.h',lambda s:once(s,'    public:\n        // Must be called immediately', '    public:\n        QueryRootDirectory::Snapshot EvidenceSnapshotForTesting() const { return m_queryRoots ? m_queryRoots->AcquireSnapshot() : QueryRootDirectory::Snapshot{}; }\n        // Must be called immediately'))
patch('inc/Core/SPANN/ExtraDynamicSearcher.h',lambda s:once(s,'        std::vector<SizeType> GetLiveStorageKeysForTesting() const override','        BlockDeltaDirectory* EvidenceDirectoryForTesting() const { return m_blockDeltaDirectory.get(); }\n        std::vector<SizeType> GetLiveStorageKeysForTesting() const override'))
def spann(s):
 a='''auto queryRoot = m_queryRoots == nullptr ? QueryRootDirectory::Snapshot{} : m_queryRoots->AcquireSnapshot();''';at=s.index('ErrorCode Index<T>::SearchIndexWithStatsAndEvaluator(');s=s[:at]+s[at:].replace(a,a+'\n    if (::u1_evidence_query_begin && queryRoot.Valid()) ::u1_evidence_query_begin(queryRoot.TopologyVersion(),queryRoot.EvidenceObject(0));',1)
 a='''if ((ret = headIndex->SearchIndex(*p_queryResults)) != ErrorCode::Success)''';s=once(s,a,'''if (::u1_evidence_binding && queryRoot.Valid()) ::u1_evidence_binding("navigation",queryRoot.TopologyVersion(),queryRoot.EvidenceObject(0),headIndex.get(),-1,-1);
    '''+a)
 a='''if (!m_queryRoots->Publish(std::move(candidate)))''';b='''bool evidencePublished;
    if (::u1_evidence_componentwise && ::u1_evidence_componentwise()) {
        int step=0;
        evidencePublished=m_queryRoots->PublishComponentwiseForTesting(candidate,[&](const QueryRootDirectory::Snapshot&){if (::u1_evidence_component_step) ::u1_evidence_component_step(++step);});
    } else evidencePublished=m_queryRoots->Publish(std::move(candidate));
    if (!evidencePublished)''';s=once(s,a,b)
 return s
patch('src/Core/SPANN/SPANNIndex.cpp',spann)
def manifest(s):
 s='#include "Evidence984.h"\n'+s
 a='''output.write(values[i]->data(), static_cast<std::streamsize>(values[i]->size()));''';b='''if (::u1_evidence_partial_write && ::u1_evidence_partial_write(descriptor.rootVersion,names[i],values[i]->size()) && values[i]->size()>1) {
                    const auto half=values[i]->size()/2;
                    output.write(values[i]->data(),static_cast<std::streamsize>(half));output.flush();
                    if (::u1_evidence_artifact_half) ::u1_evidence_artifact_half(descriptor.rootVersion,names[i],half,values[i]->size());
                    output.write(values[i]->data()+half,static_cast<std::streamsize>(values[i]->size()-half));
                } else output.write(values[i]->data(), static_cast<std::streamsize>(values[i]->size()));''';s=once(s,a,b);return s
patch('inc/Core/SPANN/QueryRootManifest.h',manifest)
diff=[]
for p in sorted(D.rglob('*')):
 if not p.is_file():continue
 old=S/p.relative_to(D);a=old.read_text()if old.exists()else'';b=p.read_text()
 if a!=b:diff.extend(difflib.unified_diff(a.splitlines(True),b.splitlines(True),fromfile='frozen/'+str(p.relative_to(D)),tofile='observation984/'+str(p.relative_to(D))))
(P/'observation-vs-frozen.diff').write_text(''.join(diff));print('observation tree prepared; production original untouched')
