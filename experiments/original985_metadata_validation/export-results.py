from pathlib import Path
import csv,json,hashlib,shutil,re,zipfile
P=Path(__file__).resolve().parent;R=P.parent;B=R/'u1_core_evidence984_20261125';O=P/'delivery';O.mkdir(exist_ok=True)
def h(p):
 a=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(4<<20),b''):a.update(b)
 return a.hexdigest()
def rows(p,delimiter=','):return list(csv.DictReader(p.open(),delimiter=delimiter))
def wr(n,rs):
 assert rs,n
 fields=list(dict.fromkeys(k for r in rs for k in r))
 with(O/n).open('w',newline='')as f:
  w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rs)
ident=json.loads((P/'identity.json').read_text());comp=json.loads((P/'completion.json').read_text());assert comp['status']=='PASS_ALL_10_CONTINUATION_CASES'
# Immutable historical FAIL, and existing controlled ANN observations, kept separately.
for name in ['query-bindings.csv','query-consistency-summary.csv','query-publication-events.csv','query-results.csv','physical-accesses.csv','root-catalog.csv']:
 shutil.copyfile(B/'delivery'/name,O/name)
shutil.copyfile(B/'delivery/acceptance.csv',O/'historical984-acceptance.csv')
shutil.copyfile(B/'delivery/crash-recovery-cases.csv',O/'historical984-crash-recovery-cases.csv')
accept=[r for r in rows(B/'delivery/acceptance.csv')if r['case_id'].startswith('query-')]
accept.append({'case_id':'historical984/ART_bkt','status':'FAIL_PRESERVED','native_exit':2,'full_content':'not reached','END':False,'source_path':str(B/'execution/ART_bkt'),'reason':'combined bound-MetadataState count assertion; original FAIL never overwritten'})
crashes=[];full=[];states=[];reclaim=[];integrity=[]
stages={
'ART_bkt':'inside bkt descriptor write, partial flushed before close/fsync',
'ART_block_delta':'inside block_delta artifact write, partial flushed before close/fsync',
'C1':'artifacts and prepare complete, before ManifestCommit',
'C2':'ManifestCommit durable, before QueryRoot publish',
'C3':'QueryRoot published, before caller success observed',
'C4':'caller successfully observed durable/published result'}
for a in comp['results']:
 n=a['name'];arm=P/'execution'/n;d=arm/('run'if 'native_exit'in a and n!='old-ART_bkt-supplement'else'recover');ex=json.loads((d/'exit.json').read_text());assert ex['returncode']==0 and ex['END']and(d/'END').is_file()
 v=a['full_content'];s=a['metadata_state'];assert v['distinct_content_backed_VIDs']==v['samples'];assert len(rows(d/'content-validation.csv'))>=v['samples']
 full.append({'case_id':n,'native_exit':0,'END':True,'loaded_root':json.loads((d/'load-state.json').read_text())['root'],'validation_root':v['root'],'post_close_root':a['post_close_root'],'initial_vectors_checked':v['initial_vectors_checked'],'updates_checked':v['updates_checked'],'distinct_content_backed_VIDs':v['distinct_content_backed_VIDs'],'routes_planned':v['routes_planned'],'routes_completed':v['routes_completed'],'all_physical_records_accounted':v['all_physical_records_accounted'],'checksums':v['checksums'],'metadata_records_byte_checked':s['metadata_API_count'],'query_return_metadata_checked':20,'status':'PASS','source_path':str(d),'scope':'all known initial vectors and all test updates, exact vector bytes/hash, VID/version/visibility; all metadata API bytes, optional bound metadata bytes; 20 returned query IDs/distances/metadata; not an ANN Recall benchmark'})
 states.append({'case_id':n,**s,'post_close_root':a['post_close_root'],'root_metadata_count_unknown_reason':'not bound; not zero records'if s['root_metadata_count']is None else'','source_path':str(d/'validation-state-before.json')})
 accept.append({'case_id':n,'status':'PASS','native_exit':'capture -9 expected; recovery0'if n in stages else 0,'expected_event':stages.get(n,'controlled normal FileIO retirement'if n!='old-ART_bkt-supplement'else'supplemental recovery on independent copy of original capture'),'full_content':v['samples'],'END':True,'paper_support':'observed controlled test only; same observation library with default-off hooks','source_path':str(arm),'reason':'original984 FAIL retained; separate supplemental acceptance'if n=='old-ART_bkt-supplement'else''})
 if n in stages:
  b=a['site'];c=json.loads((arm/'capture/exit.json').read_text());assert c['returncode']==-9 and c['expected_SIGKILL_sent'];assert a['load_root']==(2 if b['durable_candidate']else 1)
  stop=b['point'];capture_events=rows(arm/'capture/events.tsv','\t');partial=next((r['detail']for r in capture_events if r['event']=='artifact_half'),'')
  crashes.append({'case_id':n,'status':'PASS','position':stages[n],'artifact_half_detail':partial,'termination':'external controller SIGKILL after matched stop receipt','signal':9,'capture_exit':-9,'parent_root':1,'candidate_root':stop['candidate_root'],'current_root_at_stop':stop['current_root'],'durable_candidate':b['durable_candidate'],'published_candidate':b['published_candidate'],'caller_success_observed':b['caller_success_observed'],'stop_monotonic_ns':stop['monotonic_ns'],'controller_kill_request_monotonic_ns':b['monotonic_ns'],'independent_process_recovery':True,'recovery_load_success':True,'loaded_root':a['load_root'],'validation_root':v['root'],'post_close_root':a['post_close_root'],'recovered_samples':v['samples'],'initial_content_checked':10000,'update_content_checked':v['updates_checked'],'recovery_exit':0,'END':True,'ELF_SHA256':ident['ELF_SHA256'],'library_SHA256':ident['observation_library_SHA256'],'source_path':str(arm),'coverage_limit':'one descriptor write or block_delta serialization write; other inner artifact/storage writes not tested'if n.startswith('ART')else'caller observation used for ACK boundary; no separate network transport ACK'})
 if n in ['root-protection','lease-protection','reclaim-race']:
  ev=rows(d/'events.tsv','\t');target=next(int(re.search(r'key=(\d+)',r['detail'])[1])for r in ev if r['event']=='target_selected');zero=next(int(r['monotonic_ns'])for r in ev if r['event']=='replacement_published')
  for r in ev:
   detail=r['detail'];m=re.search(r'version_owned=(\d+) leases=(\d+)',detail);live=re.search(r'live=(\d+)',detail);total=re.search(r'(?<!version_owned=)leases=(\d+)',detail)if live else None
   reclaim.append({'case_id':n,'evidence_kind':'controlled actual FileIO storage; held actual root'if n=='root-protection'else'controlled extra actual read-token; actual FileIO storage','event_sequence':r['sequence'],'monotonic_ns':r['monotonic_ns'],'relative_to_replacement_ns':int(r['monotonic_ns'])-zero,'thread_id':r['thread_id'],'event':r['event'],'detail':detail,'storage_id':target,'version_protection_owned':m[1]if m else'','target_key_lease_count':m[2]if m else'','all_keys_active_lease_count':total[1]if total else'','active_key_live':live[1]if live else'','delete_callback_success':True if r['event']=='remove_callback_succeeded_locked'else'','physical_file_deleted':'','filesystem_space_returned':'','unknown_reason':'physical file unlink and filesystem space return not measured; bool version_owned is an eligibility observation, not numeric root reference count; per-key leases differ from global active lease total','source_path':str(d/'events.tsv')})
wr('acceptance.csv',accept);wr('crash-recovery-cases.csv',crashes);wr('recovery-content-validation.csv',full);wr('metadata-state-validation.csv',states);wr('reclamation-events.csv',reclaim)
# Verify historical scene bytes and inode/hard-link identity remained unchanged.
for r in rows(B/'delivery/failed-scenes-SHA256.csv'):
 f=B/'execution/ART_bkt'/r['copy']/r['relative_path'];st=f.stat();assert h(f)==r['SHA256']and st.st_ino==int(r['inode'])and st.st_nlink==int(r['nlink']),f
 integrity.append({'role':'historical984-failed-scene','path':str(f),'SHA256':r['SHA256'],'inode':st.st_ino,'nlink':st.st_nlink,'status':'UNCHANGED'})
for role,key,hashkey in [('production-frozen-library','production_frozen_library','production_frozen_library_SHA256'),('observation-library','observation_library','observation_library_SHA256'),('new-test-ELF','ELF','ELF_SHA256')]:
 f=Path(ident[key]);assert h(f)==ident[hashkey];integrity.append({'role':role,'path':str(f),'SHA256':ident[hashkey],'status':'MATCH'})
proof=json.loads((R/'u1_split_route_fix981_20261125/probe/mother-content-proof.json').read_text())
for name,digest in proof['source_sha256'].items():
 f=Path(name);assert h(f)==digest,f;integrity.append({'role':'clean-mother/input','path':name,'SHA256':digest,'status':'UNCHANGED'})
for name,digest in ident['observation_source_SHA256'].items():assert h(Path(name))==digest,name
wr('final-integrity.csv',integrity)
claims=[
{'claim':'real ANN cross-layer bindings under unified publication','direct_evidence':'two complete controlled real ANN query records; one overlaps publication; zero illegal bindings','version':'observation984 unchanged','status':'SUPPORTED_CONTROLLED_INTERLEAVING','scope':'2 targeted queries, not a statistical general concurrent workload; shared objects judged by root catalog','source_path':str(B/'execution/query-positive')},
{'claim':'checker recognizes componentwise illegal bindings','direct_evidence':'one complete real ANN query, 3756 illegal access events in that one query; no unexpected query error','version':'observation984 negative-only test branch','status':'SUPPORTED_CONTROLLED_NEGATIVE','scope':'1 inconsistent query, not 3756 queries; does not establish wrong nearest-neighbor answer','source_path':str(B/'execution/query-negative')},
{'claim':'durable decision selects old/new root after hard interruption','direct_evidence':'six matched stops and external SIGKILL; independent process recovery and complete contents all PASS','version':'observation984 library + test985 metadata acceptance correction','status':'SUPPORTED_TESTED_SIX_POSITIONS','scope':'bkt and block_delta partial writes; precommit, postcommit/prepublish, postpublish/preobservedACK, postobservedACK; not device power failure or all inner writes','source_path':str(P/'execution')},
{'claim':'bootstrap root without bound MetadataState is not empty data','direct_evidence':'authenticated Bootstrap1+uncommitted2; recovered root1; complete10000 vector+legacy API metadata byte checks and returned metadata','version':'same observation library, corrected test985','status':'SUPPORTED_DIRECT_AND_SOURCE','scope':'specific clean legacy bootstrap with authenticated empty metadata reference; not general missing-metadata bypass','source_path':str(P/'execution/ART_bkt')},
{'claim':'root protection alone prevents old base removal','direct_evidence':'key885 version_owned1 leases0, live1 after Checkpoint; old real ANN read correct; final normal Checkpoint live0','version':'observation984 library + test985','status':'SUPPORTED_CONTROLLED_ACTUAL_FILEIO','scope':'query held before physical lease acquisition; root owns old state','source_path':str(P/'execution/root-protection')},
{'claim':'after version protection expires independent read token prevents removal','direct_evidence':'key885 version_owned0 leases1, live1 through finalize; actual async read2625bytes matches; after last token release normal Checkpoint callback succeeds/live0','version':'observation984 library + test985','status':'SUPPORTED_CONTROLLED_ACTUAL_TOKEN','scope':'test deliberately prolongs actual token after request, helperIO; not proof this lifetime separation necessarily occurs on ordinary production requests','source_path':str(P/'execution/lease-protection')},
{'claim':'registration/deletion serialize including registration after actual removal','direct_evidence':'registration attempt→actual remove success under lock→registration obtains lock→deleted rejection→late token invalid; live0','version':'observation984 library + test985','status':'SUPPORTED_CONTROLLED_ACTUAL_FILEIO','scope':'actual FileIO key removal callback, not mock deletion; backing blockpool file unlink/free-space return not established','source_path':str(P/'execution/reclaim-race')},
{'claim':'physical file deletion and filesystem space return','direct_evidence':'not measured','version':'current observed library','status':'NOT_CLOSED','scope':'active mapping key removal must not be labeled physical backing-file deletion or filesystem return','source_path':str(P/'execution')}
];wr('claim-evidence-matrix.csv',claims)
ids=[]
for r in rows(B/'delivery/identity.csv'):
 if r['role']in ['formal frozen production library','new observation library']:ids.append({**r,'relation':r['relation']+'; reused unchanged in985'})
for role,f in [('new metadata-aware test ELF',P/'bin/evidence985'),('test source',P/'source/evidence.cpp'),('controller',P/'controller.py'),('host entry',P/'host-entry.sh'),('test diff',P/'test-vs984.diff'),('observation production diff',B/'observation-vs-frozen.diff'),('identity manifest',P/'identity.json'),('input vectors',R/'u1_split_route_fix981_20261125/probe/inputs/base.raw')]:ids.append({'role':role,'path':str(f),'SHA256':h(f),'relation':'test-only acceptance or immutable observed production relation; see manifest','git_commit':'','unknown_reason':'source preserved as hashes/snapshot, Git commit unavailable'if role=='test source'else''})
for f in(P/'inputs').iterdir():ids.append({'role':'canonical initial metadata input','path':str(f),'SHA256':h(f),'relation':'byte matched clean mother'})
wr('identity.csv',ids)
# Export concise source evidence with stable line numbers.
extract=[]
for f,ranges in [(P/'source/evidence.cpp',[(49,71),(73,89)]),(B/'source/AnnService/src/Core/SPANN/SPANNIndex.cpp',[(190,204),(380,440)]),(B/'source/AnnService/inc/Core/SPANN/Index.h',[(450,468)])]:
 if not f.exists():continue
 ls=f.read_text().splitlines();extract.append('\n## '+str(f)+'\n')
 for lo,hi in ranges:extract.append('\n```cpp\n'+'\n'.join(f'{i}: {ls[i-1]}'for i in range(lo,min(hi,len(ls))+1))+'\n```\n')
(O/'source-excerpts.md').write_text(''.join(extract))
(O/'CSV-README.md').write_text('''未知项留空并附说明。纳秒为同宿主CLOCK_MONOTONIC；回收relative_to_replacement_ns各自以replacement_published为零点，不能拼成单次生产轨迹。seq用于各用例确定顺序。根保护、独立token保护、登记删除竞争是三个独立场景。time包含测试屏障，不作为性能时长。root_MetadataState_present=false时root_metadata_count为空，不是0。loaded/validation/post_close根分列；正常关闭可能Checkpoint，不能将关闭后的root2当成原未提交候选恢复。target_key_lease_count与all_keys_active_lease_count口径不同。ANN数据直接复用984，不新增查询样本。\n''')
# All evidence used has content hashes; raw traces/records are kept in package, bulk index files only hashes.
evidence=[]
for root in [P/'execution',P/'receipts',B/'execution/query-positive/run',B/'execution/query-negative/run']:
 for f in sorted(root.rglob('*')):
  if not f.is_file():continue
  if f.stat().st_size>32*1024**2:continue
  evidence.append({'source_path':str(f),'bytes':f.stat().st_size,'SHA256':h(f),'claim_mapping':'new acceptance/recovery/metadata/reclamation'if P in f.parents else'ANN controlled positive/negative reused984'})
for f in [P/'identity.json',P/'preflight.json',P/'completion.json',P/'controller.stdout',P/'controller.stderr',P/'execution-contract.md',P/'capacity-budget.md',P/'test-vs984.diff',P/'controller-vs984.diff',P/'source/evidence.cpp',P/'controller.py',P/'host-entry.sh',B/'observation-vs-frozen.diff',B/'delivery/failed-scenes-SHA256.csv',B/'delivery/failure-source-excerpts.md']:
 evidence.append({'source_path':str(f),'bytes':f.stat().st_size,'SHA256':h(f),'claim_mapping':'identity/source/contracts/original FAIL'})
wr('evidence-index.csv',evidence)
for e in evidence:
 f=Path(e['source_path']);dst=O/'evidence'/f.relative_to(R);dst.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(f,dst)
print('EXPORTED',len(crashes),'crash cases;',len(reclaim),'reclamation events;',len(evidence),'raw receipts;',len(integrity),'integrity checks')
