from pathlib import Path
import json,csv,hashlib,struct,collections,shutil,re
P=Path(__file__).resolve().parent;R=P.parent;O=P/'delivery';O.mkdir(exist_ok=True);E=P/'execution';F=R/'u1_final_experiment_freeze934_20261119'
def h(p):
 z=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(4<<20),b''):z.update(b)
 return z.hexdigest()
def read(p,delimiter=','):return list(csv.DictReader(p.open(),delimiter=delimiter))
def write(name,rows):
 assert rows,name
 with(O/name).open('w',newline='')as f:w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
ident=json.loads((P/'identity.json').read_text());assert h(Path(ident['ELF']))==ident['ELF_SHA256']and h(Path(ident['observation_library']))==ident['observation_library_SHA256'];assert h(F/'bin/libSPTAG_append933.a')==ident['production_frozen_library_SHA256']
evidence={}
def ev(p,claims):
 p=Path(p);assert p.is_file(),p
 if str(p)not in evidence:evidence[str(p)]={'source_path':str(p),'bytes':p.stat().st_size,'SHA256':h(p),'claims':set()}
 evidence[str(p)]['claims'].add(claims);return p
qb=[];qs=[];full=[];accept=[];queryresults=[];phys=[];catalogs=[];qe=[]
layers=['navigation','routing','translation','posting_metadata','storage_mapping','visibility']
for name in ['query-positive','query-negative']:
 a=E/name;d=a/'run';acc=json.loads(ev(a/'acceptance.json','native success').read_text());ex=json.loads(ev(d/'exit.json','native success').read_text());assert acc['status']=='PASS'and ex['returncode']==0 and ev(d/'END','native success').is_file();mode=name.split('-')[1]
 b=read(ev(d/'query-bindings.csv','actual query binding'));rawq=read(ev(d/'queries.csv','actual query counts'));res=read(ev(d/'query-results.csv','actual query returned IDs/distances'));events=read(ev(d/'events.tsv','controlled overlap'),delimiter='\t');rt=read(ev(d/'root-catalog.csv','legitimate immutable root object catalog'));ph=read(ev(d/'physical-accesses.csv','actual FileIO physical page accesses'))
 pid=json.loads((d/'resources.jsonl').read_text().splitlines()[0])['native_pid'];agg=json.loads(ev(a/'binding-acceptance.json','binding assertions').read_text());val=json.loads(ev(d/'validation.json','all initial/update content').read_text());assert all(r['match']=='1'for r in res)
 raw_by_id={q['query_id']:q for q in rawq};targeted=[q for q in rawq if int(q['query_id'])>0];validationOnly=[q for q in rawq if q['query_id']=='0'];assert len(targeted)==(2 if mode=='positive'else 1)
 targetrows=[r for r in b if int(r['query_id'])>0];badqueries={r['query_id']for r in targetrows if r['legal_binding']=='0'}
 for i,r in enumerate(b,1):
  owner='BlockDeltaRoot'if r['layer']=='storage_mapping'else'QueryRootState';rkey=r['key']if r['key']!='-1'else'';value=r['resolved_value']if r['layer']in ['translation','posting_metadata','storage_mapping']else''
  qb.append({'case_id':name,'mode':mode,'native_pid':pid,'query_id':r['query_id'],'root_id':r['root_id'],'access_index':i,'monotonic_ns':r['monotonic_ns'],'layer':r['layer'],'access_state':'visited','expected_root_object':r['expected_root_object'],'actual_access_owner_kind':owner,'actual_access_owner':r['actual_root_object'],'expected_bound_object':r['expected_object'],'actual_accessed_object':r['actual_object'],'key':rkey,'resolved_value':value,'binding_legal':r['legal_binding'],'api_start_ns':raw_by_id[r['query_id']]['api_start_ns'],'api_end_ns':raw_by_id[r['query_id']]['api_end_ns'],'query_error_code':raw_by_id[r['query_id']]['error_code'],'source_path':str(d/'query-bindings.csv'),'unknown_reason':'generation not used/not recorded; unkeyed or uncollected value fields blank'if not rkey or not value else''})
 for q in rawq:
  visited={r['layer']for r in b if r['query_id']==q['query_id']}
  for layer in layers:
   if layer in visited:continue
   qb.append({'case_id':name,'mode':mode,'native_pid':pid,'query_id':q['query_id'],'root_id':q['root_id'],'access_index':'','monotonic_ns':'','layer':layer,'access_state':'not_collected'if q['query_id']=='0'else'not_visited','expected_root_object':'','actual_access_owner_kind':'','actual_access_owner':'','expected_bound_object':'','actual_accessed_object':'','key':'','resolved_value':'','binding_legal':'','api_start_ns':q['api_start_ns'],'api_end_ns':q['api_end_ns'],'query_error_code':q['error_code'],'source_path':str(d/'queries.csv'),'unknown_reason':'validation query intentionally used ID0, binding collector disabled; no claim unvisited'if q['query_id']=='0'else'layer has no original access event; do not fabricate complete record'})
 for r in rt:catalogs.append({'case_id':name,'native_pid':pid,**r,'source_path':str(d/'root-catalog.csv')})
 for r in res:queryresults.append({'case_id':name,'native_pid':pid,**r,'source_path':str(d/'query-results.csv')})
 for r in ph:phys.append({'case_id':name,'native_pid':pid,**r,'global_mapping_scope':'FileIO pages are global physical storage metadata, protected by lease; not asserted immutable QueryRoot object','source_path':str(d/'physical-accesses.csv')})
 for r in events:qe.append({'case_id':name,**r,'time_unit':'monotonic nanoseconds','source_path':str(d/'events.tsv')})
 nav=[r for r in rt if r['layer_index']=='1'];sharedNav=len({r['object_address']for r in nav})==1 and len(nav)>1
 qs.append({'case_id':name,'test_kind':'real ANN + controlled publication','actual_ANN_API_queries':len(rawq),'target_observed_queries':len(targeted),'validation_only_queries':len(validationOnly),'binding_complete_queries':agg['complete_record_queries'],'actual_overlap_queries':agg['actual_overlap_queries'],'inconsistent_queries':len(badqueries),'illegal_access_events':sum(r['legal_binding']=='0'for r in b),'query_errors':sum(int(r['error_code'])!=0 for r in rawq),'all_returned_ID_distance_checks_match':True,'shared_navigation_across_legal_roots':sharedNav if mode=='positive'else'','status':'PASS','source_path':str(a),'unknown_reason':'validation-only query has no binding observations; raw target_found was not requested, not a missing-vector result'})
 assert val['initial_vectors_checked']==10000 and val['updates_checked']==1 and val['distinct_content_backed_VIDs']==10001 and val['checksums']
 full.append({'case_id':name,'phase':'after final publication, before normal close','native_exit':0,'END':True,'load_success':True,'root_observed':val['root'],'initial_vectors_checked':10000,'update_vectors_checked':1,'distinct_content_backed_VIDs':val['distinct_content_backed_VIDs'],'expected_total':10001,'routes_planned':val['routes_planned'],'routes_completed':val['routes_completed'],'all_physical_records_accounted':True,'all_base_checksums':True,'status':'PASS','source_path':str(d),'unknown_reason':''})
 accept.append({'case_id':name,'status':'PASS','native_exit':0,'expected_event':'no illegal bindings'if mode=='positive'else'controlled illegal-binding detection, with query error0','full_content':'10000 initial +1 update checked across all postings/deltas +head','END':True,'paper_support':'controlled two-real-query positive'if mode=='positive'else'controlled single-real-query componentwise negative; not a performance run or observed wrong answer','source_path':str(a),'reason':''})
 for p in d.iterdir():
  if p.is_file():ev(p,'query test raw evidence')
write('query-bindings.csv',qb);write('query-consistency-summary.csv',qs);write('query-results.csv',queryresults);write('physical-accesses.csv',phys);write('root-catalog.csv',catalogs);write('query-publication-events.csv',qe)
# First unexpected recovery failure: preserve both complete index copies and all raw receipts.
case=E/'ART_bkt';capture=case/'capture';recover=case/'recover';before=json.loads(ev(capture/'before-kill.json','confirmed external SIGKILL').read_text());capexit=json.loads(ev(capture/'exit.json','confirmed external SIGKILL').read_text());recexit=json.loads(ev(recover/'exit.json','first recovery FAIL').read_text());failure=ev(recover/'failure.txt','first recovery FAIL').read_text();assert capexit['returncode']==-9 and recexit['returncode']==2 and failure=='count/metadata/visibility'
rootVisibility=[]
for label in ['case','recovery-case']:
 d=case/label;p=d/'query_root.manifest/roots/1/visibility';b=ev(p,'bootstrap root has no bound MetadataState').read_bytes();version,n=struct.unpack_from('<IQ',b);assert version==1;at=12+n;length=struct.unpack_from('<Q',b,at)[0];metadataDir=b[at+8:at+8+length].decode();metadataHash=struct.unpack_from('<Q',b,at+8+length)[0];assert at+16+length==len(b)
 deleted=ev(d/'DeletedIDs.bin','initial legacy count').read_bytes();deletedCount=struct.unpack_from('<i',deleted,4)[0];meta=ev(d/'metadataIndex.bin','initial legacy metadata').read_bytes();metaCount=struct.unpack_from('<Q',meta)[0];rootVisibility.append({'copy':label,'visibility_count':n,'metadata_state_directory':metadataDir,'metadata_hash':metadataHash,'metadata_binding_status':'not_bound'if not metadataDir else'bound','legacy_metadata_count_on_disk':metaCount,'legacy_deletedIDs_count_on_disk':deletedCount,'root_visibility_artifact_SHA256':h(p)})
 assert n==10000 and not metadataDir and metaCount==deletedCount==10000
(O/'first-failure-artifact-analysis.json').write_text(json.dumps({'status':'FACILITY_PRECONDITION_MISMATCH_SUPPORTED','direct_facts':rootVisibility,'load_ready_event':'root=1; LoadIndex success assertion passed','inference':'Decode leaves root.metadataState=null for empty reference; GetQueryRootMetadataCount returns0 sentinel, not actual zero data; combined need(...==10000) fails','not_directly_logged':'individual runtime samples/visibility/metadata getters were not printed before combined assertion','no_full_recovery_content_scan_reached':True,'no_rerun':True},indent=2)+'\n')
crashes=[]
for name in ['ART_bkt','ART_block_delta','C1','C2','C3','C4']:
 actual=name=='ART_bkt';crashes.append({'case_id':name,'observation_ELF_SHA256':ident['ELF_SHA256'],'observation_library_SHA256':ident['observation_library_SHA256'],'injection_position':{'ART_bkt':'inside bkt descriptor artifact write:124/248bytes flushed, before close/fsync','ART_block_delta':'planned: inside block_delta artifact write','C1':'planned: all artifacts+ManifestPrepare complete, before ManifestCommit','C2':'planned: durable ManifestCommit complete, QueryRoot not published','C3':'planned: QueryRoot published, client future not observed','C4':'planned: client successful future observed'}[name],'capture_status':'EXPECTED_INTERRUPT_VERIFIED'if actual else'NOT_RUN','signal_sent':9 if actual else'','native_capture_exit':-9 if actual else'','candidate_root_observed':2 if actual else'','published_root_at_stop':1 if actual else'','durable_candidate_observed':False if actual else'','caller_success_observed':False if actual else'','independent_recovery_process':True if actual else'','recovery_load_success':True if actual else'','recovered_root_observed':1 if actual else'','recovery_native_exit':2 if actual else'','recovery_END':False if actual else'','full_recovery_content_validation':'NOT_REACHED'if actual else'NOT_RUN','case_status':'FAIL'if actual else'NOT_RUN','source_path':str(case)if actual else'','unknown_reason':failure+'; metadata binding precondition mismatch, no full data conclusion'if actual else'stopped after first unexpected ART_bkt recovery failure; no inferred values'})
 if not actual:accept.append({'case_id':name,'status':'NOT_RUN','native_exit':'','expected_event':'external SIGKILL only at confirmed stage','full_content':'','END':'','paper_support':'none from this run','source_path':'','reason':'first unexpected failure stopped sequence'})
write('crash-recovery-cases.csv',crashes)
full.append({'case_id':'ART_bkt','phase':'independent recovery','native_exit':2,'END':False,'load_success':True,'root_observed':1,'initial_vectors_checked':'','update_vectors_checked':'','distinct_content_backed_VIDs':'','expected_total':10000,'routes_planned':'','routes_completed':'','all_physical_records_accounted':'','all_base_checksums':'','status':'NOT_REACHED_FAIL','source_path':str(recover),'unknown_reason':'combined count assertion fails before full scan; root MetadataState absent, not zero metadata records'})
accept.append({'case_id':'ART_bkt','status':'FAIL','native_exit':'capture -9 as expected; recovery2 unexpected','expected_event':'artifact inside-write SIGKILL at root2 with no commit','full_content':'NOT_REACHED','END':False,'paper_support':'stop/capture and old-root LoadIndex only; NOT full recovery PASS','source_path':str(case),'reason':failure+'; legacy bootstrap has no bound MetadataState'})
for p in case.rglob('*'):
 if not p.is_file():continue
 if '/case/'in str(p)or '/recovery-case/'in str(p):
  if p.stat().st_size>8*1024*1024:continue
 ev(p,'first unexpected scene preserved')
write('recovery-content-validation.csv',full)
reclaim=[]
for name in ['root-protection','lease-protection','reclaim-race']:
 reclaim.append({'case_id':name,'evidence_kind':'new observation984 test NOT_RUN','production_or_observation_version':'observation984','status':'NOT_RUN','event_sequence':'','monotonic_ns':'','storage_id':'','root_id':'','root_protection':'','read_protection':'','read_result':'','reclaim_result':'','active_mapping_removed':'','physical_file_deleted':'','filesystem_space_returned':'','source_path':'','unknown_reason':'first unexpected recovery failure stopped sequence'})
 accept.append({'case_id':name,'status':'NOT_RUN','native_exit':'','expected_event':'actual root/token retention and normal FileIO key removal','full_content':'','END':'','paper_support':'no new current-build evidence; historical983 separate','source_path':'','reason':'first unexpected recovery failure'})
write('reclamation-events.csv',reclaim);write('acceptance.csv',accept)
# Historical rows are explicitly separate, never counted as new tests.
H=R/'u1_protocol_claims983_20261125'
for name in ['recovery-cases.csv','reclamation-events.csv','identity.csv','report.md','source-comparison.csv']:
 f=ev(H/name,'historical evidence boundary');shutil.copy2(f,O/('historical983-'+name))
claims=[{'claim':'real ANN uses only objects bound to legitimate held root','direct_evidence':'positive q1 root1 overlapped root2 publish; q2 root2; six visited layers each;0 illegal events','version':'observation984; normal branch inheritsF934','coverage':'2 controlled target queries +1 validation-only query; shared navigation object allowed','status':'SUPPORTED_IN_CONTROLLED_TEST','source_path':str(E/'query-positive')},
 {'claim':'checker detects actual componentwise-published illegal combination','direct_evidence':'negative q11 during first-step pause;6 visited layers;3756 illegal access events;ANN error0,all returned distances match','version':'observation984 negative-only branch','coverage':'1 controlled target query +1 validation-only query; object catalog not numeric generations; no claim returned wrong nearest neighbor','status':'SUPPORTED_AS_BINDING_NEGATIVE','source_path':str(E/'query-negative')},
 {'claim':'artifact-write hard interruption recovers complete committed data','direct_evidence':'bkt half-write confirmed and external SIGKILL; LoadIndex root1 succeeds; validation stopped at metadata count precondition','version':'observation984','coverage':'124 of248 descriptor bytes; other inner write paths not run','status':'NOT_CLOSED_FAIL_PRESERVED','source_path':str(case)},
 {'claim':'post-durable/prepublish, postpublish/preACK and postACK recovery','direct_evidence':'new cases not run; historical983 rows separate','version':'historical890/932/933 vs observation984','coverage':'same baseline recovery code, no new observed matrix PASS','status':'HISTORICAL_ONLY_CURRENT_NEW_MATRIX_PENDING','source_path':str(H/'recovery-cases.csv')},
 {'claim':'current build root-only protection, lease-only protection and final actual key removal','direct_evidence':'not reached this run; older932 R2/R4 behavior and identical relevant source retained','version':'932 historical, observation984 not run','coverage':'controlled extra token / second helper IO, no automatic production lifetime claim','status':'HISTORICAL_ONLY_NEW_TESTS_PENDING','source_path':str(H/'reclamation-events.csv')},
 {'claim':'real FileIO reclaim versus new lease registration serialization','direct_evidence':'new actual-storage race not run; oldR3 callback substitute retained','version':'932 mock; observation984 actual planned','coverage':'cannot promote callback model to physical-delete race','status':'NOT_CLOSED','source_path':str(H/'report.md')}]
write('claim-evidence-matrix.csv',claims)
ids=[{'role':'formal frozen production library','path':ident['production_frozen_library'],'SHA256':ident['production_frozen_library_SHA256'],'relation':'unchanged, no negative/observation patch applied','git_commit':'','unknown_reason':'preserved snapshot has no available Git metadata'}, {'role':'new observation library','path':ident['observation_library'],'SHA256':ident['observation_library_SHA256'],'relation':'six O3 production objects rebuilt from independent211-file tree, default-off hooks and test-only componentwise branch; see diff','git_commit':'','unknown_reason':''}, {'role':'new test ELF','path':ident['ELF'],'SHA256':ident['ELF_SHA256'],'relation':'O1 test driver linked same observation library for all new cases','git_commit':'','unknown_reason':''}, {'role':'test source','path':str(P/'source/evidence.cpp'),'SHA256':h(P/'source/evidence.cpp'),'relation':'frozen executed source, not changed after failure','git_commit':'','unknown_reason':''}]
for f in [P/'controller.py',P/'host-entry.sh',P/'observation-vs-frozen.diff',P/'identity.json',P/'preflight.json',P/'execution-contract.md',R/'u1_split_route_fix981_20261125/probe/inputs/base.raw',R/'u1_split_route_fix981_20261125/probe/mother-content-proof.json']:
 ev(f,'identity/input/config');ids.append({'role':'test facility/input identity','path':str(f),'SHA256':h(f),'relation':'see execution contract','git_commit':'','unknown_reason':''})
for name in ['query-positive','query-negative']:
 f=E/name/'retained-case/indexloader.ini';ev(f,'effective config');ids.append({'role':name+' config','path':str(f),'SHA256':h(f),'relation':'FIFO4;64/512;configured in independent case','git_commit':'','unknown_reason':''})
for f in [case/'case/indexloader.ini',case/'recovery-case/indexloader.ini']:
 ev(f,'crash/recovery config');ids.append({'role':'effective failed-case config','path':str(f),'SHA256':h(f),'relation':'new copies, paths distinct, no shared inode with mother','git_commit':'','unknown_reason':''})
write('identity.csv',ids)
for name in ['first-unexpected-failure.json','progress.json','controller.stderr','controller.stdout','execution-contract.md','observation-vs-frozen.diff','identity.json']:
 ev(P/name,'execution control/identity')
for f in (P/'receipts').glob('*'):
 if f.is_file():ev(f,'build/facility/native host receipts')
# Hash all failure files without altering them; index bulk files are listed, not copied into text package.
manifest=[]
for label in ['case','recovery-case']:
 d=case/label
 for f in sorted(d.rglob('*')):
  assert not f.is_symlink()
  if f.is_file():manifest.append({'copy':label,'relative_path':str(f.relative_to(d)),'bytes':f.stat().st_size,'allocated_B':f.stat().st_blocks*512,'SHA256':h(f),'inode':f.stat().st_ino,'nlink':f.stat().st_nlink})
write('failed-scenes-SHA256.csv',manifest)
# No large binaries, index blobs, or raw input are included.
for src,record in evidence.items():
 f=Path(src)
 if f.stat().st_size>8*1024*1024:continue
 rel=f.relative_to(R);dest=O/'evidence'/rel;dest.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(f,dest)
write('evidence-index.csv',[{'source_path':r['source_path'],'bytes':r['bytes'],'SHA256':r['SHA256'],'claim_mapping':';'.join(sorted(r['claims']))}for r in evidence.values()])
print('offline export',len(qb),'bindings including validation-only blanks;',len(evidence),'evidence files;',len(manifest),'preserved failure files')
