from pathlib import Path
import difflib
P=Path(__file__).resolve().parent;R=P.parent;B=R/'u1_core_evidence984_20261125';old=(B/'controller.py').read_text();s=old.replace('WORK=2684354560;RETAIN=268435456','WORK=1342177280;RETAIN=134217728')
s=s.replace("STAGES=['query-positive','query-negative','ART_bkt'","STAGES=['old-ART_bkt-supplement','ART_bkt'")
s=s.replace("'evidence984','split-probe981'","'evidence984','evidence985','split-probe981'")
s=s.replace("elf=P/'bin/evidence984'","elf=P/'bin/evidence985'")
s=s.replace("'SPTAG_QUERY_ROOT_QUERY_HOLD_MS':'0'","'SPTAG_QUERY_ROOT_QUERY_HOLD_MS':'0','U1_EXPECTED_METADATA_DATA':str(P/'inputs/metadata.bin'),'U1_EXPECTED_METADATA_INDEX':str(P/'inputs/metadataIndex.bin')")
s=s.replace("for name,h in proof['source_sha256'].items():assert sha(Path(name))==h,('mother/input changed',name)","for name,h in proof['source_sha256'].items():assert sha(Path(name))==h,('mother/input changed',name)\n assert not(M/'query_root.manifest').exists(),'clean mother must remain legacy10K, not updated index'\n for name in ['metadata.bin','metadataIndex.bin']:assert sha(P/'inputs'/name)==sha(M/name),'canonical metadata input'\n assert (P/'receipts/offline-old-ART_bkt.json').is_file()")
start=s.index('def run():');end=s.index("if __name__=='__main__':",start)
new=r'''
def retain_before_recovery(case,arm,label):
 import gzip
 dest=arm/label;dest.mkdir();items=[]
 for f in sorted(case.rglob('*')):
  assert not f.is_symlink()
  if not f.is_file():continue
  row={'relative_path':str(f.relative_to(case)),'bytes':f.stat().st_size,'SHA256':sha(f),'archive_file':None}
  if f.stat().st_size<=8*1024**2:
   dst=dest/f.relative_to(case);dst.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(f,dst);row['archive_file']=str(dst)
  elif f.stat().st_size<=32*1024**2:
   dst=dest/(str(f.relative_to(case))+'.gz');dst.parent.mkdir(parents=True,exist_ok=True)
   with f.open('rb')as a,gzip.open(dst,'wb',compresslevel=1)as b:shutil.copyfileobj(a,b)
   row['archive_file']=str(dst)
  items.append(row)
 js(arm/(label+'-identity.json'),{'case':str(case),'policy':'before independent recovery, read-only raw small artifacts plus hashes for bulk pool; no source modifications','files':items,'journal_frames':frames(case)})
 return items

def validate_full(arm,result,expected_updates,expected_root,bootstrap_before):
 v=json.loads((result/'validation.json').read_text());state=json.loads((result/'validation-state-before.json').read_text());load=json.loads((result/'load-state.json').read_text());n=10000+expected_updates
 assert v['initial_vectors_checked']==10000 and v['updates_checked']==expected_updates and v['distinct_content_backed_VIDs']==n and v['checksums']and v['all_physical_records_accounted']and v['routes_planned']==v['routes_completed']>0
 assert state['samples']==state['logical_visibility_slots']==state['logical_visible_count']==state['metadata_API_count']==n
 if expected_root:assert state['root']==expected_root and load['root']==expected_root
 if state['root_MetadataState_present']:
  assert state['root_metadata_count']==n and state['root_metadata_status']=='bound'
 else:
  assert expected_root==1 and expected_updates==0 and state['root_metadata_count']is None and state['root_metadata_status']=='not_bound'
  assert bootstrap_before,'null MetadataState requires authenticated bootstrap, not a general exemption'
  assert state['legacy_metadata_file_count']==10000
 meta=list(csv.DictReader((result/'metadata-content.csv').open()));assert len(meta)==n and {int(r['VID'])for r in meta}==set(range(n))and all(r['API_content_match']=='1'and(r['bound_content_match']=='1'if state['root_MetadataState_present']else r['bound_content_match']=='')for r in meta)
 qmeta=list(csv.DictReader((result/'query-metadata.csv').open()));assert len(qmeta)==20 and all(r['content_match']=='1'for r in qmeta)
 q=list(csv.DictReader((result/'queries.csv').open()));assert q and all(r['error_code']=='0'for r in q)
 js(arm/'full-validation-acceptance.json',{'status':'PASS','state_before_full_scan':state,'state_at_load':load,'vector_validation':v,'metadata_records_checked':n,'metadata_API_and_optional_bound_state_bytes_all_match':True,'metadata_returning_query_checked':True,'bootstrap_legacy_exception_authenticated':bootstrap_before and not state['root_MetadataState_present'],'not_count_only':True})
 return v,state,load

def bootstrap_auth(case):
 f=frames(case);assert any(r['state']==1 and r['root']==1 and r['parent']==0 for r in f)
 b=(case/'query_root.manifest/roots/1/visibility').read_bytes();version,n=struct.unpack_from('<IQ',b);assert version==1 and n==10000;size,hash_=struct.unpack_from('<QQ',b,12+n);assert size==hash_==0
 return True

def run():
 assert not(P/'run.claim').exists();preflight();(P/'run.claim').write_text(str(time.time_ns()));E=P/'execution';E.mkdir();results=[]
 try:
  for name in STAGES:
   assert free()>=GUARD+WORK,('next-stage capacity',free());arm=E/name;arm.mkdir();case=arm/'case'
   if name=='old-ART_bkt-supplement':
    source=R/'u1_core_evidence984_20261125/execution/ART_bkt/case';copycase(source,case);auth=bootstrap_auth(case);retain_before_recovery(case,arm,'before-supplement')
    native(arm,'recover',case,arm/'recover','0');v,state,load=validate_full(arm,arm/'recover',0,1,auth)
    trace=(arm/'recover/file-access.trace').read_text();original=R/'u1_core_evidence984_20261125/execution/ART_bkt';writes=[l for l in trace.splitlines()if str(original)+'/'in l and any(x in l for x in ['O_WRONLY','O_RDWR','rename(','unlink('])];assert not writes,writes[:3]
    result={'name':name,'status':'PASS','native_exit':0,'full_content':v,'metadata_state':state,'load_root':load['root'],'post_close_root':frames(case)[-1]['root'],'original984_FAIL_unchanged':True,'supplementary_validation_only':True};js(arm/'acceptance.json',result);retire(case,arm,'case')
   elif name.startswith('ART_')or name in ['C1','C2','C3','C4']:
    copycase(M,case);native(arm,'crash',case,arm/'capture',name,kill_site=name);before=frames(case);js(arm/'journal-after-kill.json',before);auth=bootstrap_auth(case);retain_before_recovery(case,arm,'before-recovery')
    expected=0 if name in ['ART_bkt','ART_block_delta','C1']else 1;native(arm,'recover',case,arm/'recover',str(expected));v,state,load=validate_full(arm,arm/'recover',expected,2 if expected else 1,auth)
    result={'name':name,'status':'PASS','capture_native_exit':-9,'recovery_native_exit':0,'END':True,'full_content':v,'metadata_state':state,'load_root':load['root'],'post_close_root':frames(case)[-1]['root'],'independent_recovery_process':True,'single_work_copy':'same index path reopened by independent process, raw/hash snapshot taken before recovery','site':json.loads((arm/'capture/before-kill.json').read_text())};js(arm/'acceptance.json',result);retire(case,arm,'case')
   else:
    copycase(M,case);kind=name.replace('-','_');native(arm,kind,case,arm/'run','-');v,state,load=validate_full(arm,arm/'run',3,0,False)
    events=list(csv.DictReader((arm/'run/events.tsv').open(),delimiter='\t'));raw=(arm/'run/events.tsv').read_text();final=next(r for r in events if r['event']=='final_normal_checkpoint_finished');assert 'live=0'in final['detail']
    if kind=='reclaim_race':
     order={r['event']:int(r['sequence'])for r in events if r['event']in ['register_attempt_before_lock','remove_callback_succeeded_locked','register_lock_acquired','register_rejected_deleted','late_registration_return']}
     assert order['register_attempt_before_lock']<order['remove_callback_succeeded_locked']<order['register_lock_acquired']<order['register_rejected_deleted']<order['late_registration_return']
    result={'name':name,'status':'PASS','native_exit':0,'full_content':v,'metadata_state':state,'actual_storage_backend':'FileIO','extra_token_controlled':kind!='root_protection','post_close_root':frames(case)[-1]['root']};js(arm/'acceptance.json',result);retire(case,arm,'case')
   results.append(result);js(P/'progress.json',{'completed':results,'next_stage':STAGES[len(results)]if len(results)<len(STAGES)else None,'updated_monotonic_ns':time.monotonic_ns()})
  assert sha(F/'bin/libSPTAG_append933.a')==LIBSHA;js(P/'completion.json',{'status':'PASS_ALL_10_CONTINUATION_CASES','results':results,'ANN_positive_negative_not_rerun':True,'original984_FAIL_preserved':True});return 0
 except BaseException as e:
  js(P/'first-unexpected-failure.json',{'error':repr(e),'failed_stage':name if 'name'in locals()else None,'completed_stages':[r['name']for r in results],'no_retry':True,'remaining_not_run':STAGES[len(results)+1:],'free_B':free()});raise

'''
s=s[:start]+new+'\n'+s[end:]
(P/'controller.py').write_text(s);(P/'controller-vs984.diff').write_text(''.join(difflib.unified_diff(old.splitlines(True),s.splitlines(True),fromfile='984/controller.py',tofile='985/controller.py')))
h=(B/'host-entry.sh').read_text().replace('u1_core_evidence984_20261125','u1_bootstrap_recovery985_20261125').replace('spann-u1-core984-controller','spann-u1-core985-controller')
(P/'host-entry.sh').write_text(h)
print('new controller: old supplemental -> fresh ART_bkt -> frozen remaining5 crash +3 reclamation; no ANN rerun')
