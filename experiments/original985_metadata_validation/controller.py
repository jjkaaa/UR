from pathlib import Path
import os,sys,json,csv,hashlib,subprocess,time,shutil,signal,struct,configparser,difflib,tempfile
P=Path(__file__).resolve().parent;R=P.parent;M=R/'official_p0_index';F=R/'u1_final_experiment_freeze934_20261119';BASE=R/'u1_split_route_fix981_20261125/probe/inputs/base.raw';GUARD=30000000000;WORK=1342177280;RETAIN=134217728;LIBSHA='ef031cf2f071a448bb9e6f31847a30386fb0d5349e5612a08c7422e112f5eda1'
STAGES=['old-ART_bkt-supplement','ART_bkt','ART_block_delta','C1','C2','C3','C4','root-protection','lease-protection','reclaim-race']
def js(p,z):p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(z,indent=2)+'\n')
def sha(p):
 h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(4<<20),b''):h.update(b)
 return h.hexdigest()
def free():s=os.statvfs(P);return s.f_bavail*s.f_frsize
def allocated(d):
 if not d.is_dir():raise RuntimeError('required output/case root missing: '+str(d))
 total=0
 for a,ds,fs in os.walk(d,onerror=lambda e:(_ for _ in()).throw(e)):
  for n in fs:
   try:s=(Path(a)/n).lstat()
   except FileNotFoundError:continue # atomic leaf rename can race enumeration; not all other errors
   if not s.st_mode:raise RuntimeError('unknown stat')
   total+=s.st_blocks*512
 return total

def configure(case):
 f=case/'indexloader.ini';old=f.read_text();s=old
 settings={'IndexDirectory':str(case),'PersistentBufferPath':str(case),'PostingPageLimit':'512','SearchPostingPageLimit':'512','SearchInternalResultNum':'64','DisableReassign':'true','AsyncAppendQueueSize':'4'}
 for key,value in settings.items():
  a=s.splitlines();idx=[i for i,l in enumerate(a)if l.startswith(key+'=')];assert len(idx)==1,(key,idx);a[idx[0]]=key+'='+value;s='\n'.join(a)+'\n'
 if 'EnableBlockDelta='not in s:s=s.replace('[BuildSSDIndex]','[BuildSSDIndex]\nEnableBlockDelta=true\nBlockDeltaCompactionBytes=1073741824')
 else:assert 'EnableBlockDelta=true'in s
 f.write_text(s)
 cfg=configparser.ConfigParser(strict=True);cfg.read(f);assert cfg['Base']['IndexDirectory']==str(case) and cfg['BuildSSDIndex']['PersistentBufferPath']==str(case) and cfg['BuildSSDIndex']['AsyncAppendQueueSize']=='4'
 return ''.join(difflib.unified_diff(old.splitlines(True),s.splitlines(True),fromfile='input-INI',tofile='case-INI'))

def preflight():
 assert sha(F/'bin/libSPTAG_append933.a')==LIBSHA
 ident=json.loads((P/'identity.json').read_text());assert sha(Path(ident['observation_library']))==ident['observation_library_SHA256']and sha(Path(ident['ELF']))==ident['ELF_SHA256']and sha(P/'source/evidence.cpp')==ident['driver_source_SHA256']
 for k,h in ident['observation_source_SHA256'].items():assert sha(Path(k))==h,k
 assert sha(BASE)=='fe8217d6d7faad3ebd04161ed95b4ea56a3171cfc236fb5280c9393b55ccb528'
 proof=json.loads((R/'u1_split_route_fix981_20261125/probe/mother-content-proof.json').read_text());assert proof['status']=='PASS_OFFLINE_PHYSICAL_CONTENT'
 for name,h in proof['source_sha256'].items():assert sha(Path(name))==h,('mother/input changed',name)
 assert not(M/'query_root.manifest').exists(),'clean mother must remain legacy10K, not updated index'
 for name in ['metadata.bin','metadataIndex.bin']:assert sha(P/'inputs'/name)==sha(M/name),'canonical metadata input'
 assert (P/'receipts/offline-old-ART_bkt.json').is_file()
 for name in ['indexloader.ini','ssdmapping','ssdmapping_postings','ssdmapping_postings_blockpool','ssdinfo','checksum','DeletedIDs.bin','metadata.bin','metadataIndex.bin']:
  f=M/name;assert f.is_file()and not f.is_symlink();
  with f.open('rb')as stream:stream.read(1)
 ld=subprocess.run(['ldd',str(P/'bin/evidence985')],capture_output=True,text=True,check=True);assert 'not found'not in ld.stdout
 assert shutil.which('strace'),'strace needed for independent recovery dependency access receipt'
 cmds=subprocess.run(['ps','-eo','pid=,args='],capture_output=True,text=True,check=True).stdout
 conflicts=[]
 for line in cmds.splitlines():
  cols=line.split(maxsplit=1)
  if len(cols)<2:continue
  exe=Path(cols[1].split()[0]).name
  if exe in ['u1-driver','u1-driver961','odin-driver','dgai-driver','spfresh-driver','evidence984','evidence985','split-probe981']:conflicts.append(line)
 assert not conflicts,conflicts
 assert free()>=GUARD+WORK+RETAIN,('space',free(),GUARD+WORK+RETAIN)
 with tempfile.TemporaryDirectory(prefix='preflight-',dir=P)as d:
  case=Path(d)/'case';case.mkdir();shutil.copyfile(M/'indexloader.ini',case/'indexloader.ini');configure(case)
  f=case/'rw';f.write_bytes(b'permissions');
  with f.open('r+b')as stream:assert stream.read()==b'permissions'
  r=case/'renamed';f.rename(r);r.unlink()
 assert not(P/'run.claim').exists(),'no retry/no duplicate entry'
 z={'status':'PASS_PREPARATION_ONLY','free_B':free(),'required_free_B':GUARD+WORK+RETAIN,'guard_B':GUARD,'simultaneous_case_budget_B':WORK,'retained_output_budget_B':RETAIN,'mother_allocated_B':allocated(M),'ldd':ld.stdout,'conflicts':conflicts,'stages':STAGES,'business_started':False,'frozen_library_SHA256':LIBSHA,'independent_recovery':'new child process on new byte-copy, strace records dependency accesses','default_off':'U1_EVIDENCE984=1 required; negative componentwise flag only in negative child; source hooks weak/null otherwise'};js(P/'preflight.json',z);return z

def copycase(source,dest):
 assert not dest.exists();shutil.copytree(source,dest,copy_function=shutil.copyfile)
 for f in [dest,*dest.rglob('*')]:
  assert not f.is_symlink(),f
  if f.is_file():assert f.stat().st_nlink==1;os.chmod(f,0o640)
  else:os.chmod(f,0o750)
 (dest.parent/('config-'+dest.name+'.diff')).write_text(configure(dest))
 # All files the actual loader may update must open in its real read/write mode; original source untouched.
 for name in ['ssdmapping_postings','ssdmapping','ssdmapping_postings_blockpool','ssdinfo','checksum','DeletedIDs.bin']:
  with(dest/name).open('r+b')as f:f.read(1)

class Unexpected(RuntimeError):pass

def frames(case):
 f=case/'query_root.manifest/query_root.journal';b=f.read_bytes();pos=0;rows=[]
 def fnv(x):
  h=1469598103934665603
  for v in x:h=((h^v)*1099511628211)&((1<<64)-1)
  return h
 while pos<len(b):
  hdr=b[pos:pos+24];assert len(hdr)==24;magic,v,st=struct.unpack_from('<IBB',hdr);assert magic==0x32524d51;size,h=struct.unpack_from('<QQ',hdr,8);data=b[pos+24:pos+24+size];assert len(data)==size and fnv(hdr[:16]+data)==h;root,parent=struct.unpack_from('<QQ',data);rows.append({'offset':pos,'version':v,'state':st,'root':root,'parent':parent,'checksum_ok':True});pos+=24+size
 return rows

def native(arm,mode,case,out,arg,kill_site=None):
 assert case.is_dir()and free()>=GUARD and allocated(arm)<=WORK,'pre-spawn capacity/required case';out.mkdir();elf=P/'bin/evidence985';argv=[str(elf),mode,str(case),str(out),str(BASE),str(arg)]
 if mode=='recover':argv=['strace','-f','-e','trace=openat,rename,unlink','-o',str(out/'file-access.trace')]+argv
 env=dict(os.environ);env.update({'U1_EVIDENCE984':'1','OMP_NUM_THREADS':'2','SPTAG_QUERY_ROOT_DIAGNOSTICS':'0','SPTAG_QUERY_ROOT_CODEC_READ_VIEW':'1','SPTAG_CONTROL_PLANE_GROWTH_DIAGNOSTICS':'0','SPTAG_QUERY_ROOT_QUERY_HOLD_MS':'0','U1_EXPECTED_METADATA_DATA':str(P/'inputs/metadata.bin'),'U1_EXPECTED_METADATA_INDEX':str(P/'inputs/metadataIndex.bin')})
 js(out/'command.json',{'argv':argv,'environment_overrides':{k:v for k,v in env.items()if k.startswith(('U1_','SPTAG_','OMP_'))},'no_retry':True})
 start=time.monotonic();sent=False;point=None
 with(out/'stdout.txt').open('w')as so,(out/'stderr.txt').open('w')as se,(out/'resources.jsonl').open('w')as res:
  proc=subprocess.Popen(argv,stdout=so,stderr=se,env=env,cwd=arm)
  try:
   while proc.poll()is None:
    avail=free();size=allocated(arm);assert avail>=GUARD and size<=WORK,('capacity violation',avail,size)
    usage={}
    for name in ['status','io']:
     try:usage[name]=Path(f'/proc/{proc.pid}/{name}').read_text()
     except FileNotFoundError:usage[name]=None
    res.write(json.dumps({'monotonic_ns':time.monotonic_ns(),'free_B':avail,'arm_allocated_B':size,'native_pid':proc.pid,'proc':usage})+'\n');res.flush()
    if kill_site and not sent and(out/'stop.json').exists():
     point=json.loads((out/'stop.json').read_text());assert point['point']==kill_site and point['pid']==proc.pid and point['candidate_root']==2
     before=frames(case);committed=any(r['state']==5 and r['root']==2 for r in before);assert committed==(kill_site in ['C2','C3','C4'])
     assert point['current_root']==(2 if kill_site in ['C3','C4']else 1)
     ack=(out/'caller-success.json').exists();assert ack==(kill_site=='C4')
     if kill_site.startswith('ART_'):
      name=kill_site[4:];ev=(out/'events.tsv').read_text();line=next(l for l in ev.splitlines()if '\tartifact_half\t'in l);detail=line.split('\t',4)[4];import re
      partial,total=map(int,re.search(r'bytes=(\d+) total=(\d+)',detail).groups());assert(case/f'query_root.manifest/roots/2/{name}').stat().st_size==partial and 0<partial<total
     js(out/'before-kill.json',{'point':point,'journal_frames':before,'durable_candidate':committed,'published_candidate':point['current_root']==2,'caller_success_observed':ack,'signal_to_send':9,'target_pid':proc.pid,'monotonic_ns':time.monotonic_ns()})
     proc.send_signal(signal.SIGKILL);sent=True
    if time.monotonic()-start>180:raise Unexpected('native watchdog exceeded180s')
    time.sleep(.2)
   rc=proc.wait()
  except BaseException:
   if proc.poll()is None:proc.kill();proc.wait()
   js(out/'unexpected-supervision.json',{'native_returncode':proc.returncode,'sent_expected_SIGKILL':sent,'elapsed_s':time.monotonic()-start});raise
 js(out/'exit.json',{'returncode':rc,'signal':-rc if rc<0 else None,'expected_SIGKILL_sent':sent,'elapsed_s':time.monotonic()-start,'END':(out/'END').exists(),'free_after_B':free()})
 if kill_site:assert sent and rc==-9 and point,('expected interruption did not occur',rc,kill_site)
 else:assert rc==0 and(out/'END').exists(),('unexpected native failure',rc,str(out))
 return rc

def retire(case,arm,label):
 # Only a freshly generated case whose full validation has already PASSED; never any unexpected-failure scene.
 used=[]
 for proc in Path('/proc').iterdir():
  if not proc.name.isdigit():continue
  try:
   for fd in(proc/'fd').iterdir():
    try:p=os.readlink(fd)
    except(FileNotFoundError,PermissionError):continue
    if p==str(case)or p.startswith(str(case)+'/'):used.append(p)
   if str(case)+'/'in(proc/'maps').read_text():used.append(str(proc))
  except(FileNotFoundError,ProcessLookupError,PermissionError):continue
 assert not used,used;dest=arm/('retained-'+label);dest.mkdir();manifest=[]
 for f in case.rglob('*'):
  assert not f.is_symlink()
  if f.is_file():
   assert f.stat().st_nlink==1;manifest.append({'relative_path':str(f.relative_to(case)),'size':f.stat().st_size,'SHA256':sha(f)})
   if f.stat().st_size<=8*1024*1024:
    p=dest/f.relative_to(case);p.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(f,p)
   elif f.stat().st_size<=32*1024*1024:
    import gzip
    p=dest/(str(f.relative_to(case))+'.gz');p.parent.mkdir(parents=True,exist_ok=True)
    with f.open('rb')as src,gzip.open(p,'wb',compresslevel=1)as outgz:shutil.copyfileobj(src,outgz)
 js(arm/('retirement-'+label+'.json'),{'path':str(case),'policy':'only newly generated successful fully validated cases; expected interruption itself is not unexpected FAIL; original historical assets untouched','fd_maps_visible_matches':used,'permissions':'foreign protected /proc entries may be unreadable; all own child processes joined; no external run references generated unique path','files':manifest});shutil.rmtree(case)

def checkBindings(arm,kind):
 rows=list(csv.DictReader((arm/'run/query-bindings.csv').open()));queries=list(csv.DictReader((arm/'run/queries.csv').open()));actual=[q for q in queries if int(q['query_id'])>0];wanted=['navigation','routing','translation','posting_metadata','storage_mapping','visibility'];summary=[]
 for q in actual:
  b=[r for r in rows if r['query_id']==q['query_id']];layers={r['layer']for r in b};complete=set(wanted)<=layers;illegal=sum(r['legal_binding']=='0'for r in b);assert complete,('unvisited layer cannot be filled',layers);assert q['error_code']=='0';assert (illegal==0)if kind=='positive'else(illegal>0)
  summary.append({'query_id':q['query_id'],'root':q['root_id'],'complete_layers':True,'illegal_accesses':illegal,'error_code':0})
 assert len(actual)==(2 if kind=='positive'else 1)
 # Timestamp overlap with actual root publication (C3) or held first component step.
 ev=list(csv.DictReader((arm/'run/events.tsv').open(),delimiter='\t'))
 if kind=='positive':
  publish=[int(r['monotonic_ns'])for r in ev if r['event']=='C3'];assert publish and any(int(q['api_start_ns'])<t<int(q['api_end_ns'])for q in actual for t in publish)
 else:
  first=next(int(r['monotonic_ns'])for r in ev if r['event']=='componentwise_step'and r['detail']=='1');second=next(int(r['monotonic_ns'])for r in ev if r['event']=='componentwise_step'and r['detail']=='2');assert first<int(actual[0]['api_start_ns'])<int(actual[0]['api_end_ns'])<second
 js(arm/'binding-acceptance.json',{'status':'PASS','kind':kind,'actual_queries':len(actual),'complete_record_queries':len(actual),'actual_overlap_queries':1,'queries':summary,'not_token_equality':'exact root catalog component object identity; unchanged shared objects allowed'})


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


if __name__=='__main__':
 try:
  if sys.argv[1:]==['preflight']:print(json.dumps(preflight(),indent=2))
  elif sys.argv[1:]==['run']:sys.exit(run())
  else:raise RuntimeError('preflight or run required')
 except Exception as e:print(repr(e),file=sys.stderr);sys.exit(1)
