from pathlib import Path
import os,sys,json,csv,hashlib,subprocess,time,shutil,signal,struct,configparser,difflib,tempfile
P=Path(__file__).resolve().parent;R=P.parent;M=R/'official_p0_index';F=R/'u1_final_experiment_freeze934_20261119';BASE=R/'u1_split_route_fix981_20261125/probe/inputs/base.raw';GUARD=30000000000;WORK=2684354560;RETAIN=268435456;LIBSHA='ef031cf2f071a448bb9e6f31847a30386fb0d5349e5612a08c7422e112f5eda1'
STAGES=['query-positive','query-negative','ART_bkt','ART_block_delta','C1','C2','C3','C4','root-protection','lease-protection','reclaim-race']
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
 for name in ['indexloader.ini','ssdmapping','ssdmapping_postings','ssdmapping_postings_blockpool','ssdinfo','checksum','DeletedIDs.bin','metadata.bin','metadataIndex.bin']:
  f=M/name;assert f.is_file()and not f.is_symlink();
  with f.open('rb')as stream:stream.read(1)
 ld=subprocess.run(['ldd',str(P/'bin/evidence984')],capture_output=True,text=True,check=True);assert 'not found'not in ld.stdout
 assert shutil.which('strace'),'strace needed for independent recovery dependency access receipt'
 cmds=subprocess.run(['ps','-eo','pid=,args='],capture_output=True,text=True,check=True).stdout
 conflicts=[]
 for line in cmds.splitlines():
  cols=line.split(maxsplit=1)
  if len(cols)<2:continue
  exe=Path(cols[1].split()[0]).name
  if exe in ['u1-driver','u1-driver961','odin-driver','dgai-driver','spfresh-driver','evidence984','split-probe981']:conflicts.append(line)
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
 out.mkdir();elf=P/'bin/evidence984';argv=[str(elf),mode,str(case),str(out),str(BASE),str(arg)]
 if mode=='recover':argv=['strace','-f','-e','trace=openat,rename,unlink','-o',str(out/'file-access.trace')]+argv
 env=dict(os.environ);env.update({'U1_EVIDENCE984':'1','OMP_NUM_THREADS':'2','SPTAG_QUERY_ROOT_DIAGNOSTICS':'0','SPTAG_QUERY_ROOT_CODEC_READ_VIEW':'1','SPTAG_CONTROL_PLANE_GROWTH_DIAGNOSTICS':'0','SPTAG_QUERY_ROOT_QUERY_HOLD_MS':'0'})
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

def run():
 assert not(P/'run.claim').exists();preflight();(P/'run.claim').write_text(str(time.time_ns()));E=P/'execution';E.mkdir();results=[]
 try:
  for name in STAGES:
   assert free()>=GUARD+WORK,('next-stage capacity',free());arm=E/name;arm.mkdir();case=arm/'case';copycase(M,case)
   if name.startswith('query-'):
    kind=name.split('-')[1];native(arm,kind,case,arm/'run','-');checkBindings(arm,kind);v=json.loads((arm/'run/validation.json').read_text());assert v['initial_vectors_checked']==10000 and v['updates_checked']==1
    result={'name':name,'status':'PASS','native_exit':0,'expected_negative_detection':kind=='negative','full_content':v};js(arm/'acceptance.json',result);retire(case,arm,'case')
   elif name.startswith('ART_')or name in ['C1','C2','C3','C4']:
    native(arm,'crash',case,arm/'capture',name,kill_site=name);before=frames(case);js(arm/'journal-after-kill.json',before);recovery=arm/'recovery-case';copycase(case,recovery);expected=0 if name in ['ART_bkt','ART_block_delta','C1']else 1
    native(arm,'recover',recovery,arm/'recover',str(expected));v=json.loads((arm/'recover/validation.json').read_text());assert v['initial_vectors_checked']==10000 and v['updates_checked']==expected and v['distinct_content_backed_VIDs']==10000+expected and v['checksums'] and v['all_physical_records_accounted']
    trace=(arm/'recover/file-access.trace').read_text();writes=[l for l in trace.splitlines()if str(case)+'/'in l and any(x in l for x in ['O_WRONLY','O_RDWR','rename(','unlink('])];assert not writes,('recovery writes capture',writes[:3]);outside=[l for l in trace.splitlines()if str(case)+'/'in l];js(arm/'recovery-dependency-access.json',{'capture_namespace_accesses':outside,'capture_write_accesses':writes,'note':'if any read outside recovery copy, report before claiming self-contained recovery'})
    result={'name':name,'status':'PASS','capture_native_exit':-9,'recovery_native_exit':0,'END':True,'full_content':v,'independent_recovery':True,'site':json.loads((arm/'capture/before-kill.json').read_text())};js(arm/'acceptance.json',result);retire(case,arm,'capture');retire(recovery,arm,'recovery')
   else:
    kind=name.replace('-','_');native(arm,kind,case,arm/'run','-');v=json.loads((arm/'run/validation.json').read_text());assert v['updates_checked']==3 and v['distinct_content_backed_VIDs']==10003
    event=(arm/'run/events.tsv').read_text();assert '\tfinal_normal_checkpoint_finished\t'in event and 'live=0'in event
    if kind=='reclaim_race':assert '\tregister_attempt_before_lock\t'in event and '\tremove_callback_succeeded_locked\t'in event and '\tregister_rejected_deleted\t'in event
    result={'name':name,'status':'PASS','native_exit':0,'full_content':v,'actual_storage_backend':'FileIO','extra_token_controlled':kind!='root_protection'};js(arm/'acceptance.json',result);retire(case,arm,'case')
   results.append(result);js(P/'progress.json',{'completed':results,'next_stage':STAGES[len(results)]if len(results)<len(STAGES)else None,'updated_monotonic_ns':time.monotonic_ns()})
  assert sha(F/'bin/libSPTAG_append933.a')==LIBSHA;js(P/'completion.json',{'status':'PASS_ALL_11_CASES','results':results,'new_performance_experiments':0});return 0
 except BaseException as e:
  js(P/'first-unexpected-failure.json',{'error':repr(e),'failed_stage':name if 'name'in locals()else None,'completed_stages':[r['name']for r in results],'no_retry':True,'remaining_not_run':STAGES[len(results)+1:],'free_B':free()});raise

if __name__=='__main__':
 try:
  if sys.argv[1:]==['preflight']:print(json.dumps(preflight(),indent=2))
  elif sys.argv[1:]==['run']:sys.exit(run())
  else:raise RuntimeError('preflight or run required')
 except Exception as e:print(repr(e),file=sys.stderr);sys.exit(1)
