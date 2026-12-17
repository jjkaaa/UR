from pathlib import Path
import json,subprocess,os,time,threading,shutil,hashlib,csv,traceback,configparser
P=Path(__file__).parent;M=Path('/home/hadoop/SPANN-source-pristine-u1/official_p0_index');PY='/home/hadoop/anaconda3/bin/python'
def js(p,v):
 with p.open('x')as f:json.dump(v,f,indent=2)
def h(p):
 a=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):a.update(b)
 return a.hexdigest()
def seal():return {str(f.relative_to(M)):[f.stat().st_size,h(f)]for f in M.rglob('*')if f.is_file()}
def run(label,cmd,cwd,env):
 out=cwd/'output';out.mkdir();os.chown(out,1000,1000);begin=time.monotonic_ns()
 with(cwd/'stdout').open('x')as a,(cwd/'stderr').open('x')as b:
  p=subprocess.Popen(cmd,cwd=cwd,stdout=a,stderr=b,env=env,user=1000,group=1000,extra_groups=[1000]);err=None
  try:
   procpath=Path('/proc')/str(p.pid)/'cgroup'
   try:pc=procpath.read_text();cg_status='LIVE_READ'
   except FileNotFoundError:
    if p.poll()is None:raise
    pc=None;cg_status='EXITED_BEFORE_PROC_READ'
   js(cwd/'native-start.json',{'pid':p.pid,'uid':1000,'argv':cmd,'cgroup':pc,'cgroup_status':cg_status,'proc_path':str(procpath),'ns':begin})
   if pc is not None:assert Path('/proc/self/cgroup').read_text()==pc,'process escaped service cgroup'
   if label.startswith('stub-mode-'):
    ready=out/'ready.json'
    while not ready.exists():
     if p.poll()is not None:raise RuntimeError('stub exited before ready')
     time.sleep(.01)
    js(out/'release.json',{'release_ns':time.monotonic_ns(),'pid':p.pid})
   rc=p.wait()
  except BaseException as e:
   err=repr(e)
   if p.poll()is None:p.terminate()
   rc=p.wait()
  js(cwd/'native-exit.json',{'native_exit':rc,'wrapper_error':err,'begin_ns':begin,'end_ns':time.monotonic_ns(),'END':(out/'END').exists()})
 assert err is None and rc==0,(label,rc,err)
 return out
try:
 assert os.getuid()==0
 cg=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::')[1].lstrip('/');lim={k:(cg/k).read_text()for k in ['memory.max','memory.swap.max','cpuset.cpus.effective']};assert int(lim['memory.max'])==23622320128 and lim['memory.swap.max'].strip()=='0'and lim['cpuset.cpus.effective'].strip()=='0-15'
 js(P/'receipts/runtime.json',{'cgroup':str(cg),'limits':lim,'boot':Path('/proc/sys/kernel/random/boot_id').read_text()})
 expected=json.loads(Path('/home/hadoop/u1_batch_atomicity_20261216/mother-identity-readonly.json').read_text())['expected'];assert seal()==expected
 assert shutil.disk_usage(P).free>=34000000000
 build=json.loads((P/'receipts/FINAL_BUILD_PASS.json').read_text());assert build['status']=='FINAL_BUILD_IDENTITY_VALIDATED'and h(P/'bin/query-consistency')==build['ELF_SHA256']
 # Final launch/wait/receipt function, both mode argv layouts; no index calls.
 for mode in ['positive','negative']:
  d=P/'runs'/('stub-'+mode);d.mkdir()
  out=run('stub-mode-'+mode,[PY,str(P/'tests/stub.py'),mode,'NO_INDEX',str(d/'output'),'NO_BASE','unused'],d,os.environ.copy())
  events=json.loads((out/'events.json').read_text());assert [e['sequence']for e in events]==[1,2,3]and events[-1]['event']=='complete'and(out/'END').exists()
 js(P/'receipts/no-business-PASS.json',{'status':'PASS','index_calls':0,'same_final_run_function':True,'modes':['positive','negative'],'ready_release_complete':True})
 results=[]
 for mode in ['preflight','positive','negative']:
  d=P/'runs'/mode;d.mkdir();index=d/'index';shutil.copytree(M,index);assert {str(f.relative_to(index)):[f.stat().st_size,h(f)]for f in index.rglob('*')if f.is_file()}==expected
  config=configparser.ConfigParser(strict=True);config.read(index/'indexloader.ini');original={sec:dict(config[sec])for sec in config.sections()}
  config['Base']['IndexDirectory']=str(index)
  values={'PersistentBufferPath':str(index),'TmpDir':str(d/'tmp'),'EnableBlockDelta':'true','BlockDeltaCompactionBytes':'1073741824','PostingPageLimit':'512','SearchPostingPageLimit':'512','SearchInternalResultNum':'64','DisableReassign':'true','AsyncAppendQueueSize':'4'}
  for k,v in values.items():config['BuildSSDIndex'][k]=v
  with(index/'indexloader.ini').open('w')as f:config.write(f,space_around_delimiters=False)
  js(d/'config-differences.json',{'mother_values':original,'working_values':{sec:dict(config[sec])for sec in config.sections()}})
  (d/'tmp').mkdir();subprocess.run(['chown','-R','hadoop:hadoop',str(d)],check=True)
  env={**os.environ,'U1_EVIDENCE984':'1','U1_EXPECTED_METADATA_DATA':str(P/'inputs/metadata.bin'),'U1_EXPECTED_METADATA_INDEX':str(P/'inputs/metadataIndex.bin'),'SPTAG_QUERY_ROOT_CODEC_READ_VIEW':'1','OMP_NUM_THREADS':'6'}
  argv=[str(P/'bin/query-consistency'),mode,str(index),str(d/'output'),str(P/'inputs/base.raw'),'unused'];out=run(mode,argv,d,env);assert(out/'END').is_file()
  bindings=list(csv.DictReader((out/'query-bindings.csv').open()));targets=[101]if mode=='preflight'else[1,2]if mode=='positive'else[11]
  layers={'navigation','routing','translation','posting_metadata','storage_mapping','visibility'}
  for qid in targets:assert {r['layer']for r in bindings if int(r['query_id'])==qid}==layers
  bad={r['query_id']for r in bindings if r['legal_binding']=='0'};assert (len(bad)==1 if mode=='negative'else len(bad)==0)
  assert json.loads((out/'validation.json').read_text())['samples']==(10000 if mode=='preflight'else 10001)
  js(d/'PASS.json',{'status':'PASS','complete_binding_queries':len(targets),'inconsistent_queries':len(bad),'full_content_count':10000 if mode=='preflight'else 10001});results.append({'mode':mode,'status':'PASS'})
 assert seal()==expected;js(P/'FINAL_PASS.json',{'results':results,'mother_16_unchanged':True,'no_other_experiments':True})
except BaseException as e:
 js(P/'receipts/FIRST_FAILURE.json',{'error':repr(e),'traceback':traceback.format_exc(),'later_business_blocked':True,'no_retry':True});raise
