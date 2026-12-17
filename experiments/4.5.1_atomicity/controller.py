from pathlib import Path
import json,os,subprocess,time,threading,hashlib,shutil,csv,signal,traceback,random
from io_sampler import cgroup_snapshot
from resource_reader import metric
P=Path(__file__).parent;M=Path('/home/hadoop/SPANN-source-pristine-u1/official_p0_index');CG=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::')[1].lstrip('/');stop=threading.Event();proc=None;failure=[]
def js(p,x):
 with p.open('x')as f:json.dump(x,f,indent=2)
def sha(p):
 h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return h.hexdigest()
def seal():return {str(f.relative_to(M)):[f.stat().st_size,sha(f)]for f in M.rglob('*')if f.is_file()}
def sample():
 with (P/'logs/resources.jsonl').open('x')as f:
  while not stop.is_set():
   try:
    free=shutil.disk_usage(P).free;r={'ns':time.monotonic_ns(),'free_B':free,'cgroup':str(CG),'metrics':{k:metric(CG/k)for k in ['memory.current','memory.peak','memory.stat','memory.events','cpu.stat']},'io':cgroup_snapshot(CG)};f.write(json.dumps(r)+'\n');f.flush()
    if free<30000000000:raise RuntimeError('disk guard')
   except BaseException as e:
    failure.append({'error':repr(e),'filename':getattr(e,'filename',None),'ns':time.monotonic_ns(),'process_status':proc.poll()if proc else None,'traceback':traceback.format_exc()})
    if proc and proc.poll()is None:proc.terminate()
    return
   stop.wait(1)
def run(case,label,index,mode,arg,kill=False):
 global proc
 out=case/label;out.mkdir();(out/'final').mkdir();argv=['/home/hadoop/anaconda3/bin/python',str(P/'native_wrapper.py'),str(P/'bin/batch-atomicity'),mode,str(index),str(P/'inputs'),str(out),arg];begin=time.monotonic_ns()
 for d in [out,out/'final']:os.chown(d,1000,1000)
 with (out/'stdout').open('x')as a,(out/'stderr').open('x')as b:
  proc=subprocess.Popen(argv,cwd=case,stdout=a,stderr=b,user=1000,group=1000,extra_groups=[1000],env={**os.environ,'OMP_NUM_THREADS':'6','SPTAG_QUERY_ROOT_CODEC_READ_VIEW':'1'});sent=None
  while proc.poll()is None:
   if failure:
    proc.terminate();proc.wait();raise RuntimeError(failure)
   ready=out/'stop.json'
   if kill and ready.exists()and ready.stat().st_size:
    try:x=json.loads(ready.read_text())
    except json.JSONDecodeError:time.sleep(.05);continue
    assert x['site']==arg and x['root']==2 and x['current_root']==(2 if arg=='C3'else 1),x
    members=list(csv.DictReader((out/'batch_members.csv').open()));assert len(members)==128 and len({r['request_id']for r in members})==128
    assert len({r['transaction']for r in members})==len({r['candidate_root']for r in members})==1
    sent={'pid':x['pid'],'signal':9,'ns':time.monotonic_ns(),'stop':x};os.kill(x['pid'],signal.SIGKILL);break
   time.sleep(.05)
  rc=proc.wait()
 native=json.loads((out/'native-exit.json').read_text());assert native['native_exit']==(-9 if kill else 0),native
 js(out/'exit.json',{'argv':argv,'begin_ns':begin,'end_ns':time.monotonic_ns(),'wrapper_exit':rc,'native_exit':native['native_exit'],'signal_sent':sent,'END':(out/'END').exists()})
 if kill:assert sent and rc in [137,-9],(sent,rc)
 else:assert rc==0 and (out/'END').is_file(),(label,rc)
 return out
thread=None
try:
 assert os.getuid()==0
 limits={k:(CG/k).read_text()for k in ['memory.max','memory.swap.max','cpuset.cpus.effective']};assert int(limits['memory.max'])==23622320128 and int(limits['memory.swap.max'])==0 and limits['cpuset.cpus.effective'].strip()=='0-15'
 js(P/'receipts/runtime.json',{'boot':Path('/proc/sys/kernel/random/boot_id').read_text().strip(),'cgroup':str(CG),'limits':limits,'uid':os.getuid()})
 expected=json.loads((P.parent/'mother-identity-readonly.json').read_text())['expected'];assert seal()==expected
 assert shutil.disk_usage(P).free>38000000000
 assert not failure
 thread=threading.Thread(target=sample);thread.start()
 shutil.copy2('/home/hadoop/u1_split_supplement_r4_20261214/inputs/base.raw',P/'inputs/base.raw');rng=random.Random(20261216);data=bytes(rng.randrange(256)for _ in range(12800));(P/'inputs/updates.raw').write_bytes(data);assert len({data[i*100:(i+1)*100]for i in range(128)})==128
 results=[]
 for name,site,count in [('normal','normal',128),('BA1','C1',0),('BA2','C2',128),('BA3','C3',128)]:
  case=P/'runs'/name;case.mkdir();index=case/'index';shutil.copytree(M,index);assert {str(f.relative_to(index)):[f.stat().st_size,sha(f)]for f in index.rglob('*')if f.is_file()}==expected
  ini=index/'indexloader.ini';text=ini.read_text();changes={'IndexDirectory':str(index),'PersistentBufferPath':str(index),'TmpDir':str(case/'tmp'),'UpdateCoordinatorMaxBatchUpdates':'128','UpdateCoordinatorMaxTouchedRoutes':'8192','UpdateCoordinatorMaxBatchBytes':'67108864','UpdateCoordinatorMaxQueueRequests':'4096','UpdateCoordinatorMaxWaitUs':'10000000','AsyncAppendQueueSize':'4','EnableBlockDelta':'true','ReplicaCount':'8'}
  lines=text.splitlines();section='';found=set();out=[]
  for line in lines:
   if line.startswith('['):
    if section=='[BuildSSDIndex]':out.extend(k+'='+v for k,v in changes.items()if k not in found)
    section=line.strip()
   if '='in line and section=='[BuildSSDIndex]':
    k=line.split('=',1)[0].strip()
    if k in changes:line=k+'='+changes[k];found.add(k)
   out.append(line)
  if section=='[BuildSSDIndex]':out.extend(k+'='+v for k,v in changes.items()if k not in found)
  ini.write_text('\n'.join(out)+'\n');(case/'tmp').mkdir();subprocess.run(['chown','-R','hadoop:hadoop',str(case)],check=True)
  js(case/'config.json',{'changes':changes,'codec':'SPTAG_QUERY_ROOT_CODEC_READ_VIEW=1','batch_wait_note':'controlled10s aggregation wait; no run timeout; must actually form128 or fail','input_SHA256':sha(P/'inputs/updates.raw')})
  run(case,'capture',index,'run',site,kill=name!='normal')
  if name=='normal':
   members=list(csv.DictReader((case/'capture/batch_members.csv').open()));assert len(members)==128 and len({x['transaction']for x in members})==1
  # No resubmission in either recovery process.
  run(case,'recover',index,'recover' if name!='normal'else'reopen',str(count))
  run(case,'independent-reopen',index,'reopen',str(count))
  result={'case':name,'expected_count':10000+count,'added_visible':count,'status':'PASS','mother_unchanged':seal()==expected};assert result['mother_unchanged'];js(case/'PASS.json',result);results.append(result)
 js(P/'FINAL_PASS.json',{'results':results,'mother':seal(),'updates_retried':False})
except BaseException as e:
 if proc and proc.poll()is None:proc.terminate();proc.wait()
 js(P/'receipts/FIRST_FAILURE.json',{'error':repr(e),'traceback':traceback.format_exc(),'later_cases_blocked':True,'no_retry':True})
 raise
finally:
 stop.set()
 if thread:thread.join()
