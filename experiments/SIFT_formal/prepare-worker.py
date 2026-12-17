from pathlib import Path
import sys,os,json,time,hashlib,subprocess,shutil,struct,traceback
import numpy as np
P=Path(__file__).parent;CFG=json.loads((P/'frozen-config.json').read_text());OLD=Path('/home/hadoop/u1_20m_input_retry_20261201');BASE=Path('/home/hadoop/SPANN-source-pristine-u1/u1_11m_input_freeze_20261029/inputs/sift1b_initial_10000000.u8bin');APP=OLD/'inputs/sift1b_insert_10000000.u8bin';mode=sys.argv[1];O=P/'outputs'/mode;O.mkdir();PH=P/'phases'/mode;PH.mkdir();child=None
sys.path.insert(0,'/home/hadoop/u1_sift10m_accept_iofix_20261210');from io_sampler import cgroup_snapshot,identity

def js(n,x):
 with (O/n).open('x') as f:json.dump(x,f,indent=2)
def sha(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for b in iter(lambda:f.read(8<<20),b''):h.update(b)
 return h.hexdigest()
def checkresources():
 cg=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().strip().split('::')[1]);parents=[];d=cg
 while True:
  values={n:(d/n).read_text().strip() for n in ['memory.max','memory.swap.max','cpuset.cpus.effective'] if (d/n).exists()};parents.append({'path':str(d),**values})
  if 'memory.max' in values and values['memory.max']!='max':assert int(values['memory.max'])>=CFG['memory_max_B'],parents
  if d==Path('/sys/fs/cgroup'):break
  d=d.parent
 for d in [cg,cg.parent]:
  assert (d/'memory.max').read_text().strip()==str(CFG['memory_max_B']);assert (d/'memory.swap.max').read_text().strip()=='0';assert (d/'cpuset.cpus.effective').read_text().strip()=='0-15'
 assert cgroup_snapshot(cg.parent)['status'] in ['AVAILABLE','AVAILABLE_EMPTY'];assert os.getuid()==1000;assert shutil.disk_usage(P).free>CFG['disk_guard_B']+2*1024**3
 js('resource-readback.json',{'identity':identity(os.getpid()),'ancestors':parents,'free_B':shutil.disk_usage(P).free,'all_runtime_limits':None});return cg.parent
CG=checkresources()
def phase(name,args,expected=0):
 global child
 out=PH/name;out.mkdir();begin=time.monotonic_ns();generated=written=0;gaps=[];last=None
 with (out/'stdout').open('xb') as stdout,(out/'stderr').open('xb') as stderr,(out/'resources.jsonl').open('x') as sample:
  child=subprocess.Popen(list(map(str,args)),stdout=stdout,stderr=stderr,cwd=P);js(name+'-process.json',identity(child.pid))
  while child.poll() is None:
   now=time.monotonic_ns();free=shutil.disk_usage(P).free;io=cgroup_snapshot(CG);assert io['status'] in ['AVAILABLE','AVAILABLE_EMPTY'];generated+=1
   if last and now-last>2500000000:gaps.append({'after_ns':last,'seconds':(now-last)/1e9})
   sample.write(json.dumps({'ns':now,'free_B':free,'io':io,**{k:(CG/k).read_text() for k in ['memory.current','memory.peak','memory.stat','memory.events','cpu.stat']}})+'\n');sample.flush();written+=1;last=now
   if free<CFG['disk_guard_B']:child.terminate();raise RuntimeError('disk guard')
   time.sleep(1)
  rc=child.wait()
 js(name+'-exit.json',{'argv':list(map(str,args)),'native_exit':rc,'expected_exit':expected,'elapsed_ns':time.monotonic_ns()-begin,'generated':generated,'written':written,'dropped':0,'unwritten':generated-written,'sampling_gaps':gaps});assert rc==expected,(name,rc)
 return out

def binfile(path,a):
 with path.open('xb') as f:f.write(struct.pack('<II',*a.shape));f.write(a.tobytes())
def verifytruth(d,full):
 a=np.memmap(BASE,dtype='u1',mode='r',offset=8,shape=(10000000,128));b=np.memmap(APP,dtype='u1',mode='r',offset=8,shape=(10000000,128));q=np.memmap(OLD/'inputs/query.public.10K.u8bin',dtype='u1',mode='r',offset=8,shape=(10000,128));qi=np.fromfile(OLD/'inputs/evaluation-query-ids.u32bin',dtype='<u4',offset=8);ids=np.fromfile(d/'terminal.u32bin',dtype='<u4',offset=8).reshape(1000,10);ds=np.fromfile(d/'terminal-squared-L2.u32bin',dtype='<u4',offset=8).reshape(1000,10)
 for j in range(1000):
  assert len(set(ids[j]))==10 and (ids[j]<15000000).all();prior=None
  for k in range(10):
   vid=int(ids[j,k]);v=a[vid] if vid<10000000 else b[vid-10000000];delta=v.astype(np.int32)-q[qi[j]].astype(np.int32);dist=int(np.dot(delta,delta));pair=(dist,vid);assert dist==int(ds[j,k]) and (prior is None or prior<=pair);prior=pair
 assert sha(d/'initial.u32bin')==sha(OLD/'truth/full/initial.u32bin')
 # independent exhaustive NumPy oracle for two preselected rows, bounded chunks
 for j in [0,999]:
  best_ids=np.empty(0,dtype=np.int64);best_ds=np.empty(0,dtype=np.int64)
  for src,limit,offset in [(a,10000000,0),(b,5000000,10000000)]:
   for start in range(0,limit,32768):
    chunk=src[start:min(start+32768,limit)].astype(np.int32);chunk-=q[qi[j]].astype(np.int32);distance=np.sum(chunk.astype(np.int64)**2,axis=1);tags=np.arange(start+offset,start+offset+len(distance));ix=np.lexsort((tags,distance))[:10];best_ids=np.concatenate((best_ids,tags[ix]));best_ds=np.concatenate((best_ds,distance[ix]));order=np.lexsort((best_ids,best_ds))[:10];best_ids=best_ids[order];best_ds=best_ds[order]
  assert np.array_equal(best_ids,ids[j]) and np.array_equal(best_ds,ds[j])
 js('truth-validation.json',{'status':'PASS','queries':1000,'terminal':15000000,'selected_distances_recomputed':10000,'independent_exhaustive_rows':[0,999],'initial_truth_matches_existing':True,'query_ids_sha256':sha(OLD/'inputs/evaluation-query-ids.u32bin'),'files':{f.name:sha(f) for f in d.iterdir() if f.is_file()},'distance':'exact integer squared L2','tie_rule':'distance then global source ID'})
def main():
 if mode=='smoke':
  for name,code in [('success',0),('expected-failure',17)]:
   phase(name,[sys.executable,'-c',f'import time,sys;time.sleep(2);sys.exit({code})'],code)
  js('failure-blocking.json',{'expected_failure':17,'downstream_business_started':False});phase('model5m',[P/'bin/model5m',CFG['updates'],CFG['update_coordinator']['client_window_global_inflight'],CFG['maintenance']['checkpoint_every_successful_updates']]);js('PASS.json',{'status':'PASS_NO_INDEX_HOST_ENTRY','index_calls':0})
 elif mode=='telemetry':
  out=O/'log-result';out.mkdir();phase('logging-fixture',[P/'bin/log-fixture',out]);phase('protocol-fixture',[P/'bin/formal-driver','--protocol-fixture',str(O/'protocol-result')])
  import csv
  with (O/'protocol-result/protocol-events.tsv').open() as f:events=list(csv.DictReader(f,delimiter='\t'))
  assert [r['site'] for r in events]==['C1','C2','C3'];assert all(int(events[i]['monotonic_ns'])<=int(events[i+1]['monotonic_ns']) for i in range(2));js('PASS.json',{'status':'PASS_FINAL_TELEMETRY_FIXTURES','index_calls':0,'protocol_events':['C1','C2','C3']})
 elif mode=='release':
  phase('model-release',[P/'bin/model5m',CFG['updates'],CFG['update_coordinator']['client_window_global_inflight'],CFG['maintenance']['checkpoint_every_successful_updates']]);phase('formal-plan',[sys.executable,P/'formal-worker.py','--run-root','/home/hadoop/u1_sift_formal5m_22g_20261211','--validate-only'])
  phase('protocol-release',[P/'bin/formal-driver','--protocol-fixture',O/'protocol-result'])
  import csv
  root=O/'synthetic';root.mkdir();online=root/'online';online.mkdir();cfg=O/'tiny-config.json';cfg.write_text(json.dumps({'updates':3}))
  def tsv(name,fields,rows):
   with (online/name).open('x') as f:
    w=csv.DictWriter(f,fieldnames=fields,delimiter='\t');w.writeheader();w.writerows(rows)
  req=[];at=[];st=[];api=[]
  for i in range(1,4):
   start=1000000000;end=start+i*100000000;req.append(dict(request=i,status='success',retries=0,first_call_ns=start,final_observed_ns=end));at.append(dict(request=i,batch_start_ns=start+20000000));st.append(dict(request=i,accepted_ns=start));api.append(dict(request=i,api_begin_ns=start,api_end_ns=start+10000000,observed_ns=end))
  for name,data in [('requests.tsv',req),('attempts.tsv',at),('request-stages.tsv',st),('submit-api.tsv',api)]:tsv(name,list(data[0]),data)
  data=[dict(start_ns=1010000000,end_ns=1030000000,status=0,mixed=0,checksum_ok=1)];tsv('queries.tsv',list(data[0]),data);(online/'logging-statistics.tsv').write_text('fixture\n')
  phase('statistics-fixture',[sys.executable,P/'analyze-run.py','--run-root',root,'--output-dir',O/'analysis','--config',cfg]);summary=json.loads((O/'analysis/summary.json').read_text());assert summary['updates']==3 and abs(summary['full_request']['p50_ms']-200)<1e-8 and abs(summary['full_request']['p99_ms']-298)<1e-8
  js('PASS.json',{'status':'PASS_RELEASE_NO_INDEX','unique_requests':CFG['updates'],'safe_stop_model':'8 issued drained; others not admitted','analysis_Type7':True,'plan_only_no_real_index_calls':True})
 elif mode=='closure':
  phase('asset-final-sha',[sys.executable,P/'seal-assets.py']);js('PASS.json',{'status':'PASS_FINAL_ASSET_SHA','index_calls':0})
 elif mode=='truth':
  assert json.loads((P/'outputs/smoke/PASS.json').read_text())['status']=='PASS_NO_INDEX_HOST_ENTRY';expected={BASE:'3f92342f582ebe3aa50751be105791e11894c4caac5e9f91a'}
  # frozen hashes verified explicitly, query payload derived from official rows
  assert sha(BASE)=='3f92342f582ebe3aa50751be105791e11894c4caac5b9d3321999457c56b054d';assert sha(APP)=='e8a6f744111a7ff265f5d34a823d1befc026d474c784bf67e5441efcebb4f904'
  qi=np.fromfile(OLD/'inputs/evaluation-query-ids.u32bin',dtype='<u4',offset=8);q=np.memmap(OLD/'inputs/query.public.10K.u8bin',dtype='u1',mode='r',offset=8,shape=(10000,128));assert q[qi].tobytes()==(OLD/'inputs/queries.bin').read_bytes();js('input-identity.json',{str(f):sha(f) for f in [BASE,APP,OLD/'inputs/query.public.10K.u8bin',OLD/'inputs/evaluation-query-ids.u32bin',OLD/'inputs/queries.bin']})
  tiny=O/'tiny-input';tiny.mkdir();a=np.array([np.full(128,100+j,np.uint8) for j in range(20)]);b=np.array([np.full(128,50,np.uint8)]*5+[np.zeros(128,np.uint8)]*5);qq=np.array([np.zeros(128,np.uint8),np.full(128,50,np.uint8)])
  for n,x in [('a',a),('b',b),('q',qq),('ids',np.array([[0],[1]],dtype='<u4'))]:binfile(tiny/n,x)
  tout=O/'tiny-truth';tout.mkdir();phase('tiny-oracle',[P/'bin/exact-truth',tiny/'a',tiny/'b',tiny/'q',tiny/'ids',tout,2,5]);returned=np.fromfile(tout/'terminal.u32bin',dtype='<u4',offset=8).reshape(2,10)
  for j in range(2):
   both=np.concatenate([a,b[:5]]).astype(np.int32);dist=np.sum((both-qq[j].astype(np.int32))**2,axis=1);assert np.array_equal(returned[j],np.lexsort((np.arange(25),dist))[:10])
  d=O/'exact15m';d.mkdir();phase('exact15m',[P/'bin/exact-truth',BASE,APP,OLD/'inputs/query.public.10K.u8bin',OLD/'inputs/evaluation-query-ids.u32bin',d,16,CFG['updates']]);verifytruth(d,True);js('PASS.json',{'status':'PASS_15M_EXACT_TRUTH','no_index_business':True})
 else:raise RuntimeError('unsupported mode')
try:main()
except BaseException as e:
 rc=None
 if child is not None:
  if child.poll() is None:child.terminate()
  rc=child.wait()
 js('FAIL.json',{'error':repr(e),'traceback':traceback.format_exc(),'native_exit':rc});raise
