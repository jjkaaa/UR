from pathlib import Path
import argparse,json,sys,os,hashlib,subprocess,shutil,time,struct,traceback
P=Path(__file__).parent;cfg=json.loads((P/'frozen-config.json').read_text());ap=argparse.ArgumentParser();ap.add_argument('--run-root',required=True);ap.add_argument('--validate-only',action='store_true');args=ap.parse_args();RUN=Path(args.run_root);M=Path(cfg['mother']);W=RUN/'work';I=RUN/'inputs';child=None;claimed=False
sys.path.insert(0,'/home/hadoop/u1_sift10m_accept_iofix_20261210');from io_sampler import cgroup_snapshot

def sha(f):
 h=hashlib.sha256()
 with f.open('rb') as s:
  for b in iter(lambda:s.read(8<<20),b''):h.update(b)
 return h.hexdigest()
def seal(root):return {str(f.relative_to(root)):(f.stat().st_size,sha(f)) for f in root.rglob('*') if f.is_file()}
def native_argv(mode,out):
 c=cfg['update_coordinator'];return ['/usr/bin/bwrap','--ro-bind','/','/','--dev-bind','/dev','/dev','--proc','/proc','--bind',str(RUN),str(RUN),'--chdir',str(W),str(P/'bin/formal-driver'),mode,str(W),str(I),str(out),'u8','128',str(cfg['initial']),str(cfg['updates']),str(c['client_window_global_inflight']),str(c['max_batch_updates']),str(c['max_touched_routes']),str(c['fifo_record_budget']),str(cfg['maintenance']['checkpoint_codec_mode']),'0',str(cfg['maintenance']['checkpoint_every_successful_updates']),'50','100',str(c['max_wait_us']),'0','0','0']
def js(n,x):
 f=RUN/n;f.parent.mkdir(parents=True,exist_ok=True)
 with f.open('x') as s:json.dump(x,s,indent=2)
def main():
 global child,claimed
 assert (cfg['initial'],cfg['updates'],cfg['terminal'])==(10000000,5000000,15000000);assert cfg['memory_max_B']==23622320128;assert not RUN.exists();assert RUN.is_absolute()
 assert json.loads((P/'outputs/truth/PASS.json').read_text())['status']=='PASS_15M_EXACT_TRUTH'
 plan={'run_root':str(RUN),'initial':cfg['initial'],'updates':cfg['updates'],'terminal':cfg['terminal'],'online_argv':native_argv('run',RUN/'online'),'reopen_argv':native_argv('verify',RUN/'independent-reopen'),'write_paths':[str(W),str(W/'tmp'),str(W/'persistent')],'formal_enabled':cfg['formal_enabled'],'no_native_calls_during_validation':True}
 if args.validate_only:print(json.dumps(plan,indent=2));return
 if not cfg['formal_enabled']:raise RuntimeError('FORMAL_DISABLED_PENDING_NEW_USER_AUTHORIZATION')
 authorization=json.loads((P/'formal-authorization.json').read_text());assert authorization['explicit_user_authorization'] and authorization['resource_risk_decision_recorded']
 cg=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().strip().split('::')[1]);parent=cg.parent
 for d in [cg,parent]:assert (d/'memory.max').read_text().strip()==str(cfg['memory_max_B']) and (d/'memory.swap.max').read_text().strip()=='0' and (d/'cpuset.cpus.effective').read_text().strip()=='0-15'
 assert cgroup_snapshot(parent)['status'] in ['AVAILABLE','AVAILABLE_EMPTY'];assert shutil.disk_usage(P).free>cfg['disk_guard_B']+21000000000
 assert os.getuid()==1000
 for f,h in json.loads((P/'freeze-identities.json').read_text()).items():assert sha(Path(f))==h,'startup identity mismatch '+f
 RUN.mkdir();claimed=True;js('plan.json',plan);before=seal(M);frozen=json.loads((P/'asset-final-sha.json').read_text())['roots'][str(M)]['files'];assert set(before)==set(frozen) and all(tuple(frozen[k])==before[k] for k in before);js('mother-before.json',before);shutil.copytree(M,W);assert seal(W)==before;assert all((M/k).stat().st_ino!=(W/k).stat().st_ino for k in before)
 f=W/'indexloader.ini';text=f.read_text().replace(str(M),str(W)).replace('/home/hadoop/u1_sift10m_build_run_20261210/tmp',str(W/'tmp'));settings={'InsertThreadNum':'6','SearchThreadNum':'2','AppendThreadNum':'2','UpdateCoordinatorMaxBatchUpdates':str(cfg['update_coordinator']['max_batch_updates']),'UpdateCoordinatorMaxTouchedRoutes':str(cfg['update_coordinator']['max_touched_routes'])};text='\n'.join(k+'='+settings[k] if (k:=line.split('=',1)[0]) in settings else line for line in text.splitlines())+'\n';f.write_text(text);(W/'tmp').mkdir(exist_ok=True);(W/'persistent').mkdir(exist_ok=True)
 for line in text.splitlines():
  if line.startswith(('IndexDirectory=','TmpDir=','PersistentBufferPath=')):assert line.split('=',1)[1].startswith(str(W))
 I.mkdir();source=Path(cfg['source_append'])
 with source.open('rb') as s,(I/'updates.u8bin').open('xb') as out:
  header=struct.unpack('<II',s.read(8));assert header==(10000000,128);out.write(struct.pack('<II',cfg['updates'],128));left=cfg['updates']*128
  while left:
   b=s.read(min(left,8<<20));assert b;out.write(b);left-=len(b)
 old=Path('/home/hadoop/u1_20m_input_retry_20261201/inputs')
 for n in ['queries.bin','warmup.bin']:shutil.copyfile(old/n,I/n)
 (I/'initial-source.tsv').write_text('/home/hadoop/SPANN-source-pristine-u1/u1_11m_input_freeze_20261029/inputs/sift1b_initial_10000000.u8bin\t8\n')
 for name,mode in [('online','run'),('independent-reopen','verify')]:
  out=RUN/name;out.mkdir();command=native_argv(mode,out);start=time.monotonic_ns();reason=None;count=0;gaps=[];last=None
  with (RUN/(name+'.stdout')).open('xb') as o,(RUN/(name+'.stderr')).open('xb') as e,(RUN/(name+'-resources.jsonl')).open('x') as samples:
   child=subprocess.Popen(command,stdout=o,stderr=e,env=dict(os.environ,U1_RUN_ID=RUN.name,U1_995_CONTINUOUS='1',OMP_NUM_THREADS='6'))
   js(name+'-identity.json',{'pid':child.pid,'cgroup':Path(f'/proc/{child.pid}/cgroup').read_text(),'boot':Path('/proc/sys/kernel/random/boot_id').read_text()})
   while child.poll() is None:
    now=time.monotonic_ns();free=shutil.disk_usage(P).free;snap=cgroup_snapshot(parent);assert snap['status'] in ['AVAILABLE','AVAILABLE_EMPTY'];count+=1
    if last and now-last>2500000000:gaps.append((now-last)/1e9)
    samples.write(json.dumps({'ns':now,'free':free,'io':snap,**{n:(parent/n).read_text() for n in ['memory.current','memory.peak','memory.stat','memory.events','cpu.stat']}})+'\n');samples.flush();last=now
    if free<cfg['disk_guard_B'] and reason is None:reason='disk_guard';child.terminate()
    time.sleep(1)
   rc=child.wait()
  js(name+'-exit.json',{'exit':rc,'argv':command,'elapsed_ns':time.monotonic_ns()-start,'generated':count,'written':count,'dropped':0,'unwritten':0,'sampling_gaps':gaps,'stop_reason':reason});assert rc==0 and reason is None;assert (out/'END').exists()
 assert seal(M)==before;js('mother-unchanged.json',{'match':True})
 # fixed official query set, exact15M truth, no reranking or tuning
 import csv
 truth=(P/'outputs/truth/exact15m/terminal.u32bin').read_bytes();hits=0;query_count=0
 with (RUN/'independent-reopen/queries.tsv').open() as s:
  for r in csv.DictReader(s,delimiter='\t'):
   if r['phase']!='independent':continue
   j=int(r['query']);expected=set(struct.unpack_from('<10I',truth,8+40*j));hits+=len(expected&{int(r['vid'+str(k)]) for k in range(10)});query_count+=1
 assert query_count==1000;js('quality.json',{'hits':hits,'denominator':10000,'recall':hits/10000,'threshold':cfg['quality_threshold'],'status':'PASS' if hits/10000>=cfg['quality_threshold'] else 'FAIL'})
 subprocess.run(['/home/hadoop/anaconda3/bin/python',str(P/'analyze-run.py'),'--run-root',str(RUN),'--output-dir',str(RUN/'analysis'),'--config',str(P/'frozen-config.json')],check=True)
 js('FINAL.json',{'business_content_lifecycle':'PASS','quality':'PASS' if hits/10000>=cfg['quality_threshold'] else 'FAIL','count':cfg['terminal'],'comparison':cfg['comparison_note']})
try:main()
except BaseException as e:
 rc=None
 if child is not None:
  if child.poll() is None:child.terminate()
  rc=child.wait()
 if claimed:js('FAIL.json',{'error':repr(e),'traceback':traceback.format_exc(),'native_exit':rc})
 print(str(e),file=sys.stderr);raise
