from pathlib import Path
import subprocess,sys,json,time,signal,os,shutil
from resource_reader import metric
from io_sampler import cgroup_snapshot
P=Path(__file__).parent;T=P/'tests';stub=T/'stub.py';stub.write_text('import argparse,os,time\nfrom pathlib import Path\np=argparse.ArgumentParser();p.add_argument("--mode",required=True);p.add_argument("--output",required=True);a=p.parse_args();o=Path(a.output);assert o.is_absolute() and o.is_dir();(o/"parsed.json").write_text(str(vars(a)))\nif a.mode=="hold":\n (o/"ready").write_text(str(os.getpid()))\n while True:time.sleep(.02)\n')
results=[]
for name,mode in [('normal','done'),('short','done'),('SIGKILL','hold'),('sampling_error_wait','hold')]:
 d=T/name;d.mkdir();f=d/'permission';f.write_text('check');assert f.read_text()=='check'
 # An adapter keeps the native wrapper's business argv layout, and passes named args to the stub.
 adapter=T/(name+'-adapter.py');adapter.write_text('import os,sys\nos.execv(sys.executable,[sys.executable,'+repr(str(stub))+',"--mode",'+repr(mode)+',"--output",'+repr(str(d))+'])\n')
 a=[sys.executable,str(P/'native_wrapper.py'),sys.executable,str(adapter),'ignored','ignored',str(d),'ignored'];p=subprocess.Popen(a);event=None
 if mode=='hold':
  while not(d/'ready').exists():assert p.poll()is None;time.sleep(.01)
  pid=int((d/'ready').read_text());event={'target_pid':pid,'ns':time.monotonic_ns(),'signal':9 if name=='SIGKILL'else 15}
  if name=='SIGKILL':os.kill(pid,signal.SIGKILL)
  else:p.terminate()
 rc=p.wait();r=json.loads((d/'native-exit.json').read_text());assert r['native_exit']==(0 if mode=='done'else -9 if name=='SIGKILL'else -15)
 results.append({'test':name,'wrapper_exit':rc,'native':r,'event':event})
c=T/'cgroup';c.mkdir();(c/'io.stat').write_text('');assert cgroup_snapshot(c)['status']=='AVAILABLE_EMPTY';(c/'io.stat').unlink();assert cgroup_snapshot(c)['status']=='MISSING_OR_EXITED';(c/'memory.current').write_text('1');assert metric(c/'memory.current')['status']=='AVAILABLE';shutil.rmtree(c);assert metric(c/'memory.current')['status']=='NA';results.append({'test':'statistics_disappear_and_cgroup_reclaimed','status':'PASS'})
(P/'receipts/no-business-tests.json').write_text(json.dumps({'status':'PASS','index_calls':0,'results':results},indent=2));print('PASS',len(results))
