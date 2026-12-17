from pathlib import Path
import os,sys,time,signal,json,csv,configparser,shutil,traceback
from common import *
from io_sampler import cgroup_snapshot,identity
STOP=False
def stopped(sig,frame):
 global STOP
 STOP=True
signal.signal(signal.SIGTERM,stopped);signal.signal(signal.SIGINT,stopped)
def runtime():
 assert os.getuid()==1000 and BOOT==CFG['boot_id']
 assert not {k:v for k,v in os.environ.items()if k.startswith(('SPTAG_','U1_'))},'inherited algorithm/test environment must be absent'
 cg=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().strip().split('::')[1]);parent=cg.parent
 ancestors=[];q=cg
 while True:
  row={'path':str(q),**{n:(q/n).read_text().strip()for n in ['memory.max','memory.swap.max','cpuset.cpus.effective','cgroup.freeze']if(q/n).exists()}}
  if q in [cg,parent]:assert row['memory.max']=='23622320128'and row['memory.swap.max']=='0'and row['cpuset.cpus.effective']=='0-15',row
  if row.get('memory.max','max')!='max':assert int(row['memory.max'])>=23622320128,row
  assert row.get('cgroup.freeze')!='1',row
  ancestors.append(row)
  if q==Path('/sys/fs/cgroup'):break
  q=q.parent
 io=cgroup_snapshot(parent);assert io['status']in ['AVAILABLE','AVAILABLE_EMPTY'],io
 return cg,parent,{'PID':os.getpid(),'uid':os.getuid(),'boot_id':BOOT,'ancestors':ancestors,'io':io,'free_B':shutil.disk_usage(P).free}
def monitor(parent,d,name,require_native):
 before=cgroup_snapshot(parent);assert before['status']in ['AVAILABLE','AVAILABLE_EMPTY'],before
 inode=parent.stat().st_ino;events0=(parent/'memory.events').read_text()
 def values(text):return {k:int(v)for k,v in (line.split()for line in text.splitlines())}
 def watch(child):
  generated=written=0;last=None;gaps=[];reason=None;signaled=False;members={}
  with(d/'logs'/(name+'-resources.jsonl')).open('x')as f:
   while child.poll()is None:
    try:
     assert parent.stat().st_ino==inode,'cgroup lifecycle changed'
     io=cgroup_snapshot(parent);assert io['status']in ['AVAILABLE','AVAILABLE_EMPTY'],io
     stamp=time.monotonic_ns();tmp={'allocated_B':0,'logical_B':0,'files':0};work=d/'work'
     for folder in ['query_root_split_seed','query_root_bkt']:
      base=work/folder
      if base.exists():
       for ftmp in base.rglob('*'):
        try:
         if ftmp.is_file():
          st=ftmp.stat();tmp['files']+=1;assert tmp['files']<=10000,'bounded temp metadata sampling exceeded';tmp['allocated_B']+=st.st_blocks*512;tmp['logical_B']+=st.st_size
        except FileNotFoundError:pass
     row={'split_temp':tmp,'ns':stamp,'free_B':shutil.disk_usage(P).free,'io':io,**{n:(parent/n).read_text()for n in ['memory.current','memory.peak','memory.stat','memory.events','cpu.stat']}}
     if last and stamp-last>2500000000:gaps.append({'before_ns':last,'after_ns':stamp,'gap_ns':stamp-last})
     generated+=1;f.write(json.dumps(row)+'\n');f.flush();written+=1;last=stamp
     if row['free_B']<CFG['disk_guard_B']:reason=reason or 'disk_guard'
     if values(row['memory.events']).get('oom',0)>values(events0).get('oom',0):reason=reason or 'OOM'
     if STOP:reason=reason or 'stop_signal'
     cg=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().strip().split('::')[1])
     for pid in(cg/'cgroup.procs').read_text().split():
      try:
       if os.readlink('/proc/'+pid+'/exe')==str(P/'bin/split-observe')and pid not in members:
        obj=identity(int(pid));assert obj['uid_real_effective_saved_fs']==[1000]*4;assert obj['cgroup']==str(cg).removeprefix('/sys/fs/cgroup');members[pid]=obj
      except(FileNotFoundError,ProcessLookupError):pass
      except PermissionError:pass
    except BaseException as ex:reason=reason or 'sampler failure '+repr(ex)
    if reason and not signaled:child.terminate();signaled=True
    time.sleep(1)
  after=cgroup_snapshot(parent)
  js(d/'receipts'/(name+'-sampling.json'),{'generated':generated,'written':written,'dropped':0,'unwritten':generated-written,'gaps':gaps,'stop_reason':reason,'io_before':before,'io_after':after,'parent_inode':inode,'native_members':members,'memory_events_before':events0,'memory_events_after':(parent/'memory.events').read_text(),'primary':'dedicated shared slice io.stat; never parent+child sum','PID_IO':'supplement not collected; unavailable is not zero'})
  if reason:raise StageError(reason,child.poll())
 return watch

def log_check(out,expected=14096):
 rows=list(csv.DictReader((out/'logging-statistics.csv').open()))
 for row in rows:
  assert all(int(row[k])==0 for k in ['errors','dropped','unwritten']),row
  assert int(row['start_bytes'])==0 and Path(row['path']).stat().st_size==int(row['end_bytes'])==int(row['written_bytes'])==int(row['generated_bytes']),row
 assert(out/'END').read_bytes()==b'normal close and logs closed\n'
 r=json.loads((out/'result.json').read_text());assert r['status']=='PASS'and r['normal_close']and r['samples']==expected
 lease=json.loads((out/'workspace-leases.json').read_text());assert lease['acquires']==lease['returns']and lease['active']==0 and lease['errors']==0
 c=json.loads((out/'smallcp-counts.json').read_text());assert c['generated']==c['recorded']and all(c[k]==0 for k in ['dropped','invalid','uninitialized'])
 return {'count_domain':'all registered data files; END is one separately verified final lifecycle writer','files':len(rows),'END_exact':True,'smallcp':c}
def stage(d,mode,policy,parent):
 assert not STOP
 name='online'if mode=='run'else 'scan-validation'if mode=='scan'else 'independent-reopen';out=d/name;out.mkdir();payload=d/'receipts'/(name+'-payload.json');token=d.name+'-'+name
 command=['/usr/bin/bwrap','--ro-bind','/','/','--dev-bind','/dev','/dev','--proc','/proc','--bind',str(d),str(d),'--chdir',str(d/'work'),PY,'-B',str(P/'native-stage.py'),mode,str(d/'work'),str(P/'inputs'),str(out),policy,str(payload),token]
 run_checked(command,d/'work',d/'logs'/name,d/'receipts'/(name+'-exit.json'),payload,token,monitor=monitor(parent,d,name,True))
 p=json.loads(payload.read_text());assert p['END_exists']and p['launch_error']is None
 native=dict(line.split('=',1)for line in(out/'native-identity.txt').read_text().splitlines()if'='in line)
 assert int(native['UID'])==1000 and int(native['PID'])==p['native_pid']
 assert native['CGROUP']==Path('/proc/self/cgroup').read_text().strip()
 js(d/'receipts'/(name+'-logging-PASS.json'),log_check(out,10000 if mode=='scan'else 14096))
 if mode=='run':
  for label,n in [('initial',10000),('precheckpoint',14096),('postcheckpoint',14096)]:
   r=json.loads((out/label/'full-content.json').read_text());assert r['samples']==n and all(r[k]==0 for k in ['missing','byte_mismatch','mapping_errors'])
  rows=list(csv.DictReader((out/'requests.csv').open()));assert len(rows)==4096 and len({r['seq']for r in rows})==4096 and len({r['VID']for r in rows})==4096
  assert all(r['durable']=='1'and r['published']=='1'for r in rows)
 else:
  r=json.loads((out/'full-content.json').read_text());assert r['samples']==(10000 if mode=='scan'else 14096) and all(r[k]==0 for k in ['missing','byte_mismatch','mapping_errors'])
  checks=list(csv.DictReader((out/'independent-query-checks.csv').open()));assert len(checks)==200 and len({r['query_id']for r in checks})==200 and all(r['status']=='0'and r['returned']=='20'and float(r['max_distance_error'])==0 for r in checks)

def main():
 mode=sys.argv[1];cg,parent,rt=runtime();validate_freeze()
 if mode=='--smoke':
  from smoke import suite
  d=P/'tests/host-smoke';suite(d);js(d/'runtime.json',rt);q=d/'sandbox-io';q.mkdir()
  for n in ['logs','receipts','work']:(q/n).mkdir()
  payload=q/'receipts/complete.json';token=BOOT+'-host-stub'
  command=['/usr/bin/bwrap','--ro-bind','/','/','--dev-bind','/dev','/dev','--proc','/proc','--bind',str(q),str(q),'--chdir',str(q/'work'),PY,'-B',str(P/'stub.py'),'host-io',str(payload),token]
  run_checked(command,q/'work',q/'logs/io',q/'receipts/io-exit.json',payload,token,monitor=monitor(parent,q,'io',False))
  obj=json.loads(payload.read_text());assert obj['uid']==1000 and obj['cgroup'].strip()==Path('/proc/self/cgroup').read_text().strip()
  return {'status':'PASS','boot_id':BOOT,'index_calls':0,'resource_readback':rt}
 assert mode in ['--round','--scan-validation'];scan_only=mode=='--scan-validation';policy='open'if scan_only else sys.argv[2];assert policy in ['pause','open'];credential=json.loads((P/'receipts/current-boot-entry-PASS.json').read_text());assert credential['boot_id']==BOOT
 d=(P/'tests/scan-validation')if scan_only else P/'runs'/('S-admission-pause'if policy=='pause'else 'C-admission-open');d.mkdir()
 for n in ['logs','receipts']:(d/n).mkdir()
 permission_probe(d/'logs');permission_probe(d/'receipts');js(d/'receipts/runtime.json',rt)
 assert shutil.disk_usage(P).free>=CFG['disk_guard_B']+8*2**30,'round minimum free-space budget'
 before=seal(CFG['mother']);assert before==mother_expected();js(d/'receipts/mother-before.json',before)
 work=d/'work';shutil.copytree(CFG['mother'],work);copied=seal(work);assert copied==before;assert all((Path(CFG['mother'])/f).stat().st_ino!=(work/f).stat().st_ino for f in copied)
 js(d/'receipts/initial-copy-PASS.json',{'files':copied,'no_hard_links':True})
 ini=Path(CFG['recovered_ini']);q=configparser.RawConfigParser();q.optionxform=str;q.read(ini)
 q['Base']['IndexDirectory']=str(work);q['BuildSSDIndex']['PersistentBufferPath']=str(work);q['BuildSSDIndex']['TmpDir']=str(work/'tmp');(work/'tmp').mkdir()
 for k,v in {'UpdateCoordinatorMaxBatchUpdates':'1','UpdateCoordinatorMaxBatchBytes':'67108864','UpdateCoordinatorMaxTouchedRoutes':'512','UpdateCoordinatorMaxWaitUs':'2000','UpdateCoordinatorMaxQueueRequests':'4096'}.items():q['BuildSSDIndex'][k]=v
 assert q['BuildSSDIndex']['EnableBlockDelta']=='true'and q['BuildSSDIndex']['DisableReassign']=='true'
 with(work/'indexloader.ini').open('w')as f:q.write(f,space_around_delimiters=False)
 writable={'IndexDirectory','TmpDir','PersistentBufferPath'}
 for section in q.sections():
  for k,v in q[section].items():
   if k in writable:assert Path(v).is_relative_to(work),(k,v)
   if v.startswith('/'):assert Path(v).is_relative_to(work),(k,v)
 js(d/'receipts/path-isolation.json',{'INI':str(work/'indexloader.ini'),'SHA256':sha(work/'indexloader.ini'),'all_absolute_paths_within_work':True,'bwrap_root_read_only':True})
 if scan_only:stage(d,'scan',policy,parent)
 else:
  stage(d,'run',policy,parent);assert not STOP;stage(d,'reload',policy,parent)
 final=seal(CFG['mother']);assert final==before;js(d/'receipts/mother-after.json',final)
 return {'status':'PASS','boot_id':BOOT,'policy':policy,'initial':10000,'terminal':10000 if scan_only else 14096,'mother_unchanged':True,'retained_work':str(work)}
if __name__=='__main__':
 payload,token=sys.argv[-2:]
 try:r=main();js(payload,{'boot_id':BOOT,'token':token,'native_exit':0,**r})
 except BaseException as ex:
  p=P/'receipts'/('controller-'+str(os.getpid())+'-FAIL.json');js(p,{'boot_id':BOOT,'error':repr(ex),'traceback':traceback.format_exc(),'native_exit':getattr(ex,'native_exit',None),'no_later_stage':True});print(traceback.format_exc(),file=sys.stderr)
  rc=getattr(ex,'native_exit',None);sys.exit(rc if isinstance(rc,int)and rc>0 else 128-rc if isinstance(rc,int)and rc<0 else 1)
