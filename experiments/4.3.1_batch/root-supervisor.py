from pathlib import Path
import sys,os,subprocess,json,shutil,time,traceback,signal
from common import *
import common,pwd,grp
import threading
STOP=False
def stop(sig,frame):
    global STOP
    STOP=True
    child=common.ACTIVE_CHILD
    if child is not None and child.poll() is None:child.send_signal(sig)
signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
class WholeRunSampler:
    def __init__(self):
        cg=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().strip().split('::')[1]);self.parent=cg.parent
        self.done=threading.Event();self.count=0;self.written=0;self.error=None;self.gaps=[];self.last=None;self.closed=False
        self.thread=threading.Thread(target=self.run);self.thread.start()
    def run(self):
        from io_sampler import cgroup_snapshot
        try:
            with (P/'logs/whole-run-resources.jsonl').open('x') as f:
                while not self.done.is_set():
                    now=time.monotonic_ns();io=cgroup_snapshot(self.parent)
                    assert io['status'] in ['AVAILABLE','AVAILABLE_EMPTY'],io
                    row={'ns':now,'free':shutil.disk_usage(P).free,'io':io,**{n:(self.parent/n).read_text() for n in ['memory.current','memory.peak','memory.stat','memory.events','cpu.stat']}}
                    if self.last and now-self.last>2500000000:self.gaps.append({'previous_ns':self.last,'current_ns':now})
                    self.count+=1;f.write(json.dumps(row)+'\n');f.flush();self.written+=1;self.last=now
                    if row['free']<CFG['disk_guard_B']:raise RuntimeError('disk guard whole-run sampler')
                    self.done.wait(1)
        except BaseException as ex:
            self.error=repr(ex);stop(signal.SIGTERM,None)
    def close(self):
        if self.closed:return
        self.closed=True
        self.done.set();self.thread.join()
        js(P/'receipts/whole-run-sampling.json',{'generated':self.count,'written':self.written,'unwritten':self.count-self.written,'dropped':0,'sampling_error':self.error,'gaps':self.gaps,'primary':'shared dedicated slice; lifetime baseline retained; no parent+child sum'})
        if self.error:raise RuntimeError(self.error)
def processes_and_refs(target=None):
    """Root-only exact executable/argument and FD inspection. Never kill discovered work."""
    active=[];refs=[];unread=[]
    exenames={'formal-driver','batch-driver','U-builder20m','scan','verify','driver','split-observe','split-probe981','float-driver'}
    for d in Path('/proc').iterdir():
        if not d.name.isdigit() or int(d.name)==os.getpid():continue
        try:
            exe=os.readlink(d/'exe');args=(d/'cmdline').read_bytes().split(b'\0');args=[a.decode(errors='replace') for a in args if a]
            relevant=(Path(exe).name in exenames and ('/home/hadoop/' in exe))
            # Explicit script argv identity, not substring matching an entire shell command.
            relevant|=any(a.endswith(('/formal-worker.py','/controller.py','/worker.py')) and a.startswith(('/home/hadoop/u1_','/home/hadoop/dgai_','/home/hadoop/odin_')) for a in args[1:])
            if relevant:
                cg=(d/'cgroup').read_text();status=(d/'status').read_text();active.append({'pid':int(d.name),'exe':exe,'argv':args,'cgroup':cg,'status':status})
            if target is not None:
                prefix=str(Path(target).resolve())
                for fd in (d/'fd').iterdir():
                    try:
                        link=os.readlink(fd).removesuffix(' (deleted)')
                        if link==prefix or link.startswith(prefix+'/'):refs.append({'pid':int(d.name),'fd':fd.name,'target':link})
                    except (FileNotFoundError,ProcessLookupError):pass
                for line in (d/'maps').read_text().splitlines():
                    fields=line.split(None,5)
                    if len(fields)==6:
                        link=fields[5].removesuffix(' (deleted)')
                        if link==prefix or link.startswith(prefix+'/'):refs.append({'pid':int(d.name),'kind':'mmap','target':link})
        except (FileNotFoundError,ProcessLookupError):pass
        except PermissionError as ex:unread.append({'pid':int(d.name),'error':str(ex)})
    unit_probe=subprocess.run(['systemctl','list-units','--type=service','--state=running','--plain','--no-legend','--no-pager'],capture_output=True,text=True)
    if unit_probe.returncode:unread.append({'service_probe_error':unit_probe.stderr,'exit':unit_probe.returncode})
    else:
        for line in unit_probe.stdout.splitlines():
            fields=line.split()
            if fields and fields[0].startswith(('u1-','dgai-','odin-')) and fields[0]!='u1-sift-batch-resume-r2-20261215.service':active.append({'running_index_service':fields[0],'raw':line})
    return {'active_business':active,'references':refs,'permission_errors':unread,'boot_id':BOOT}
def resource_readback():
    cg=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().strip().split('::')[1]);rows=[];q=cg
    while True:
        row={'path':str(q),**{n:(q/n).read_text().strip() for n in ['memory.max','memory.swap.max','cpuset.cpus.effective','cgroup.freeze','cgroup.events','cgroup.controllers'] if (q/n).exists()}}
        if q in [cg,cg.parent]:assert row['memory.max']=='23622320128' and row['memory.swap.max']=='0' and row['cpuset.cpus.effective']=='0-15'
        if row.get('memory.max','max')!='max':assert int(row['memory.max'])>=23622320128
        if row.get('cgroup.freeze')=='1':raise RuntimeError('frozen ancestor '+str(q))
        rows.append(row)
        if q==Path('/sys/fs/cgroup'):break
        q=q.parent
    z=subprocess.run(['systemctl','show','u1-sift-batch-resume-r2-20261215.service','-p','RuntimeMaxUSec','-p','TimeoutStartUSec','-p','TimeoutStopUSec','-p','ControlGroup','-p','MainPID'],capture_output=True,text=True);assert z.returncode==0
    props=dict(x.split('=',1) for x in z.stdout.splitlines());assert all(props[n]=='infinity' for n in ['RuntimeMaxUSec','TimeoutStartUSec','TimeoutStopUSec'])
    return {'boot_id':BOOT,'supervisor_pid':os.getpid(),'supervisor_uid':os.getuid(),'ancestors':rows,'unit':props}
def child_stage(mode,b=None):
    assert not STOP,'stop requested; next controller not launched'
    name='host-smoke' if b is None else 'B'+str(b);token=BOOT+'-'+name
    payload=P/'receipts'/(name+'-controller-payload.json')
    command=[PY,'-B',str(P/'controller.py'),mode]
    if b is not None:command.append(str(b))
    command += [str(payload),token]
    user=pwd.getpwnam('hadoop');groups=os.getgrouplist('hadoop',user.pw_gid)
    run_checked(command,P,P/'logs'/name,P/'receipts'/(name+'-controller-exit.json'),payload,token,popen_options={'user':user.pw_uid,'group':user.pw_gid,'extra_groups':groups})
    assert not STOP,'supervisor stop requested; block later stages'
def clean(b):
    d=P/'rounds'/('B'+str(b));assert json.loads((d/'ROUND_PASS.json').read_text())['cleanup_ready']
    work=d/'work';assert work.resolve()==work and work.is_relative_to(P/'rounds')
    audit=processes_and_refs(work);js(d/'receipts/pre-cleanup-processes.json',audit)
    assert not audit['active_business'] and not audit['references'] and not audit['permission_errors'],audit
    # Exact files only: authority is one new work subtree, never evidence directories.
    files=[];dirs=[];base_dev=work.stat().st_dev
    for f in [work,*work.rglob('*')]:
        assert not f.is_symlink() and not os.path.ismount(f) and f.stat().st_dev==base_dev
        if f.is_file():files.append({'path':str(f),'logical_B':f.stat().st_size,'allocated_B':f.stat().st_blocks*512,'SHA256':sha(f),'inode':f.stat().st_ino,'nlink':f.stat().st_nlink});assert f.stat().st_nlink==1
        elif f.is_dir():dirs.append(str(f))
        else:raise RuntimeError('unexpected work special file '+str(f))
    js(d/'receipts/cleanup-manifest.json',{'files':files,'directories':dirs,'reason':'this round passed full content+CP+independent reopen+statistics; all evidence retained','retained_mother':CFG['mother']})
    # Preserve all unique textual configuration and binary headers before retiring indices.
    import shutil as copylib
    retained=d/'retained-work-configs';retained.mkdir()
    header_rows=[]
    for row in files:
        f=Path(row['path']);relative=f.relative_to(work)
        if f.suffix.lower() in ['.ini','.json','.yaml','.yml','.toml']:
            target=retained/relative;target.parent.mkdir(parents=True,exist_ok=True);copylib.copyfile(f,target)
        # All source/performance logs are outside work. Unexpected evidence files block deletion.
        assert f.suffix.lower()not in ['.tsv','.csv','.jsonl','.py','.cpp','.h','.md'],('evidence inside work must be retained',str(f))
        with f.open('rb')as source:head=source.read(256)
        header_rows.append({'relative':str(relative),'file_SHA256':row['SHA256'],'header_hex':head.hex()})
    js(d/'receipts/retired-index-headers.json',header_rows)
    before=shutil.disk_usage(P).free;start=time.monotonic_ns()
    # Deletion is performed as hadoop; root only checked privileged references.
    command=['/usr/sbin/runuser','-u','hadoop','--',PY,'-B',str(P/'delete-listed.py'),str(d/'receipts/cleanup-manifest.json')]
    z=subprocess.run(command,capture_output=True,text=True)
    js(d/'receipts/cleanup-exit.json',{'argv':command,'native_exit':z.returncode,'stdout':z.stdout,'stderr':z.stderr,'begin_ns':start,'end_ns':time.monotonic_ns(),'free_before_B':before,'free_after_B':shutil.disk_usage(P).free,'net_filesystem_free_change_B':shutil.disk_usage(P).free-before})
    assert z.returncode==0
def main():
    assert os.getuid()==0;assert BOOT==CFG['boot_id'];validate_freeze()
    js(P/'receipts/root-resource-readback.json',resource_readback())
    audit=processes_and_refs(CFG['mother']);js(P/'receipts/start-process-audit.json',audit)
    assert not audit['active_business'] and not audit['references'] and not audit['permission_errors'],audit
    js(P/'receipts/run-claim.json',{'boot_id':BOOT,'pid':os.getpid(),'ns':time.monotonic_ns(),'authorization':'user batch4 order; each B once, no5M'})
    assert CFG['batch_candidates']==[256,512,1024]
    assert json.loads(Path(CFG['B128_supplementary_PASS']).read_text())['status']=='B128_SUPPLEMENTARY_OFFLINE_ACCEPTANCE_PASS'
    child_stage('--smoke')
    js(P/'receipts/current-boot-entry-PASS.json',{'boot_id':BOOT,'status':'PASS','supervisor_uid':0,'controller_uid':1000,'entry_SHA256':sha(P/'host-entry.sh'),'freeze_SHA256':sha(P/'freeze.json'),'index_calls_in_smoke':0})
    user=pwd.getpwnam('hadoop');opts={'user':user.pw_uid,'group':user.pw_gid,'extra_groups':os.getgrouplist('hadoop',user.pw_gid)}
    for label,command in [('B128-offline-reanalysis',[PY,'-B',str(P/'analysis.py'),'--round',CFG['B128_run']]),('B128-statistics-comparison',[PY,'-B',str(P/'validate-b128-stats.py')])]:
        begin=time.monotonic_ns()
        with (P/'logs'/(label+'.stdout')).open('x')as stdout,(P/'logs'/(label+'.stderr')).open('x')as stderr:z=subprocess.run(command,cwd=P,stdout=stdout,stderr=stderr,**opts)
        js(P/'receipts'/(label+'-exit.json'),{'argv':command,'native_exit':z.returncode,'begin_ns':begin,'end_ns':time.monotonic_ns(),'index_calls':0})
        if z.returncode:raise StageError(label,z.returncode)
    for b in CFG['batch_candidates']:
        assert not STOP,'supervisor stop requested'
        child_stage('--round',b);clean(b)
    subprocess.run(['/usr/sbin/runuser','-u','hadoop','--',PY,'-B',str(P/'analysis.py'),'--aggregate'],check=True)
    final=seal(CFG['mother']);assert final==mother_expected();js(P/'receipts/mother-final.json',final)
    audit=processes_and_refs();js(P/'receipts/final-process-audit.json',audit);assert not audit['active_business'] and not audit['permission_errors']
    return {'boot_id':BOOT,'rounds':[256,512,1024],'comparison_B':[128,256,512,1024],'B128_repeated':False,'updates_each':100000,'mother_formal_files':18,'mother_unchanged':True,'no_residual_business':True,'free_B':shutil.disk_usage(P).free,'no5M':True}
if __name__=='__main__':
    sampler=None
    try:
        assert os.getuid()==0;sampler=WholeRunSampler();result=main();sampler.close();sampler=None
        js(P/'FINAL_PASS.json',result)
    except BaseException as ex:
        js(P/'receipts/FIRST_FAILURE.json',{'error':repr(ex),'traceback':traceback.format_exc(),'boot_id':BOOT,'native_exit':getattr(ex,'native_exit',None),'later_rounds_blocked':True,'failed_work_preserved':True})
        print(traceback.format_exc(),file=sys.stderr)
        rc=getattr(ex,'native_exit',None);sys.exit(rc if isinstance(rc,int) and rc>0 else (128-rc if isinstance(rc,int) and rc<0 else 1))
    finally:
        if sampler is not None:
            try:sampler.close()
            except BaseException as ex:
                path=P/'receipts/sampling-close-FAIL.json'
                if not path.exists():js(path,{'error':repr(ex),'traceback':traceback.format_exc()})
