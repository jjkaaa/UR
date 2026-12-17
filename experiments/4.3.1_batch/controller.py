from pathlib import Path
import sys,os,json,time,shutil,subprocess,signal,traceback,configparser
from common import *
from log_integrity import validate_statistics
from io_sampler import cgroup_snapshot,identity
STOP=False
def stopped(sig,frame):
    global STOP
    STOP=True
signal.signal(signal.SIGTERM,stopped);signal.signal(signal.SIGINT,stopped)
def runtime():
    assert os.getuid()==1000,'business user must be hadoop'
    assert BOOT==CFG['boot_id'],'boot changed; do not splice runs'
    cg=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().strip().split('::')[1]); parent=cg.parent
    for q in [cg,parent]:
        assert (q/'memory.max').read_text().strip()==str(CFG['memory_max_B'])
        assert (q/'memory.swap.max').read_text().strip()=='0'
        assert (q/'cpuset.cpus.effective').read_text().strip()=='0-15'
    ancestors=[];q=cg
    while True:
        row={'path':str(q),**{n:(q/n).read_text().strip() for n in ['memory.max','memory.swap.max','cpuset.cpus.effective'] if (q/n).exists()}}
        if row.get('memory.max','max')!='max':assert int(row['memory.max'])>=CFG['memory_max_B'],row
        ancestors.append(row)
        if q==Path('/sys/fs/cgroup'):break
        q=q.parent
    io=cgroup_snapshot(parent);assert io['status'] in ['AVAILABLE','AVAILABLE_EMPTY'],io
    return cg,parent,{'pid':os.getpid(),'uid':os.getuid(),'boot_id':BOOT,'ancestors':ancestors,'io':io,'free_B':shutil.disk_usage(P).free}
def monitor(parent,d,name,require_native=True):
    begin_io=cgroup_snapshot(parent)
    assert begin_io['status'] in ['AVAILABLE','AVAILABLE_EMPTY'],'primary IO gate before native launch'
    initial_counters={n:(parent/n).read_text() for n in ['memory.events','cpu.stat']}
    def watch(child):
        generated=written=0;gaps=[];last=None;members={};reason=None;termination_sent=False
        events0=initial_counters['memory.events']
        with (d/'logs'/(name+'-resources.jsonl')).open('x') as out:
            while child.poll() is None:
                try:
                    now=time.monotonic_ns();free=shutil.disk_usage(P).free; snap=cgroup_snapshot(parent)
                    if snap['status'] not in ['AVAILABLE','AVAILABLE_EMPTY']:raise RuntimeError('primary IO unavailable '+repr(snap))
                    mem={n:(parent/n).read_text() for n in ['memory.current','memory.peak','memory.stat','memory.events','cpu.stat']}
                    if last and now-last>2500000000:gaps.append({'previous_ns':last,'current_ns':now,'gap_ns':now-last})
                    generated+=1;out.write(json.dumps({'ns':now,'free':free,'io':snap,**mem})+'\n');out.flush();written+=1;last=now
                    if free<CFG['disk_guard_B']:reason=reason or 'disk_guard'
                    def values(s):return {k:int(v) for k,v in (x.split() for x in s.splitlines())}
                    if values(mem['memory.events']).get('oom',0)>values(events0).get('oom',0):reason=reason or 'OOM event'
                    if STOP:reason=reason or 'controller received stop'
                    # Cgroup identifies membership; bwrap counters are never reported as native I/O.
                    for pid in (parent/'cgroup.procs').read_text().split():
                        pass # slice can have no direct members; recursively inspect current service only below
                    own=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().strip().split('::')[1])
                    for pid in (own/'cgroup.procs').read_text().split():
                        try:
                            if os.readlink('/proc/'+pid+'/exe')==str(P/'bin/batch-driver'):
                                if pid not in members:
                                    obj=identity(int(pid));assert obj['uid_real_effective_saved_fs']==[1000]*4;assert obj['cgroup']==str(own).removeprefix('/sys/fs/cgroup');members[pid]=obj
                        except (FileNotFoundError,ProcessLookupError):pass
                        except PermissionError:pass # supplemental /proc metadata; native status checked by receipt below
                except BaseException as ex:
                    reason=reason or 'sampling/logging failure '+repr(ex)
                if reason and not termination_sent:
                    child.terminate();termination_sent=True
                time.sleep(1)
        end_io=cgroup_snapshot(parent)
        js(d/'receipts'/(name+'-sampling.json'),{'generated':generated,'written':written,'dropped':0,'unwritten':generated-written,'gaps':gaps,'stop_reason':reason,'native_members':members,'io_before':begin_io,'io_after':end_io,'memory_events_before':events0,'memory_events_after':(parent/'memory.events').read_text(),'cpu_before':initial_counters['cpu.stat'],'cpu_after':(parent/'cpu.stat').read_text(),'primary':'shared slice io.stat; no parent+child sum','supplemental_PID_IO':'not collected; never fill unavailable with zero'})
        if reason:raise StageError(reason,child.poll())
        if require_native:assert members,'actual native executable membership was not observed'
    return watch
def stage(d,mode,b,parent):
    name='online' if mode=='run' else 'independent-reopen';out=d/name;out.mkdir()
    native_logs=d/'logs'/(name+'-native');native_logs.mkdir()
    payload=d/'receipts'/(name+'-payload.json'); token=d.name+'-'+name
    command=['/usr/bin/bwrap','--ro-bind','/','/','--dev-bind','/dev','/dev','--proc','/proc','--bind',str(d),str(d),'--chdir',str(d/'work'),PY,'-B',str(P/'native-stage.py'),mode,str(d/'work'),str(d/'inputs'),str(out),str(b),str(payload),token]
    run_checked(command,d/'work',d/'logs'/name,d/'receipts'/(name+'-exit.json'),payload,token,monitor=monitor(parent,d,name))
    payload_data=json.loads(payload.read_text());assert payload_data['END_exists']
    # out.mkdir/native_logs.mkdir above are exclusive and precede native launch.
    # For any future reused output directory, take per-file length/inode snapshots
    # BEFORE launch instead; never infer initial length from final size/counts.
    def baseline_for(path):
        assert path.is_relative_to(out) or path.is_relative_to(native_logs)
        return {'start_B':0,'evidence':'exclusive out/native_logs creation before stage launch'}
    end_contract=None
    if mode=='verify':
        query_rows=list(__import__('csv').DictReader((native_logs/'queries.tsv').open(),delimiter='\t'))
        # freeze.json validation already bound producer source and executable identity.
        end_contract={'path':str(out/'END'),'lifecycle':'counted_close_literal_then_finish_truncates_to_timestamp','source_identity_verified':True,'native_exit':payload_data['native_exit'],'wrapper_exit':0,'begin_ns':payload_data['begin_ns'],'end_ns':payload_data['end_ns'],'last_query_end_ns':max(int(r['end_ns']) for r in query_rows)}
    checks=validate_statistics(out/'logging-statistics.tsv',d/'work',baseline_for,end_contract)
    js(d/'receipts'/(name+'-logging-integrity.json'),{'status':'PASS','files':checks,'END_contract':'source-proven completion marker replacement; ordinary logs retain strict length-delta check'})
    if mode=='run':
        effective=dict(line.rstrip('\n').split('\t',1) for line in (native_logs/'effective.tsv').read_text().splitlines())
        assert effective['UpdateCoordinatorMaxBatchUpdates']==str(b) and effective['UpdateCoordinatorMaxTouchedRoutes']=='8192' and effective['UpdateCoordinatorMaxBatchBytes']=='67108864' and effective['UpdateCoordinatorMaxWaitUs']=='2000' and effective['client_window']=='2048'
        profiles=[line.split('\t') for line in (native_logs/'batching-profile.tsv').read_text().splitlines()]
        assert profiles and all(row[2:]==[str(b),'8192','2000','8','4096'] for row in profiles)
    if mode=='run':
        result=json.loads((out/'result.json').read_text())
        assert result['successful_updates']==100000 and result['visible']==10100000 and result['failed']==0 and result['incomplete']==0 and result['retries']==0
        for label,count in [('initial',10000000),('precheckpoint',10100000),('recovered',10100000)]:
            r=json.loads((out/(label+'-full.json')).read_text());assert r['count']==count and r['mismatches']==0
    else:
        r=json.loads((out/'independent-full.json').read_text());assert r['count']==10100000 and r['mismatches']==0
def main():
    mode=sys.argv[1];cg,parent,rt=runtime();validate_freeze()
    if mode=='--smoke':
        from smoke import suite
        out=P/'tests/host-smoke';suite(out);js(out/'runtime.json',rt)
        d=out/'sandbox-io';d.mkdir()
        for n in ['logs','receipts','work']:(d/n).mkdir()
        payload=d/'receipts/complete.json';token=BOOT+'-sandbox-stub'
        command=['/usr/bin/bwrap','--ro-bind','/','/','--dev-bind','/dev','/dev','--proc','/proc','--bind',str(d),str(d),'--chdir',str(d/'work'),PY,'-B',str(P/'stub.py'),'host-io',str(payload),token]
        run_checked(command,d/'work',d/'logs/io',d/'receipts/io-exit.json',payload,token,monitor=monitor(parent,d,'io',False))
        child=json.loads(payload.read_text());assert child['uid']==1000 and child['cgroup'].strip()==Path('/proc/self/cgroup').read_text().strip()
        return {'status':'CURRENT_BOOT_ENTRY_PASS','boot_id':BOOT,'index_calls':0}
    assert mode=='--round';b=int(sys.argv[2]);assert b in CFG['batch_candidates']
    credential=json.loads((P/'receipts/current-boot-entry-PASS.json').read_text());assert credential['boot_id']==BOOT
    d=P/'rounds'/('B'+str(b));d.mkdir()
    for n in ['logs','receipts','inputs']: (d/n).mkdir()
    permission_probe(d/'logs');permission_probe(d/'receipts');js(d/'receipts/runtime-preflight.json',rt)
    assert shutil.disk_usage(P).free>=CFG['disk_guard_B']+CFG['budget']['additional_startup_budget_B'],'current free space insufficient'
    mother=Path(CFG['mother']);before=seal(mother);js(d/'receipts/mother-before.json',before);assert before==mother_expected()
    work=d/'work';shutil.copytree(mother,work);copy=seal(work);assert copy==before;assert all((mother/f).stat().st_ino!=(work/f).stat().st_ino for f in before)
    js(d/'receipts/copy-identity.json',{'files':copy,'equals_mother':True,'no_hard_links':True})
    f=work/'indexloader.ini';text=f.read_text().replace(str(mother),str(work)).replace('/home/hadoop/u1_sift10m_build_run_20261210/tmp',str(work/'tmp'))
    settings={'InsertThreadNum':'6','SearchThreadNum':'2','AppendThreadNum':'2','UpdateCoordinatorMaxBatchUpdates':str(b),'UpdateCoordinatorMaxTouchedRoutes':'8192','UpdateCoordinatorMaxWaitUs':'2000','UpdateCoordinatorMaxBatchBytes':'67108864','UpdateCoordinatorMaxQueueRequests':'4096'}
    found=set();lines=[]
    for line in text.splitlines():
        key=line.split('=',1)[0]
        if key in settings:line=key+'='+settings[key];found.add(key)
        lines.append(line)
    assert found==set(settings),'required frozen INI parameter absent'
    text='\n'.join(lines)+'\n';f.write_text(text)
    for line in lines:
        if line.startswith(('IndexDirectory=','TmpDir=','PersistentBufferPath=')):assert Path(line.split('=',1)[1]).is_relative_to(work)
        assert str(mother) not in line,'mother write/read path leaked in copy INI'
    (work/'tmp').mkdir();assert (work/'persistent').is_dir()
    for name,src in CFG['inputs'].items():shutil.copyfile(src,d/'inputs'/name)
    assert all(sha(src)==sha(d/'inputs'/name) for name,src in CFG['inputs'].items())
    js(d/'receipts/effective-input-config.json',{'B':b,'window':2048,'INI_SHA256':sha(f),'INI':text,'input_SHA256':{n:sha(d/'inputs'/n) for n in CFG['inputs']},'read_only_view':True,'cache_treatment':'same full copy+SHA, full initial scan,1000 initial queries,100 warmup calls; no drop_caches','checkpoint_every':10000,'query_threads':1,'submit_clients':1,'native_pools':CFG['native_worker_pools_seen_in_accepted_992_ini']})
    assert not STOP,'stop requested before native launch'
    stage(d,'run',b,parent)
    assert not STOP,'stop requested; independent reopen blocked'
    stage(d,'verify',b,parent)
    # Analysis shares the same budget and uses only logs, never an index load.
    subprocess.run([PY,'-B',str(P/'analysis.py'),'--round',str(d)],check=True)
    assert seal(mother)==before;js(d/'receipts/mother-unchanged.json',{'PASS':True})
    js(d/'ROUND_PASS.json',{'B':b,'updates':100000,'terminal':10100000,'boot_id':BOOT,'status':'BUSINESS_CONTENT_LIFECYCLE_LOGGING_STATISTICS_PASS','recall':'not scored; no matching10.1M truth','cleanup_ready':True})
    return {'status':'ROUND_PASS','B':b,'boot_id':BOOT}
if __name__=='__main__':
    try:
        result=main();js(sys.argv[-2],{**result,'token':sys.argv[-1],'native_exit':0})
    except BaseException as ex:
        error={'error':repr(ex),'traceback':traceback.format_exc(),'boot_id':BOOT,'child_exit':getattr(ex,'native_exit',None)}
        target=P/'receipts'/('controller-FAIL-'+str(time.monotonic_ns())+'.json');js(target,error)
        print(error['traceback'],file=sys.stderr);rc=error['child_exit'];sys.exit(rc if isinstance(rc,int) and rc>0 else (128-rc if isinstance(rc,int) and rc<0 else 1))
