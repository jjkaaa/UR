"""Preparation only. No index load, root configuration, updates or deletion."""
from pathlib import Path
import ast,json,subprocess,time,os,traceback,resource,shutil
from common import *
def command(name,argv,env=None,limit=False):
    def memory_limit():resource.setrlimit(resource.RLIMIT_AS,(1024**3,1024**3))
    begin=time.monotonic_ns()
    z=subprocess.run(argv,capture_output=True,text=True,env=env,preexec_fn=memory_limit if limit else None)
    js(P/'receipts'/(name+'-exit.json'),{'argv':argv,'native_exit':z.returncode,'stdout':z.stdout,'stderr':z.stderr,'begin_ns':begin,'end_ns':time.monotonic_ns(),'index_calls':0})
    assert z.returncode==0,(name,z.stderr)
def main():
    assert os.getuid()==1000 and BOOT==CFG['boot_id']
    parsed=[]
    for f in sorted(P.glob('*.py')):ast.parse(f.read_text(),filename=str(f));parsed.append(str(f))
    command('final-shell-syntax',['/bin/bash','-n',str(P/'host-entry.sh')])
    dependency_paths=set();dependencies={}
    for f in sorted((P/'bin').iterdir()):
        if not f.is_file():continue
        assert os.access(f,os.X_OK),'ELF is not executable by actual preparation user: '+str(f)
        z=subprocess.run(['/usr/bin/ldd',str(f)],capture_output=True,text=True);assert z.returncode==0 and 'not found' not in z.stdout+z.stderr
        dependencies[str(f)]=z.stdout
        for line in z.stdout.splitlines():
            for field in line.split():
                if field.startswith('/') and Path(field).is_file():dependency_paths.add(str(Path(field).resolve()))
    js(P/'receipts/final-static-and-dependencies.json',{'AST':parsed,'ldd':dependencies,'no_index_calls':True})
    for n in ['receipts','logs','rounds','tests','plots']:permission_probe(P/n)
    old=Path('/home/hadoop/u1_sift_batch_resume_20261215')
    assert sha(P/'log_integrity.py')==sha(old/'log_integrity.py')==sha(P/'source/log_integrity.py')
    assert json.loads((old/'receipts/checker-tests.json').read_text())['PASS']
    js(P/'receipts/checker-tests-reused.json',{'status':'PASS_REUSED_14_CASES','source_SHA256':sha(P/'log_integrity.py'),'prior_receipt':str(old/'receipts/checker-tests.json'),'prior_receipt_SHA256':sha(old/'receipts/checker-tests.json'),'no_index_calls':True})
    end_dir=P/'tests/native-END-finalizer';end_dir.mkdir()
    import stat
    source=Path('/home/hadoop/u1_b128_logdiag_20261214/source/reproduce-end')
    failed=old/'bin/end-writer-fixture'
    assert sha(source)==sha(failed)==sha(P/'bin/end-writer-fixture')=='d06b2899f4fda395d705aa6c96cfe66531099aa5fdf04f4a135b460707ab5c98'
    assert stat.S_IMODE(source.stat().st_mode)==stat.S_IMODE((P/'bin/end-writer-fixture').stat().st_mode)
    assert not os.access(failed,os.X_OK),'old failure artifact must stay unchanged'
    start=time.monotonic_ns()
    command('native-END-finalizer',[str(P/'bin/end-writer-fixture'),str(end_dir)])
    stop=time.monotonic_ns()
    from log_integrity import validate_statistics
    contract={'path':str(end_dir/'END'),'lifecycle':'counted_close_literal_then_finish_truncates_to_timestamp','source_identity_verified':True,'native_exit':0,'wrapper_exit':0,'begin_ns':start,'end_ns':stop,'last_query_end_ns':start}
    checks=validate_statistics(end_dir/'logging-statistics.tsv',end_dir,lambda path:{'start_B':0,'evidence':'exclusive fixture dir before native launch'},contract)
    historical=Path('/home/hadoop/u1_sift_batch4_20261214/rounds/B128/independent-reopen/END').read_bytes()
    assert len(historical)==14 and historical==b'8514539489012\n'
    js(P/'receipts/END-finalizer-PASS.json',{'historical_literal_B':25,'historical_final_B':14,'current_final_B':(end_dir/'END').stat().st_size,'current_is_not_forced_to_14':True,'checks':checks,'fixture_SHA256':sha(P/'bin/end-writer-fixture'),'native_exit':0})
    command('final-chain',[PY,'-B',str(P/'smoke.py'),str(P/'tests/final-chain')])
    for b in CFG['batch_candidates']:
        d=P/'tests'/('final-model-B'+str(b));d.mkdir()
        command('final-model-B'+str(b),[str(P/'bin/batch-model'),str(b),str(d/'result.json')],limit=True)
        r=json.loads((d/'result.json').read_text());assert r['issued']==r['completed']==100000 and r['peak']==2048
    d=P/'tests/separated-log-fixture';d.mkdir();business=d/'business';business.mkdir();logs=d/'native-logs';logs.mkdir()
    command('separated-log-fixture',[str(P/'bin/log-fixture'),str(business)],dict(os.environ,U1_BUSINESS_OUTPUT_DIR=str(business),U1_MEASUREMENT_LOG_DIR=str(logs)))
    assert (logs/'records.tsv').is_file() and not (business/'records.tsv').exists()
    assert sum(1 for _ in (logs/'records.tsv').open())==10000
    command('statistics-fixture',[PY,'-B',str(P/'test-analysis.py')])
    print('Static, corrected checker/END, native model, stage chain, separated logging and statistics fixtures PASS',flush=True)
    expected=json.loads((P/'approved-programs.json').read_text())
    for r in json.loads((P/'reuse-input-evidence.json').read_text())['files']:expected[r['path']]=r['expected_SHA256']
    checks=[]
    for path,h in expected.items():
        actual=sha(path);checks.append({'path':path,'expected_SHA256':h,'actual_SHA256':actual,'match':actual==h});assert actual==h,('frozen external identity changed',path)
    js(P/'receipts/current-input-program-identity.json',checks)
    before=seal(CFG['mother']);assert before==mother_expected();js(P/'receipts/preparation-mother-SHA.json',before)
    assert shutil.disk_usage(P).free>CFG['disk_guard_B']+CFG['budget']['additional_startup_budget_B']
    frozen=dict(expected)
    for f in [*P.glob('*.py'),*P.glob('*.sh'),P/'config.json',P/'mother-freeze.json',P/'approved-programs.json',P/'reuse-input-evidence.json',*sorted((P/'source').glob('*')),*sorted((P/'bin').glob('*'))]:
        if f.is_file():frozen[str(f)]=sha(f)
    for f in dependency_paths:frozen[f]=sha(f)
    js(P/'freeze.json',frozen)
    status=Path('/proc/self/status').read_text();nnp=next(line for line in status.splitlines() if line.startswith('NoNewPrivs:'))
    js(P/'receipts/preparation-PASS.json',{'status':'LOCAL_STATIC_NATIVE_MODELS_CHAIN_LOGGING_AND_STATISTICS_PASS_HOST_RUNTIME_PENDING','boot_id':BOOT,'freeze_SHA256':sha(P/'freeze.json'),'mother_files':len(before),'mother_unchanged':True,'source_library_unchanged':True,'no_index_loads':True,'updates_submitted':0,'current_free_B':shutil.disk_usage(P).free,'NoNewPrivs':nnp,'host_runtime_resource_checks':'mandatory at host entry, not completed in restricted session','host_entry':str(P/'host-entry.sh'),'host_command':'sudo -n /bin/bash '+str(P/'host-entry.sh')})
    print('Preparation PASS; host runtime/readback pending. No index calls.',flush=True)
if __name__=='__main__':
    try:main()
    except BaseException as ex:
        js(P/'receipts/preparation-FIRST_FAILURE.json',{'error':repr(ex),'traceback':traceback.format_exc(),'boot_id':BOOT,'later_phases_blocked':True});raise
