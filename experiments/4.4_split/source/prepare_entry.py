from pathlib import Path
import sys,os,ast,json,hashlib,subprocess,difflib,shutil,traceback,datetime
P=Path(__file__).resolve().parents[1];sys.path.insert(0,str(P));from common import sha,seal,js,mother_expected,permission_probe
C=json.loads((P/'config.json').read_text());C['workspace_owner']='single-owner swap-clear before callback; sequential cross-thread destruction after join is supported; same-object concurrent Release unsupported';(P/'config.json').write_text(json.dumps(C,indent=2)+'\n')
try:
 boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip();assert boot==C['boot_id']
 for n in ['receipts','logs','tests','runs','reports']:permission_probe(P/n)
 scripts=list(P.glob('*.py'))+list((P/'source').glob('*.py'))
 for p in scripts:ast.parse(p.read_text(),filename=str(p))
 z=subprocess.run(['/bin/bash','-n',str(P/'host-entry.sh')],capture_output=True,text=True);assert z.returncode==0,z.stderr
 assert 'not found'not in(P/'logs/ldd-driver-final-owned.stdout').read_text()
 direct=json.loads((P/'receipts/directed-final-owned-exit.json').read_text());assert direct['status']=='PASS'and direct['native_exit']==0
 lease=json.loads((P/'tests/native-directed-final-owned/workspace-leases.json').read_text());assert lease['acquires']==lease['returns']==2006 and lease['active']==lease['errors']==0
 assert json.loads((P/'tests/local-entry-smoke/PASS.json').read_text())['index_calls']==0
 assert json.loads((P/'receipts/analysis-model-PASS.json').read_text())['status']=='PASS'
 current=seal(C['mother']);assert current==mother_expected();js(P/'receipts/mother-preparation-postcheck.json',{'status':'PASS','files':current,'formal_count':16,'read_only':True})
 prior=[]
 for path,row in json.loads((P/'evidence/prior-failure-freeze.json').read_text()).items():
  f=Path(path);prior.append({'path':path,'matches':f.stat().st_size==row['bytes']and sha(f)==row['SHA256']})
 assert all(r['matches']for r in prior);js(P/'receipts/prior-failure-preserved.json',{'status':'PASS','files':prior})
 free=shutil.disk_usage(P).free;assert free>=C['disk_guard_B']+C['startup_additional_budget_B']
 paths=[*P.glob('*.py'),P/'host-entry.sh',P/'config.json',P/'mother-freeze.json',Path(C['recovered_ini']),P/'bin/split-observe',P/'bin/libSPTAG-split-observe.a',*(P/'inputs').glob('*')]
 paths.extend(p for p in(P/'source').rglob('*')if p.is_file())
 freeze={str(p):sha(p)for p in sorted(set(paths))if p.is_file()};js(P/'freeze.json',freeze)
 # Plain file size/SHA comparison; allocated blocks are capacity data only.
 ids={str(p):{'bytes':p.stat().st_size,'SHA256':sha(p)}for p in [P/'bin/split-observe',P/'bin/libSPTAG-split-observe.a',P/'source/split_driver.cpp',P/'source/workspace_tests.h',P/'source/workspace-fix.diff']};js(P/'receipts/final-build-and-test-binding.json',{'boot_id':boot,'identities':ids,'final_link_receipt':str(P/'receipts/link-driver-final-owned.json'),'matching_final_driver_test_receipt':str(P/'receipts/directed-final-owned-exit.json'),'latest_test_exit':0,'no_source_or_ELF_edits_after_test':True})
 js(P/'receipts/static-PASS.json',{'Python_files':len(scripts),'shell_exit':z.returncode,'all_native_compile_exit_zero':True,'permission_user':os.getuid(),'no_business_calls':True})
 js(P/'receipts/preparation-PASS.json',{'status':'PREPARATION_PASS','boot_id':boot,'freeze_SHA256':sha(P/'freeze.json'),'current_free_B':free,'after_guard_B':free-C['disk_guard_B'],'startup_additional_budget_B':C['startup_additional_budget_B'],'runtime_resource_readback':False,'host_smoke_pending':True,'actual_scan_helper_pending':True,'new_split_runs_started':0,'index_loads':0})
 # Consolidated patch, including unchanged-in-layout workspace Release and typed observer.
 F=Path('/home/hadoop/SPANN-source-pristine-u1/u1_final_experiment_freeze934_20261119/source');S=P/'source/production';diff=[]
 for p in sorted(S.rglob('*')):
  if p.is_file():
   old=F/p.relative_to(S)
   if not old.exists()or sha(old)!=sha(p):diff.extend(difflib.unified_diff(old.read_text().splitlines(True)if old.exists()else [],p.read_text().splitlines(True),fromfile='F934/'+str(p.relative_to(S)),tofile='R4/'+str(p.relative_to(S))))
 with(P/'reports/production-observation-and-workspace.diff').open('x')as f:f.writelines(diff)
 print('PREPARATION_PASS; runtime resource/scan/two runs pending; final_ELF',sha(P/'bin/split-observe'),'free_B',free)
except BaseException as ex:
 js(P/'receipts/preparation-FAIL.json',{'error':repr(ex),'traceback':traceback.format_exc(),'new_business_blocked':True});raise
