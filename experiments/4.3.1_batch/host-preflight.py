from pathlib import Path
import sys,os,subprocess,json,shutil
from common import *
assert os.getuid()==0 and BOOT==CFG['boot_id']
assert CFG['batch_candidates']==[256,512,1024]
assert json.loads(Path(CFG['B128_supplementary_PASS']).read_text())['status']=='B128_SUPPLEMENTARY_OFFLINE_ACCEPTANCE_PASS'
assert not Path('/sys/fs/cgroup/u1batchresumetwo.slice').exists(),'dedicated slice lifecycle must be new'
assert not os.environ.get('SPTAG_DRIVER_STOP_NEW_MONOTONIC_NS')
assert not os.environ.get('U1_995_RECALL_STEP')
assert json.loads((P/'receipts/preparation-PASS.json').read_text())['boot_id']==BOOT
assert json.loads((P/'receipts/preparation-PASS.json').read_text())['freeze_SHA256']==sha(P/'freeze.json')
validate_freeze()
assert shutil.disk_usage(P).free>=CFG['disk_guard_B']+CFG['budget']['additional_startup_budget_B']
for name in ['controller.py','native-stage.py','root-supervisor.py','analysis.py','common.py']:
    command=['/usr/sbin/runuser','-u','hadoop','--','/usr/bin/test','-r',str(P/name)]
    subprocess.run(command,check=True)
for name in ['bin/batch-driver','bin/batch-model','bin/log-fixture','bin/end-writer-fixture']:
    subprocess.run(['/usr/sbin/runuser','-u','hadoop','--','/usr/bin/test','-x',str(P/name)],check=True)
    z=subprocess.run(['/usr/bin/ldd',str(P/name)],capture_output=True,text=True);assert z.returncode==0 and 'not found' not in z.stdout+z.stderr
for path in [*CFG['inputs'].values(),*json.loads((P/'approved-programs.json').read_text()),str(Path(CFG['mother'])/'indexloader.ini')]:
    subprocess.run(['/usr/sbin/runuser','-u','hadoop','--','/usr/bin/test','-r',path],check=True)
permission=['/usr/sbin/runuser','-u','hadoop','--',PY,'-B','-c','from common import *; [permission_probe(P/n) for n in ["receipts","logs","rounds","tests","plots"]]']
subprocess.run(permission,cwd=P,check=True)
for path in ['receipts/run-claim.json','receipts/current-boot-entry-PASS.json','tests/host-smoke','rounds/B128','rounds/B256','rounds/B512','rounds/B1024','FINAL_PASS.json']:
    assert not (P/path).exists(),'exclusive path conflict '+path
js(P/'receipts/launch-claim.json',{'boot_id':BOOT,'current_free_B':shutil.disk_usage(P).free,'entry':str(P/'host-entry.sh'),'frozen_SHA256':sha(P/'freeze.json')})
