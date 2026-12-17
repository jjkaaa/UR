import os,subprocess,shutil,json
from common import *
assert os.getuid()==0 and BOOT==CFG['boot_id']
prep=json.loads((P/'receipts/preparation-PASS.json').read_text());assert prep['boot_id']==BOOT and prep['freeze_SHA256']==sha(P/'freeze.json')
validate_freeze();assert shutil.disk_usage(P).free>=CFG['disk_guard_B']+CFG['startup_additional_budget_B']
assert not Path('/sys/fs/cgroup/u1split44r4.slice').exists(),'dedicated slice already exists; do not join unknown lifecycle'
for n in ['receipts/current-boot-entry-PASS.json','receipts/run-claim.json','tests/host-smoke','tests/scan-validation','runs/S-admission-pause','runs/C-admission-open','FINAL_PASS.json']:
 assert not(P/n).exists(),'exclusive path conflict '+n
for n in ['controller.py','native-stage.py','analysis.py','common.py','io_sampler.py','smoke.py','stub.py']:
 subprocess.run(['/usr/sbin/runuser','-u','hadoop','--','/usr/bin/test','-r',str(P/n)],check=True)
subprocess.run(['/usr/sbin/runuser','-u','hadoop','--','/usr/bin/test','-x',str(P/'bin/split-observe')],check=True)
z=subprocess.run(['/usr/bin/ldd',str(P/'bin/split-observe')],capture_output=True,text=True);assert z.returncode==0 and 'not found'not in z.stdout+z.stderr
for path in [CFG['mother']+'/indexloader.ini',CFG['recovered_ini'],*[str(p)for p in(P/'inputs').glob('*.raw')]]:
 subprocess.run(['/usr/sbin/runuser','-u','hadoop','--','/usr/bin/test','-r',path],check=True)
subprocess.run(['/usr/sbin/runuser','-u','hadoop','--',PY,'-B','-c','from common import *; [permission_probe(P/n) for n in ["receipts","logs","runs","tests","reports"]]'],cwd=P,check=True)
assert seal(CFG['mother'])==mother_expected()
js(P/'receipts/launch-claim.json',{'boot_id':BOOT,'free_B':shutil.disk_usage(P).free,'entry':str(P/'host-entry.sh'),'freeze_SHA256':sha(P/'freeze.json'),'cgroup_lifecycle_new':True,'business_not_started_yet':True})
