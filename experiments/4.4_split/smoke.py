from pathlib import Path
import sys,json,subprocess
from common import *
from io_sampler import cgroup_snapshot
def suite(root):
    root=Path(root); root.mkdir(); rows=[]
    for mode in ['success','nonzero','missing','write-fail','stage-receipt-write-fail']:
        d=root/mode; d.mkdir(); permission_probe(d); issued=[]; native=None; failed=False
        try:
            for stage in ['first','next']:
                issued.append(stage); token=mode+'-'+stage
                run_checked([PY,str(P/'stub.py'),mode if stage=='first' else 'success',str(d/(stage+'-payload.json')),token],
                    P,d/stage,d/(stage+'-exit.json'),d/(stage+'-payload.json'),token)
        except StageError as ex: failed=True; native=ex.native_exit
        assert (not failed and issued==['first','next']) if mode=='success' else (failed and issued==['first'])
        receipt=json.loads((d/('first.receipt-write-FAIL.json' if mode=='stage-receipt-write-fail' else 'first-exit.json')).read_text())
        assert receipt['native_exit']==({'success':0,'nonzero':17,'missing':0,'write-fail':1,'stage-receipt-write-fail':0}[mode])
        rows.append({'mode':mode,'issued':issued,'native_exit':receipt['native_exit'],'orchestration_error':receipt['orchestration_error'],'PASS':True})
    for expected,reader in [('AVAILABLE_EMPTY',lambda p,n:''),('AVAILABLE',lambda p,n:'8:0 rbytes=1 wbytes=2 rios=1 wios=1\n')]:
        assert cgroup_snapshot(root,reader)['status']==expected
    def denied(p,n): raise PermissionError('injected')
    def missing(p,n): raise FileNotFoundError('injected exited cgroup')
    assert cgroup_snapshot(root,denied)['status']=='PERMISSION_DENIED'
    assert cgroup_snapshot(root,missing)['status']=='MISSING_OR_EXITED'
    js(root/'PASS.json',{'boot_id':BOOT,'paths':rows,'index_calls':0,'sampler_cases':4})
    return rows
if __name__=='__main__': suite(sys.argv[1])
