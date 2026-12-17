from pathlib import Path
import sys,os,time
from common import js,BOOT
mode,payload,token=sys.argv[1:]
if mode=='host-io':
    assert os.getuid()==1000
    for i in range(3):
        with (Path(payload).parent/('io-fixture-'+str(i))).open('xb') as f:
            f.write(b'x'*4096);f.flush();os.fsync(f.fileno())
        time.sleep(1)
if mode=='nonzero': sys.exit(17)
if mode=='missing': sys.exit(0)
if mode=='write-fail':
    # An explicit fixture error; raw child traceback is retained by the real stage runner.
    raise PermissionError('injected completion receipt write failure')
js(payload,{'boot_id':BOOT,'token':token,'native_exit':0,'pid':os.getpid(),'uid':os.getuid(),'cgroup':Path('/proc/self/cgroup').read_text(),'end_ns':time.monotonic_ns()})
if mode=='stage-receipt-write-fail':
    (Path(payload).parent/'first-exit.json').mkdir()
