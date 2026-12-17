from pathlib import Path
import sys,subprocess,time,os
from common import *
mode,work,inputs,out,batch,payload,token=sys.argv[1:]
command=[str(P/'bin/batch-driver'),mode,work,inputs,out,'u8','128','10000000','100000','2048',batch,'8192','4','1','0','10000','50','100','2000','0','0','0']
env=dict(os.environ,U1_RUN_ID=token,U1_995_CONTINUOUS='1',OMP_NUM_THREADS='6',U1_BUSINESS_OUTPUT_DIR=out,U1_MEASUREMENT_LOG_DIR=str(Path(out).parent/'logs'/(Path(out).name+'-native')))
start=time.monotonic_ns(); child=subprocess.Popen(command,env=env)
# Receive cooperative shutdown while waiting; do not orphan the native child.
import signal
def stop(sig,frame):
    if child.poll() is None: child.send_signal(sig)
signal.signal(signal.SIGTERM,stop); signal.signal(signal.SIGINT,stop)
rc=child.wait()
js(payload,{'boot_id':BOOT,'token':token,'native_exit':rc,'native_pid':child.pid,'argv':command,
    'begin_ns':start,'end_ns':time.monotonic_ns(),'END_exists':(Path(out)/'END').is_file()})
sys.exit(rc if rc>=0 else 128-rc)
