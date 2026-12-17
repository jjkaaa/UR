from pathlib import Path
import sys,os,subprocess,signal,time,traceback
from common import *
mode,work,inputs,out,policy,payload,token=sys.argv[1:]
command=[str(P/'bin/split-observe'),mode,work,inputs,out,policy]
child=None;rc=None;error=None;begin=time.monotonic_ns()
try:
    child=subprocess.Popen(command,env=dict(os.environ,OMP_NUM_THREADS='6'))
    def stop(sig,frame):
        if child.poll()is None:child.send_signal(sig)
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    rc=child.wait()
except BaseException:
    error=traceback.format_exc()
    if child is not None:
        if child.poll()is None:child.terminate()
        rc=child.wait()
js(payload,{'boot_id':BOOT,'token':token,'native_exit':rc,'native_pid':child.pid if child else None,'argv':command,'cwd':os.getcwd(),'begin_ns':begin,'end_ns':time.monotonic_ns(),'launch_error':error,'END_exists':(Path(out)/'END').is_file()})
sys.exit(rc if isinstance(rc,int)and rc>=0 else 128-rc if isinstance(rc,int)else 1)
