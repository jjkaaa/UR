from pathlib import Path
import subprocess,signal,sys,json,time,os
out=Path(sys.argv[5]);proc=None;error=None;rc=None
signal_seen=[]
def stop(sig,frame):
 signal_seen.append(sig)
 if proc and proc.poll()is None:proc.send_signal(sig)
signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
try:
 proc=subprocess.Popen(sys.argv[1:]);(out/'native-start.json').write_text(json.dumps({'pid':proc.pid,'uid':os.getuid(),'cgroup':Path('/proc/self/cgroup').read_text(),'argv':sys.argv[1:],'ns':time.monotonic_ns()}));rc=proc.wait()
except BaseException as e:
 error=repr(e)
 if proc and proc.poll()is None:proc.terminate();rc=proc.wait()
finally:
 (out/'native-exit.json').write_text(json.dumps({'native_exit':rc,'wrapper_error':error,'wrapper_signal_seen':signal_seen,'ns':time.monotonic_ns()}))
sys.exit(1 if error else (rc if rc>=0 else 128-rc))
