from pathlib import Path
import hashlib,json,os,subprocess,time,traceback
P=Path(__file__).resolve().parent
PY='/home/hadoop/anaconda3/bin/python'
CFG=json.loads((P/'config.json').read_text())
BOOT=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
ACTIVE_CHILD=None
def js(path,obj):
    with Path(path).open('x') as f:
        json.dump(obj,f,ensure_ascii=False,indent=2); f.write('\n')
def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(8<<20),b''): h.update(b)
    return h.hexdigest()
def seal(root):
    root=Path(root); result={}
    for f in sorted(root.rglob('*')):
        if f.is_symlink(): raise RuntimeError('unexpected link '+str(f))
        if f.is_file(): result[str(f.relative_to(root))]=[f.stat().st_size,sha(f)]
    return result
def mother_expected(): return json.loads((P/'mother-freeze.json').read_text())['roots'][CFG['mother']]['files']
def validate_freeze():
    for path,h in json.loads((P/'freeze.json').read_text()).items():
        if sha(path)!=h: raise RuntimeError('identity mismatch '+path)
def permission_probe(root):
    root=Path(root); f=root/'.permission-create'; g=root/'.permission-rename'
    with f.open('x') as out: out.write('permission probe\n')
    f.rename(g); assert g.read_text()=='permission probe\n'; g.unlink()
class StageError(RuntimeError):
    def __init__(self,message,native_exit=None):
        super().__init__(message); self.native_exit=native_exit
def run_checked(command,cwd,logs,receipt,payload,token,env=None,monitor=None,popen_options=None):
    """Shared real/stub stage chain: launch -> wait -> native exit -> payload identity."""
    global ACTIVE_CHILD
    logs=Path(logs); receipt=Path(receipt); payload=Path(payload)
    for f in [logs.with_suffix('.stdout'),logs.with_suffix('.stderr'),receipt,payload]:
        if f.exists(): raise StageError('exclusive output conflict '+str(f))
    begin=time.monotonic_ns(); child=None; code=None; error=None; trace=None
    try:
        with logs.with_suffix('.stdout').open('xb') as o,logs.with_suffix('.stderr').open('xb') as e:
            child=subprocess.Popen(command,cwd=cwd,stdout=o,stderr=e,env=env,**(popen_options or {})); ACTIVE_CHILD=child
            if monitor: monitor(child)
            code=child.wait()
        if code: raise StageError('native nonzero',code)
        data=json.loads(payload.read_text())
        if data['boot_id']!=BOOT or data['token']!=token or data['native_exit']!=0:
            raise StageError('invalid completion receipt identity',code)
    except BaseException as ex:
        if child is not None:
            if child.poll() is None: child.terminate()
            code=child.wait()
        error=repr(ex); trace=traceback.format_exc()
    result={'argv':command,'cwd':str(cwd),'boot_id':BOOT,'token':token,'pid':child.pid if child else None,
            'native_exit':code,'begin_ns':begin,'end_ns':time.monotonic_ns(),
            'orchestration_error':error,'traceback':trace,'payload':str(payload),'status':'PASS' if error is None else 'FAIL'}
    ACTIVE_CHILD=None
    try:js(receipt,result)
    except BaseException as ex:
        result['status']='FAIL';result['receipt_write_error']=repr(ex);result['receipt_write_traceback']=traceback.format_exc()
        js(logs.with_suffix('.receipt-write-FAIL.json'),result)
        raise StageError('stage receipt writing failed: '+repr(ex),code) from ex
    if error is not None: raise StageError(error,code)
    return result
