from pathlib import Path
import json,subprocess,hashlib,os,resource
P=Path(__file__).resolve().parent;R=P.parent;B=R/'u1_core_evidence984_20261125';sha=lambda f:hashlib.sha256(f.read_bytes()).hexdigest();lib=B/'bin/libSPTAG_evidence984.a';before=sha(lib);assert before=='adb0b672b907b69f71cbc0038ffc713245b934ae4306330f3a79748d0a350200'
a=json.loads((B/'receipts/build-driver.json').read_text())['argv'];a=[str(P/'source/evidence.cpp')if x==str(B/'source/evidence.cpp')else str(P/'bin/evidence985')if x==str(B/'bin/evidence984')else x for x in a]
def lim():os.sched_setaffinity(0,set(range(6)));resource.setrlimit(resource.RLIMIT_AS,(8*1024**3,8*1024**3));resource.setrlimit(resource.RLIMIT_CORE,(0,0))
r=subprocess.run(a,capture_output=True,text=True,timeout=420,preexec_fn=lim);n=1
while(P/f'receipts/build-driver-{n}.json').exists():n+=1
(P/f'receipts/build-driver-{n}.json').write_text(json.dumps({'argv':a,'exit':r.returncode,'stdout':r.stdout,'stderr':r.stderr,'library_before':before,'library_after':sha(lib)},indent=2)+'\n');print('compile',r.returncode,flush=True)
if r.returncode:print(r.stderr[-5000:]);raise SystemExit(r.returncode)
assert sha(lib)==before;print('ELF',sha(P/'bin/evidence985'),flush=True)
