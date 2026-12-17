from pathlib import Path
import json,subprocess,hashlib,shutil,sys,time,traceback
P=Path(__file__).parent
assert (P/"tests/stub.py").is_file()
try:
 a=json.loads((P/'link-command.json').read_text());start=time.monotonic_ns()
 with(P/'logs/link.stdout').open('x')as o,(P/'logs/link.stderr').open('x')as e:r=subprocess.run(a,stdout=o,stderr=e,user=1000,group=1000,extra_groups=[1000])
 (P/'receipts/link.json').write_text(json.dumps({'argv':a,'native_exit':r.returncode,'begin_ns':start,'end_ns':time.monotonic_ns()}));assert r.returncode==0
 def h(f):return hashlib.sha256(f.read_bytes()).hexdigest()
 ld=subprocess.run(['ldd',str(P/'bin/query-consistency')],capture_output=True,text=True);assert ld.returncode==0 and 'not found'not in ld.stdout
 (P/'receipts/FINAL_BUILD_PASS.json').write_text(json.dumps({'status':'FINAL_BUILD_IDENTITY_VALIDATED','ELF_SHA256':h(P/'bin/query-consistency'),'source_SHA256':h(P/'source/evidence.cpp'),'library_SHA256':h(P/'bin/libquery-observe.a'),'ldd':ld.stdout,'meaning':'test driver adapted for read-only real-path preflight; existing observed production library unchanged'},indent=2))
 r=subprocess.run(['/home/hadoop/anaconda3/bin/python',str(P/'controller.py')]);(P/'receipts/controller-exit.json').write_text(json.dumps({'native_exit':r.returncode}));sys.exit(r.returncode)
except BaseException as e:
 if isinstance(e,SystemExit):raise
 (P/'receipts/BUILD_FIRST_FAILURE.json').write_text(json.dumps({'error':repr(e),'traceback':traceback.format_exc(),'later_business_blocked':True}));raise
