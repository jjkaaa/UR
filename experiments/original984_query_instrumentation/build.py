from pathlib import Path
import json,subprocess,hashlib,shutil,resource,os,time
P=Path(__file__).resolve().parent;R=P.parent;B=R/'u1_async_append_compatibility933_20261119';F=R/'u1_final_experiment_freeze934_20261119';original=F/'bin/libSPTAG_append933.a';h=lambda f:hashlib.sha256(f.read_bytes()).hexdigest();before=h(original);assert before=='ef031cf2f071a448bb9e6f31847a30386fb0d5349e5612a08c7422e112f5eda1'
def lim():os.sched_setaffinity(0,set(range(6)));resource.setrlimit(resource.RLIMIT_AS,(8*1024**3,8*1024**3));resource.setrlimit(resource.RLIMIT_CORE,(0,0))
objects=[]
for name in ['SPANNIndex','VectorIndex','SPANNResultIterator','ExtraFileController','AsyncFileReader','DecisionSchema']:
 a=json.loads((B/'receipts'/(name+'.json')).read_text())['argv'];a=[x.replace(str(B/'source/AnnService'),str(P/'source/AnnService')).replace(str(B/'objects'),str(P/'objects'))for x in a];t=time.monotonic();q=subprocess.run(a,capture_output=True,text=True,timeout=420,preexec_fn=lim);(P/'receipts'/(name+'.json')).write_text(json.dumps({'argv':a,'exit':q.returncode,'stdout':q.stdout,'stderr':q.stderr,'elapsed':time.monotonic()-t},indent=2));print(name,q.returncode,flush=True)
 if q.returncode:print(q.stderr[-4000:]);raise SystemExit(q.returncode)
 objects.append(a[a.index('-o')+1])
lib=P/'bin/libSPTAG_evidence984.a';shutil.copyfile(original,lib);a=['ar','rcs',str(lib)]+objects;q=subprocess.run(a,capture_output=True,text=True,timeout=30);assert q.returncode==0;assert h(original)==before;(P/'receipts/archive.json').write_text(json.dumps({'argv':a,'exit':q.returncode,'frozen_library_before':before,'frozen_library_after':h(original),'new_library_SHA256':h(lib)},indent=2)+'\n');print('LIBRARY',h(lib),flush=True)
