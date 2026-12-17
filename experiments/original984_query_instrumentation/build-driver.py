from pathlib import Path
import json,subprocess,hashlib,os,resource,time
P=Path(__file__).resolve().parent;R=P.parent;F=R/'u1_final_experiment_freeze934_20261119';a=json.loads((R/'u1_query_profile_fix961_20261122/receipts/build.json').read_text())['argv'];a=[str(P/'source/evidence.cpp')if x.endswith('/source/u1-driver.cpp')else str(P/'bin/evidence984')if x.endswith('/bin/u1-driver961')else x.replace(str(F/'source/AnnService'),str(P/'source/AnnService')).replace(str(F/'bin/libSPTAG_append933.a'),str(P/'bin/libSPTAG_evidence984.a'))for x in a];a=[x for x in a if x not in ['-O3']];a+=['-O1']
def limit():os.sched_setaffinity(0,set(range(6)));resource.setrlimit(resource.RLIMIT_AS,(8*1024**3,8*1024**3))
r=subprocess.run(a,capture_output=True,text=True,timeout=420,preexec_fn=limit);(P/'receipts/build-driver.json').write_text(json.dumps({'argv':a,'exit':r.returncode,'stdout':r.stdout,'stderr':r.stderr},indent=2)+'\n');print('driver compile',r.returncode);print(r.stderr[-3000:]if r.returncode else'')
if r.returncode:raise SystemExit(r.returncode)
