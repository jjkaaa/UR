from pathlib import Path
import json,hashlib,shutil
P=Path(__file__).parent;expected=json.load(open('/home/hadoop/u1_post100k_cleanup_20261210/retained-after.json'));roots={}
def sha(f):
 h=hashlib.sha256()
 with f.open('rb') as s:
  for b in iter(lambda:s.read(8<<20),b''):h.update(b)
 return h.hexdigest()
for name,manifest in expected.items():
 root=Path(name);files={str(f.relative_to(root)):[f.stat().st_size,sha(f)] for f in sorted(root.rglob('*')) if f.is_file()};assert set(files)==set(manifest)
 for k,v in manifest.items():assert files[k]==[v['bytes'],v['sha256']],str(root/k)
 roots[name]={'files':files,'allocated_B':sum(f.stat().st_blocks*512 for f in root.rglob('*') if f.is_file()),'match_postcleanup_freeze':True}
files={Path('/home/hadoop/u1_20m_input_retry_20261201/inputs/query.public.10K.u8bin'):'eca755831fc9a8004e14886df48b81109a8ed3bfc6b632509c93c0460a30d552',Path('/home/hadoop/u1_20m_input_retry_20261201/inputs/evaluation-query-ids.u32bin'):'5efc37df6a274f5e52d677be8284292d2ddb37986507c420ba7c7cda86fef258',Path('/home/hadoop/u1_20m_input_retry_20261201/inputs/queries.bin'):'f9915317118c933f4f439d28c917dbcabf38ca6083a14383be805b1748d47e53'}
for f,h in files.items():assert sha(f)==h
h=hashlib.sha256();n=5000000*128
with Path('/home/hadoop/u1_20m_input_retry_20261201/inputs/sift1b_insert_10000000.u8bin').open('rb') as f:
 f.seek(8)
 while n:
  b=f.read(min(n,8<<20));assert b;h.update(b);n-=len(b)
assert h.hexdigest()=='781c9502f7fb80f181bb4000a1fa42e9297e96f0519db93b9a32d09ed4a8f88f'
with (P/'asset-final-sha.json').open('x') as f:json.dump({'status':'PASS','roots':roots,'query_identity':{str(f):h for f,h in files.items()},'append5M_payload_sha256':h.hexdigest(),'free_B':shutil.disk_usage(P).free},f,indent=2)
print('mother and10.1M terminal frozen files SHA PASS; official query identity and append5M prefix PASS')
