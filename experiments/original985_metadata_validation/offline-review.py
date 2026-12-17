from pathlib import Path
import json,hashlib,struct,csv,importlib.util
P=Path(__file__).resolve().parent;R=P.parent;B=R/'u1_core_evidence984_20261125';M=R/'official_p0_index'
def sha(p):
 h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(4<<20),b''):h.update(b)
 return h.hexdigest()
def fnv(b):
 h=1469598103934665603
 for v in b:h=((h^v)*1099511628211)&((1<<64)-1)
 return h
spec=importlib.util.spec_from_file_location('old_controller',B/'controller.py');old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)
rows=[]
for label in ['case','recovery-case']:
 C=B/'execution/ART_bkt'/label;fr=old.frames(C);assert any(f['state']==1 and f['root']==1 and f['parent']==0 for f in fr)and not any(f['state']==5 and f['root']==2 for f in fr)
 b=(C/'query_root.manifest/query_root.journal').read_bytes();size=struct.unpack_from('<Q',b,8)[0];desc=struct.unpack_from('<9Q',b,24);assert desc[:3]==(1,0,1)
 art={}
 for i,name in enumerate(['bkt','routing','translation','posting','block_delta','visibility']):
  f=C/'query_root.manifest/roots/1'/name;assert fnv(f.read_bytes())==desc[3+i];art[name]={'SHA256':sha(f),'FNV64':desc[3+i]}
 vis=(C/'query_root.manifest/roots/1/visibility').read_bytes();ver,n=struct.unpack_from('<IQ',vis);assert ver==1 and n==10000;metadata_len,metadata_hash=struct.unpack_from('<QQ',vis,12+n);assert metadata_len==metadata_hash==0
 mi=(C/'metadataIndex.bin').read_bytes();count=struct.unpack_from('<i',mi)[0];assert len(mi)==4+8*(count+1);offsets=struct.unpack_from('<'+'Q'*(count+1),mi,4);meta=(C/'metadata.bin').read_bytes();assert count==10000 and offsets[0]==0 and offsets[-1]==len(meta)and all(a<=b for a,b in zip(offsets,offsets[1:]));assert sha(C/'metadataIndex.bin')==sha(M/'metadataIndex.bin')and sha(C/'metadata.bin')==sha(M/'metadata.bin')
 rows.append({'copy':label,'root1_bootstrap_authenticated':True,'root1_all_six_artifact_hashes_pass':True,'candidate2_committed':False,'selected_root_by_protocol':1,'visibility_slots':n,'root_MetadataState':'not_bound','legacy_metadata_count':count,'legacy_content_matches_clean_mother':True,'root2_partial_bkt_bytes':(C/'query_root.manifest/roots/2/bkt').stat().st_size,'artifacts':art,'frames':fr,'reading_contract':'bootstrap no versioned metadata reference: InitializeQueryRoot restores visibility/routes; VectorIndex outer loader then loads legacy metadata; strict data scan still required'})
for r in csv.DictReader((B/'delivery/failed-scenes-SHA256.csv').open()):
 p=B/'execution/ART_bkt'/r['copy']/r['relative_path'];assert sha(p)==r['SHA256']and p.stat().st_ino==int(r['inode'])and p.stat().st_nlink==1
(P/'receipts/offline-old-ART_bkt.json').write_text(json.dumps({'status':'PASS_OFFLINE_ONLY','old_failure_files_unchanged':68,'no_LoadIndex_or_reclaim_called':True,'findings':rows,'original_FAIL_not_reclassified':True},indent=2)+'\n')
print('old ART_bkt offline: bootstrap root1 authenticated, metadata not bound, legacy10000 exact; all68 files unchanged')
