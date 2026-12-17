from pathlib import Path
import hashlib,json,difflib
P=Path(__file__).resolve().parent;R=P.parent;F=R/'u1_final_experiment_freeze934_20261119';h=lambda p:hashlib.sha256(p.read_bytes()).hexdigest();lib=F/'bin/libSPTAG_append933.a';assert h(lib)=='ef031cf2f071a448bb9e6f31847a30386fb0d5349e5612a08c7422e112f5eda1'
assert json.loads((P/'receipts/build-driver.json').read_text())['exit']==0
src={str(p):h(p)for p in(P/'source/AnnService').rglob('*')if p.is_file()};changes=[];diff=[]
for p in (P/'source/AnnService').rglob('*'):
 if not p.is_file():continue
 rel=p.relative_to(P/'source/AnnService');old=F/'source/AnnService'/rel
 if not old.exists()or h(old)!=h(p):
  changes.append({'file':str(rel),'original_SHA256':h(old)if old.exists()else None,'observation_SHA256':h(p)});a=old.read_text()if old.exists()else'';diff.extend(difflib.unified_diff(a.splitlines(True),p.read_text().splitlines(True),fromfile='frozen/'+str(rel),tofile='observation984/'+str(rel)))
(P/'observation-vs-frozen.diff').write_text(''.join(diff))
js={'production_frozen_library':str(lib),'production_frozen_library_SHA256':h(lib),'observation_library':str(P/'bin/libSPTAG_evidence984.a'),'observation_library_SHA256':h(P/'bin/libSPTAG_evidence984.a'),'ELF':str(P/'bin/evidence984'),'ELF_SHA256':h(P/'bin/evidence984'),'driver_source_SHA256':h(P/'source/evidence.cpp'),'observation_source_SHA256':src,'source_changes':changes,'normal_production_library_changed':False,'git_commit':None,'git_reason':'no Git metadata in preserved production snapshot','builds':'receipts/*.json; production objects O3; test driver O1','negative_branch':'only independent observation build, explicit main negative mode, weak switch false by default','new_business_runs':0};(P/'identity.json').write_text(json.dumps(js,indent=2)+'\n');print('ELF',js['ELF_SHA256'],'library',js['observation_library_SHA256'])
