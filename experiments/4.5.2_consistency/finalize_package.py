from pathlib import Path
import hashlib,json,tarfile,csv,ast,subprocess
P=Path(__file__).parent;O=P/'u1_query_version_consistency'
def h(p):
 a=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):a.update(b)
 return a.hexdigest()
def cp(source,target):
 target.parent.mkdir(parents=True,exist_ok=True)
 with source.open('rb')as a,target.open('xb')as b:
  for chunk in iter(lambda:a.read(1048576),b''):b.write(chunk)
 assert h(source)==h(target)
for n in ['source_diff','source','receipts','inputs']:
 for f in(P/n).rglob('*'):
  if f.is_file():cp(f,O/n/f.relative_to(P/n))
for n in ['controller.py','build_and_run.py','export.py','finalize_package.py']:cp(P/n,O/'source_diff'/n)
cp(Path('/home/hadoop/SPANN-source-pristine-u1/u1_core_evidence984_20261125/observation-vs-frozen.diff'),O/'source_diff/original984-observation-vs-frozen.diff')
(O/'receipts/offline-export-first-error.json').write_text(json.dumps({'phase':'evidence packaging after CSV verification','native_exit':1,'error':'FileExistsError source_diff directory created both by initializer and copytree','original_export_source_unchanged':True,'no_business_repeated':True,'finalization':'copy each source file with exclusive creation into owned empty destinations; no CSV recalculation'},indent=2))
report=None
for n in ast.walk(ast.parse((P/'export.py').read_text())):
 if isinstance(n,ast.Call)and isinstance(n.func,ast.Attribute)and n.func.attr=='write_text'and n.args and isinstance(n.args[0],ast.Constant)and isinstance(n.args[0].value,str)and n.args[0].value.startswith('# 4.5.2'):report=n.args[0].value
assert report
(O/'report.md').write_text(report+'\n离线封装首错另存receipts/offline-export-first-error.json；最终封装未改CSV或重运行业务。\n')
state=subprocess.run(['systemctl','show','u1-query-consistency-r7-20261216.service','-p','MainPID','-p','ExecMainStatus','-p','ActiveState'],capture_output=True,text=True);assert state.returncode==0 and 'MainPID=0'in state.stdout and 'ExecMainStatus=0'in state.stdout
(O/'receipts/systemd-exit.json').write_text(json.dumps({'properties':state.stdout,'observed_systemd_run_exit':0},indent=2))
results=list(csv.DictReader((O/'consistency_results.csv').open()));assert len(results)==3
with(O/'SHA256SUMS').open('x')as f:
 for p in sorted(O.rglob('*')):
  if p.is_file()and p.name!='SHA256SUMS':f.write(h(p)+'  '+str(p.relative_to(O))+'\n')
a=P/'u1_query_version_consistency_success.tar.gz'
with tarfile.open(a,'x:gz')as t:t.add(O,arcname=O.name)
with tarfile.open(a)as t:
 for line in t.extractfile(O.name+'/SHA256SUMS').read().decode().splitlines():
  v,n=line.split('  ',1);assert hashlib.sha256(t.extractfile(O.name+'/'+n).read()).hexdigest()==v
receipt={'archive':str(a),'bytes':a.stat().st_size,'SHA256':h(a),'member_checksums_verified':True,'results':results};(P/'package-receipt.json').write_text(json.dumps(receipt,indent=2));print(json.dumps(receipt,indent=2))
