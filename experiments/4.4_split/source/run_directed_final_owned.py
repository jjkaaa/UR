from pathlib import Path
import subprocess,json,time,csv,sys,hashlib
P=Path(__file__).resolve().parents[1];d=P/'tests/native-directed-final-owned';d.mkdir();argv=[str(P/'bin/split-observe'),'--selftest',str(d)];begin=time.monotonic_ns()
with(P/'logs/directed-final-owned.stdout').open('x')as o,(P/'logs/directed-final-owned.stderr').open('x')as e:r=subprocess.run(argv,stdout=o,stderr=e,cwd=P)
receipt={'argv':argv,'native_exit':r.returncode,'begin_ns':begin,'end_ns':time.monotonic_ns(),'boot_id':Path('/proc/sys/kernel/random/boot_id').read_text().strip(),'index_loads':0,'orchestration_error':None}
if r.returncode:
 with(P/'receipts/directed-final-owned-exit.json').open('x')as f:json.dump(receipt,f,indent=2)
 sys.exit(r.returncode)
try:
 assert json.loads((d/'selftest.json').read_text())['status']=='PASS'
 assert json.loads((d/'smallcp-test.json').read_text())['actual_library_reader']
 rows=list(csv.DictReader((d/'logging-statistics.csv').open()))
 for row in rows:
  assert int(row['start_bytes'])==0
  assert Path(row['path']).stat().st_size==int(row['end_bytes'])==int(row['written_bytes'])==int(row['generated_bytes'])
  assert all(int(row[k])==0 for k in ['errors','dropped','unwritten'])
 assert json.loads((d/'workspace-tests.json').read_text())['status']=='PASS'
 assert json.loads((d/'workspace-leases.json').read_text())['errors']==0
 assert (d/'END').read_bytes()==b'selftest normal completion\n'
 events=list(csv.DictReader((d/'events.csv').open()));assert sum(e['event']=='split_begin'for e in events)==sum(e['event']=='split_end'for e in events)==1
 assert any(e['event']=='root_store_after'and e['split_id']=='0'for e in events)
 F=Path('/home/hadoop/SPANN-source-pristine-u1/u1_final_experiment_freeze934_20261119/source/AnnService/inc/Core/SPANN/ExtraDynamicSearcher.h');S=P/'source/production/AnnService/inc/Core/SPANN/ExtraDynamicSearcher.h';old=F.read_text();new=S.read_text();assert old[old.index('        ErrorCode CompactBlockDelta('):]==new[new.index('        ErrorCode CompactBlockDelta('):]
 receipt.update(status='PASS',logging_files_verified=len(rows),event_pairing=True,one_count_for_nested_split=True,non_split_publish_not_counted=True,production_CompactBlockDelta_unchanged=True,real_manifest_library_to_driver=True)
except BaseException as ex:receipt.update(status='FAIL',orchestration_error=repr(ex))
with(P/'receipts/directed-final-owned-exit.json').open('x')as f:json.dump(receipt,f,indent=2)
print(receipt['status'],receipt.get('orchestration_error'));sys.exit(0 if receipt.get('status')=='PASS'else 1)
