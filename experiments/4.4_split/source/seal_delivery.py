from pathlib import Path
import hashlib,json,time,os
P=Path(__file__).resolve().parents[1]
def sha(p):
 h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(2**20),b''):h.update(b)
 return h.hexdigest()
def put(n,obj):
 with(P/n).open('x')as f:json.dump(obj,f,ensure_ascii=False,indent=2);f.write('\n')
W=P/'tests/scan-validation/work';files={str(p.relative_to(W)):{'bytes':p.stat().st_size,'allocated_B':p.stat().st_blocks*512,'SHA256':sha(p)}for p in sorted(W.rglob('*'))if p.is_file()};put('evidence/failed-work-SHA256.json',{'scope':'after native exit and privileged no-reference audit; no index loading','files':files})
frozen=json.loads((P/'freeze.json').read_text());put('evidence/final-frozen-postcheck.json',{'all_original_frozen_paths_unchanged':all(Path(p).is_file()and sha(Path(p))==h for p,h in frozen.items()),'new_audit_and_seal_scripts_are_post_failure_evidence':True})
prior=json.loads((P/'evidence/prior-failure-freeze.json').read_text());put('receipts/final-prior-failure-postcheck.json',{'status':'PASS'if all(Path(p).stat().st_size==v['bytes']and sha(Path(p))==v['SHA256']for p,v in prior.items())else 'FAIL','paths':list(prior)})
post=json.loads((P/'receipts/post-failure-slice-counters.json').read_text());stage=json.loads((P/'tests/scan-validation/receipts/scan-validation-sampling.json').read_text());same=post.get('inode')==stage.get('parent_inode');put('reports/final-resource-scope.json',{'same_shared_cgroup_lifecycle':same,'final_shared_memory_peak_B':int(post['memory.peak'])if same and 'memory.peak'in post else None,'cpu_stat':post.get('cpu.stat'),'memory_stat':post.get('memory.stat'),'memory_events':post.get('memory.events'),'device_IO_raw':post.get('io.stat'),'cgroup_events':post.get('cgroup.events'),'cgroup_procs':post.get('cgroup.procs'),'scope':'post-failure dedicated slice; IO includes delayed copy writeback, not isolated Split or scanner','not_two_performance_runs':True})
free=os.statvfs(P);put('receipts/final-storage-sealed.json',{'free_B':free.f_bavail*free.f_frsize,'guard_B':30000000000,'after_guard_B':free.f_bavail*free.f_frsize-30000000000,'at_ns':time.monotonic_ns()})
print('sealed failed work',len(files),'files; final parent peak',post.get('memory.peak'),'same lifetime',same)
