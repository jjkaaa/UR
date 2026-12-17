"""Read-only status display; not an execution entry and not part of frozen business."""
from pathlib import Path
import json,os
P=Path(__file__).resolve().parent
def lastlines(p):
 if not p.exists():return []
 with p.open('rb')as f:
  f.seek(max(0,p.stat().st_size-65536));return f.read().decode(errors='replace').splitlines()
rows=lastlines(P/'logs/whole-run-resources.jsonl');r=None
for line in reversed(rows):
 try:r=json.loads(line);break
 except json.JSONDecodeError:pass
for b in [256,512,1024]:
 d=P/'rounds'/f'B{b}'
 if not d.exists():print(f'B{b}: 未启动');continue
 if(d/'receipts/cleanup-exit.json').exists():print(f'B{b}: 验收通过并已清理工作索引');continue
 if(d/'ROUND_PASS.json').exists():print(f'B{b}: 验收通过，待清理');continue
 progress=lastlines(d/'logs/online-native/progress.tsv');n=int(progress[-1].split('\t')[1])if progress else 0
 if(d/'independent-reopen').exists():phase='独立重开与全内容核验'
 elif(d/'online/precheckpoint-full.json').exists():phase='Checkpoint、关闭与恢复核验'
 elif n>=100000:phase='更新完成，保存前全量核验'
 elif(d/'online/initial-full.json').exists():phase='初态核验通过，预热或更新中'
 elif(d/'online').exists():phase='加载/初态全量核验（百分比未知）'
 else:phase='工作副本复制/身份核验'
 print(f'B{b}: {phase}；已确认更新 {n:,}/100,000')
if r:print('内存 {:.2f}/22 GiB；当前磁盘空闲 {:.2f} GB'.format(int(r['memory.current'])/2**30,os.statvfs(P).f_bavail*os.statvfs(P).f_frsize/1e9))
f=list((P/'receipts').glob('*FAIL*.json'))
if f:print('存在失败收据：'+','.join(x.name for x in f))
