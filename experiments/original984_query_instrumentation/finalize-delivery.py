from pathlib import Path
import json,hashlib,csv,zipfile,os,time
P=Path(__file__).resolve().parent;R=P.parent;D=P/'delivery';F=R/'u1_final_experiment_freeze934_20261119'
def h(p):
 d=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(4<<20),b''):d.update(b)
 return d.hexdigest()
I=json.loads((P/'identity.json').read_text());assert h(Path(I['ELF']))==I['ELF_SHA256'];assert h(Path(I['observation_library']))==I['observation_library_SHA256'];assert h(F/'bin/libSPTAG_append933.a')=='ef031cf2f071a448bb9e6f31847a30386fb0d5349e5612a08c7422e112f5eda1'
manifest=json.loads((F/'source-identities.json').read_text());assert all(h(F/'source/AnnService'/k)==v for k,v in manifest.items())
old=json.loads((R/'u1_split_route_fix981_20261125/probe/preflight.json').read_text())['mother_files'];assert all(h(Path(r['path']))==r['sha256']for r in old)
failed=list(csv.DictReader((D/'failed-scenes-SHA256.csv').open()))
for r in failed:
 p=P/'execution/ART_bkt'/r['copy']/r['relative_path'];assert h(p)==r['SHA256']and p.stat().st_ino==int(r['inode'])and p.stat().st_nlink==int(r['nlink'])==1
assert (P/'run.claim').exists()and not(P/'completion.json').exists();assert json.loads((P/'first-unexpected-failure.json').read_text())['failed_stage']=='ART_bkt'
for name in ['ART_block_delta','C1','C2','C3','C4','root-protection','lease-protection','reclaim-race']:assert not(P/'execution'/name).exists()
s=os.statvfs(P);free=s.f_bavail*s.f_frsize
(D/'final-integrity.json').write_text(json.dumps({'verified_at_monotonic_ns':time.monotonic_ns(),'formal_frozen_source_files_unchanged':len(manifest),'formal_library_SHA256':h(F/'bin/libSPTAG_append933.a'),'observation_library_SHA256':I['observation_library_SHA256'],'executed_ELF_SHA256':I['ELF_SHA256'],'sealed_driver_source_unchanged':h(P/'source/evidence.cpp')==I['driver_source_SHA256'],'mother_files_unchanged':len(old),'failure_files_SHA_inode_nlink_verified':len(failed),'first_failure_preserved':True,'automatic_retries':0,'remaining8_not_created':True,'free_B':free,'next_round_admission_B':32952790016,'next_round_space_gap_B':max(0,32952790016-free),'new_figures_generated':0},indent=2)+'\n')
log=R/'experiment_logs/20260728/实验总日志.md';text=log.read_text();assert '## §984 'not in text
with log.open('a')as f:f.write('''\n\n## §984 真实ANN绑定补证及硬中断首例：部分PASS、首次恢复设施断言FAIL后停止（2026-11-25）\n\n独立目录u1_core_evidence984_20261125；按用户批准准备并执行11个小型正确性场景，原Ubuntu运行用户hadoop，CPU0–5/600%、13GiB、swap0、30GB护栏。预检free33846337536B≥32952790016B，真实INI/文件权限/依赖/冲突/退出传播PASS。正式F934 ef031cf2f071a448bb9e6f31847a30386fb0d5349e5612a08c7422e112f5eda1未变，210源与母本14文件最终hash复核不变；独立观测库adb0b672b907b69f71cbc0038ffc713245b934ae4306330f3a79748d0a350200，ELF6e5045c0c2c90d94a9ca733a4dcfae839c1c43fdd29029da540721abb2ad238d。六O3生产对象重编，驱动O1；default-off解引用/部分写/登记钩子及测试侧negative分支diff保留，负例不进入正式库。首次适配编译字段误作函数的FAIL保留，修正后才执行一次业务入口。\n\nquery-positive原生0/END/normal_close，2条目标ANN均6层完整，1条跨正常publish，非法0/错误0；另1条验证ANN ID0未采集绑定，不算完整。positive共享同一navigation evaluator的root1/root2均合法。query-negative原生0/END/normal_close，真实追加走既有逐层Publish第一步暂停，1条真实ANN6层完整，1条被检测不合法绑定，共3756非法访问事件，query错误0/返回ID距离match；另1验证ANN未采集绑定。navigation和storage_mapping共享对象合法，routing/translation/posting/visibility不属于root1合法catalog，含中间拷贝实例，不宣称错误结果或不同字节。两例各完整10000初态+1更新内容背书、1989/1989route与所有base校验；均非崩溃恢复PASS。原始绑定11656行，加12个未采集占位，不能当11668条查询。\n\nART_bkt：业务PID58861候选2/current1，bkt写124/248字节、flush后close/fsync前停住；控制器解析QMR2仅Bootstrap1/Prepare2、无Commit、无发布/ACK，发送SIGKILL，wait=-9。新copy独立进程58875LoadIndex成功/事件root1，随后联合count/metadata/visibility断言首错，exit2、无END，完整内容扫描未进入。只读解析root1 visibilityN10000、metadata引用空/hash0；legacy metadata日志与index头10000。codec不创建空引用MetadataState，getter对null返回0哨兵；验证器错误假设所有根都已绑定MetadataState。这支持设施前提失配，不证明数据丢失；三个运行getter未逐项打印，相关值不冒充实测。原生FAIL保留，不改原断言、不改数据、不重跑。捕获/recovery两完整副本及68文件SHA/inode保留。\n\n服务spann-u1-core984-controller原生控制器exit1，host_entry非零，14.386s，非超时/OOM替代；首次非预期失败停止。ART_block_delta、C1–C4、root-protection、lease-protection、reclaim-race共8项NOT_RUN，未创建目录；本轮实际4业务进程，两0、预期-9、非预期2。尚无新current回收验证，历史§983 R2/R4真实与R3替身单列，不混成新PASS。\n\n交付delivery/report.md及10要求CSV、实际查询结果/全局物理页访问/catalog/发布事件、完整向量验证原记录、身份/diff/构建收据、首失败源码/工件分析/下一步、SHA和core-evidence984.zip；本轮不绘图。跨层绑定小型图表已有直接数据；完整新硬中断恢复表与当前回收事件图未闭合。下一步仅方案：在新fixture准备正常Checkpoint后先认证MetadataState再冻结，动态父/候选根、加载先记各getter及未绑定状态，保持严格内容断言，不改期望成0。已通过正负例不重跑，原入口claim已用；后续需新入口/明确运行机会及资源准入。宿主after收据free31665582080B，高于护栏但下一轮准入缺1287207936B，失败副本不删，本轮不清其它资产。\n''')
(D/'authority984.md').write_text('## §984 '+log.read_text().split('## §984 ',1)[1])
# Include exact executed test/facility source and full observation diff in small package.
import shutil
for p in [P/'source/evidence.cpp',P/'controller.py',P/'host-entry.sh',P/'build.py',P/'build-driver.py',P/'prepare.py',P/'seal.py',P/'export-results.py',P/'write-delivery.py',P/'finalize-delivery.py',P/'observation-vs-frozen.diff',P/'execution-contract.md',P/'identity.json']:
 target=D/'test-and-facility-source'/p.name;target.parent.mkdir(exist_ok=True);shutil.copy2(p,target)
# Recheck indexed original evidence after packaging, not just controller status.
for r in csv.DictReader((D/'evidence-index.csv').open()):assert h(Path(r['source_path']))==r['SHA256'],r['source_path']
files=sorted(f for f in D.rglob('*')if f.is_file()and '__pycache__'not in f.parts and f.name not in ['SHA256SUMS','core-evidence984.zip','core-evidence984.zip.sha256'])
(D/'SHA256SUMS').write_text(''.join(h(f)+'  '+str(f.relative_to(D))+'\n'for f in files))
with zipfile.ZipFile(D/'core-evidence984.zip','w',zipfile.ZIP_DEFLATED)as z:
 for f in files+[D/'SHA256SUMS']:z.write(f,str(f.relative_to(D)))
(D/'core-evidence984.zip.sha256').write_text(h(D/'core-evidence984.zip')+'  core-evidence984.zip\n')
print('partial unified evidence package',(D/'core-evidence984.zip').stat().st_size,'bytes; final free',free)
