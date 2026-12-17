from pathlib import Path
import json,csv,hashlib,os,time,shutil,zipfile
P=Path(__file__).resolve().parent;R=P.parent;B=R/'u1_core_evidence984_20261125';D=P/'delivery';F=R/'u1_final_experiment_freeze934_20261119'
def h(p):
 x=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(4<<20),b''):x.update(b)
 return x.hexdigest()
i=json.loads((P/'identity.json').read_text());c=json.loads((P/'completion.json').read_text());assert len(c['results'])==10 and all(r['status']=='PASS'for r in c['results']);assert not(P/'first-unexpected-failure.json').exists()
manifest=json.loads((F/'source-identities.json').read_text());assert all(h(F/'source/AnnService'/k)==v for k,v in manifest.items())
mother=json.loads((R/'u1_split_route_fix981_20261125/probe/preflight.json').read_text())['mother_files'];assert all(h(Path(r['path']))==r['sha256']for r in mother)
assert h(P/'source/evidence.cpp')==i['driver_source_SHA256']and h(P/'controller.py')==i['controller_SHA256']and h(P/'host-entry.sh')==i['host_entry_SHA256']
for k in ['production_frozen_library','observation_library','ELF']:assert h(Path(i[k]))==i[k+'_SHA256']
resources=[];exits=[]
for f in(P/'execution').rglob('resources.jsonl'):
 resources.extend(json.loads(l)for l in f.read_text().splitlines())
for f in(P/'execution').rglob('exit.json'):exits.append({'path':str(f),**json.loads(f.read_text())})
assert len(exits)==16;assert sum(e['returncode']==-9 and e['expected_SIGKILL_sent']for e in exits)==6;assert sum(e['returncode']==0 and e['END']for e in exits)==10
free=lambda:os.statvfs(P).f_bavail*os.statvfs(P).f_frsize
z={'status':'PASS_ALL_10_CONTINUATION_CASES','production_source_files_unchanged':len(manifest),'mother_files_unchanged':len(mother),'old_failed_files_SHA_inode_nlink_unchanged':68,'production_library_SHA256':i['production_frozen_library_SHA256'],'observation_library_SHA256':i['observation_library_SHA256'],'new_ELF_SHA256':i['ELF_SHA256'],'new_native_processes':16,'expected_SIGKILL':6,'normal_native_exit0_END':10,'ANN_tests_rerun':0,'automatic_retry':0,'runtime_min_free_B':min(r['free_B']for r in resources),'runtime_max_arm_allocated_B':max(r['arm_allocated_B']for r in resources),'free_before_final_package_B':free(),'no_new_figures':True,'exits':exits}
(D/'final-integrity.json').write_text(json.dumps(z,indent=2)+'\n')
(P/'receipts/host-after.txt').write_text('Wed Nov25 08:27:36 UTC2026\n/dev/sda3 available31419453440 B\nps evidence984/evidence985/spann-u1-core985: no business process matched\ncontroller service native0,73.132s,CPU51.318s (host-entry collected output)\n')
(D/'identity.md').write_text(f'''# 执行身份

生产冻结库 `{i['production_frozen_library']}`\nSHA256 `{i['production_frozen_library_SHA256']}`。

本轮使用§984独立观测库 `{i['observation_library']}`\nSHA256 `{i['observation_library_SHA256']}`，沿用默认关闭的测试钩子；六个O3对象从独立源码构建。正常协议与冻结库的源码关系见完整observation-vs-frozen.diff；负例仅在独立观测库测试开关中，未进入正式生产库。

新库外验收ELF `{i['ELF']}`\nSHA256 `{i['ELF_SHA256']}`。本轮没有重编或改动观测库及生产库；测试驱动O1，与§984测试diff单列。210个冻结生产源码、211个观测源码、16个母本文件、68个旧失败文件最终复核不变。保存快照无Git元数据，提交哈希未知，使用完整文件SHA绑定，不能虚构提交号。

`identity.json`为启动前封存清单，其中继承的new_business_runs=0是预运行值；本轮实际16个原生进程见final-integrity.json，不以旧字段代替最终执行收据。
''')
(D/'report.md').write_text(f'''# §985 bootstrap验收修正及统一证据交付

本轮10项全部PASS：旧ART_bkt独立副本补充验收1项、新硬中断/独立进程恢复6项、受控真实FileIO回收3项。原§984 ART_bkt FAIL（恢复exit2）及两份现场仍保留；新结果不覆盖原FAIL。生产源码/库未变，库外验收器修正，完整向量与metadata内容校验保留并加强。

## 验收结果

| 用例 | 中断时持久/发布/调用者成功 | 实际加载根 | 完整核验向量数 | 根MetadataState | 结果 |
|---|---|---:|---:|---|---|
| 旧ART_bkt补充 | 未提交/未发布/未确认 | 1 | 10000 | 未绑定；legacy读取 | PASS，独立副本，原FAIL保留 |
| 新ART_bkt | 未提交/未发布/未确认 | 1 | 10000 | 未绑定；legacy读取 | SIGKILL -9；恢复0/END |
| ART_block_delta | 未提交/未发布/未确认 | 1 | 10000 | 未绑定；legacy读取 | SIGKILL -9；恢复0/END |
| C1：工件及Prepare后、Commit前 | 未提交/未发布/未确认 | 1 | 10000 | 未绑定；legacy读取 | SIGKILL -9；恢复0/END |
| C2：Commit后、发布前 | 已提交/未发布/未确认 | 2 | 10001 | 绑定10001 | SIGKILL -9；恢复0/END |
| C3：发布后、调用者观察成功前 | 已提交/已发布/未确认 | 2 | 10001 | 绑定10001 | SIGKILL -9；恢复0/END |
| C4：调用者观察成功后 | 已提交/已发布/已确认 | 2 | 10001 | 绑定10001 | SIGKILL -9；恢复0/END |
| 根保护 | 旧根2保护key885，最终根8 | 初次加载1 | 10003 | 绑定10003 | 原生0/END |
| 独立读保护 | 保留真实token，最终根8 | 初次加载1 | 10003 | 绑定10003 | 原生0/END |
| 登记/删除竞争 | 真实删除后新登记拒绝，最终根9 | 初次加载1 | 10003 | 绑定10003 | 原生0/END |

控制器`spann-u1-core985-controller.service`及宿主入口退出0，73.132秒；16个业务子进程包括6次预期SIGKILL及10次正常退出0/END。所有恢复是新独立进程；每个新中断场景只使用一份工作索引，恢复前保留原始小工件、压缩映射及全量文件哈希。旧场景补充验证另用独立字节副本。六次捕获无正常析构替代硬中断。

## 验收模型与旧现场

原FAIL把`GetQueryRootMetadataCount()`的null哨兵0当成实际数据为空。离线证据显示Bootstrap root1的六份工件摘要匹配，visibility覆盖10000，metadata引用空；清单只有Bootstrap1与Prepare2，无Commit2。legacy metadataIndex是int32数量+uint64偏移表，不可按ASCII或随意header格式解析。

`InitializeQueryRoot`允许bootstrap空metadata引用；外层LoadIndex随后加载legacy metadata，`SetMetadata`在无版本metadata时采用它；如果恢复根绑定版本metadata，则采用恢复根对应metadata覆盖legacy。新验收独立记录根绑定存在性、绑定条数（未绑定留空）、legacy文件数量、实际metadata API数量、visibility槽及逻辑可见数。未绑定例不是将期望改0：只有认证root1的干净bootstrap允许这一读取路径，并逐条核验全部10000条metadata字节及向量内容。

动态结果印证此区别：C2–C4 legacy磁盘表仍10000，但API与根绑定均10001、内容逐条匹配；不能用legacy数量独立判恢复。ART_bkt/ART_block_delta/C1恢复root1，metadata API/可见/实际内容均10000，未提交VID10000不可见。每例完整扫描1989/1989目标route，检查全部物理记录归属、校验和、VID/版本/向量内容、可见性及返回查询ID/距离；另逐条核验metadata及20条查询返回metadata。不是仅凭计数PASS。

`loaded_root`、`validation_root`与`post_close_root`分别记录：root1内容核验后正常关闭会Checkpoint产生root2。这不表示原未提交候选root2被恢复，须看加载时和扫描时根以及完整数据；关闭后数字相同不等于同一事务。

## 回收直接证据与边界

三例目标均为FileIO key885。根保护例在读取租约获取前暂停真实ANN：替换发布root5后，正常Checkpoint观测version_owned=1、目标leases=0、live=1；放行后旧root2读取目标内容正确；最终正常Checkpoint观测owner0/leases0、真实删除回调成功、live=0。

独立token例刻意延长真实请求token、不保留根：Checkpoint及Finalize两次观测version_owned=0、该key leases=1、live=1；helper异步读submitted1/collected0期间仍保留，返回2625字节与替换前原文匹配；最后token释放后，正常Checkpoint真实删除成功且live=0。记录中的全局active leases=64覆盖多个key，不能与目标key的leases=1混为相同统计。

竞争例事件顺序37登记开始→38真实删除在锁内成功→39登记获得锁→40已删除拒绝→41无效token返回；最终正常Checkpoint live=0。不是删除前`delete_admission`单独证明删除。测试使用正常Checkpoint及真实FileIO删除回调，非模拟删除。

这些结果直接支持受测key的版本保护、独立读保护及最终活动映射移除。不得升级为共享块池物理文件unlink、文件系统空间返还或所有生产请求必然出现“根先释放而I/O未完成”。三个回收用例分别导出，不拼成一条生产轨迹；虽然有单调时间，图宜画分面的确定事件顺序，测试暂停时长不作为回收性能。

## ANN与统一绘图材料

ANN正负例未重跑，完全复用§984：正例2条完整六层绑定目标查询（其中1条与发布交叠），负例1条完整目标查询（1条不合法组合，3756条非法访问事件），查询错误均0；额外验证查询每例1条无绑定观测，不计入完整查询数。按实际根catalog判共享对象合法，不能仅比较代次数值。六层倒排metadata不同于本轮向量附加MetadataState，本轮未新增后者的并发绑定轨迹。结论限定为受控交错验证，不写成3756条不一致查询或大样本普通并发保证。

现在具备：(1)六个实测硬中断恢复验收表；(2)既有受控ANN绑定一致性正负例表/图数据；(3)三项真实FileIO根/读保护/回收事件顺序数据。本轮统一导出，不绘图。

## 保留限制与资源

部分写只覆盖bkt描述符与block_delta序列化，不代表所有工件内部写入路径、硬件掉电或设备持久性测试。确认边界为本地调用者future成功观察，不扩张到网络传输ACK。原始历史PASS/FAIL分别保留，观测构建与正式生产库身份不同，必须披露默认关闭钩子及测试负例分支。提交号在保存快照中不可用，完整SHA可追溯。

运行前free31633993728 B≥31476395008 B；运行采样最小free{z['runtime_min_free_B']} B，高于30GB护栏；当臂最大分配{z['runtime_max_arm_allocated_B']} B，小于1342177280 B。运行原始证据约100MB，在128MiB结果预算内。离线交付再复制约110MB原始证据，是额外打包共存开销，最终容量另测，不假称已包含在最初128MiB中；剩余空间仍超过护栏。未清理历史失败资产；仅按授权退役本轮已完整PASS的新工作副本，保留原始记录、恢复前后小工件、映射压缩件及全部文件哈希。

对应文件：`acceptance.csv`、`crash-recovery-cases.csv`、`recovery-content-validation.csv`、`metadata-state-validation.csv`、`query-bindings.csv`、`query-consistency-summary.csv`、`reclamation-events.csv`、`identity.csv`、`evidence-index.csv`及原始evidence目录。所有未知项为空并解释，不填0。
''')
(D/'gaps-and-next-step.md').write_text('''# 剩余边界

三项图表材料已可据实使用，无需为本轮自动补跑。仍未覆盖：所有其他工件写入内部/设备掉电；物理块池文件unlink或文件系统空间返还；自然生产请求是否必然出现root/token分离；向量附加MetadataState并发读取的独立绑定轨迹。若论文需要这些额外结论，应另立最小用例，不能从当前PASS外推。

当前证据适用观察构建，其正式协议代码关系见diff，非“原正式ELF原封不动跑完全部测试”。原§984恢复FAIL保留，补充验收及新完整矩阵分别列名。
''')
# Freeze final actual run identity separately from the unchanged pre-run manifest.
(D/'run-identity.json').write_text(json.dumps({'pre_run_identity':i,'actual_new_native_processes':16,'hard_interrupts':6,'normal_exit0_END':10,'ANN_reused_not_rerun':True},indent=2)+'\n')
for src in [P/'execution-contract.md',P/'capacity-budget.md',P/'test-vs984.diff',P/'controller-vs984.diff',P/'export-results.py',P/'finalize-delivery.py',P/'build-driver.py',P/'prepare.py',P/'offline-review.py',P/'receipts/host-after.txt']:
 dst=D/'test-and-facility-source'/src.name;dst.parent.mkdir(exist_ok=True);shutil.copyfile(src,dst)
# Save source lines for real hook placement and serialization rules, not only test assertions.
f=B/'source/AnnService/src/Core/SPANN/SPANNIndex.cpp';ls=f.read_text().splitlines()
with(D/'source-excerpts.md').open('a')as out:
 for lo,hi in [(1003,1042),(1150,1164)]:out.write('\n## '+str(f)+f':{lo}\n```cpp\n'+'\n'.join(f'{n}: {ls[n-1]}'for n in range(lo,hi+1))+'\n```\n')
log=R/'experiment_logs/20260728/实验总日志.md';assert '## §985 'not in log.read_text()
note=f'''\n\n## §985 bootstrap验收模型修正、六个硬中断恢复及三项回收：全部PASS（2026-11-25）

独立目录u1_bootstrap_recovery985_20261125。先只读认证旧ART_bkt Bootstrap1/Prepare2无Commit2、六工件摘要/legacy内容一致；68个旧失败文件SHA/inode/nlink最终不变，原FAIL不覆盖。库外新验收器ELF{i['ELF_SHA256']}；观测库adb0b672b907b69f71cbc0038ffc713245b934ae4306330f3a79748d0a350200复用不变，正式ef031cf2f071a448bb9e6f31847a30386fb0d5349e5612a08c7422e112f5eda1及210源/16母本文件不变。

独立旧现场副本补充PASS，再从干净母本新ART_bkt(129/258bytes)、ART_block_delta(705/1410bytes)、C1、C2、C3、C4全部外部SIGKILL -9/独立进程恢复0/END。前三未提交恢复root1/10000；后三已提交恢复root2/10001，含未被调用者确认但已持久提交者。每例全初态+全部测试更新、1989/1989route、物理记录/校验/VID/version/可见性/内容及逐条metadata核验，另20条返回metadata核验。bootstrap MetadataState未绑定记null/not_bound，不当0；legacy/API10000。C2–C4 legacy10000、bound/API10001，逐条内容对齐。root1验收后正常close的CP产生root2，加载/验收/关闭后根分列，不冒称未提交候选恢复。

根保护、独立token、实际FileIO删除/登记竞争均原生0/END，全10003条内容通过。key885 root保护owner1/lease0仍live且旧root2读正确；独立token owner0/targetlease1仍live，helperIO2625字节match；最后释放后正常CP删除callback成功/live0。竞争seq37登记进入→38真实remove成功→39登记取锁→40deleted拒绝→41无效token。全局lease64与targetlease1分口径。只证明活动key移除，不扩张到文件unlink/空间返还或自然生产root/IO必然分离。

服务spann-u1-core985-controller exit0，73.132s，16业务进程(6预期-9、10正常0/END)，无重试；ANN正负例未重跑，复用正例2条完整/负例1条完整，3756非法事件属于一条负例查询。图表限定受控交错。运行前free31633993728，最低{z['runtime_min_free_B']}，最大单臂分配{z['runtime_max_arm_allocated_B']}；30GB护栏/CPU0–5/13GiB/swap0。新PASS工作副本按已有授权保留原始/小工件/压缩映射/全hash后退役，旧失败完整保留。原始结果约100MB，打包复制约110MB另列共存开销，未混入初始128MiB预留。统一证据delivery，三项恢复表/绑定正负例/回收顺序数据就绪，本轮不绘图、不扩大实验。\n'''
with log.open('a')as f:f.write(note)
(D/'authority985.md').write_text(note)
# Hash all exported files; archive only the deliverable, never index blobs, ELF/archive libraries or source inputs.
files=sorted(f for f in D.rglob('*')if f.is_file()and f.name not in ['SHA256SUMS','core-evidence985.zip','core-evidence985.zip.sha256'])
(D/'SHA256SUMS').write_text(''.join(h(f)+'  '+str(f.relative_to(D))+'\n'for f in files))
with zipfile.ZipFile(D/'core-evidence985.zip','w',zipfile.ZIP_DEFLATED)as out:
 for f in files+[D/'SHA256SUMS']:out.write(f,str(f.relative_to(D)))
(D/'core-evidence985.zip.sha256').write_text(h(D/'core-evidence985.zip')+'  core-evidence985.zip\n')
assert free()>30000000000
print('FINAL',json.dumps({'zip':str(D/'core-evidence985.zip'),'bytes':(D/'core-evidence985.zip').stat().st_size,'SHA256':h(D/'core-evidence985.zip'),'free_B':free(),'files':len(files)},ensure_ascii=False))
