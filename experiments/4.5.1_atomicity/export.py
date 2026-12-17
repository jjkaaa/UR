from pathlib import Path
import json,csv,hashlib,shutil,tarfile,os
P=Path(__file__).parent;O=P/'u1_batch_atomicity';O.mkdir();(O/'crash_receipts').mkdir();(O/'supporting_evidence').mkdir()
def h(p):
 a=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):a.update(b)
 return a.hexdigest()
def load(p):return json.loads(p.read_text())
def csvwrite(name,rs):
 with (O/name).open('x',newline='')as f:
  w=csv.DictWriter(f,fieldnames=list(dict.fromkeys(k for r in rs for k in r)),restval='NA');w.writeheader();w.writerows(rs)
final=load(P/'FINAL_PASS.json');expected=load(P.parent/'mother-identity-readonly.json')['expected'];M=Path('/home/hadoop/SPANN-source-pristine-u1/official_p0_index');actual={str(f.relative_to(M)):[f.stat().st_size,h(f)]for f in M.rglob('*')if f.is_file()};assert actual==expected==final['mother']
rr=[];bm=[];ev=[];checks=[]
for name,count in [('normal',128),('BA1',0),('BA2',128),('BA3',128)]:
 D=P/'runs'/name;assert load(D/'PASS.json')['status']=='PASS';members=list(csv.DictReader((D/'capture/batch_members.csv').open()));assert len(members)==128 and {int(x['request_id'])for x in members}==set(range(1600001,1600129));assert len({x['batch']for x in members})==len({x['transaction']for x in members})==1
 for x in members:bm.append({'case':name,**x,'input_row':int(x['request_id'])-1600001,'firstVID_scope':'raw pre-allocation hook; 0 is not assigned VID','source':str(D/'capture/batch_members.csv')})
 for x in csv.reader((D/'capture/commit_events.csv').open()):ev.append(dict(case=name,monotonic_ns=x[0],event=x[1],candidate_root=x[2],head_generation=x[3],storage_transaction=x[4],coordinator_batch=x[5],coordinator_transaction=x[6]))
 for stage in ['recover','independent-reopen']:
  q=D/stage/'final';j=load(q/'full-content.json');assert j['samples']==10000+count and j['missing']==j['byte_mismatch']==j['mapping_errors']==0
  data=list(csv.DictReader((q/'per-id.csv').open()));assert {int(x['VID'])for x in data}==set(range(10000+count))
  for x in data:checks.append({'case':name,'stage':stage,**x,'raw_bytes_and_routes_checked_by_final_driver':True})
  dest=O/'supporting_evidence'/name/stage;dest.mkdir(parents=True)
  for f in (D/stage).rglob('*'):
   if f.is_file():t=dest/f.relative_to(D/stage);t.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(f,t)
 ce=load(D/'capture/exit.json');ne=load(D/'capture/native-exit.json');kill=name!='normal';assert ne['native_exit']==(-9 if kill else 0)
 rr.append(dict(case=name,status='PASS',initial_count=10000,unique_requests=128,actual_update_batches=1,coordinator_transaction_count=1,parent_root=1,candidate_root=2,expected_recovery_count=10000+count,actual_recovery_count=load(D/'recover/final/full-content.json')['samples'],recovery_root=load(D/'recover/final/full-content.json')['root'],reopened_root=load(D/'independent-reopen/final/full-content.json')['root'],new_visible=count,new_invisible=128-count,capture_native_exit=ne['native_exit'],capture_wrapper_exit=ce['wrapper_exit'],recovery_native_exit=load(D/'recover/native-exit.json')['native_exit'],reopen_native_exit=load(D/'independent-reopen/native-exit.json')['native_exit'],client_success_before_interrupt=False if kill else True,source=str(D)))
  # capture evidence contains no index; preserve all writer observations.
 dest=O/'crash_receipts'/name;shutil.copytree(D/'capture',dest);shutil.copy2(D/'config.json',dest/'config.json')
csvwrite('recovery_results.csv',rr);csvwrite('batch_members.csv',bm);csvwrite('commit_events.csv',ev);csvwrite('recovery_content_check.csv',checks)
csvwrite('historical_case_mapping.csv',[dict(historical='890-'+x,grain='one vector; multiple posting replicas',position=y,scope='restored original crash matrix: target bytes and checksums, not full initial10K per-ID',current='BA'+str(i+1)if i<3 else 'no extra acknowledged case')for i,(x,y)in enumerate([('C1','before manifest commit'),('C2','after durable commit before publish'),('C3','after publish before client observed success'),('C4','caller observed successful return')])])
ident={'driver_SHA256':h(P/'bin/batch-atomicity'),'source_SHA256':h(P/'source/driver.cpp'),'library':'/home/hadoop/u1_split_supplement_r4_20261214/bin/libSPTAG-split-observe.a','library_SHA256':h(Path('/home/hadoop/u1_split_supplement_r4_20261214/bin/libSPTAG-split-observe.a')),'inputs':{f.name:h(f)for f in (P/'inputs').iterdir()},'mother_16_unchanged':True,'mother':actual,'runtime':load(P/'receipts/runtime.json'),'no_business_tests':load(P/'receipts/no-business-tests.json')};(O/'implementation_identity.json').write_text(json.dumps(ident,indent=2))
for n in ['controller.py','native_wrapper.py','resource_reader.py','io_sampler.py','test_facilities.py','source/driver.cpp','FINAL_PASS.json']:
 t=O/'supporting_evidence'/n;t.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(P/n,t)
shutil.copytree(P/'receipts',O/'supporting_evidence/receipts');shutil.copytree(P/'logs',O/'supporting_evidence/logs');shutil.copytree(P/'inputs',O/'supporting_evidence/inputs')
(O/'report.md').write_text('''# 4.5.1 多更新批量原子性

正常对照、BA1、BA2、BA3全部PASS。每个副本10K初态；128个唯一请求异步全部提交后统一等待。实际钩子要求一个批次/128成员/一事务/候选root2。受控maxWait10秒用于保证聚合，实际满128即封批；不构成运行时限。只读视图通过SPTAG_QUERY_ROOT_CODEC_READ_VIEW=1选择。路由8192。

BA1 C1（工件和Prepare完成、Commit前）外部SIGKILL，恢复10000、新增0；BA2 C2（清单持久提交后、发布前）恢复10128、新增128；BA3 C3（发布后、调用方确认前）恢复10128、新增128。三个capture真实native wait均-9，包装器137。恢复过程不提交更新；逐ID原始字节、覆盖、逐路由副本、元数据和映射核验，真实ANN成功，正常Checkpoint/关闭及再次独立重开均0/END。正常关闭可能新建Checkpoint根，故恢复与再次重开根分别列出，不能把关闭后根当作中断候选恢复。

批次成员中的firstVID/lastVID在pre-allocation钩子仍为0，仅原样保留，不称分配结果；输入行与requestID明确对应，正常对照返回值严格断言VID10000..10127、同batch/transaction/root。storage_transaction=0是无新物理事务的普通delta提交路径，与协调器transaction1分开，不将其解释为无持久提交。

初态无根MetadataState只允许root1且10000条，legacy API逐ID十进制元数据字节核验；其他状态要求根元数据计数N及API内容匹配。原始向量逐条memcmp、GetPostingDebug完整base+delta、逐route去重、源ID覆盖、ResolveTargetMembership映射闭合。后者辅助hash不替代前者真实字节比较。

r5具名绝对路径测试桩通过正常/短进程/SIGKILL/采样异常等待/统计消失及回收模拟。复用四档io_sampler；缺失辅助指标记NA，保存路径、errno和原因，必要CPU/内存/swap启动读回严格断言。r3原异常仅保留repr，无法还原具体缺失文件/精确采样时刻及原生退出，继续未知；不将r5观察倒填r3。新wrapper真实wait收集原生状态，另记包装器与systemd状态。

资源CPU0–15/22GiB/swap0，30GB空间护栏；原母本16项集合、逻辑长度、SHA全部不变。历史890单向量C1–C4与本次128更新分别登记。SIGKILL是进程中断，不证明设备掉电、全故障空间或通用exactly-once。未启动4.5.2或其他实验。r3/r4原失败现场保留。
''')
with (O/'SHA256SUMS').open('x')as f:
 for p in sorted(O.rglob('*')):
  if p.is_file()and p.name!='SHA256SUMS':f.write(h(p)+'  '+str(p.relative_to(O))+'\n')
a=P/'u1_batch_atomicity.tar.gz'
with tarfile.open(a,'x:gz')as t:t.add(O,arcname=O.name)
with tarfile.open(a)as t:
 for line in t.extractfile(O.name+'/SHA256SUMS').read().decode().splitlines():
  digest,n=line.split('  ',1);assert hashlib.sha256(t.extractfile(O.name+'/'+n).read()).hexdigest()==digest
print(json.dumps({'archive':str(a),'bytes':a.stat().st_size,'SHA256':h(a),'status':'PASS'},indent=2))
