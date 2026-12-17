from pathlib import Path
import json,csv,hashlib,shutil,re,tarfile,subprocess,difflib
P=Path(__file__).parent;O=P/'u1_query_version_consistency';O.mkdir();(O/'receipts').mkdir();(O/'source_diff').mkdir();(O/'raw').mkdir()
def h(p):
 a=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):a.update(b)
 return a.hexdigest()
def read(p,delimiter=','):
 with p.open()as f:return list(csv.DictReader(f,delimiter=delimiter))
def write(name,data,fields=None):
 fields=fields or list(dict.fromkeys(k for r in data for k in r))
 with(O/name).open('x',newline='')as f:
  w=csv.DictWriter(f,fieldnames=fields,restval='NA');w.writeheader();w.writerows(data)
assert json.loads((P/'FINAL_PASS.json').read_text())['mother_16_unchanged']
roots=[];bindings=[];publications=[];queries=[];timeline=[];results=[];effective={};layernames={0:'root',1:'navigation',2:'routing',3:'translation',4:'posting_metadata',5:'storage_mapping',6:'visibility'}
for mode,panel,target in [('positive','a',[1,2]),('negative','b',[11])]:
 D=P/'runs'/mode;R=D/'output';assert json.loads((D/'native-exit.json').read_text())['native_exit']==0 and (R/'END').exists();assert json.loads((D/'PASS.json').read_text())['status']=='PASS'
 catalog={}
 for r in read(R/'root-catalog.csv'):
  root=int(r['root_id']);layer=layernames[int(r['layer_index'])];catalog.setdefault(root,{})[layer]=r['object_address'];roots.append({'run_id':mode,'panel':panel,**r,'layer':layer,'source':str(R/'root-catalog.csv')})
 assert set(catalog)=={1,2} and all(set(c)==set(layernames.values())for c in catalog.values())
 ev=read(R/'events.tsv','\t');qb=read(R/'query-bindings.csv');qt=read(R/'queries.csv');ret=read(R/'query-results.csv');tid={}
 for e in ev:
  m=re.search(r'qid=(\d+)',e['detail'])
  if m and e['event']=='query_root_acquired':tid[int(m[1])]=e['thread_id']
 update_begin=int(next(e['monotonic_ns']for e in ev if e['event']=='append_call'));update_end=int(next(e['monotonic_ns']for e in ev if e['event']=='append_return'));publish=int(next(e['monotonic_ns']for e in ev if e['event']=='C3'));local=[]
 for e in ev:
  m=re.search(r'qid=(\d+)',e['detail']);rm=re.search(r'root=(\d+)',e['detail'])
  row={'run_id':mode,'panel':panel,'monotonic_ns':int(e['monotonic_ns']),'thread_id':e['thread_id'],'query_id':m[1]if m else'NA','root_version':rm[1]if rm else'NA','object_type':'NA','object_identity':'NA','route_id':'NA','event':e['event'],'detail':e['detail'],'source_event_sequence':e['sequence'],'source_kind':'native_event'};local.append(row)
  if e['event']in ['C1','C2','C3','componentwise_step','append_call','append_return','catalog_root']:
   publications.append({**row,'boundary_meaning':{'C1':'artifacts+manifest prepare complete, before durable commit','C2':'manifest durable, before root publication','C3':'publication completed, before caller observes success','componentwise_step':'completed independent partial publication; see source mapping'}.get(e['event'],'native event')})
 for i,r in enumerate(qb,1):
  q=int(r['query_id']);bindings.append({'run_id':mode,'panel':panel,**r,'thread_id':tid.get(q,'NA'),'thread_source':'same-query root-acquisition event; query-local TLS','source_row':i});local.append({'run_id':mode,'panel':panel,'monotonic_ns':int(r['monotonic_ns']),'thread_id':tid.get(q,'NA'),'query_id':q,'root_version':r['root_id'],'object_type':r['layer'],'object_identity':r['actual_object'],'route_id':r['key'],'event':'object_access','detail':'expected='+r['expected_object']+' legal_for_bound_root='+r['legal_binding'],'source_event_sequence':i,'source_kind':'binding_row'})
 for r in qt:
  q=int(r['query_id']);a,b=int(r['api_start_ns']),int(r['api_end_ns']);qr=[x for x in ret if int(x['query_id'])==q];ids=[int(x['VID'])for x in qr];illegal=sum(x<0 or x>=10001 for x in ids);duplicates=len(ids)-len(set(ids));distbad=sum(x['match']!='1'for x in qr)
  queries.append({'run_id':mode,**r,'thread_id':tid.get(q,'NA'),'role':'target'if q in target else'validation_only','returned_count':len(ids),'illegal_ID_count':illegal,'duplicate_ID_count':duplicates,'distance_mismatch_count':distbad})
  for kind,t in [('query_api_begin',a),('query_api_end',b)]:local.append({'run_id':mode,'panel':panel,'monotonic_ns':t,'thread_id':tid.get(q,'NA'),'query_id':q,'root_version':r['root_id'],'object_type':'NA','object_identity':'NA','route_id':'NA','event':kind,'detail':'role='+('target'if q in target else'validation_only'),'source_event_sequence':'NA','source_kind':'query_API_record'})
  if q not in target:continue
  accessed=[x for x in qb if int(x['query_id'])==q];complete={x['layer']for x in accessed}==set(layernames.values())-{'root'};matching=[root for root,c in catalog.items()if all(x['actual_object']==c[x['layer']]for x in accessed)];wrong=sorted({x['layer']for x in accessed if x['legal_binding']=='0'});overlap=a<update_end and b>update_begin;crosspublish=a<publish<b
  assert complete and illegal==duplicates==distbad==0 and int(r['error_code'])==0
  if mode=='positive':assert int(r['root_id'])in matching and not wrong
  else:assert not matching and wrong
  results.append({'run_id':mode,'panel':panel,'query_id':q,'bound_root':r['root_id'],'binding_complete':complete,'overlap_with_update':overlap,'crosses_final_publication':crosspublish,'matching_complete_roots':';'.join(map(str,matching))or'NONE','inconsistent':not bool(matching),'inconsistent_layers':';'.join(wrong)or'NONE','native_illegal_access_events':sum(x['legal_binding']=='0'for x in accessed),'query_status':r['error_code'],'returned_count':len(ids),'illegal_ids':illegal,'duplicate_ids':duplicates,'distance_mismatches':distbad,'api_start_ns':a,'api_end_ns':b,'update_begin_ns':update_begin,'update_end_ns':update_end,'publication_ns':publish})
 for seq,row in enumerate(sorted(local,key=lambda x:x['monotonic_ns']),1):row['timeline_sequence']=seq;row['relative_to_update_begin_ns']=row['monotonic_ns']-update_begin;timeline.append(row)
 effective[mode]={'native_readback':{r['key']:r['value']for r in read(R/'effective-config.csv')},'load_state':json.loads((R/'load-state.json').read_text()),'working_config_differences':json.loads((D/'config-differences.json').read_text()),'full_content':json.loads((R/'validation.json').read_text())};assert effective[mode]['native_readback']['EnableBlockDelta']=='true'
 shutil.copytree(D,O/'raw'/mode,ignore=shutil.ignore_patterns('index','tmp'))
# Same frozen query vector in both modes: base row7314, byte range [731400,731500).
base=(P/'inputs/base.raw').read_bytes();configuration={'initial':10000,'D':100,'type':'Int8','distance':'squared L2','query_source_row':7314,'query_SHA256':hashlib.sha256(base[731400:731500]).hexdigest(),'update_request_id':984001,'input_identity':{f.name:h(f)for f in(P/'inputs').iterdir()},'order':['positive','negative'],'repeats':1,'clock':'steady_clock monotonic ns','CPU':'0-15','memory_max':23622320128,'swap_max':0,'disk_guard':30000000000}
(O/'experiment_config.json').write_text(json.dumps(configuration,indent=2));(O/'effective_config.json').write_text(json.dumps(effective,indent=2))
write('root_bindings.csv',roots);write('query_bindings.csv',bindings);write('publication_events.csv',publications);write('query_events.csv',queries);write('timeline_events.csv',timeline);write('consistency_results.csv',results)
M=Path('/home/hadoop/SPANN-source-pristine-u1/official_p0_index');expected=json.loads(Path('/home/hadoop/u1_batch_atomicity_20261216/mother-identity-readonly.json').read_text())['expected'];actual={str(f.relative_to(M)):[f.stat().st_size,h(f)]for f in M.rglob('*')if f.is_file()};assert actual==expected
identity={'ELF_SHA256':h(P/'bin/query-consistency'),'library_SHA256':h(P/'bin/libquery-observe.a'),'source_SHA256':h(P/'source/evidence.cpp'),'mother_16_unchanged':True,'mother':actual,'source_files':{str(f.relative_to(P)):h(f)for f in(P/'source').rglob('*')if f.is_file()}};(O/'implementation_identity.json').write_text(json.dumps(identity,indent=2))
shutil.copytree(P/'source_diff',O/'source_diff');shutil.copytree(P/'source',O/'source');shutil.copytree(P/'receipts',O/'receipts');shutil.copytree(P/'inputs',O/'inputs')
for n in ['controller.py','build_and_run.py','export.py']:shutil.copy2(P/n,O/'source_diff'/n)
shutil.copy2(P.parent/'observation-vs-frozen.diff',O/'source_diff/observation-vs-frozen.diff')
state=subprocess.run(['systemctl','show','u1-query-consistency-r7-20261216.service','-p','MainPID','-p','ExecMainStatus','-p','ActiveState'],capture_output=True,text=True);assert state.returncode==0 and 'MainPID=0'in state.stdout and 'ExecMainStatus=0'in state.stdout;(O/'receipts/systemd-exit.json').write_text(json.dumps({'properties':state.stdout,'observed_systemd_run_exit':0}))
(O/'report.md').write_text('''# 4.5.2 查询版本一致性

真实路径预检PASS：LoadIndex code0，EnableBlockDelta原生读回true，根1有效、真实ANN六层绑定完整，10K全内容/映射与metadata通过。预检副本独立；正负两组均重新复制同一冻结母本。

正例一次：Q1取得root1，已读取导航对象后在同步点暂停；真实更新984001完成C1/C2/C3及root2发布后恢复Q1。Q1跨越发布、六层均匹配root1；随后Q2取得root2、六层均匹配root2。完整绑定2条、实际更新交叠1条、不一致0。负例一次：真实更新在逐层发布step1后暂停，Q11真实ANN读取中间状态；完整绑定1条、更新交叠1条，实际对象组合不匹配root1或root2，检测到1条结构不一致查询。负例查询在最终C3前结束，但与partial publication窗口交叠，不能称它跨越最终原子发布。返回状态均0、各20条，非法ID/重复ID/原始向量复算距离不匹配均0。结构不一致不等于本次返回错误近邻。

逐层模式来自独立测试分支PublishComponentwiseForTesting：step1装候选导航/routing/translation而保留旧posting/blockDelta/visibility；step2更新posting/blockDelta/storage identity；step3装完整候选。各step产生的中间对象实例可能不同于最终根catalog，不只比较版本数字。判定按完整有效根catalog逐对象核对，允许共享不变导航；不将step1中间根当成合法完整根。

两个模式相同10K、相同base第7314条查询、同一新增向量及同请求984001。正例暂停在首次导航访问之后；负例暂停更新于step1之后再发查询，受控交错不同以覆盖各自机制，并非自然负载或性能对照。两组更新后10001条全内容、逐IDmetadata、routes及物理记录校验均通过，正常关闭/END/native0/controller0。旧4.5.1未重跑。

时间线：timeline_sequence为本轮离线按真实单调ns稳定归并的绘图顺序，不冒充原生全局计数；source_kind、source_event_sequence保留原始事件序号/访问行号。线程由query_root_acquired的同qid TLS事件关联，thread_source注明。query_id0为额外全内容验证后的检查查询，未做完整绑定采集，不计目标查询数。query_local_root_released只表示该API局部snapshot已析构，不代表所有系统旧根引用全部解除。同步等待区间由arrived/released原始事件标出，不作为查询性能。候选分配的精确开始未采集：append_call仅为更新入口，C1为候选依赖和Prepare就绪，不伪造candidate创建时间。

历史失败均保留。r5的加载失败与ConfigParser默认key = value产生前导空格一致：原生SimpleIniReader不trim等号后的值；r7用space_around_delimiters=False，实际加载code0予以验证。r6仅诊断提示类型编译错误，保留原收据。正式库未改；独立观测库含已验证workspace单owner修复及默认关闭真实绑定钩子，负例不用于生产。

CPU0–15、22GiB、swap0读回及进程归属见receipts/runtime.json和raw/*/native-start.json；母本16项集合、长度、SHA复核不变，服务原生0、MainPID0。完成后停止，无其他实验。
''')
with(O/'SHA256SUMS').open('x')as f:
 for p in sorted(O.rglob('*')):
  if p.is_file()and p.name!='SHA256SUMS':f.write(h(p)+'  '+str(p.relative_to(O))+'\n')
a=P/'u1_query_version_consistency_success.tar.gz'
with tarfile.open(a,'x:gz')as t:t.add(O,arcname=O.name)
with tarfile.open(a)as t:
 for line in t.extractfile(O.name+'/SHA256SUMS').read().decode().splitlines():
  v,n=line.split('  ',1);assert hashlib.sha256(t.extractfile(O.name+'/'+n).read()).hexdigest()==v
print(json.dumps({'archive':str(a),'bytes':a.stat().st_size,'SHA256':h(a),'results':results,'binding_rows':len(bindings),'timeline_rows':len(timeline)},indent=2))
