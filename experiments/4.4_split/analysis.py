from pathlib import Path
import sys,json,csv,math,time
import numpy as np
from common import *
def readcsv(p):
 with p.open()as f:return list(csv.DictReader(f))
def quantile(values):
 if not values:return {'n':0,'p50_ms':None,'p95_ms':None,'p99_ms':None,'max_ms':None}
 a=np.asarray(values,dtype=np.float64)/1e6
 return {'n':len(a),'p50_ms':float(np.quantile(a,.5,method='linear')),'p95_ms':float(np.quantile(a,.95,method='linear')),'p99_ms':float(np.quantile(a,.99,method='linear')),'max_ms':float(a.max())}
def summarize(d):
 out=d/'online';events=readcsv(out/'events.csv');queries=readcsv(out/'queries.csv');coverage=readcsv(out/'split-coverage.csv');split={}
 for e in events:
  if int(e['split_id']):split.setdefault(e['split_id'],[]).append(e)
 rows=[];windows=[]
 for sid,ev in split.items():
  def one(kind):
   a=[x for x in ev if x['event']==kind];assert len(a)==1,(sid,kind,len(a));return a[0]
  begin=int(one('split_begin')['time_ns']);end=int(one('split_end')['time_ns']);parent=one('parent_read_result');meta=one('parent_metadata');children=[e for e in ev if e['event']=='child'];assert begin<end and len(children)>=1
  phase={}
  for name in ['parent_read','construction','artifact_write','commit_and_publish','manifest_prepare','manifest_commit']:
   x,y=one(name+'_begin'),one(name+'_end');assert int(y['time_ns'])>=int(x['time_ns'])and int(y['aux'])==0
   phase[name+'_ms']=(int(y['time_ns'])-int(x['time_ns']))/1e6
  assert one('commit_and_publish_result')['n']=='1'
  before,after=one('root_store_before'),one('root_store_after');assert int(before['time_ns'])<=int(after['time_ns'])and before['root']==after['root']
  crossing=[q for q in queries if int(q['bound_ns'])<int(before['time_ns'])and int(q['held_until_ns'])>int(after['time_ns'])and 0<int(q['root'])<int(after['root'])and int(q['status'])==0]
  completed=[q for q in queries if begin<=int(q['end_ns'])<end]
  row={'split_id':sid,'request_id':one('split_begin')['request_id'],'parent_route':meta['route'],'parent_head':meta['aux'],'parent_base_records':int(meta['n']),'parent_physical_records':int(parent['aux']),'parent_live_records':int(parent['n']),'child_routes':';'.join(x['route']for x in children),'child_records':';'.join(x['n']for x in children),'child_count':len(children),'start_ns':begin,'end_ns':end,'split_ms':(end-begin)/1e6,'publish_before_ns':int(before['time_ns']),'publish_after_ns':int(after['time_ns']),'published_root':int(after['root']),'queries_completed_during_split':len(completed),'natural_old_root_queries_across_publish':len(crossing),'child_payload_bytes':sum(int(x['n'])*105 for x in children),**phase}
  rows.append(row);windows.append((begin-1000000000,begin+3000000000))
 assert rows and sum(r['child_count']>1 for r in rows)>0,'real topology split required'
 assert len(coverage)==len(rows)and all(r['exact_record_multiset_match']=='1'for r in coverage)
 window=[q for q in queries if any(a<=int(q['start_ns'])<b for a,b in windows)]
 def qsummary(a):
  return {'full_latency':quantile([int(q['end_ns'])-int(q['start_ns'])for q in a]),'admission_envelope':quantile([int(q['pass_ns'])-int(q['start_ns'])for q in a]),'after_admission':quantile([int(q['end_ns'])-int(q['pass_ns'])for q in a]),'waited_count':sum(int(q['waited'])for q in a),'longest_waited_envelope_ms':max([(int(q['pass_ns'])-int(q['start_ns']))/1e6 for q in a if int(q['waited'])]+[0.]),'errors':sum(int(q['status'])!=0 for q in a),'short_returns':sum(int(q['returned'])!=20 for q in a)}
 allq=qsummary(queries);assert not allq['errors']and not allq['short_returns']
 resources=[]
 with(d/'logs/online-resources.jsonl').open()as f:
  for line in f:resources.append(json.loads(line))
 assert resources,'resource samples required'
 def kv(text):return {k:int(v)for k,v in (line.split()for line in text.splitlines())}
 io0=json.loads((d/'receipts/online-sampling.json').read_text());devices={};b=io0['io_before'];a=io0['io_after']
 for dev,val in (a.get('devices')or{}).items():
  prev=(b.get('devices')or{}).get(dev)
  devices[dev]={'before':prev,'after':val,'delta':{k:val[k]-prev[k]for k in val}if prev is not None else None,'status':'AVAILABLE'if prev is not None else 'NEW_DEVICE_SINCE_STAGE_START; see dedicated cgroup lifecycle raw baseline'}
 result={'status':'PASS','policy':d.name,'split_count':len(rows),'topology_splits':sum(r['child_count']>1 for r in rows),'processed_live_records':sum(r['parent_live_records']for r in rows),'split_elapsed_sum_ms':sum(r['split_ms']for r in rows),'phase_sum_ms':{k:sum(r[k]for r in rows)for k in rows[0]if k.endswith('_ms')and k!='split_ms'},'queries_full_run':allq,'queries_historical_start_window_union':qsummary(window),'window_definition':'API start in union of [eachSplitStart-1s,eachSplitStart+3s); unique queries, Type7; not pooled with historical three runs','queries_completed_during_splits':sum(r['queries_completed_during_split']for r in rows),'natural_old_root_crossings':sum(r['natural_old_root_queries_across_publish']for r in rows),'shared_cgroup_cumulative_memory_peak_B':max(int(r['memory.peak'])for r in resources),'online_sampled_memory_peak_B':max(int(r['memory.current'])for r in resources),'online_sampled_anon_peak_B':max(kv(r['memory.stat']).get('anon',0)for r in resources),'online_sampled_file_peak_B':max(kv(r['memory.stat']).get('file',0)for r in resources),'minimum_sampled_disk_free_B':min(r['free_B']for r in resources),'sampled_split_temp_peak_allocated_B':max(r.get('split_temp',{}).get('allocated_B',0)for r in resources),'temp_scope':'query_root_split_seed and query_root_bkt; sampled lower bound, excludes manifests and main postings','device_IO':devices,'child_staged_payload_B':sum(r['child_payload_bytes']for r in rows),'IO_scope':'stage aggregate includes concurrent queries and verification; payload size is not host-device bytes or durability proof','resource_peak_scope':'parent memory.peak cumulative across phases/groups; per-online sampled peak is a sampled lower bound','lifecycle':readcsv(out/'lifecycle.csv'),'runtime_error_count':0}
 return result,rows,queries

def plots(results):
 import matplotlib
 matplotlib.use('Agg')
 import matplotlib.pyplot as plt
 fig,axes=plt.subplots(2,1,figsize=(11,7),sharex=False)
 for ax,(d,res,rows,q)in zip(axes,results):
  zero=min(r['start_ns']for r in rows);ax.scatter([(int(x['start_ns'])-zero)/1e9 for x in q],[(int(x['end_ns'])-int(x['start_ns']))/1e6 for x in q],s=2,rasterized=True)
  for r in rows:ax.axvspan((r['start_ns']-zero)/1e9,(r['end_ns']-zero)/1e9,color='orange',alpha=.15);ax.axvline((r['publish_after_ns']-zero)/1e9,color='green',alpha=.2,linewidth=.5)
  ax.set_title(d.name+' (one supplemental run)');ax.set_xlabel('query API start, seconds from first Split start');ax.set_ylabel('full latency (ms)')
 fig.tight_layout();fig.savefig(P/'reports/query-split-publish.png',dpi=180);plt.close(fig)
 fig,ax=plt.subplots(figsize=(7,4))
 for i,(d,res,rows,q)in enumerate(results):ax.scatter([i]*len(rows),[r['split_ms']for r in rows],label=d.name,s=12)
 ax.set_xticks([0,1],['Pause admission','Open admission']);ax.set_ylabel('each Split elapsed (ms)');ax.set_title('All actual Split actions; inspect workload before comparing');fig.tight_layout();fig.savefig(P/'reports/split-elapsed.png',dpi=180);plt.close(fig)

def main():
 mode=sys.argv[1]
 if mode=='--round':
  policy=sys.argv[2];d=P/'runs'/('S-admission-pause'if policy=='pause'else 'C-admission-open');result,rows,queries=summarize(d);dest=d/'analysis';dest.mkdir();js(dest/'summary.json',result)
  with(dest/'split-stages.csv').open('x')as f:w=csv.DictWriter(f,fieldnames=rows[0].keys());w.writeheader();w.writerows(rows)
  return {'status':'PASS','policy':policy,'summary':str(dest/'summary.json'),'natural_old_root_crossings':result['natural_old_root_crossings']}
 assert mode=='--aggregate';results=[]
 for name in ['S-admission-pause','C-admission-open']:
  d=P/'runs'/name;res,rows,q=summarize(d);results.append((d,res,rows,q))
 plots(results)
 with(P/'reports/comparison.csv').open('x')as f:
  fields=['policy','split_count','topology_splits','processed_live_records','split_elapsed_sum_ms','child_staged_payload_B','natural_old_root_crossings','online_sampled_memory_peak_B','minimum_sampled_disk_free_B'];w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows({k:res[k]for k in fields}for d,res,rows,q in results)
 js(P/'reports/two-run-summary.json',{'new_runs':[r for _,r,_,_ in results],'historical':CFG['old_figure14_retained'],'no_history_pooling':True,'phase_times_nested_not_additive':True})
 with(P/'reports/performance-result.md').open('x')as f:
  f.write('# Split补测结果\n\n两模式各一次，历史三次均值单独保留。\n\n')
  for d,res,rows,q in results:
   f.write('## '+d.name+'\n\n'+json.dumps(res,ensure_ascii=False,indent=2)+'\n\n')
  f.write('阶段区间存在包含和交叠，不能直接相加。实际工作量不同则不计算分裂耗时改善比例。query-split-publish.png点按API开始时间定位、橙色为Split区间、绿色为实际原子发布之后的观测。每个结果只有一次新运行，不画重复实验误差条。\n')
 return {'status':'PASS','summary':str(P/'reports/two-run-summary.json')}
if __name__=='__main__':
 payload,token=sys.argv[-2:]
 try:r=main();js(payload,{'boot_id':BOOT,'token':token,'native_exit':0,**r})
 except BaseException:
  import traceback
  print(traceback.format_exc(),file=sys.stderr);sys.exit(1)
