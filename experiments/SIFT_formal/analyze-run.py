from pathlib import Path
import argparse,csv,json,itertools,struct
import numpy as np
p=argparse.ArgumentParser();p.add_argument('--run-root',required=True);p.add_argument('--output-dir',required=True);p.add_argument('--config',required=True);a=p.parse_args();R=Path(a.run_root);O=Path(a.output_dir);cfg=json.loads(Path(a.config).read_text());O.mkdir();n=cfg['updates']
def reader(f):
 with f.open() as s:yield from csv.DictReader(s,delimiter='\t')
def quantile(x,p99=True):
 if not len(x):return {'count':0}
 v=np.quantile(x,[.5,.95,.99],method='linear')/1e6;return {'count':len(x),'p50_ms':float(v[0]),'p95_ms':float(v[1]),'p99_ms':float(v[2]) if p99 else None}
m=np.memmap(O/'request-columns.f64',dtype='<f8',mode='w+',shape=(n,5));count=0;begin=None;end=0
for req,attempt,stage,api in itertools.zip_longest(reader(R/'online/requests.tsv'),reader(R/'online/attempts.tsv'),reader(R/'online/request-stages.tsv'),reader(R/'online/submit-api.tsv')):
 assert all(x is not None for x in [req,attempt,stage,api]);count+=1;assert count<=n and all(int(x['request'])==count for x in [req,attempt,stage,api]);assert req['status']=='success' and req['retries']=='0';start=int(req['first_call_ns']);stop=int(req['final_observed_ns']);begin=start if begin is None else min(begin,start);end=max(end,stop);m[count-1]=[stop,stop-start,int(attempt['batch_start_ns'])-int(stage['accepted_ns']),int(api['api_end_ns'])-int(api['api_begin_ns']),int(api['observed_ns'])-int(api['api_end_ns'])]
assert count==n;m.flush();qcount=0;cross=0;qerrors=0
with (O/'query-latency-end.bin').open('xb') as f:
 for r in reader(R/'online/queries.tsv'):
  x,y=int(r['start_ns']),int(r['end_ns']);qerrors+=int(r['status'])!=0 or r['mixed']!='0' or r['checksum_ok']!='1'
  if x>=begin and y<=end:f.write(struct.pack('<dd',y-x,y));qcount+=1
  elif x<end and y>begin:cross+=1
q=np.memmap(O/'query-latency-end.bin',dtype='<f8',mode='r',shape=(qcount,2)) if qcount else np.empty((0,2));duration=(end-begin)/1e9
summary={'quantile':'Type7','updates':n,'seconds':duration,'update_throughput':n/duration,'full_request':quantile(m[:,1]),'queue_accepted_to_executor':quantile(m[:,2]),'submit_API':quantile(m[:,3]),'submit_return_to_future_confirmation':quantile(m[:,4]),'query_QPS':qcount/duration,'query_API':quantile(q[:,0]),'cross_window_queries':cross,'query_errors':qerrors,'window_assignment':'completion timestamps; final endpoint included in tail','streaming_input':True,'intermediate_disk_columns_B':n*5*8+qcount*16}
for sec in [10,60]:
 with (O/f'windows-{sec}s.csv').open('w') as f:
  w=csv.writer(f);w.writerow(['start_ns','end_ns','seconds','updates','update_per_second','request_P50_ms','request_P95_ms','request_P99_ms','queries','query_QPS','query_P50_ms','query_P95_ms','query_P99_ms']);x=begin
  while x<end:
   y=min(end,x+sec*10**9);mask=(m[:,0]>=x)&((m[:,0]<y)|((y==end)&(m[:,0]==end)));qm=(q[:,1]>=x)&((q[:,1]<y)|((y==end)&(q[:,1]==end)));u=m[mask,1];v=q[qm,0];up=quantile(u,len(u)>=100);qp=quantile(v,len(v)>=100);s=(y-x)/1e9;w.writerow([x,y,s,len(u),len(u)/s,*[up.get(k) for k in ['p50_ms','p95_ms','p99_ms']],len(v),len(v)/s,*[qp.get(k) for k in ['p50_ms','p95_ms','p99_ms']]]);x=y
summary['logging_statistics_present']=(R/'online/logging-statistics.tsv').is_file();(O/'summary.json').write_text(json.dumps(summary,indent=2))
