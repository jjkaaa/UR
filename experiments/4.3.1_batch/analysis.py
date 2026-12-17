from pathlib import Path
import csv,json,sys,subprocess,collections,math
import numpy as np
from common import *
def rows(path):
    with Path(path).open() as f:yield from csv.DictReader(f,delimiter='\t')
def analyze(d):
    a=Path(CFG['B128_recompute']) if d==Path(CFG['B128_run']) else d/'analysis';subprocess.run([PY,'-B',str(P/'analyze-base.py'),'--run-root',str(d),'--output-dir',str(a),'--config',str(P/'config.json')],check=True)
    summary=json.loads((a/'summary.json').read_text());assert summary['updates']==100000 and summary['query_errors']==0
    sizes=[];seals=collections.Counter();count=total=roots=legacy=0;seen=set()
    for r in rows(d/'logs/online-native/batches.tsv'):
        bid=int(r['batch']);assert bid not in seen;seen.add(bid)
        n=int(r['updates']);assert n>0 and int(r['outcome'])==0
        start,end=int(r['root_begin_us']),int(r['root_end_us']);assert start>0 and end>=start
        roots+=end-start;legacy+=int(r['root_commit_us']);total+=n;count+=1;sizes.append(n);seals[r['seal']]+=1
    assert total==100000
    result=json.loads((d/'online/result.json').read_text());assert int(result['root_commit_us'])==legacy
    # Every raw request and its future result is unique, successful, bound to the intended new source-ID space.
    requests=set();vids=set();begin=None;end=0
    for r in rows(d/'logs/online-native/requests.tsv'):
        rid=int(r['request']);vid=int(r['vid']);assert rid not in requests and vid not in vids;requests.add(rid);vids.add(vid)
        assert int(r['source_id'])==9999999+rid and r['durable']=='1' and r['published']=='1' and r['attempts']=='1'
        t,u=int(r['first_call_ns']),int(r['final_observed_ns']);assert u>=t;begin=t if begin is None else min(t,begin);end=max(end,u)
    assert requests==set(range(1,100001)) and vids==set(range(10000000,10100000))
    for mode in ['online','independent-reopen']:
        for sequence,r in enumerate(rows(d/'logs'/(mode+'-native')/'queries.tsv'),1):
            assert int(r['sequence'])==sequence,'query sequence gap/duplicate'
            ids=[int(r['vid'+str(k)]) for k in range(10)]
            assert len(set(ids))==10 and all(0<=x<10100000 for x in ids)
            assert all(math.isfinite(float(r['distance'+str(k)])) for k in range(10))
            assert r['status']=='0' and r['mixed']=='0' and r['checksum_ok']=='1'
    cp=list(rows(d/'logs/online-native/checkpoints.tsv'));assert len([r for r in cp if r['kind']=='periodic'])==9
    assert all(begin<=int(r['begin_ns'])<=int(r['end_ns'])<=end for r in cp if r['kind']=='periodic')
    resources={}
    for name in ['online','independent-reopen']:
        peak=anon=file=0;free=None;first=last=None;N=0
        with (d/'logs'/(name+'-resources.jsonl')).open() as f:
            for line in f:
                r=json.loads(line);N+=1;peak=max(peak,int(r['memory.current']));m={k:int(v) for k,v in (x.split() for x in r['memory.stat'].splitlines())};anon=max(anon,m.get('anon',0));file=max(file,m.get('file',0));free=r['free'] if free is None else min(free,r['free']);first=r if first is None else first;last=r
        assert N>0
        def ints(text):return {k:int(v) for k,v in (x.split() for x in text.splitlines())}
        endpoints=json.loads((d/'receipts'/(name+'-sampling.json')).read_text())
        e0,e1=ints(endpoints['memory_events_before']),ints(endpoints['memory_events_after']);assert e1.get('oom',0)==e0.get('oom',0) and e1.get('oom_kill',0)==e0.get('oom_kill',0)
        delta={}
        for dev,vals in endpoints['io_after']['devices'].items():
            baseline=endpoints['io_before']['devices'].get(dev)
            delta[dev]={'values':{k:v-(baseline[k] if baseline is not None else 0) for k,v in vals.items()},'baseline':'phase entry snapshot before native launch' if baseline else 'first appeared during dedicated slice lifetime; initial0'}
        resources[name]={'samples':N,'max_sampled_current_B':peak,'anon_peak_B':anon,'file_peak_B':file,'classification_peaks_not_necessarily_simultaneous':True,'min_free_B':free,'CPU_delta':{k:v-ints(endpoints['cpu_before']).get(k,0) for k,v in ints(endpoints['cpu_after']).items()},'IO_per_device_delta':delta,'memory_events_delta':{k:v-e0.get(k,0) for k,v in e1.items()},'lifetime_peak_B':int(last['memory.peak']),'lifetime_peak_note':'shared slice across phases/rounds; sampled current gives phase peak lower bound'}
    params=json.loads((d/'receipts/effective-input-config.json').read_text());B=params['B'];assert max(sizes)<=B
    seal_names={'0':'none','1':'max_updates','2':'max_bytes','3':'max_touched_routes','4':'max_wait','5':'drain','6':'shutdown'}
    summary.update(B=B,batches=count,actual_batch={'min':min(sizes),'mean':total/count,'p50':float(np.quantile(sizes,.5,method='linear')),'p95':float(np.quantile(sizes,.95,method='linear')),'max':max(sizes)},seal_counts={seal_names.get(k,'unknown-'+k):v for k,v in seals.items()},root_commit_accumulated_us=roots,root_commit_per_update_us=roots/100000,legacy_root_phase_including_lock_wait_us=legacy,root_boundary='SPANNIndex.cpp:648 after RootCommitGuard acquisition to :1159 after directory publish and post-publish cleanup; only coordinator update batches; CP excluded',checkpoint_periodic_ns=sum(int(r['end_ns'])-int(r['begin_ns']) for r in cp if r['kind']=='periodic'),resources=resources,terminal_recall=None,terminal_recall_reason='no matching10.1M exact truth',counts={'success':100000,'failure':0,'retry':0,'cancel':0,'not_admitted':0,'pending':0},raw_logs_retained=True)
    js(a/'round-summary.json',summary)
    with (a/'batch-distribution.csv').open('x') as f:
        w=csv.writer(f);w.writerow(['actual_updates','batches']);w.writerows(sorted(collections.Counter(sizes).items()))
    return summary
def aggregate():
    out=P/'plots';result=[json.loads((Path(CFG['B128_recompute'])/'round-summary.json' if b==128 else P/'rounds'/('B'+str(b))/'analysis/round-summary.json').read_text()) for b in [128,256,512,1024]]
    with (out/'comparison.csv').open('x') as f:
        w=csv.writer(f);w.writerow(['B','updates_per_second','root_us_per_update','full_request_P99_ms','mean_batch','commits','query_QPS','query_P99_ms'])
        for r in result:w.writerow([r['B'],r['update_throughput'],r['root_commit_per_update_us'],r['full_request']['p99_ms'],r['actual_batch']['mean'],r['batches'],r['query_QPS'],r['query_API'].get('p99_ms')])
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    for name,key,label in [('throughput','update_throughput','Updates / second'),('root-cost','root_commit_per_update_us','Root commit microseconds / update'),('request-p99',None,'Full request P99 (ms)')]:
        fig,ax=plt.subplots(figsize=(6.4,4));ax.bar([str(r['B']) for r in result],[r[key] if key else r['full_request']['p99_ms'] for r in result]);ax.set_xlabel('Maximum batch updates B');ax.set_ylabel(label);fig.tight_layout();fig.savefig(out/(name+'.png'),dpi=180);fig.savefig(out/(name+'.svg'));plt.close(fig)
    fig,axes=plt.subplots(1,3,figsize=(14,4))
    for ax,values,label in [(axes[0],[r['update_throughput'] for r in result],'Updates / second'),(axes[1],[r['root_commit_per_update_us']/1000 for r in result],'Root commit ms / update'),(axes[2],[r['full_request']['p99_ms']/1000 for r in result],'Full request P99 (seconds)')]:
        ax.bar([str(r['B']) for r in result],values);ax.set_xlabel('Batch cap B');ax.set_ylabel(label)
    fig.tight_layout();fig.savefig(out/'figure-4.3.1-three-panel.png',dpi=200);fig.savefig(out/'figure-4.3.1-three-panel.svg');plt.close(fig)
    js(out/'all-rounds.json',result)
    text=['# UR SIFT batch-cap experiment','Single sample per B; no repeated-run error bars. No10.1M recall scored.','|B|updates/s|root us/update|full request P99 ms|mean batch|query QPS|','|---|---|---|---|---|---|']
    for r in result:text.append('|{}|{:.3f}|{:.3f}|{:.3f}|{:.2f}|{:.3f}|'.format(r['B'],r['update_throughput'],r['root_commit_per_update_us'],r['full_request']['p99_ms'],r['actual_batch']['mean'],r['query_QPS']))
    for before,after in zip(result,result[1:]):
        text.append('B{} to B{}: throughput {:+.2f}%, root cost {:+.2f}%, complete request P99 {:+.2f}%.'.format(before['B'],after['B'],100*(after['update_throughput']/before['update_throughput']-1),100*(after['root_commit_per_update_us']/before['root_commit_per_update_us']-1),100*(after['full_request']['p99_ms']/before['full_request']['p99_ms']-1)))
    for r in result:
        text.append('B{}: mean fill {:.2%}; sealing reasons {}. 2ms wait is unchanged; insufficient fill is retained as measured.'.format(r['B'],r['actual_batch']['mean']/r['B'],r['seal_counts']))
    text+=['','Measured actual batch distributions and sealing reasons are retained per round; no optimum was presumed. Compare the observed throughput plateau and latency change, including 2ms early seals and10000-update Checkpoint tails.','22GiB shared memory,CPU0–15,swap0; historical OdinANN used20GiB.']
    (P/'report.md').write_text('\n'.join(text)+'\n')
if __name__=='__main__':
    if sys.argv[1]=='--aggregate':aggregate()
    else:assert sys.argv[1]=='--round';analyze(Path(sys.argv[2]))
