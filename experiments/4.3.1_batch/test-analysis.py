"""Synthetic log fixtures only: never load an index or call an update API."""
from pathlib import Path
import csv,json,subprocess,importlib.util,shutil
from common import *
def table(path,fields,records):
    with path.open('x') as f:
        w=csv.writer(f,delimiter='\t');w.writerow(fields);w.writerows(records)
def main():
    root=P/'tests/analysis-fixture';root.mkdir();(root/'SYNTHETIC-NOT-EXPERIMENT.txt').write_text('Scripted log inputs only. No ANN or vector update calls.\n')
    d=root/'rounds/B128';d.mkdir(parents=True)
    for n in ['logs/online-native','logs/independent-reopen-native','online','receipts']:(d/n).mkdir(parents=True)
    log=d/'logs/online-native';N=100000;t0=10**9;step=10**6;lat=10**7
    table(log/'requests.tsv',['request','status','retries','first_call_ns','final_observed_ns','source_id','vid','durable','published','attempts'],((i,'success',0,t0+(i-1)*step,t0+(i-1)*step+lat,9999999+i,9999999+i,1,1,1) for i in range(1,N+1)))
    table(log/'attempts.tsv',['request','batch_start_ns'],((i,t0+(i-1)*step+1000) for i in range(1,N+1)))
    table(log/'request-stages.tsv',['request','accepted_ns'],((i,t0+(i-1)*step+500) for i in range(1,N+1)))
    table(log/'submit-api.tsv',['request','api_begin_ns','api_end_ns','observed_ns'],((i,t0+(i-1)*step,t0+(i-1)*step+100,t0+(i-1)*step+lat) for i in range(1,N+1)))
    fields=['sequence','start_ns','end_ns','status','mixed','checksum_ok']+[v for k in range(10) for v in ['vid'+str(k),'distance'+str(k)]]
    for mode in ['online','independent-reopen']:
        table(d/'logs'/(mode+'-native')/'queries.tsv',fields,([i+1,t0+i*step,t0+i*step+50000,0,0,1]+[v for k in range(10) for v in [k,float(k)]] for i in range(100)))
    batches=[];bid=0
    for base in range(0,N,10000):
        for offset in range(0,10000,128):
            bid+=1;n=min(128,10000-offset);batches.append([bid,n,0,100000+bid*1000,100200+bid*1000,201,1])
    table(log/'batches.tsv',['batch','updates','outcome','root_begin_us','root_end_us','root_commit_us','seal'],batches)
    table(log/'checkpoints.tsv',['kind','begin_ns','end_ns'],(('periodic',t0+i*10**10,t0+i*10**10+1000) for i in range(1,10)))
    js(d/'online/result.json',{'root_commit_us':201*bid});(d/'online/logging-statistics.tsv').write_text('fixture integrity marker\n')
    js(d/'receipts/effective-input-config.json',{'B':128})
    for mode in ['online','independent-reopen']:
        io={'devices':{'8:0':{'rbytes':100,'wbytes':200,'rios':1,'wios':2}}}
        data={'ns':t0,'free':70000000000,'memory.current':'1000','memory.peak':'1200','memory.stat':'anon 400\nfile 600\n','memory.events':'oom 0\noom_kill 0\n','cpu.stat':'usage_usec 100\n','io':io}
        with (d/'logs'/(mode+'-resources.jsonl')).open('x') as f:
            for j in range(2):f.write(json.dumps({**data,'ns':t0+j*10**9})+'\n')
        js(d/'receipts'/(mode+'-sampling.json'),{'io_before':io,'io_after':io,'memory_events_before':data['memory.events'],'memory_events_after':data['memory.events'],'cpu_before':data['cpu.stat'],'cpu_after':data['cpu.stat']})
    z=subprocess.run([PY,'-B',str(P/'analysis.py'),'--round',str(d)],capture_output=True,text=True)
    js(root/'analysis-exit.json',{'native_exit':z.returncode,'stdout':z.stdout,'stderr':z.stderr,'synthetic':True});assert z.returncode==0,z.stderr
    r=json.loads((d/'analysis/round-summary.json').read_text());assert r['full_request']['p99_ms']==10 and r['root_commit_per_update_us']==200*bid/N and r['counts']['success']==N
    with (d/'analysis/windows-10s.csv').open() as f:win=list(csv.DictReader(f));assert sum(int(x['updates']) for x in win)==N
    spec=importlib.util.spec_from_file_location('fixture_analysis',P/'analysis.py');module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);module.P=root;module.CFG=dict(module.CFG,B128_recompute=str(d/'analysis'))
    (root/'plots').mkdir()
    for b in [256,512,1024]:
        a=root/'rounds'/('B'+str(b))/'analysis';a.mkdir(parents=True);js(a/'round-summary.json',{**r,'B':b,'synthetic':True})
    module.aggregate();assert all((root/'plots'/(n+'.png')).stat().st_size>0 for n in ['throughput','root-cost','request-p99'])
    js(root/'PASS.json',{'synthetic':True,'unique_requests':N,'Type7_full_P99_ms':10,'root_cost_known_exact':True,'window_count_conserved':True,'plots_tested':3,'index_calls':0})
if __name__=='__main__':main()
