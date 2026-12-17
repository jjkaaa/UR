from pathlib import Path
import sys,json,csv,importlib.util
P=Path(__file__).resolve().parents[1];sys.path.insert(0,str(P));from common import js
import analysis
D=P/'tests/analysis-model';D.mkdir()
for n in ['online','logs','receipts']:(D/n).mkdir()
ev=[]
def e(k,t,n=0,aux=0,route=4,root=1):ev.append({'event':k,'time_ns':t,'pid':1,'tid':2,'request_id':44000000,'split_id':1,'root':root,'route':route,'n':n,'aux':aux})
e('split_begin',10000000000);e('parent_metadata',10000000001,320,3);e('parent_read_begin',10000000002);e('parent_read_end',10010000000);e('parent_read_result',10010000000,320,320)
e('construction_begin',10010000001);e('construction_end',10020000000);e('child',10020000000,160,3);e('child',10020000000,160,2000,2000);e('artifact_write_begin',10020000001);e('artifact_write_end',10030000000);e('commit_and_publish_begin',10030000001);e('manifest_prepare_begin',10040000000);e('manifest_prepare_end',10050000000);e('manifest_commit_begin',10050000001);e('manifest_commit_end',10060000000);e('root_store_before',10070000000,root=2);e('root_store_after',10070000010,root=2);e('commit_and_publish_end',10100000000);e('commit_and_publish_result',10100000000,1);e('split_end',10100000010)
def table(p,rows):
 with p.open('x')as f:w=csv.DictWriter(f,fieldnames=rows[0].keys());w.writeheader();w.writerows(rows)
table(D/'online/events.csv',ev);table(D/'online/split-coverage.csv',[{'split_id':1,'parent_records':320,'child_records':320,'exact_record_multiset_match':1}]);table(D/'online/queries.csv',[{'thread':0,'query_id':0,'start_ns':9500000000,'pass_ns':9500000010,'end_ns':10090000000,'root':1,'bound_ns':9500000030,'held_until_ns':10080000000,'waited':0,'status':0,'returned':20},{'thread':1,'query_id':1,'start_ns':10075000000,'pass_ns':10075000010,'end_ns':10080000000,'root':2,'bound_ns':10075000030,'held_until_ns':10079999990,'waited':0,'status':0,'returned':20}]);table(D/'online/lifecycle.csv',[{'event':'load_begin','time_ns':1},{'event':'load_end','time_ns':2}])
with(D/'logs/online-resources.jsonl').open('x')as f:
 for t in [9,11]:f.write(json.dumps({'ns':t*1000000000,'free_B':50000000000,'memory.current':'1000','memory.peak':'2000','memory.stat':'anon 400\nfile 600\n','split_temp':{'allocated_B':512,'logical_B':100,'files':1}})+'\n')
b={'devices':{'8:0':{'rbytes':100,'wbytes':200,'rios':1,'wios':2}}};a={'devices':{'8:0':{'rbytes':300,'wbytes':500,'rios':3,'wios':5}}}
js(D/'receipts/online-sampling.json',{'io_before':b,'io_after':a})
r,rows,q=analysis.summarize(D);assert r['split_count']==1 and r['processed_live_records']==320 and r['natural_old_root_crossings']==1;assert r['device_IO']['8:0']['delta']['wbytes']==300
# Validate plotting dependency and real plotting code against this explicitly synthetic fixture.
old=analysis.P;analysis.P=D; (D/'reports').mkdir();analysis.plots([(D,r,rows,q),(D,r,rows,q)]);analysis.P=old
js(P/'receipts/analysis-model-PASS.json',{'status':'PASS','synthetic_only':True,'index_calls':0,'single_split_stages':True,'natural_crossing_detection':True,'device_IO_delta':300,'plot_files_created':2,'not_experiment_results':True})
print('analysis synthetic model PASS')
