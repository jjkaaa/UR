from common import *
old=json.loads(Path(CFG['B128_summary']).read_text());new=json.loads((Path(CFG['B128_recompute'])/'round-summary.json').read_text())
pairs={'update_throughput':(old['update_throughput'],new['update_throughput']),'root_us_per_update':(old['root_commit_per_update_us'],new['root_commit_per_update_us']),'full_P99_ms':(old['full_request']['p99_ms'],new['full_request']['p99_ms']),'query_QPS':(old['query_QPS'],new['query_QPS']),'query_P99_ms':(old['query_API']['p99_ms'],new['query_API']['p99_ms'])}
assert all(abs(a-b)<1e-9 for a,b in pairs.values()),pairs
js(P/'receipts/B128-reanalysis-PASS.json',{'status':'OFFLINE_REANALYSIS_PASS','values_old_new':pairs,'index_calls':0,'new_updates':0,'original_compilation_FAIL_preserved':True,'original_orchestration_FAIL_preserved':True,'changes':'output directory adaptation and IO baseline wording only; metric definitions unchanged'})
