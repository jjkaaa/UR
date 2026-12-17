from pathlib import Path
import json,subprocess,difflib
P=Path(__file__).parent;f=P/'source/u1-driver.cpp';old=f.read_text();s=old.replace('extern "C" void u1_protocol_audit_hook(', 'std::unique_ptr<buffered20m::File>protocolLog;\nextern "C" void u1_protocol_audit_hook(',1)
needle='unsigned long long,unsigned long long){if(!windowTest'
replacement='unsigned long long head,unsigned long long tx){if(protocolLog){std::lock_guard<std::mutex>guard(eventMu);(*protocolLog)<<nowNs()<<\'\\t\'<<site<<\'\\t\'<<root<<\'\\t\'<<head<<\'\\t\'<<tx<<\'\\n\';require(bool(*protocolLog),"protocol event output");}if(!windowTest'
assert needle in s;s=s.replace(needle,replacement)
s=s.replace('phase("load_begin");require(VectorIndex::LoadIndex', 'protocolLog=std::make_unique<buffered20m::File>(out+"/protocol-events.tsv");(*protocolLog)<<"monotonic_ns\\tsite\\troot\\thead\\tstorage_transaction\\n";phase("load_begin");require(VectorIndex::LoadIndex',1)
f.write_text(s);(P/'protocol-events.diff').write_text(''.join(difflib.unified_diff(old.splitlines(True),s.splitlines(True))))
a=json.load(open('/home/hadoop/u1_sift5m_prep22_20261210/receipts/build-formal-final.json'))['argv'];a[a.index('/home/hadoop/u1_sift5m_prep22_20261210/source/u1-driver.cpp')]=str(f);a[-1]=str(P/'bin/formal-driver');z=subprocess.run(a,capture_output=True,text=True);(P/'receipts/build-formal-final.json').write_text(json.dumps({'argv':a,'exit':z.returncode,'stderr':z.stderr},indent=2));print(z.returncode,z.stderr[-500:])
