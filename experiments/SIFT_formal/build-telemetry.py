from pathlib import Path
import json,subprocess
P=Path(__file__).parent;f=P/'source/u1-driver.cpp';s=f.read_text()
needle='int main(int argc,char**argv){try{'
insert='''int main(int argc,char**argv){try{if(argc==3&&std::string(argv[1])=="--protocol-fixture"){std::filesystem::create_directory(argv[2]);protocolLog=std::make_unique<buffered20m::File>(std::string(argv[2])+"/protocol-events.tsv");(*protocolLog)<<"monotonic_ns\\tsite\\troot\\thead\\tstorage_transaction\\n";u1_protocol_audit_hook("C1",7,1,2);u1_protocol_audit_hook("C2",7,1,2);u1_protocol_audit_hook("C3",7,1,2);protocolLog.reset();buffered20m::finish(argv[2]);return 0;}'''
assert needle in s;s=s.replace(needle,insert,1)
s=s.replace('f<<"independent normal close\\n";return 0;', 'f<<"independent normal close\\n";f.close();protocolLog.reset();buffered20m::finish(out);return 0;')
f.write_text(s)
a=json.load(open(P/'receipts/build-formal-final.json'))['argv'];z=subprocess.run(a,capture_output=True,text=True);(P/'receipts/build-formal-measured.json').write_text(json.dumps({'argv':a,'exit':z.returncode,'stderr':z.stderr},indent=2));print('formal',z.returncode,flush=True)
if z.returncode:raise SystemExit(z.returncode)
a=['/usr/bin/c++','-std=c++17','-O2',str(P/'source/log-fixture.cpp'),'-o',str(P/'bin/log-fixture')];z=subprocess.run(a,capture_output=True,text=True);(P/'receipts/build-log-fixture.json').write_text(json.dumps({'argv':a,'exit':z.returncode,'stderr':z.stderr},indent=2));print('logs',z.returncode)
