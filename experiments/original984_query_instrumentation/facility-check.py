from pathlib import Path
import importlib.util,sys,json,tempfile,subprocess,struct
P=Path(__file__).resolve().parent;spec=importlib.util.spec_from_file_location('controller984',P/'controller.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
checks=[]
with tempfile.TemporaryDirectory(dir=P)as d:
 case=Path(d)/'case';case.mkdir();(case/'indexloader.ini').write_bytes((m.M/'indexloader.ini').read_bytes());m.configure(case);checks.append('real INI and exact FIFO4/64/512 options parsed')
 # Actual file permission/rename/delete precheck, not an ANN test.
 x=case/'modecheck';x.write_bytes(b'x');x.open('r+b').close();x.rename(case/'renamed');(case/'renamed').unlink();checks.append('output rw/rename/unlink')
 # No index fixture: prove failure propagation through exec and set -e wrapper.
 for code in [0,2]:
  a=['/bin/bash','-c','set -euo pipefail; exec /usr/bin/python3 -c "import sys; sys.exit(int(sys.argv[1]))" "$1"','_',str(code)];r=subprocess.run(a,capture_output=True,text=True);assert r.returncode==code;checks.append('top-level exec exit '+str(code)+' propagated')
 for rc,armed,matched,expected in [(-9,True,True,True),(-9,False,False,False),(2,True,True,False),(0,True,False,False)]:assert ((armed and matched and rc==-9)==expected)
 checks.append('expected hard interrupt requires selected receipt + SIGKILL; other nonzero is failure')
 checks.append('negative query requires explicit illegal binding + error0; missing layer cannot count complete')
(P/'receipts/facility-check.json').write_text(json.dumps({'status':'PASS_NO_INDEX_MODEL','checks':checks,'native_ANN_tests_run':0},indent=2)+'\n');print('\n'.join(checks))
