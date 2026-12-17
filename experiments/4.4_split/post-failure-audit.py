from pathlib import Path
import importlib.util,sys,subprocess,os,json,time
from common import *
assert os.getuid()==0
spec=importlib.util.spec_from_file_location('audit_components',P/'root-supervisor.py');module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
unit='u1-split44-r4-20261214.service'
z=subprocess.run(['systemctl','show',unit,'-p','ActiveState','-p','SubState','-p','MainPID','-p','ExecMainStatus','-p','ExecMainCode','-p','Result','-p','ControlGroup','-p','ExecMainStartTimestampMonotonic','-p','ExecMainExitTimestampMonotonic'],capture_output=True,text=True)
work=P/'tests/scan-validation/work';business=module.processes_and_refs(work);mother_refs=module.processes_and_refs(CFG['mother'])
current=seal(CFG['mother']);same=current==mother_expected()
props=dict(line.split('=',1)for line in z.stdout.splitlines()if'='in line)
cgroup=Path('/sys/fs/cgroup/u1split44r4.slice/u1-split44-r4-20261214.service');cg={'path':str(cgroup),'exists':cgroup.exists()}
if cgroup.exists():cg.update({n:(cgroup/n).read_text()for n in ['cgroup.procs','cgroup.events','cgroup.freeze']if(cgroup/n).exists()})
js(P/'receipts/post-failure-host-audit.json',{'boot_id':BOOT,'unit_query_exit':z.returncode,'unit_properties':props,'unit_query_stderr':z.stderr,'work_audit':business,'mother_reference_audit':mother_refs,'cgroup':cg,'mother_unchanged':same,'mother_file_count':len(current),'mother_files':current,'stopped':not business['active_business']and not business['references']and not business['permission_errors']and props.get('MainPID')=='0','meaning':'STOPPED_FAIL, not business PASS; no start/stop/kill or index loading performed','at_ns':time.monotonic_ns()})
print('POST_FAILURE_AUDIT','mother_unchanged',same,'MainPID',props.get('MainPID'),'active_business',len(business['active_business']),'work_refs',len(business['references']),'permission_errors',len(business['permission_errors']))
