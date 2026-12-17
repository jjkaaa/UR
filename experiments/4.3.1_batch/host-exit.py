import sys,subprocess,time
from common import *
rc=int(sys.argv[1]);r=subprocess.run(['systemctl','show','u1-sift-batch-resume-r2-20261215.service','-p','MainPID','-p','ExecMainCode','-p','ExecMainStatus','-p','ActiveState','-p','ControlGroup'],capture_output=True,text=True)
js(P/'receipts/host-exit.json',{'boot_id':BOOT,'systemd_run_exit':rc,'systemctl_exit':r.returncode,'unit_readback':r.stdout,'readback_error':r.stderr,'end_ns':time.monotonic_ns(),'completion_receipt_exists':(P/'FINAL_PASS.json').exists(),'slice_absence_alone_is_neither_failure_nor_success':True})
