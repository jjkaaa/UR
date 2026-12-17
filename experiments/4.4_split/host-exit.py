import sys,subprocess,time
from common import *
z=subprocess.run(['systemctl','show','u1-split44-r4-20261214.service','-p','ActiveState','-p','SubState','-p','MainPID','-p','ExecMainStatus','-p','ExecMainCode','-p','Result'],capture_output=True,text=True)
js(P/'receipts/host-exit.json',{'host_shell_exit':int(sys.argv[1]),'boot_id':BOOT,'at_ns':time.monotonic_ns(),'unit_show_exit':z.returncode,'unit_show_stdout':z.stdout,'unit_show_stderr':z.stderr,'note':'reclaimed slice absence alone is neither PASS nor FAIL; use stage exits, native END/content checks and process audit'})
