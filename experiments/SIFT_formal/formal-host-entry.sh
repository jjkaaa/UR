#!/bin/bash
set -euo pipefail
P=/home/hadoop/u1_sift5m_prep22_resume_20261211
RUN=/home/hadoop/u1_sift_formal5m_22g_20261211
[ "$EUID" -eq 0 ] || exit 77
mode=${1:---run}
case "$mode" in --validate-only) exec runuser -u hadoop -- /home/hadoop/anaconda3/bin/python -B "$P/formal-worker.py" --run-root "$RUN" --validate-only;; --run) ;; *) exit 64;; esac
# Independent hard guard: preparing or viewing this entry never authorizes updates.
/home/hadoop/anaconda3/bin/python -c 'import json,sys;sys.exit(0 if json.load(open(sys.argv[1]))["formal_enabled"] else 78)' "$P/frozen-config.json"
test -f "$P/formal-authorization.json"
test ! -e "$RUN"
systemctl set-property --runtime u1formal22.slice AllowedCPUs=0-15 MemoryMax=23622320128 MemorySwapMax=0 IOAccounting=yes
systemd-run --unit=u1-formal5m22-20261211 --slice=u1formal22.slice --uid=hadoop --wait --collect --pipe \
 --property=AllowedCPUs=0-15 --property=MemoryMax=23622320128 --property=MemorySwapMax=0 --property=IOAccounting=yes \
 --property=RuntimeMaxSec=infinity --property=TimeoutStartSec=infinity --property=TimeoutStopSec=infinity \
 /home/hadoop/anaconda3/bin/python -B "$P/formal-worker.py" --run-root "$RUN"
