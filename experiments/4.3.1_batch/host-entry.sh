#!/bin/bash
set -euo pipefail
P=/home/hadoop/u1_sift_batch_resume_r2_20261215
PY=/home/hadoop/anaconda3/bin/python
[ "$EUID" -eq 0 ] || exit 77
[ "$#" -eq 0 ] || exit 64
test -x "$PY"
test -r "$P/root-supervisor.py"
test ! -e "$P/receipts/launch-claim.json"
test ! -e "$P/receipts/host-exit.json"
finish() {
 rc=$?
 trap - EXIT
 set +e
 "$PY" -B "$P/host-exit.py" "$rc"
 receipt_rc=$?
 if [ "$rc" -eq 0 ] && [ "$receipt_rc" -ne 0 ]; then exit "$receipt_rc"; fi
 exit "$rc"
}
trap finish EXIT
set -o noclobber
"$PY" -B "$P/host-preflight.py" >"$P/logs/host-preflight.stdout" 2>"$P/logs/host-preflight.stderr"
# Root configures resources; all business/controller/analysis programs run as hadoop.
systemctl set-property --runtime u1batchresumetwo.slice AllowedCPUs=0-15 MemoryMax=23622320128 MemorySwapMax=0 IOAccounting=yes
systemd-run --unit=u1-sift-batch-resume-r2-20261215 --slice=u1batchresumetwo.slice --wait --pipe \
 --property=AllowedCPUs=0-15 --property=MemoryMax=23622320128 --property=MemorySwapMax=0 --property=IOAccounting=yes \
 --property=OOMPolicy=stop --property=RuntimeMaxSec=infinity --property=TimeoutStartSec=infinity --property=TimeoutStopSec=infinity \
 "$PY" -B "$P/root-supervisor.py"
