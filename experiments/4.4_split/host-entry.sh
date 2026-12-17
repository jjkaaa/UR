#!/bin/bash
set -euo pipefail
P=/home/hadoop/u1_split_supplement_r4_20261214
PY=/home/hadoop/anaconda3/bin/python
[ "$EUID" -eq 0 ] || exit 77
[ "$#" -eq 0 ] || exit 64
[ -x "$PY" ]
[ -r "$P/root-supervisor.py" ]
[ ! -e "$P/receipts/launch-claim.json" ]
[ ! -e "$P/receipts/host-exit.json" ]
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
systemctl set-property --runtime u1split44r4.slice AllowedCPUs=0-15 MemoryMax=23622320128 MemorySwapMax=0 IOAccounting=yes
systemd-run --unit=u1-split44-r4-20261214 --slice=u1split44r4.slice --wait --pipe \
 --property=AllowedCPUs=0-15 --property=MemoryMax=23622320128 --property=MemorySwapMax=0 --property=IOAccounting=yes \
 --property=OOMPolicy=stop --property=Restart=no --property=KillMode=control-group \
 --property=RuntimeMaxSec=infinity --property=TimeoutStartSec=infinity --property=TimeoutStopSec=infinity \
 "$PY" -B "$P/root-supervisor.py"
