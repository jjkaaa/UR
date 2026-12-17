#!/bin/bash
set -euo pipefail
P=/home/hadoop/u1_sift5m_prep22_resume_20261211
[ "$EUID" -eq 0 ] || exit 77
mode=${1:-smoke}
case "$mode" in smoke|truth|telemetry|release|closure) ;; *) echo 'Preparation only: formal updates require later authorization' >&2; exit 78;; esac
test ! -e "$P/outputs/$mode"
test ! -e "$P/phases/$mode"
runuser -u hadoop -- test -r "$P/prepare-worker.py"
test -x /home/hadoop/anaconda3/bin/python
systemctl set-property --runtime u1formal22.slice AllowedCPUs=0-15 MemoryMax=23622320128 MemorySwapMax=0 IOAccounting=yes
systemd-run --unit="u1-prepare22-${mode}-20261211" --slice=u1formal22.slice --uid=hadoop --wait --collect --pipe \
 --property=AllowedCPUs=0-15 --property=MemoryMax=23622320128 --property=MemorySwapMax=0 --property=IOAccounting=yes \
 --property=RuntimeMaxSec=infinity --property=TimeoutStartSec=infinity --property=TimeoutStopSec=infinity \
 /home/hadoop/anaconda3/bin/python -B "$P/prepare-worker.py" "$mode"
