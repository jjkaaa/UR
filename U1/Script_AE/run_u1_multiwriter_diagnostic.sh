#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
test_bin="$repo_dir/Release/SPTAGTest"
writer_count="${1:-2}"

if [[ ! -x "$test_bin" ]]; then
    echo "Missing executable: $test_bin" >&2
    exit 1
fi
if [[ "$writer_count" != "2" && "$writer_count" != "4" && "$writer_count" != "8" ]]; then
    echo "Usage: $0 {2|4|8}" >&2
    exit 2
fi

unit="spann-u1-multiwriter-${writer_count}-diagnostic-$(date +%Y%m%d%H%M%S)"
index_path="block_delta_multiwriter_hot_${writer_count}"

systemd-run --user --unit="$unit" --no-block --remain-after-exit \
    --working-directory="$repo_dir" \
    --property=TimeoutStartSec=infinity \
    --property=RuntimeMaxSec=infinity \
    --property=MemoryAccounting=yes \
    --property=OOMPolicy=stop \
    --property=StandardOutput=journal \
    --property=StandardError=journal \
    /bin/bash -c '
        set -uo pipefail
        test_bin="$1"
        writer_count="$2"
        index_path="$3"
        unit="$4"
        trap '\''echo "U1_MULTIWRITER_WRAPPER_SIGNAL,signal=TERM"; kill -TERM "$test_pid" 2>/dev/null || true'\'' TERM
        trap '\''echo "U1_MULTIWRITER_WRAPPER_SIGNAL,signal=INT"; kill -INT "$test_pid" 2>/dev/null || true'\'' INT
        trap '\''echo "U1_MULTIWRITER_WRAPPER_SIGNAL,signal=HUP"; kill -HUP "$test_pid" 2>/dev/null || true'\'' HUP
        U1_MULTIWRITER_COUNTS="$writer_count" U1_MULTIWRITER_DIAGNOSTICS=1 SPTAG_QUERY_ROOT_DIAGNOSTICS=1 \
            "$test_bin" --run_test=SPFreshTest/BlockDeltaMultiWriterHotRoute --log_level=message &
        test_pid=$!
        cgroup_path="$(systemctl --user show "$unit.service" -p ControlGroup --value 2>/dev/null || true)"
        if [[ -z "$cgroup_path" ]]; then
            cgroup_path="$(awk -F: '\''$1 == "0" { print $3 }'\'' /proc/self/cgroup)"
        fi
        cgroup_root="/sys/fs/cgroup${cgroup_path}"
        while kill -0 "$test_pid" 2>/dev/null; do
            timestamp_ns="$(date +%s%N)"
            rss_kb="$(awk '\''$1 == "VmRSS:" { print $2 }'\'' "/proc/$test_pid/status" 2>/dev/null || true)"
            memory_current="$(cat "$cgroup_root/memory.current" 2>/dev/null || true)"
            file_cache="$(awk '\''$1 == "file" { print $2 }'\'' "$cgroup_root/memory.stat" 2>/dev/null || true)"
            oom_count="$(awk '\''$1 == "oom" { print $2 }'\'' "$cgroup_root/memory.events" 2>/dev/null || true)"
            oom_kill_count="$(awk '\''$1 == "oom_kill" { print $2 }'\'' "$cgroup_root/memory.events" 2>/dev/null || true)"
            metadata_generations="$(find "$index_path/query_root_metadata" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l)"
            metadata_bytes="$(du -sb "$index_path/query_root_metadata" 2>/dev/null | awk '\''{ print $1 }'\'' || true)"
            root_generations="$(find "$index_path/query_root.manifest/roots" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l)"
            root_bytes="$(du -sb "$index_path/query_root.manifest/roots" 2>/dev/null | awk '\''{ print $1 }'\'' || true)"
            journal_bytes="$(stat -c %s "$index_path/query_root.manifest/query_root.journal" 2>/dev/null || true)"
            echo "U1_MULTIWRITER_RESOURCE,time_ns=$timestamp_ns,pid=$test_pid,cgroup=$cgroup_path,rss_kb=${rss_kb:-0},memory_current=${memory_current:-0},file_cache=${file_cache:-0},oom=${oom_count:-0},oom_kill=${oom_kill_count:-0},metadata_generations=${metadata_generations:-0},metadata_bytes=${metadata_bytes:-0},root_generations=${root_generations:-0},root_bytes=${root_bytes:-0},journal_bytes=${journal_bytes:-0}"
            sleep 1
        done
        test_status=0
        wait "$test_pid" || test_status=$?
        echo "U1_MULTIWRITER_PROCESS_EXIT,status=$test_status"
        exit "$test_status"
    ' bash "$test_bin" "$writer_count" "$index_path" "$unit"

echo "Started $unit.service"
echo "The unit is retained after exit for systemctl show evidence."
echo "Monitor: systemctl --user status $unit.service"
echo "Results: journalctl --user -u $unit.service --no-pager"
