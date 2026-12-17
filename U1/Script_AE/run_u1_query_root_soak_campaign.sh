#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
test_bin="$repo_dir/Release/SPTAGTest"
summary_script="$repo_dir/Script_AE/summarize_u1_query_root_soak.py"
mode="${1:-start}"
cycles="${2:-600}"
writers="${3:-2}"
query_threads="${4:-2}"
timestamp="$(date +%Y%m%d%H%M%S)"
output_root="${5:-$repo_dir/raw/u1_query_root_soak_$timestamp}"
timeout_seconds="${U1_QUERY_ROOT_CAMPAIGN_TIMEOUT_SEC:-7200}"
sample_seconds="${U1_QUERY_ROOT_CAMPAIGN_SAMPLE_SEC:-1}"
writes_per_cycle="${U1_QUERY_ROOT_CAMPAIGN_WRITES_PER_CYCLE:-0}"
variant="${U1_QUERY_ROOT_CAMPAIGN_VARIANT:-split_on}"
hotset_size="${U1_QUERY_ROOT_CAMPAIGN_HOTSET_SIZE:-1}"
posting_page_limit="${U1_QUERY_ROOT_CAMPAIGN_POSTING_PAGE_LIMIT:-0}"
split_vector_limit="${U1_QUERY_ROOT_CAMPAIGN_SPLIT_VECTOR_LIMIT:-16}"
split_buffer_limit="${U1_QUERY_ROOT_CAMPAIGN_SPLIT_BUFFER_LIMIT:-4}"
index_path="${U1_QUERY_ROOT_CAMPAIGN_INDEX_PATH:-$output_root/index}"

usage() {
    echo "Usage: $0 {start|run} [cycles=600] [writers=2] [query-threads=2] [output-directory]" >&2
}

if [[ "$mode" != "start" && "$mode" != "run" ]]; then
    usage
    exit 2
fi
if [[ ! -x "$test_bin" ]]; then
    echo "Missing executable: $test_bin" >&2
    exit 1
fi
for value in "$cycles" "$writers" "$query_threads" "$timeout_seconds" "$sample_seconds"; do
    if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
        echo "Expected positive integer, got: $value" >&2
        exit 2
    fi
done
case "$variant" in
    split_on) split_cow=1; ablation_mode="" ;;
    split_off) split_cow=0; ablation_mode="" ;;
    delta_only) split_cow=0; ablation_mode="delta_only" ;;
    stop_the_world) split_cow=1; ablation_mode="stop_the_world" ;;
    queryroot_cow) split_cow=1; ablation_mode="queryroot_cow" ;;
    *)
        echo "Expected split_on, split_off, delta_only, stop_the_world, or queryroot_cow; got: $variant" >&2
        exit 2
        ;;
esac
for value in "$hotset_size" "$posting_page_limit" "$split_vector_limit" "$split_buffer_limit"; do
    if [[ ! "$value" =~ ^[0-9]+$ ]]; then
        echo "Expected non-negative integer, got: $value" >&2
        exit 2
    fi
done
if (( hotset_size < 1 )); then
    echo "Expected positive hotset size, got: $hotset_size" >&2
    exit 2
fi
if [[ ! "$writes_per_cycle" =~ ^[0-9]+$ ]]; then
    echo "Expected non-negative integer, got: $writes_per_cycle" >&2
    exit 2
fi

if [[ "$mode" == "start" ]]; then
    unit="spann-u1-query-root-soak-$(date +%Y%m%d%H%M%S)"
    systemd-run --user --unit="$unit" --no-block --remain-after-exit \
        --working-directory="$repo_dir" \
        --property=TimeoutStartSec=infinity \
        --property=RuntimeMaxSec=infinity \
        --property=MemoryAccounting=yes \
        --property=OOMPolicy=stop \
        --property=StandardOutput=journal \
        --property=StandardError=journal \
        /usr/bin/env \
        "U1_QUERY_ROOT_CAMPAIGN_TIMEOUT_SEC=$timeout_seconds" \
        "U1_QUERY_ROOT_CAMPAIGN_SAMPLE_SEC=$sample_seconds" \
        "U1_QUERY_ROOT_CAMPAIGN_WRITES_PER_CYCLE=$writes_per_cycle" \
        "U1_QUERY_ROOT_CAMPAIGN_VARIANT=$variant" \
        "U1_QUERY_ROOT_CAMPAIGN_HOTSET_SIZE=$hotset_size" \
        "U1_QUERY_ROOT_CAMPAIGN_POSTING_PAGE_LIMIT=$posting_page_limit" \
        "U1_QUERY_ROOT_CAMPAIGN_SPLIT_VECTOR_LIMIT=$split_vector_limit" \
        "U1_QUERY_ROOT_CAMPAIGN_SPLIT_BUFFER_LIMIT=$split_buffer_limit" \
        "U1_QUERY_ROOT_CAMPAIGN_INDEX_PATH=$index_path" \
        "$0" run "$cycles" "$writers" "$query_threads" "$output_root"
    echo "Started $unit.service"
    echo "Campaign: $output_root"
    echo "Monitor: systemctl --user status $unit.service"
    echo "Results: journalctl --user -u $unit.service --no-pager"
    exit 0
fi

mkdir -p "$output_root"
stdout_log="$output_root/stdout.log"
stderr_log="$output_root/stderr.log"
telemetry_csv="$output_root/telemetry.csv"
status_file="$output_root/status.env"
start_ns="$(date +%s%N)"
{
    echo "schema=u1-query-root-soak-campaign-v1"
    echo "cycles=$cycles"
    echo "writers=$writers"
    echo "query_threads=$query_threads"
    echo "writes_per_cycle=$writes_per_cycle"
    echo "variant=$variant"
    echo "ablation_mode=${ablation_mode:-legacy}"
    echo "hotset_size=$hotset_size"
    echo "posting_page_limit=$posting_page_limit"
    echo "split_vector_limit=$split_vector_limit"
    echo "split_buffer_limit=$split_buffer_limit"
    echo "timeout_seconds=$timeout_seconds"
    echo "sample_seconds=$sample_seconds"
    echo "index_path=$index_path"
    echo "start_ns=$start_ns"
    echo "test_binary=$test_bin"
    echo "runner=$0"
    echo "summary_script=$summary_script"
    sha256sum "$test_bin" "$0" "$summary_script"
} >"$output_root/campaign.env"

echo "time_ns,elapsed_ms,pid,cycle,phase,rss_kb,threads,fds,read_bytes,write_bytes,cancelled_write_bytes,syscr,syscw,io_some_avg10,io_full_avg10,load1,index_logical_bytes,index_allocated_bytes,root_generations,metadata_generations,bkt_generations" >"$telemetry_csv"

/usr/bin/env \
    "U1_QUERY_ROOT_SOAK_CYCLES=$cycles" \
    "U1_QUERY_ROOT_SOAK_WRITERS=$writers" \
    "U1_QUERY_ROOT_SOAK_QUERY_THREADS=$query_threads" \
    "U1_QUERY_ROOT_SOAK_WRITES_PER_CYCLE=$writes_per_cycle" \
    "U1_QUERY_ROOT_SOAK_SPLIT_COW=$split_cow" \
    "U1_QUERY_ROOT_SOAK_ABLATION_MODE=$ablation_mode" \
    "U1_QUERY_ROOT_SOAK_HOTSET_SIZE=$hotset_size" \
    "U1_QUERY_ROOT_SOAK_POSTING_PAGE_LIMIT=$posting_page_limit" \
    "U1_QUERY_ROOT_SOAK_SPLIT_VECTOR_LIMIT=$split_vector_limit" \
    "U1_QUERY_ROOT_SOAK_SPLIT_BUFFER_LIMIT=$split_buffer_limit" \
    "U1_QUERY_ROOT_SOAK_INDEX_PATH=$index_path" \
    U1_QUERY_ROOT_SOAK_PHASE_DIAGNOSTICS=1 \
    "$test_bin" \
    --run_test=BlockDeltaDirectoryUnitTest/QueryRootBoundedConcurrentSoak \
    --log_level=message >"$stdout_log" 2>"$stderr_log" &
test_pid=$!
timed_out=0

cleanup_child() {
    if kill -0 "$test_pid" 2>/dev/null; then
        kill -TERM "$test_pid" 2>/dev/null || true
    fi
}
trap cleanup_child EXIT

forward_signal() {
    local signal="$1"
    kill "-$signal" "$test_pid" 2>/dev/null || true
}
trap 'forward_signal TERM' TERM
trap 'forward_signal INT' INT
trap 'forward_signal HUP' HUP

while kill -0 "$test_pid" 2>/dev/null; do
    now_ns="$(date +%s%N)"
    elapsed_ms=$(( (now_ns - start_ns) / 1000000 ))
    if (( elapsed_ms >= timeout_seconds * 1000 )); then
        timed_out=1
        kill -TERM "$test_pid" 2>/dev/null || true
        break
    fi

    last_phase="$(tail -n 200 "$stdout_log" 2>/dev/null | awk -F, '
        /^U1_QUERY_ROOT_SOAK_PHASE,/ {
            for (i = 2; i <= NF; ++i) {
                split($i, pair, "=");
                if (pair[1] == "cycle") cycle = pair[2];
                if (pair[1] == "phase") phase = pair[2];
            }
        }
        END { print (cycle == "" ? 0 : cycle) "," (phase == "" ? "startup" : phase) }
    ')"
    cycle="${last_phase%%,*}"
    phase="${last_phase#*,}"
    rss_kb="$(awk '$1 == "VmRSS:" { print $2 }' "/proc/$test_pid/status" 2>/dev/null || true)"
    threads="$( { find "/proc/$test_pid/task" -mindepth 1 -maxdepth 1 -type d 2>/dev/null || true; } | wc -l)"
    fds="$( { find "/proc/$test_pid/fd" -mindepth 1 -maxdepth 1 2>/dev/null || true; } | wc -l)"
    read_bytes="$(awk '$1 == "read_bytes:" { print $2 }' "/proc/$test_pid/io" 2>/dev/null || true)"
    write_bytes="$(awk '$1 == "write_bytes:" { print $2 }' "/proc/$test_pid/io" 2>/dev/null || true)"
    cancelled_write_bytes="$(awk '$1 == "cancelled_write_bytes:" { print $2 }' "/proc/$test_pid/io" 2>/dev/null || true)"
    syscr="$(awk '$1 == "syscr:" { print $2 }' "/proc/$test_pid/io" 2>/dev/null || true)"
    syscw="$(awk '$1 == "syscw:" { print $2 }' "/proc/$test_pid/io" 2>/dev/null || true)"
    io_some_avg10="$(awk '$1 == "some" { split($2, value, "="); print value[2] }' /proc/pressure/io 2>/dev/null || true)"
    io_full_avg10="$(awk '$1 == "full" { split($2, value, "="); print value[2] }' /proc/pressure/io 2>/dev/null || true)"
    load1="$(awk '{ print $1 }' /proc/loadavg 2>/dev/null || true)"
    index_logical_bytes="$(du -sb "$index_path" 2>/dev/null | awk '{ print $1 }' || true)"
    index_allocated_bytes="$(du -sB1 "$index_path" 2>/dev/null | awk '{ print $1 }' || true)"
    root_generations="$( { find "$index_path/query_root.manifest/roots" -mindepth 1 -maxdepth 1 -type d 2>/dev/null || true; } | wc -l)"
    metadata_generations="$( { find "$index_path/query_root_metadata" -mindepth 1 -maxdepth 1 -type d 2>/dev/null || true; } | wc -l)"
    bkt_generations="$( { find "$index_path/query_root_bkt" "$index_path/query_root_bkt_writer" -mindepth 1 -maxdepth 1 -type d 2>/dev/null || true; } | wc -l)"
    echo "$now_ns,$elapsed_ms,$test_pid,$cycle,$phase,${rss_kb:-0},$threads,$fds,${read_bytes:-0},${write_bytes:-0},${cancelled_write_bytes:-0},${syscr:-0},${syscw:-0},${io_some_avg10:-0},${io_full_avg10:-0},${load1:-0},${index_logical_bytes:-0},${index_allocated_bytes:-0},$root_generations,$metadata_generations,$bkt_generations" >>"$telemetry_csv"
    sleep "$sample_seconds"
done

if (( timed_out == 1 )); then
    for _ in $(seq 1 60); do
        if ! kill -0 "$test_pid" 2>/dev/null; then break; fi
        sleep 1
    done
    if kill -0 "$test_pid" 2>/dev/null; then kill -KILL "$test_pid" 2>/dev/null || true; fi
fi

set +e
wait "$test_pid"
exit_code=$?
set -e
end_ns="$(date +%s%N)"
completed_cycles="$(grep -c '^U1_QUERY_ROOT_SOAK,cycle=' "$stdout_log" 2>/dev/null || true)"
phase_records="$(grep -c '^U1_QUERY_ROOT_SOAK_PHASE,' "$stdout_log" 2>/dev/null || true)"
budget_warnings="$(grep -Ehc 'AsyncFileReader::ReadBlocks.*budget exceeded' "$stdout_log" "$stderr_log" 2>/dev/null | awk '{ total += $1 } END { print total + 0 }' || true)"
boost_success="$(grep -Ehc 'No errors detected' "$stdout_log" "$stderr_log" 2>/dev/null | awk '{ total += $1 } END { print total + 0 }' || true)"
telemetry_samples=$(( $(wc -l <"$telemetry_csv") - 1 ))
classification="valid"
if (( timed_out == 1 )); then
    classification="external_timeout"
elif (( exit_code != 0 )); then
    classification="nonzero_exit"
elif (( completed_cycles != cycles )); then
    classification="incomplete_cycles"
elif (( boost_success < 1 )); then
    classification="missing_boost_success"
elif (( telemetry_samples < 1 )); then
    classification="missing_resource_telemetry"
fi

{
    echo "classification=$classification"
    echo "exit_code=$exit_code"
    echo "timed_out=$timed_out"
    echo "expected_cycles=$cycles"
    echo "completed_cycles=$completed_cycles"
    echo "phase_records=$phase_records"
    echo "budget_warning_count=$budget_warnings"
    echo "boost_success_count=$boost_success"
    echo "telemetry_samples=$telemetry_samples"
    echo "start_ns=$start_ns"
    echo "end_ns=$end_ns"
    echo "elapsed_ms=$(( (end_ns - start_ns) / 1000000 ))"
} >"$status_file"

set +e
python3 "$summary_script" "$output_root"
summary_status=$?
set -e
if (( summary_status != 0 )) && [[ "$classification" == "valid" ]]; then
    classification="summary_failure"
    sed -i "s/^classification=.*/classification=$classification/" "$status_file"
fi

sha256sum "$output_root/campaign.env" "$stdout_log" "$stderr_log" "$telemetry_csv" "$status_file" \
    "$output_root/summary.json" "$output_root/summary.md" \
    >"$output_root/SHA256SUMS"
echo "U1_QUERY_ROOT_CAMPAIGN_END,output=$output_root,status=$classification,exit_code=$exit_code,cycles=$completed_cycles"
trap - EXIT
[[ "$classification" == "valid" ]]
