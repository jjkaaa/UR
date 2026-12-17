#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
test_bin="$repo_dir/Release/SPTAGTest"
summary_script="$repo_dir/Script_AE/summarize_u1_split_ab.py"
mode="${1:-start}"

usage() {
    echo "Usage: $0 {start|run|append} [repeats=10] [queries=2000] [rounds=3] [output-directory]" >&2
}

if [[ "$mode" != "start" && "$mode" != "run" && "$mode" != "append" ]]; then
    usage
    exit 2
fi
if [[ ! -x "$test_bin" ]]; then
    echo "Missing executable: $test_bin" >&2
    exit 1
fi

repeats="${2:-10}"
query_count="${3:-2000}"
rounds="${4:-3}"
timestamp="$(date +%Y%m%d%H%M%S)"
output_root="${5:-$repo_dir/raw/u1_split_ab_$timestamp}"
timeout_seconds="${U1_SPLIT_AB_TIMEOUT_SEC:-0}"
repeat_offset="${U1_SPLIT_AB_REPEAT_OFFSET:-0}"

for value in "$repeats" "$query_count" "$rounds" "$timeout_seconds" "$repeat_offset"; do
    if [[ ! "$value" =~ ^[0-9]+$ ]]; then
        echo "Expected non-negative integer, got: $value" >&2
        exit 2
    fi
done
append_existing=0
if [[ "$mode" == "start" && -f "$output_root/campaign.env" ]]; then
    append_existing=1
fi
if [[ "$mode" != "append" && "$append_existing" != "1" ]] && \
   (( repeats < 10 )) && [[ "${U1_SPLIT_AB_ALLOW_FEWER:-0}" != "1" ]]; then
    echo "Formal runner requires at least 10 independent repeats; set U1_SPLIT_AB_ALLOW_FEWER=1 only for smoke tests." >&2
    exit 2
fi
if (( query_count < 1 || rounds < 1 )); then
    echo "queries and rounds must be positive" >&2
    exit 2
fi

if [[ "$mode" == "start" ]]; then
    unit="spann-u1-split-ab-$(date +%Y%m%d%H%M%S)"
    child_mode="run"
    child_offset="$repeat_offset"
    if [[ "$append_existing" == "1" ]]; then
        child_mode="append"
        if (( child_offset == 0 )); then
            child_offset="$(find "$output_root" -maxdepth 1 -type d -name 'repeat_r*' -printf '%f\n' \
                | sed -n 's/^repeat_r0*//p' | sort -n | tail -1)"
            child_offset="${child_offset:-0}"
        fi
    fi
    systemd-run --user --unit="$unit" --no-block --remain-after-exit \
        --working-directory="$repo_dir" \
        --property=TimeoutStartSec=infinity \
        --property=RuntimeMaxSec=infinity \
        --property=MemoryAccounting=yes \
        --property=OOMPolicy=stop \
        --property=StandardOutput=journal \
        --property=StandardError=journal \
        /usr/bin/env "U1_SPLIT_AB_TIMEOUT_SEC=$timeout_seconds" \
        "U1_SPLIT_AB_REPEAT_OFFSET=$child_offset" \
        "$0" "$child_mode" "$repeats" "$query_count" "$rounds" "$output_root"
    echo "Started $unit.service"
    echo "Campaign: $output_root"
    echo "Monitor: systemctl --user status $unit.service"
    echo "Results: journalctl --user -u $unit.service --no-pager"
    exit 0
fi

mkdir -p "$output_root"
if [[ "$mode" == "append" ]]; then
    if [[ ! -f "$output_root/campaign.env" ]]; then
        echo "Cannot append without existing campaign.env: $output_root" >&2
        exit 2
    fi
    configured_queries="$(awk -F= '$1 == "query_count" { print $2 }' "$output_root/campaign.env")"
    configured_rounds="$(awk -F= '$1 == "rounds" { print $2 }' "$output_root/campaign.env")"
    if [[ "$query_count" != "$configured_queries" || "$rounds" != "$configured_rounds" ]]; then
        echo "Append configuration must match campaign queries=$configured_queries rounds=$configured_rounds" >&2
        exit 2
    fi
else
    {
        echo "schema=u1-split-ab-campaign-v1"
        echo "repeats=$repeats"
        echo "target_valid_repeats=$repeats"
        echo "query_count=$query_count"
        echo "rounds=$rounds"
        echo "timeout_seconds=$timeout_seconds"
        echo "test_binary=$test_bin"
        sha256sum "$test_bin"
    } >"$output_root/campaign.env"
fi

campaign_status=0
for ((local_repeat = 1; local_repeat <= repeats; ++local_repeat)); do
    repeat=$((repeat_offset + local_repeat))
    repeat_id="$(printf 'r%02d' "$repeat")"
    query_seed=$((20260731 + repeat))
    repeat_dir="$output_root/repeat_$repeat_id"
    scratch_dir="$repeat_dir/scratch"
    mkdir -p "$scratch_dir"
    if (( repeat % 2 == 1 )); then
        variant_order="control_first"
    else
        variant_order="treatment_first"
    fi
    if (( (repeat - 1) % 4 < 2 )); then
        workload_order="random_first"
    else
        workload_order="split_head_first"
    fi
    start_ns="$(date +%s%N)"
    echo "U1_SPLIT_AB_RUN_START,repeat_id=$repeat_id,order=$variant_order,workload_order=$workload_order,time_ns=$start_ns"
    set +e
    command=(/usr/bin/env
        "U1_SPLIT_AB_QUERY_COUNT=$query_count"
        "U1_SPLIT_AB_ROUNDS=$rounds"
        "U1_SPLIT_AB_REPEAT_ID=$repeat_id"
        "U1_SPLIT_AB_QUERY_SEED=$query_seed"
        "U1_SPLIT_AB_VARIANT_ORDER=$variant_order"
        "U1_SPLIT_AB_WORKLOAD_ORDER=$workload_order"
        "U1_SPLIT_AB_OUTPUT_DIR=$scratch_dir"
        "$test_bin"
        --run_test=SPFreshTest/QueryRootProductionSplitCOWABBenchmark
        --log_level=message)
    if (( timeout_seconds > 0 )); then
        /usr/bin/timeout --signal=TERM --kill-after=60 "$timeout_seconds" "${command[@]}" \
            >"$repeat_dir/stdout.log" 2>"$repeat_dir/stderr.log"
    else
        "${command[@]}" >"$repeat_dir/stdout.log" 2>"$repeat_dir/stderr.log"
    fi
    exit_code=$?
    set -e
    end_ns="$(date +%s%N)"
    timeout_count="$(grep -Eihc 'AsyncFileReader::ReadBlocks.*timeout|FILEIO.*timeout|read blocks.*timeout' \
        "$repeat_dir/stdout.log" "$repeat_dir/stderr.log" 2>/dev/null | awk '{ total += $1 } END { print total + 0 }' || true)"
    gate_count="$(grep -c '^U1_SPLIT_AB_GATE,.*status=PASS' "$repeat_dir/stdout.log" 2>/dev/null || true)"
    no_errors_count="$(grep -Ehc 'No errors detected' "$repeat_dir/stdout.log" "$repeat_dir/stderr.log" 2>/dev/null \
        | awk '{ total += $1 } END { print total + 0 }' || true)"
    classification="valid"
    if (( exit_code == 124 || exit_code == 137 )); then
        classification="external_timeout_or_kill"
    elif (( exit_code != 0 )); then
        if grep -q 'recallNotLower' "$repeat_dir/stdout.log" "$repeat_dir/stderr.log" 2>/dev/null; then
            classification="strict_recall_gate_failure"
        else
            classification="nonzero_exit"
        fi
    elif (( timeout_count > 0 )); then
        classification="fileio_timeout"
    elif (( gate_count != 1 )); then
        classification="missing_pass_gate"
    elif (( no_errors_count < 1 )); then
        classification="missing_boost_success"
    fi
    {
        echo "repeat_id=$repeat_id"
        echo "order=$variant_order"
        echo "workload_order=$workload_order"
        echo "query_count=$query_count"
        echo "query_seed=$query_seed"
        echo "rounds=$rounds"
        echo "start_ns=$start_ns"
        echo "end_ns=$end_ns"
        echo "exit_code=$exit_code"
        echo "fileio_timeout_count=$timeout_count"
        echo "pass_gate_count=$gate_count"
        echo "boost_success_count=$no_errors_count"
        echo "classification=$classification"
    } >"$repeat_dir/status.env"
    sha256sum "$repeat_dir/stdout.log" "$repeat_dir/stderr.log" "$repeat_dir/status.env" \
        >"$repeat_dir/SHA256SUMS"
    echo "$exit_code" >"$repeat_dir/exit_code"
    echo "U1_SPLIT_AB_RUN_END,repeat_id=$repeat_id,status=$classification,exit_code=$exit_code,time_ns=$end_ns"
    if [[ "$classification" != "valid" ]]; then
        campaign_status=1
    fi
done

set +e
python3 "$summary_script" "$output_root"
summary_status=$?
set -e
# The formal correctness gate requires every shard to pass. Replacements can
# improve the conditional performance sample size, but cannot erase failures.
campaign_status=$summary_status
sha256sum "$output_root/campaign.env" "$output_root/records.csv" \
    "$output_root/summary.json" "$output_root/summary.md" >"$output_root/SHA256SUMS"
echo "U1_SPLIT_AB_CAMPAIGN_END,output=$output_root,status=$campaign_status"
exit "$campaign_status"
