#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
soak_runner="$repo_dir/Script_AE/run_u1_query_root_soak_campaign.sh"
summary_script="$repo_dir/Script_AE/summarize_u1_internal_ablation.py"
mode="${1:-start}"
cycles="${2:-3}"
repeats="${3:-3}"
output_root="${4:-$repo_dir/raw/u1_internal_ablation_$(date +%Y%m%d%H%M%S)}"
writers="${U1_INTERNAL_ABLATION_WRITERS:-2}"
query_threads="${U1_INTERNAL_ABLATION_QUERY_THREADS:-2}"
writes_per_cycle="${U1_INTERNAL_ABLATION_WRITES_PER_CYCLE:-16}"
hotset_size="${U1_INTERNAL_ABLATION_HOTSET_SIZE:-8}"
posting_page_limit="${U1_INTERNAL_ABLATION_POSTING_PAGE_LIMIT:-512}"
split_vector_limit="${U1_INTERNAL_ABLATION_SPLIT_VECTOR_LIMIT:-256}"
split_buffer_limit="${U1_INTERNAL_ABLATION_SPLIT_BUFFER_LIMIT:-64}"
shard_timeout="${U1_INTERNAL_ABLATION_TIMEOUT_SEC:-1800}"

if [[ "$mode" != "start" && "$mode" != "run" ]]; then
    echo "Usage: $0 {start|run} [cycles=3] [repeats=3] [output-directory]" >&2
    exit 2
fi
for value in "$cycles" "$repeats" "$writers" "$query_threads" "$writes_per_cycle" \
             "$hotset_size" "$posting_page_limit" "$split_vector_limit" \
             "$split_buffer_limit" "$shard_timeout"; do
    if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
        echo "Expected positive integer, got: $value" >&2
        exit 2
    fi
done
if (( repeats < 3 )) && [[ "${U1_INTERNAL_ABLATION_ALLOW_FEWER:-0}" != "1" ]]; then
    echo "Formal internal ablation requires at least 3 repeats; set U1_INTERNAL_ABLATION_ALLOW_FEWER=1 only for smoke tests." >&2
    exit 2
fi

if [[ "$mode" == "start" ]]; then
    unit="spann-u1-internal-ablation-$(date +%Y%m%d%H%M%S)"
    systemd-run --user --unit="$unit" --no-block --remain-after-exit \
        --working-directory="$repo_dir" \
        --property=TimeoutStartSec=infinity \
        --property=RuntimeMaxSec=infinity \
        --property=MemoryAccounting=yes \
        --property=OOMPolicy=stop \
        --property=StandardOutput=journal \
        --property=StandardError=journal \
        /usr/bin/env \
        "U1_INTERNAL_ABLATION_WRITERS=$writers" \
        "U1_INTERNAL_ABLATION_QUERY_THREADS=$query_threads" \
        "U1_INTERNAL_ABLATION_WRITES_PER_CYCLE=$writes_per_cycle" \
        "U1_INTERNAL_ABLATION_HOTSET_SIZE=$hotset_size" \
        "U1_INTERNAL_ABLATION_POSTING_PAGE_LIMIT=$posting_page_limit" \
        "U1_INTERNAL_ABLATION_SPLIT_VECTOR_LIMIT=$split_vector_limit" \
        "U1_INTERNAL_ABLATION_SPLIT_BUFFER_LIMIT=$split_buffer_limit" \
        "U1_INTERNAL_ABLATION_TIMEOUT_SEC=$shard_timeout" \
        "$0" run "$cycles" "$repeats" "$output_root"
    echo "Started $unit.service"
    echo "Campaign: $output_root"
    exit 0
fi

mkdir -p "$output_root"
start_ns="$(date +%s%N)"
{
    echo "schema=u1-internal-ablation-v1"
    echo "cycles=$cycles"
    echo "repeats=$repeats"
    echo "variants=delta_only,stop_the_world,queryroot_cow"
    echo "writers=$writers"
    echo "query_threads=$query_threads"
    echo "writes_per_cycle=$writes_per_cycle"
    echo "hotset_size=$hotset_size"
    echo "posting_page_limit=$posting_page_limit"
    echo "split_vector_limit=$split_vector_limit"
    echo "split_buffer_limit=$split_buffer_limit"
    echo "shard_timeout_seconds=$shard_timeout"
    echo "start_ns=$start_ns"
    sha256sum Release/SPTAGTest "$soak_runner" "$summary_script"
} >"$output_root/campaign.env"

echo -e "repeat\torder\tvariant\tclassification\texit_code\tpath" >"$output_root/shards.tsv"
campaign_valid=1
for repeat in $(seq 1 "$repeats"); do
    case $(( (repeat - 1) % 3 )) in
        0) order="delta_only,stop_the_world,queryroot_cow" ;;
        1) order="stop_the_world,queryroot_cow,delta_only" ;;
        2) order="queryroot_cow,delta_only,stop_the_world" ;;
    esac
    IFS=',' read -r -a variants <<<"$order"
    for variant in "${variants[@]}"; do
        shard="$output_root/repeat_$(printf '%02d' "$repeat")/$variant"
        mkdir -p "$shard"
        set +e
        U1_QUERY_ROOT_CAMPAIGN_TIMEOUT_SEC="$shard_timeout" \
        U1_QUERY_ROOT_CAMPAIGN_WRITES_PER_CYCLE="$writes_per_cycle" \
        U1_QUERY_ROOT_CAMPAIGN_VARIANT="$variant" \
        U1_QUERY_ROOT_CAMPAIGN_HOTSET_SIZE="$hotset_size" \
        U1_QUERY_ROOT_CAMPAIGN_POSTING_PAGE_LIMIT="$posting_page_limit" \
        U1_QUERY_ROOT_CAMPAIGN_SPLIT_VECTOR_LIMIT="$split_vector_limit" \
        U1_QUERY_ROOT_CAMPAIGN_SPLIT_BUFFER_LIMIT="$split_buffer_limit" \
            "$soak_runner" run "$cycles" "$writers" "$query_threads" "$shard"
        shard_exit=$?
        set -e
        classification="$(awk -F= '$1 == "classification" { print $2 }' "$shard/status.env" 2>/dev/null || true)"
        classification="${classification:-missing_status}"
        echo -e "$repeat\t$order\t$variant\t$classification\t$shard_exit\t$shard" >>"$output_root/shards.tsv"
        if [[ "$classification" != "valid" || "$shard_exit" != 0 ]]; then campaign_valid=0; fi
    done
done

set +e
python3 "$summary_script" "$output_root"
summary_exit=$?
set -e
end_ns="$(date +%s%N)"
classification="valid"
if (( campaign_valid == 0 )); then classification="invalid_shard"; fi
if (( summary_exit != 0 )); then classification="summary_failure"; fi
{
    echo "classification=$classification"
    echo "expected_shards=$((repeats * 3))"
    echo "completed_shards=$(($(wc -l <"$output_root/shards.tsv") - 1))"
    echo "summary_exit=$summary_exit"
    echo "start_ns=$start_ns"
    echo "end_ns=$end_ns"
    echo "elapsed_ms=$(((end_ns - start_ns) / 1000000))"
} >"$output_root/status.env"

find "$output_root" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$output_root/SHA256SUMS"
echo "U1_INTERNAL_ABLATION_END,output=$output_root,status=$classification"
[[ "$classification" == "valid" ]]
