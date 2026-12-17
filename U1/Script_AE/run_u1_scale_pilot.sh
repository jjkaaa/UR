#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
prepare_script="$repo_dir/Script_AE/prepare_u1_scale_pilot.py"
remap_truth_script="$repo_dir/Script_AE/remap_u1_scale_truth.py"
recall_diagnostics_script="$repo_dir/Script_AE/analyze_u1_recall_diagnostics.py"
ssdserving="$repo_dir/Release/ssdserving"
# Campaign callers must select an executable explicitly when comparing fixed
# artifacts.  There is no fallback once U1_SCALE_EXECUTABLE is supplied.
u1_ann="${U1_SCALE_EXECUTABLE:-$repo_dir/Release/u1_ann}"
[[ -x "$u1_ann" ]] || { echo "Missing executable: $u1_ann" >&2; exit 1; }
u1_ann="$(realpath -e "$u1_ann")"
source "$repo_dir/Script_AE/u1_scale_process_sample.sh"
# Host user-systemd services intentionally have a minimal PATH and this guest
# does not install ripgrep system-wide.  The runner only uses rg's grep-like
# -q/-c regular-expression forms, so retain rg when present and provide the
# equivalent POSIX host fallback otherwise.  This affects receipt/status
# parsing only, never the launched update command or its inputs.
if ! command -v rg >/dev/null 2>&1; then
    rg() { command grep -E "$@"; }
fi
mode="${1:-prepare}"
output="${2:-$repo_dir/raw/u1_scale_hdd_functional_pilot_$(date +%Y%m%d%H%M%S)}"
source_vectors="${U1_SCALE_SOURCE:-/home/hadoop/datasets/sift_base.u8bin}"
query_vectors="${U1_SCALE_QUERY:-/home/hadoop/datasets/sift_query.u8bin}"
truth_source="${U1_SCALE_TRUTH_SOURCE:-/home/hadoop/datasets/sift_gt.i32bin}"
initial_count="${U1_SCALE_INITIAL_COUNT:-900000}"
final_count="${U1_SCALE_FINAL_COUNT:-1000000}"
query_count_spec="${U1_SCALE_QUERY_COUNT:-100}"
query_count="$query_count_spec"
query_every_updates=0
if [[ "$query_count_spec" =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]]; then
    query_count="${BASH_REMATCH[1]}"
    query_every_updates="${BASH_REMATCH[2]}"
elif [[ ! "$query_count_spec" =~ ^[1-9][0-9]*$ ]]; then
    echo "Expected U1_SCALE_QUERY_COUNT=M or M/N (M queries every N updates), got: $query_count_spec" >&2
    exit 2
fi
# An absent interval is different from an exported zero: SPFresh rejects an
# explicitly present zero.  The same argument array is used by the no-index
# check and the real update child.  env -u below also removes any parent value.
query_interval_env=()
if (( query_every_updates > 0 )); then
    query_interval_env=("SPTAG_SCALE_QUERY_EVERY_UPDATES=$query_every_updates")
fi
threads="${U1_SCALE_THREADS:-6}"
insert_threads="${U1_SCALE_INSERT_THREADS:-2}"
timeout_seconds="${U1_SCALE_BUILD_TIMEOUT_SEC:-21600}"
telemetry_interval="${U1_SCALE_TELEMETRY_INTERVAL_SEC:-5}"
progress_interval="${U1_SCALE_PROGRESS_INTERVAL:-100}"
checkpoint_interval="${U1_SCALE_CHECKPOINT_INTERVAL:-0}"
measurement_interval="${U1_SCALE_MEASUREMENT_INTERVAL:-0}"
resume_completed="${U1_SCALE_RESUME_COMPLETED:-0}"
minimum_free_bytes="${U1_SCALE_MIN_FREE_BYTES:-0}"
maximum_write_bytes="${U1_SCALE_MAX_WRITE_BYTES:-0}"
maximum_root_generations="${U1_SCALE_MAX_ROOT_GENERATIONS:-0}"
maximum_stdout_bytes="${U1_SCALE_MAX_STDOUT_BYTES:-0}"
maximum_rss_kb="${U1_SCALE_MAX_RSS_KB:-0}"
search_during_update="${U1_SCALE_SEARCH_DURING_UPDATE:-true}"
query_telemetry="${U1_SCALE_QUERY_TELEMETRY:-0}"
continuous_query_log="${U1_SCALE_CONTINUOUS_QUERY_LOG:-}"
continuous_query_max_records="${U1_SCALE_MAX_CONTINUOUS_QUERY_RECORDS:-500000}"
campaign_update_map="${U1_SCALE_FROZEN_UPDATE_MAP:-}"
campaign_initial_truth="${U1_SCALE_INITIAL_TRUTH_FILE:-}"
campaign_final_truth_prefix="${U1_SCALE_FINAL_TRUTH_PREFIX:-}"
fixed_batch_updates="${SPTAG_P1_FIXED_BATCH_UPDATES:-0}"
fixed_max_touched_routes="${SPTAG_P1_FIXED_MAX_TOUCHED_ROUTES:-0}"
stop_after_segments="${SPTAG_SCALE_STOP_AFTER_SEGMENTS:-0}"
control_plane_telemetry="${U1_SCALE_CONTROL_PLANE_TELEMETRY_PATH:-}"
filefrag_points="${U1_SCALE_FILEFRAG_POINTS:-}"
skip_prepare="${U1_SCALE_SKIP_PREPARE:-0}"
# Optional, campaign-owned execution receipts.  These observe the existing
# process chain only; they do not alter update, guard, replay, or recovery
# behavior.  Writes are atomic so a reader never accepts a partial record.
receipt_dir="${U1_SCALE_EXECUTION_RECEIPT_DIR:-}"

write_execution_receipt() {
    local name="$1"
    shift
    [[ -n "$receipt_dir" ]] || return 0
    mkdir -p "$receipt_dir"
    local temp="$receipt_dir/.${name}.$$.${RANDOM}.tmp"
    {
        echo "schema=u1-scale-execution-receipt-v1"
        echo "written_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
        printf '%s\n' "$@"
    } >"$temp"
    mv -f "$temp" "$receipt_dir/$name"
}

usage() {
    echo "Usage: $0 {prepare|build|start-build|finalize-build|update-smoke|audit|check-query-interval} [output-directory]" >&2
}

case "$mode" in
    prepare|build|start-build|finalize-build|update-smoke|audit|check-query-interval) ;;
    *) usage; exit 2 ;;
esac

for value in "$initial_count" "$final_count" "$query_count" "$threads" "$insert_threads" "$timeout_seconds" "$telemetry_interval" "$progress_interval"; do
    [[ "$value" =~ ^[1-9][0-9]*$ ]] || { echo "Expected positive integer, got: $value" >&2; exit 2; }
done
for value in "$checkpoint_interval" "$measurement_interval" "$resume_completed" "$minimum_free_bytes" "$maximum_write_bytes" "$maximum_root_generations" "$maximum_stdout_bytes" "$maximum_rss_kb" "$stop_after_segments" "$fixed_batch_updates"; do
    [[ "$value" =~ ^[0-9]+$ ]] || { echo "Expected non-negative integer, got: $value" >&2; exit 2; }
done
[[ "$continuous_query_max_records" =~ ^[1-9][0-9]*$ ]] || {
    echo "Expected U1_SCALE_MAX_CONTINUOUS_QUERY_RECORDS as a positive integer, got: $continuous_query_max_records" >&2
    exit 2
}
[[ "$search_during_update" == "true" || "$search_during_update" == "false" ]] || {
    echo "Expected U1_SCALE_SEARCH_DURING_UPDATE=true or false, got: $search_during_update" >&2
    exit 2
}
[[ "$query_telemetry" == "0" || "$query_telemetry" == "1" ]] || {
    echo "Expected U1_SCALE_QUERY_TELEMETRY=0 or 1, got: $query_telemetry" >&2
    exit 2
}
if [[ "$mode" == check-query-interval ]]; then
    env -u SPTAG_SCALE_QUERY_EVERY_UPDATES "${query_interval_env[@]}" /bin/bash -c '
        if [[ ${SPTAG_SCALE_QUERY_EVERY_UPDATES+x} ]]; then
            printf "SPTAG_SCALE_QUERY_EVERY_UPDATES=%s\n" "$SPTAG_SCALE_QUERY_EVERY_UPDATES"
        else
            printf "SPTAG_SCALE_QUERY_EVERY_UPDATES=UNSET\n"
        fi'
    exit 0
fi
if [[ -n "$continuous_query_log" ]]; then
    [[ "$continuous_query_log" = /* ]] || { echo "Continuous-query output must be an absolute path." >&2; exit 2; }
    [[ ! -e "$continuous_query_log" ]] || { echo "Refusing existing continuous-query output: $continuous_query_log" >&2; exit 2; }
    [[ "$search_during_update" == "false" ]] || {
        echo "Continuous-query comparison requires U1_SCALE_SEARCH_DURING_UPDATE=false." >&2
        exit 2
    }
fi
if [[ -n "$campaign_update_map" ]]; then
    [[ "$campaign_update_map" = /* && -f "$campaign_update_map" ]] || {
        echo "Frozen update map must be an existing absolute file: $campaign_update_map" >&2
        exit 2
    }
fi
if [[ -n "$campaign_initial_truth" || -n "$campaign_final_truth_prefix" ]]; then
    [[ -n "$campaign_initial_truth" && -n "$campaign_final_truth_prefix" ]] || {
        echo "Initial truth and terminal truth prefix must be supplied together." >&2
        exit 2
    }
    [[ "$campaign_initial_truth" = /* && -f "$campaign_initial_truth" &&
       "$campaign_final_truth_prefix" = /* && -f "${campaign_final_truth_prefix}0" ]] || {
        echo "Campaign truth paths must be absolute and both exact truth files must exist." >&2
        exit 2
    }
fi
if [[ -n "$filefrag_points" && ! "$filefrag_points" =~ ^[1-9][0-9]*(,[1-9][0-9]*)*$ ]]; then
    echo "Expected U1_SCALE_FILEFRAG_POINTS as comma-separated positive update counts, got: $filefrag_points" >&2
    exit 2
fi
[[ -f "$source_vectors" ]] || { echo "Missing source vectors: $source_vectors" >&2; exit 1; }
[[ -f "$query_vectors" ]] || { echo "Missing query vectors: $query_vectors" >&2; exit 1; }

device="$(findmnt -no SOURCE --target "$output" 2>/dev/null || findmnt -no SOURCE --target "$repo_dir")"
device="${device%%\[*}"
parent="$(lsblk -no PKNAME "$device" 2>/dev/null | head -1 || true)"
[[ -n "$parent" ]] || parent="$(basename "$device" | sed 's/[0-9]*$//')"
rotational="$(cat "/sys/block/$parent/queue/rotational" 2>/dev/null || echo unknown)"

if [[ "$mode" == "audit" ]]; then
    echo "classification=hdd_functional_only"
    echo "device=$device"
    echo "parent_device=$parent"
    echo "rotational=$rotational"
    df -B1 "$repo_dir"
    exit 0
fi

if [[ "$rotational" != "1" && "${U1_SCALE_ALLOW_NONROTATIONAL_FUNCTIONAL:-0}" != "1" ]]; then
    echo "This runner is explicitly scoped to the current HDD functional pilot." >&2
    echo "Use the future SSD scale runner after re-running the admission audit." >&2
    exit 2
fi

if [[ "$mode" == "start-build" ]]; then
    unit="spann-u1-hdd-pilot-build-$(date +%Y%m%d%H%M%S)"
    systemd-run --user --unit="$unit" --no-block --remain-after-exit \
        --working-directory="$repo_dir" \
        --property=TimeoutStartSec=infinity \
        --property=RuntimeMaxSec=infinity \
        --property=MemoryAccounting=yes \
        --property=OOMPolicy=stop \
        --property=StandardOutput=journal \
        --property=StandardError=journal \
        "$0" build "$output"
    echo "Started $unit.service"
    echo "Pilot: $output"
    exit 0
fi

mkdir -p "$output"
if [[ "$skip_prepare" == 0 ]]; then
    prepare_args=(
        --source "$source_vectors"
        --query "$query_vectors"
        --truth-source "$truth_source"
        --output "$output"
        --initial-count "$initial_count"
        --final-count "$final_count"
        --query-count "$query_count"
        --threads "$threads"
        --insert-threads "$insert_threads"
        --search-during-update "$search_during_update"
    )
    [[ -z "$campaign_update_map" ]] || prepare_args+=(--update-map "$campaign_update_map")
    [[ -z "$campaign_initial_truth" ]] || prepare_args+=(--initial-truth "$campaign_initial_truth")
    [[ -z "$campaign_final_truth_prefix" ]] || prepare_args+=(--final-truth-prefix "$campaign_final_truth_prefix")
    python3 "$prepare_script" "${prepare_args[@]}"
elif [[ ! -f "$output/preparation_manifest.json" || ! -f "$output/traces/random0" ]]; then
    echo "U1_SCALE_SKIP_PREPARE=1 requires a prepopulated prepared sample." >&2
    exit 1
fi

if [[ "$mode" == "prepare" ]]; then
    echo "Prepared HDD functional pilot at $output"
    exit 0
fi

if [[ "$mode" == "finalize-build" ]]; then
    required=(
        "$output/baseline_index/HeadIndex/indexloader.ini"
        "$output/baseline_index/SPTAGHeadVectorIDs.bin"
        "$output/baseline_index/SPTAGHeadVectors.bin"
        "$output/baseline_index/DeletedIDs.bin"
        "$output/baseline_index/ssdmapping"
        "$output/baseline_index/ssdmapping_postings"
        "$output/baseline_index/ssdmapping_postings_blockpool"
        "$output/baseline_index/ssdinfo"
        "$output/baseline_index/checksum"
        "$output/build.stdout"
        "$output/build.stderr"
    )
    for artifact in "${required[@]}"; do
        [[ -f "$artifact" ]] || { echo "Missing build artifact: $artifact" >&2; exit 1; }
    done
    rg -q 'select head time: .*build head time: .*build ssd time:' "$output/build.stdout"
    rg -q 'Exit status: 0' "$output/build.stderr"
    cp "$output/indexloader.random.ini" "$output/baseline_index/indexloader.ini"
    {
        echo "schema=u1-scale-hdd-functional-build-v1"
        echo "classification=build_complete_pending_route_update_crash"
        echo "ssd_performance_evidence=false"
        echo "device=$device"
        echo "rotational=$rotational"
        echo "build_exit=0"
        echo "finalized_after_runner_parse_failure=true"
        sha256sum "$ssdserving" "$u1_ann" "$prepare_script" "$0" "$output/build_initial.ini"
    } >"$output/build_status.env"
    find "$output" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$output/SHA256SUMS"
    echo "classification=build_complete_pending_route_update_crash"
    exit 0
fi

if [[ "$mode" == "update-smoke" ]]; then
    [[ -x "$u1_ann" ]] || { echo "Missing executable: $u1_ann" >&2; exit 1; }
    [[ -f "$output/baseline_index/ssdmapping" ]] || { echo "Missing built baseline in $output" >&2; exit 1; }
    output_real="$(realpath -e "$output")"
    baseline_clone_real="$(realpath -e "$output/baseline_index")"
    pristine_baseline_real="$(realpath -e "$repo_dir/raw/u1_p0_pristine_900k_baseline_build_20260902/baseline_index")"
    [[ "$baseline_clone_real" != "$pristine_baseline_real" ]] || {
        echo "Refusing to make the read-only pristine baseline writable: $baseline_clone_real" >&2
        exit 1
    }
    case "$baseline_clone_real/" in
        "$output_real/"*) ;;
        *)
            echo "Refusing baseline clone outside the campaign directory: $baseline_clone_real" >&2
            exit 1
            ;;
    esac
    chmod -R u+w -- "$baseline_clone_real"
    [[ -w "$output/baseline_index/indexloader.ini" ]] || {
        echo "Baseline clone remains non-writable after chmod: $baseline_clone_real" >&2
        exit 1
    }
    cp "$output/indexloader.random.ini" "$output/baseline_index/indexloader.ini"
    initial_truth="$output/data/truth_initial_exact_k10"
    final_truth="$output/data/truth_final_exact_k10_0"
    [[ -f "$initial_truth" ]] || { echo "Missing initial exact truth: $initial_truth" >&2; exit 1; }
    [[ -f "$final_truth" ]] || { echo "Missing final exact truth: $final_truth" >&2; exit 1; }
    update_count=$((final_count - initial_count))
    (( update_count > 0 )) || { echo "Final count must exceed initial count." >&2; exit 2; }
    (( resume_completed <= update_count )) || { echo "Resume offset exceeds update count." >&2; exit 2; }
    if (( checkpoint_interval > update_count )); then
        echo "Checkpoint interval exceeds update count." >&2
        exit 2
    fi
    available_bytes="$(df -B1 --output=avail "$output" | tail -1 | tr -d ' ')"
    if (( minimum_free_bytes > 0 && available_bytes < minimum_free_bytes )); then
        echo "Insufficient free space: available=$available_bytes required=$minimum_free_bytes" >&2
        exit 1
    fi

    read_recall() {
        sed -n 's/.*Recall10@10: \([0-9.]*\).*/\1/p' "$1" | tail -1
    }
    count_generations() {
        local directory="$1"
        if [[ -d "$directory" ]]; then
            find "$directory" -mindepth 1 -maxdepth 1 -type d -printf '.' 2>/dev/null | wc -c
        else
            echo 0
        fi
    }
    if (( resume_completed == 0 )); then
        set +e
        SPTAG_RECALL_DIAGNOSTICS_PATH="$output/initial_recall_evidence.tsv" \
            timeout --signal=TERM --kill-after=60 600 \
            "$u1_ann" "$output/baseline_index" --search-only "$initial_truth" \
            >"$output/initial_search.stdout" 2>"$output/initial_search.stderr"
        initial_search_exit=$?
        initial_recall="$(read_recall "$output/initial_search.stdout")"
        set -e
    else
        [[ -f "$output/initial_search.stdout" && -f "$output/initial_recall_evidence.tsv" &&
           -f "$output/update_id_map.tsv" ]] || {
            echo "Resume requires preserved initial Recall evidence and ID mapping." >&2
            exit 1
        }
        initial_search_exit=0
        initial_recall="$(read_recall "$output/initial_search.stdout")"
    fi
    [[ "$initial_search_exit" == 0 && -n "$initial_recall" ]] || {
        echo "Initial exact Recall gate failed." >&2
        exit 1
    }

    telemetry="$output/update_telemetry.tsv"
    counter_snapshot="$output/production_counters.env"
    stop_reason_file="$output/update_stop_reason.env"
    segment_state="$output/update_segment_state.env"
    insert_events_path="$output/update_calls.tsv"
    [[ ! -e "$insert_events_path" ]] || { echo "Refusing existing per-request update events: $insert_events_path" >&2; exit 2; }
    echo -e "elapsed_ms\tpid\trss_kb\tread_bytes\twrite_bytes\troot_generations\tmetadata_generations\tbkt_generations\tstdout_bytes\tavailable_bytes\tsample_status" >"$telemetry"
    update_start_ns="$(date +%s%N)"
    set +e
    SPTAG_SCALE_APPEND_ONLY=1 SPTAG_SCALE_ID_MAP_PATH="$output/update_id_map.tsv" \
        SPTAG_SCALE_INSERT_EVENTS_PATH="$insert_events_path" \
        SPTAG_SCALE_SEGMENT_STATE_PATH="$segment_state" \
        SPTAG_SCALE_COUNTER_SNAPSHOT_PATH="$counter_snapshot" \
        SPTAG_CONTROL_PLANE_TELEMETRY_PATH="$control_plane_telemetry" \
        SPTAG_SCALE_CHECKPOINT_INTERVAL="$checkpoint_interval" \
        SPTAG_SCALE_MEASUREMENT_INTERVAL="$measurement_interval" \
        SPTAG_SCALE_RESUME_COMPLETED="$resume_completed" \
        SPTAG_SCALE_UPDATE_PROGRESS_INTERVAL="$progress_interval" \
        SPTAG_QUERY_TELEMETRY="$query_telemetry" \
    SPTAG_CONTINUOUS_QUERY_LOG="$continuous_query_log" \
    SPTAG_CONTINUOUS_QUERY_THREADS=1 \
    SPTAG_CONTINUOUS_QUERY_MAX_RECORDS="$continuous_query_max_records" \
    SPTAG_CONTINUOUS_QUERY_RUN_ID="$(basename "$output")" \
        SPTAG_P1_FIXED_BATCH_PROBE="$([[ "$fixed_batch_updates" -gt 0 ]] && echo 1 || echo 0)" \
        SPTAG_P1_FIXED_BATCH_UPDATES="$fixed_batch_updates" \
        SPTAG_P1_FIXED_MAX_TOUCHED_ROUTES="$fixed_max_touched_routes" \
        env -u SPTAG_SCALE_QUERY_EVERY_UPDATES "${query_interval_env[@]}" \
        /usr/bin/time -v -o "$output/update_smoke.time" \
        timeout --signal=TERM --kill-after=60 "$timeout_seconds" \
            "$u1_ann" "$output/baseline_index" \
            >"$output/update_smoke.stdout" 2>"$output/update_smoke.stderr" &
    update_job=$!
    write_execution_receipt execution.runner \
        "stage=update_running" \
        "runner_pid=$$" \
        "update_job_pid=$update_job" \
        "executable=$u1_ann" \
        "counter_path=$counter_snapshot" \
        "stdout_path=$output/update_smoke.stdout" \
        "telemetry_path=$telemetry"
    (
        while kill -0 "$update_job" 2>/dev/null; do
            now_ns="$(date +%s%N)"
            process_pid="$(u1_find_descendant_exe "$update_job" "$u1_ann" || true)"
            IFS=$'\t' read -r rss_kb read_bytes write_bytes sample_status \
                < <(u1_sample_proc_metrics "$process_pid" "$output/telemetry_errors.log")
            roots="$(count_generations "$output/baseline_index/query_root.manifest/roots")"
            metadata="$(count_generations "$output/baseline_index/query_root_metadata")"
            bkt="$(count_generations "$output/baseline_index/query_root_bkt")"
            stdout_bytes="$(stat -c %s "$output/update_smoke.stdout" 2>/dev/null || echo 0)"
            available_now="$(df -B1 --output=avail "$output" | tail -1 | tr -d ' ')"
            latest_completed="$(sed -n 's/.*U1_SCALE_UPDATE_PROGRESS,completed=\([0-9]*\),.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
            latest_completed="${latest_completed:-0}"
            latest_root="$(sed -n 's/.*U1_SCALE_UPDATE_PROGRESS,completed=[0-9]*,total=[0-9]*,status=[0-9]*,root=\([0-9]*\),.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
            latest_root="${latest_root:-0}"
            latest_checkpoint="$(sed -n 's/.*U1_SCALE_SEGMENT_CHECKPOINT,segment=\([0-9]*\),.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
            latest_checkpoint="${latest_checkpoint:-0}"
            echo -e "$(((now_ns - update_start_ns) / 1000000))\t${process_pid:-NA}\t$rss_kb\t$read_bytes\t$write_bytes\t$roots\t$metadata\t$bkt\t$stdout_bytes\t$available_now\t$sample_status" >>"$telemetry"
            write_execution_receipt execution.progress \
                "stage=update_running" \
                "runner_pid=$$" \
                "update_job_pid=$update_job" \
                "u1_ann_pid=${process_pid:-NA}" \
                "sample_status=$sample_status" \
                "completed_updates=$latest_completed" \
                "root=$latest_root" \
                "last_checkpoint_segment=$latest_checkpoint" \
                "available_bytes=$available_now"
            stop_reason=""
            if (( minimum_free_bytes > 0 && available_now < minimum_free_bytes )); then
                stop_reason="minimum_free_space"
            elif [[ $sample_status != ok ]] && (( maximum_write_bytes > 0 || maximum_rss_kb > 0 )); then
                stop_reason="resource_sample_unavailable"
            elif [[ $sample_status == ok ]] && (( maximum_write_bytes > 0 && write_bytes > maximum_write_bytes )); then
                stop_reason="process_write_limit"
            elif [[ $sample_status == ok ]] && (( maximum_rss_kb > 0 && rss_kb > maximum_rss_kb )); then
                stop_reason="rss_limit"
            elif (( maximum_root_generations > 0 && roots > maximum_root_generations )); then
                stop_reason="root_generation_limit"
            elif (( maximum_stdout_bytes > 0 && stdout_bytes > maximum_stdout_bytes )); then
                stop_reason="stdout_limit"
            fi
            if [[ -n "$stop_reason" ]]; then
                {
                    echo "reason=$stop_reason"
                    echo "elapsed_ms=$(((now_ns - update_start_ns) / 1000000))"
                    echo "write_bytes=$write_bytes"
                    echo "rss_kb=$rss_kb"
                    echo "root_generations=$roots"
                    echo "stdout_bytes=$stdout_bytes"
                    echo "available_bytes=$available_now"
                } >"$stop_reason_file"
                if [[ -n "$process_pid" ]]; then
                    kill -TERM "$process_pid" 2>/dev/null || true
                else
                    kill -TERM "$update_job" 2>/dev/null || true
                fi
                break
            fi
            sleep "$telemetry_interval"
        done
    ) &
    telemetry_job=$!
    filefrag_job=""
    if [[ -n "$filefrag_points" ]]; then
        (
            IFS=',' read -r -a requested_points <<<"$filefrag_points"
            while kill -0 "$update_job" 2>/dev/null; do
                latest_completed="$(sed -n 's/.*U1_SCALE_UPDATE_PROGRESS,completed=\([0-9]*\),.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
                latest_completed="${latest_completed:-0}"
                for point in "${requested_points[@]}"; do
                    snapshot="$output/filefrag_${point}.txt"
                    if (( latest_completed >= point )) && [[ ! -e "$snapshot" ]]; then
                        {
                            echo "requested_completed_updates=$point"
                            echo "observed_completed_updates=$latest_completed"
                            echo "captured_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
                            for target in \
                                "$output/baseline_index/HeadIndex/vectors.bin" \
                                "$output/baseline_index/ssdmapping" \
                                "$output/baseline_index/ssdmapping_postings" \
                                "$output/baseline_index/ssdmapping_postings_blockpool"; do
                                if [[ -f "$target" ]]; then
                                    echo "target=$target"
                                    filefrag -e "$target"
                                fi
                            done
                        } >"$snapshot" 2>&1
                    fi
                done
                sleep 0.05
            done
            latest_completed="$(sed -n 's/.*U1_SCALE_UPDATE_PROGRESS,completed=\([0-9]*\),.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
            latest_completed="${latest_completed:-0}"
            for point in "${requested_points[@]}"; do
                snapshot="$output/filefrag_${point}.txt"
                if (( latest_completed >= point )) && [[ ! -e "$snapshot" ]]; then
                    {
                        echo "requested_completed_updates=$point"
                        echo "observed_completed_updates=$latest_completed"
                        echo "captured_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
                        for target in \
                            "$output/baseline_index/HeadIndex/vectors.bin" \
                            "$output/baseline_index/ssdmapping" \
                            "$output/baseline_index/ssdmapping_postings" \
                            "$output/baseline_index/ssdmapping_postings_blockpool"; do
                            if [[ -f "$target" ]]; then
                                echo "target=$target"
                                filefrag -e "$target"
                            fi
                        done
                    } >"$snapshot" 2>&1
                fi
            done
        ) &
        filefrag_job=$!
    fi
    wait "$update_job"
    update_exit=$?
    update_signal=none
    if (( update_exit >= 128 )); then
        update_signal=$((update_exit - 128))
    elif [[ "$update_exit" == 124 ]]; then
        update_signal=timeout
    fi
    write_execution_receipt execution.exit \
        "stage=update_child_reaped" \
        "runner_pid=$$" \
        "update_job_pid=$update_job" \
        "exit_code=$update_exit" \
        "signal=$update_signal" \
        "last_progress_completed=$(sed -n 's/.*U1_SCALE_UPDATE_PROGRESS,completed=\([0-9]*\),.*/\1/p' "$output/update_smoke.stdout" | tail -1)" \
        "last_checkpoint_segment=$(sed -n 's/.*U1_SCALE_SEGMENT_CHECKPOINT,segment=\([0-9]*\),.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
    wait "$telemetry_job"
    [[ -z "$filefrag_job" ]] || wait "$filefrag_job"
    update_end_ns="$(date +%s%N)"
    counter_snapshot_gate=false
    if [[ "$update_exit" == 0 && -f "$counter_snapshot" ]] &&
       rg -q '^schema=u1-scale-production-counters-v1$' "$counter_snapshot" &&
       rg -q '^stage=update_drained_after_final_checkpoint$' "$counter_snapshot" &&
       rg -q '^range=cumulative_process_lifetime$' "$counter_snapshot" &&
       rg -q '^pid=[1-9][0-9]*$' "$counter_snapshot" &&
       rg -q '^replay_invocation=[0-9]+$' "$counter_snapshot" &&
       rg -q '^late_guard_checks=[0-9]+$' "$counter_snapshot" &&
       rg -q '^late_rejection=[0-9]+$' "$counter_snapshot" &&
       rg -q '^early_rejection=[0-9]+$' "$counter_snapshot"; then
        counter_snapshot_gate=true
    fi
    # A one-segment diagnostic smoke intentionally ends through the existing
    # controlled-stop status (75), before the production counter snapshot is
    # emitted. Formal runs still require the complete snapshot and exit 0.
    if [[ "$update_exit" == 75 && "$stop_after_segments" -gt 0 ]]; then
        counter_snapshot_gate=true
    fi
    [[ "$counter_snapshot_gate" == true ]] || {
        echo "Counter snapshot missing, malformed, or at the wrong stage: $counter_snapshot" >&2
        write_execution_receipt execution.final \
            "stage=counter_rejected" \
            "runner_pid=$$" \
            "update_exit=$update_exit" \
            "counter_path=$counter_snapshot" \
            "acceptance=false"
        exit 1
    }
    reopen_exit=not_run
    final_search_exit=not_run
    diagnostic_analysis_exit=not_run
    final_recall=""
    if [[ "$update_exit" == 0 ]]; then
        timeout --signal=TERM --kill-after=60 600 \
            "$u1_ann" "$output/baseline_index" --reopen-only \
            >"$output/reopen.stdout" 2>"$output/reopen.stderr"
        reopen_exit=$?
        if [[ "$reopen_exit" == 0 ]]; then
            python3 "$remap_truth_script" \
                --truth "$final_truth" \
                --mapping "$output/update_id_map.tsv" \
                --output "$output/data/truth_final_committed_exact_k10_0"
            SPTAG_RECALL_DIAGNOSTICS_PATH="$output/final_recall_evidence.tsv" \
                timeout --signal=TERM --kill-after=60 600 \
                "$u1_ann" "$output/baseline_index" --search-only "$output/data/truth_final_committed_exact_k10_0" \
                >"$output/final_search.stdout" 2>"$output/final_search.stderr"
            final_search_exit=$?
            final_recall="$(read_recall "$output/final_search.stdout")"
            if [[ "$final_search_exit" == 0 ]]; then
                python3 "$recall_diagnostics_script" \
                    --initial-evidence "$output/initial_recall_evidence.tsv" \
                    --final-evidence "$output/final_recall_evidence.tsv" \
                    --mapping "$output/update_id_map.tsv" \
                    --base-vectors "$source_vectors" \
                    --queries "$output/data/sift_query_${query_count}.u8bin" \
                    --initial-count "$initial_count" \
                    --output-prefix "$output/recall_diagnostics" \
                    >"$output/recall_diagnostics.stdout" \
                    2>"$output/recall_diagnostics.stderr"
                diagnostic_analysis_exit=$?
            fi
        fi
    fi
    set -e
    classification="update_smoke_failed"
    recall_gate=false
    if [[ -n "$final_recall" ]] && awk -v before="$initial_recall" -v after="$final_recall" 'BEGIN { exit !(after + 0.01 >= before) }'; then
        recall_gate=true
    fi
    segment_interval="$checkpoint_interval"
    (( measurement_interval > 0 )) && segment_interval="$measurement_interval"
    expected_segments=1
    if (( segment_interval > 0 )); then
        expected_segments=$(((update_count - resume_completed + segment_interval - 1) / segment_interval))
    fi
    segment_records="$(rg -c 'U1_SCALE_SEGMENT_CHECKPOINT' "$output/update_smoke.stdout" || true)"
    # A previous finalized status may contain segment_completed, while the
    # producer-owned live state uses completed.  Do not probe a nonexistent
    # status file under set -e/pipefail: that incorrectly aborted fresh runs
    # after the update, reopen, and recall checks had all succeeded.
    segment_completed=""
    if [[ -f "$output/update_smoke_status.env" ]]; then
        segment_completed="$(sed -n 's/^segment_completed=//p' "$output/update_smoke_status.env" | tail -1)"
    fi
    [[ -n "$segment_completed" ]] || segment_completed="$(sed -n 's/^completed=//p' "$segment_state" | tail -1)"
    segment_checkpoint_status="$(sed -n 's/^checkpoint_status=//p' "$segment_state" 2>/dev/null | tail -1)"
    root_generations_after="$(count_generations "$output/baseline_index/query_root.manifest/roots")"
    metadata_generations_after="$(count_generations "$output/baseline_index/query_root_metadata")"
    bkt_generations_after="$(count_generations "$output/baseline_index/query_root_bkt")"
    segment_gate=false
    controlled_segment_gate=false
    generation_gate=false
    guardrail_gate=false
    if [[ "$segment_records" == "$expected_segments" && "$segment_completed" == "$update_count" &&
          "$segment_checkpoint_status" == "0" ]]; then
        segment_gate=true
    fi
    if (( stop_after_segments > 0 && segment_interval > 0 )); then
        controlled_completed=$((resume_completed + stop_after_segments * segment_interval))
        (( controlled_completed > update_count )) && controlled_completed=$update_count
        if [[ "$update_exit" == 75 && "$segment_records" == "$stop_after_segments" &&
              "$segment_completed" == "$controlled_completed" && "$segment_completed" -lt "$update_count" &&
              "$segment_checkpoint_status" == "0" ]]; then
            controlled_segment_gate=true
        fi
    fi
    if [[ "$root_generations_after" == 1 && "$metadata_generations_after" -le 1 &&
          "$bkt_generations_after" == 1 ]]; then
        generation_gate=true
    fi
    [[ ! -e "$stop_reason_file" ]] && guardrail_gate=true
    if [[ "$update_exit" == 0 && "$reopen_exit" == 0 && "$final_search_exit" == 0 &&
          "$recall_gate" == true && "$segment_gate" == true && "$generation_gate" == true &&
          "$guardrail_gate" == true ]]; then
        classification="update_checkpoint_reopen_exact_recall_complete"
    elif [[ "$controlled_segment_gate" == true && "$generation_gate" == true &&
            "$guardrail_gate" == true ]]; then
        classification="update_checkpoint_controlled_segment_complete"
    elif [[ "$update_exit" == 0 && "$reopen_exit" == 0 ]]; then
        classification="final_exact_recall_failed"
    elif [[ "$update_exit" == 0 ]]; then
        classification="reopen_failed"
    fi
    {
        echo "schema=u1-scale-hdd-functional-update-smoke-v4"
        echo "classification=$classification"
        echo "ssd_performance_evidence=false"
        echo "update_exit=$update_exit"
        echo "reopen_exit=$reopen_exit"
        echo "initial_search_exit=$initial_search_exit"
        echo "final_search_exit=$final_search_exit"
        echo "diagnostic_analysis_exit=$diagnostic_analysis_exit"
        echo "initial_recall=$initial_recall"
        echo "final_recall=$final_recall"
        echo "recall_gate=$recall_gate"
        echo "progress_interval=$progress_interval"
        echo "checkpoint_interval=$checkpoint_interval"
        echo "measurement_interval=$measurement_interval"
        echo "resume_completed=$resume_completed"
        echo "expected_segments=$expected_segments"
        echo "segment_records=$segment_records"
        echo "segment_completed=$segment_completed"
        echo "segment_checkpoint_status=$segment_checkpoint_status"
        echo "segment_gate=$segment_gate"
        echo "controlled_segment_gate=$controlled_segment_gate"
        echo "stop_after_segments=$stop_after_segments"
        echo "generation_gate=$generation_gate"
        echo "guardrail_gate=$guardrail_gate"
        echo "available_bytes_before=$available_bytes"
        echo "minimum_free_bytes=$minimum_free_bytes"
        echo "maximum_write_bytes=$maximum_write_bytes"
        echo "maximum_rss_kb=$maximum_rss_kb"
        echo "maximum_root_generations=$maximum_root_generations"
        echo "maximum_stdout_bytes=$maximum_stdout_bytes"
        echo "scale_append_only=true"
        echo "search_during_update=$search_during_update"
        echo "query_count_spec=$query_count_spec"
        echo "queries_per_batch=$query_count"
        echo "query_every_updates=$query_every_updates"
        echo "query_telemetry_enabled=$([[ "$query_telemetry" == 1 ]] && echo true || echo false)"
        echo "continuous_query_log=$continuous_query_log"
        echo "continuous_query_max_records=$continuous_query_max_records"
        echo "per_request_update_events=$insert_events_path"
        echo "frozen_update_map=$campaign_update_map"
        echo "campaign_initial_truth=$campaign_initial_truth"
        echo "campaign_final_truth_prefix=$campaign_final_truth_prefix"
        echo "continuous_query_threads=1"
        echo "fixed_batch_updates=$fixed_batch_updates"
        echo "filefrag_points=$filefrag_points"
        echo "query_telemetry_records=$(rg -c 'U1_QUERY_TELEMETRY' "$output/update_smoke.stdout" || true)"
        echo "query_errors=$(sed -n 's/.*U1_QUERY_TELEMETRY,.*query_errors=\([0-9]*\),checksum_failures=.*/\1/p' "$output/update_smoke.stdout" | awk '{sum += $1} END {print sum+0}')"
        echo "checksum_failures=$(sed -n 's/.*U1_QUERY_TELEMETRY,.*checksum_failures=\([0-9]*\).*/\1/p' "$output/update_smoke.stdout" | awk '{sum += $1} END {print sum+0}')"
        echo "insert_threads=$insert_threads"
        echo "telemetry_interval_seconds=$telemetry_interval"
        echo "control_plane_profiler_enabled=$([[ -n "$control_plane_telemetry" ]] && echo true || echo false)"
        echo "control_plane_telemetry_path=$control_plane_telemetry"
        if [[ -n "$control_plane_telemetry" && -f "$control_plane_telemetry" ]]; then
            echo "control_plane_telemetry_records=$(($(wc -l <"$control_plane_telemetry") - 1))"
            sha256sum "$control_plane_telemetry"
        fi
        echo "update_elapsed_ms=$(((update_end_ns - update_start_ns) / 1000000))"
        echo "progress_records=$(rg -c 'U1_SCALE_UPDATE_PROGRESS' "$output/update_smoke.stdout" || true)"
        echo "process_read_bytes=$(sed -n 's/.*U1_SCALE_PROCESS_IO,read_bytes=\([0-9]*\),write_bytes=.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
        echo "process_write_bytes=$(sed -n 's/.*U1_SCALE_PROCESS_IO,read_bytes=[0-9]*,write_bytes=\([0-9]*\).*/\1/p' "$output/update_smoke.stdout" | tail -1)"
        echo "reclaimed_generations=$(sed -n 's/.*U1_QUERY_ROOT_RECLAIM,root=[0-9]*,generations=\([0-9]*\),bytes=.*/\1/p' "$output/update_smoke.stdout" | awk '{sum += $1} END {print sum+0}')"
        echo "reclaimed_bytes=$(sed -n 's/.*U1_QUERY_ROOT_RECLAIM,root=[0-9]*,generations=[0-9]*,bytes=\([0-9]*\),failures=.*/\1/p' "$output/update_smoke.stdout" | awk '{sum += $1} END {print sum+0}')"
        echo "last_reclaimed_generations=$(sed -n 's/.*U1_QUERY_ROOT_RECLAIM,root=[0-9]*,generations=\([0-9]*\),bytes=.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
        echo "last_reclaimed_bytes=$(sed -n 's/.*U1_QUERY_ROOT_RECLAIM,root=[0-9]*,generations=[0-9]*,bytes=\([0-9]*\),failures=.*/\1/p' "$output/update_smoke.stdout" | tail -1)"
        echo "max_root_generations=$(awk -F '\t' 'NR > 1 && $6 > max { max=$6 } END { print max+0 }' "$telemetry")"
        echo "max_rss_kb=$(awk -F '\t' 'NR > 1 && $3 > max { max=$3 } END { print max+0 }' "$telemetry")"
        echo "root_generations_after=$root_generations_after"
        echo "metadata_generations_after=$metadata_generations_after"
        echo "bkt_generations_after=$bkt_generations_after"
        echo "update_stdout_bytes=$(stat -c %s "$output/update_smoke.stdout")"
        echo "repeated_bkt_load_lines=$(rg -c 'Load BKT .* Finish' "$output/update_smoke.stdout" || true)"
        echo "repeated_config_lines=$(rg -c 'Setting .* with value' "$output/update_smoke.stdout" || true)"
        status_hash_inputs=(
            "$u1_ann"
            "$remap_truth_script"
            "$recall_diagnostics_script"
            "$output/baseline_index/indexloader.ini"
            "$output/traces/random0"
        )
        [[ -f "$output/update_id_map.tsv" ]] && status_hash_inputs+=("$output/update_id_map.tsv")
        [[ -f "$output/data/truth_final_committed_exact_k10_0" ]] &&
            status_hash_inputs+=("$output/data/truth_final_committed_exact_k10_0")
        sha256sum "${status_hash_inputs[@]}"
    } >"$output/update_smoke_status.env"
    find "$output" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$output/SHA256SUMS"
    write_execution_receipt execution.final \
        "stage=update_drained_after_final_checkpoint" \
        "runner_pid=$$" \
        "update_exit=$update_exit" \
        "reopen_exit=$reopen_exit" \
        "final_search_exit=$final_search_exit" \
        "classification=$classification" \
        "counter_path=$counter_snapshot" \
        "status_path=$output/update_smoke_status.env" \
        "acceptance=$([[ "$classification" == "update_checkpoint_reopen_exact_recall_complete" || "$classification" == "update_checkpoint_controlled_segment_complete" ]] && echo true || echo false)"
    echo "classification=$classification"
    [[ "$classification" == "update_checkpoint_reopen_exact_recall_complete" ||
       "$classification" == "update_checkpoint_controlled_segment_complete" ]] || exit 1
    exit 0
fi

[[ -x "$ssdserving" ]] || { echo "Missing executable: $ssdserving" >&2; exit 1; }
start_ns="$(date +%s%N)"
set +e
/usr/bin/time -v timeout --signal=TERM --kill-after=60 "$timeout_seconds" \
    "$ssdserving" "$output/build_initial.ini" \
    >"$output/build.stdout" 2>"$output/build.stderr"
build_exit=$?
set -e
end_ns="$(date +%s%N)"
classification="build_failed"
[[ "$build_exit" == 0 ]] && classification="build_complete_pending_recall_reopen"
if [[ "$build_exit" == 0 ]]; then
    cp "$output/indexloader.random.ini" "$output/baseline_index/indexloader.ini"
fi
{
    echo "schema=u1-scale-hdd-functional-build-v1"
    echo "classification=$classification"
    echo "ssd_performance_evidence=false"
    echo "device=$device"
    echo "rotational=$rotational"
    echo "build_exit=$build_exit"
    echo "start_ns=$start_ns"
    echo "end_ns=$end_ns"
    echo "elapsed_ms=$(((end_ns - start_ns) / 1000000))"
    sha256sum "$ssdserving" "$prepare_script" "$0" "$output/build_initial.ini"
} >"$output/build_status.env"
find "$output" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$output/SHA256SUMS"
echo "classification=$classification"
exit "$build_exit"
