#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mode="${1:-preflight}"
campaign="${2:-$repo_dir/raw/u1_p0_control_plane_$(date +%Y%m%d%H%M%S)}"
baseline="${U1_P0_BASELINE:-}"
trace="${U1_P0_TRACE:-}"
expected_trace_sha="93c9ddba25bba6b2b61010a5482c31bdc50e429039602412f1d53c62cb9e777d"
test_binary="$repo_dir/Release/SPTAGTest"
analysis="$repo_dir/Script_AE/analyze_u1_profiler_overhead.py"
campaign_analysis="$repo_dir/Script_AE/summarize_u1_p0_control_plane.py"

usage() {
    echo "Usage: $0 {init|preflight|overhead-smoke|formal-canary|formal} [campaign-directory]" >&2
}

case "$mode" in
    init|preflight|overhead-smoke|formal-canary|formal) ;;
    *) usage; exit 2 ;;
esac

write_frozen_campaign() {
    mkdir -p "$campaign"
    [[ ! -e "$campaign/campaign.env" ]] || return 0
    cat >"$campaign/campaign.env.tmp" <<EOF
schema=u1-p0-control-plane-campaign-v1
created_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
stage=P0
classification=preregistered_not_started
baseline=$baseline
trace=$trace
trace_sha256=$expected_trace_sha
initial_count=900000
windows=0-1000,9000-10000,19000-20000
paired_repeats=5
repeat_1_order=0-1000,9000-10000,19000-20000
repeat_2_order=9000-10000,19000-20000,0-1000
repeat_3_order=19000-20000,0-1000,9000-10000
repeat_4_order=0-1000,19000-20000,9000-10000
repeat_5_order=9000-10000,0-1000,19000-20000
checkpoint_interval=10000
measurement_interval=1000
insert_threads=6
search_during_update=true
cache_policy=warm_uncontrolled_no_drop_caches_recorded_before_each_sample
reclaim_condition=checkpoint_complete_generations_1_0_1
c20_c10_gate=1.15
paired_bootstrap_ci95_upper_gate=1.25
paired_bootstrap_seed=20260902
paired_bootstrap_resamples=100000
theil_sen_gate_percent_per_1k=1.5
theil_sen_x_k_updates=0.5,9.5,19.5
theil_sen_normalizer=median_of_three_window_medians
explained_ratio_gate=0.90
profiler_overhead_median_gate=1.03
EOF
    mv "$campaign/campaign.env.tmp" "$campaign/campaign.env"
    sha256sum \
      "$repo_dir/AnnService/inc/Core/SPANN/ControlPlaneTelemetry.h" \
      "$repo_dir/AnnService/inc/Core/SPANN/ExtraDynamicSearcher.h" \
      "$repo_dir/AnnService/src/Core/SPANN/SPANNIndex.cpp" \
      "$repo_dir/Script_AE/analyze_u1_control_plane.py" \
      "$repo_dir/Script_AE/analyze_u1_profiler_overhead.py" \
      "$repo_dir/Script_AE/summarize_u1_p0_control_plane.py" \
      "$repo_dir/Script_AE/clean_scratch.sh" \
      "$repo_dir/Script_AE/verify_u1_scratch_cleanup.sh" \
      "$repo_dir/Script_AE/run_u1_scale_pilot.sh" \
      "$0" "$repo_dir/Release/SPTAGTest" "$repo_dir/Release/spfresh" \
      >"$campaign/code_identity.SHA256SUMS.tmp"
    mv "$campaign/code_identity.SHA256SUMS.tmp" "$campaign/code_identity.SHA256SUMS"
}

preflight() {
    write_frozen_campaign
    exec > >(tee "$campaign/preflight.stdout") 2> >(tee "$campaign/preflight.stderr" >&2)
    status=PASS
    reason=none
    if [[ -z "$baseline" || ! -d "$baseline" ]]; then status=BLOCKED; reason=missing_900k_baseline; fi
    if [[ "$status" == PASS && ( -z "$trace" || ! -f "$trace" ) ]]; then status=BLOCKED; reason=missing_random_trace; fi
    if [[ "$status" == PASS && "$(sha256sum "$trace" | awk '{print $1}')" != "$expected_trace_sha" ]]; then
        status=BLOCKED; reason=random_trace_hash_mismatch
    fi
    if pgrep -af '(^|/)(spfresh|SPTAGTest)( |$)' >"$campaign/preflight_processes.txt"; then
        status=BLOCKED; reason=active_experiment_process
    fi
    device="$(findmnt -no SOURCE --target "$repo_dir")"
    device="${device%%\[*}"
    parent="$(lsblk -no PKNAME "$device" 2>/dev/null | head -1 || true)"
    [[ -n "$parent" ]] || parent="$(basename "$device" | sed 's/[0-9]*$//')"
    rotational="$(cat "/sys/block/$parent/queue/rotational" 2>/dev/null || echo unknown)"
    available="$(df -B1 --output=avail "$repo_dir" | tail -1 | tr -d ' ')"
    if [[ "$status" == PASS ]]; then
        roots=("$baseline/query_root.manifest/roots"/*)
        if [[ ${#roots[@]} -ne 1 || "$(basename "${roots[0]}")" != 1 ]]; then
            status=BLOCKED; reason=baseline_not_pristine_root_1
        elif [[ ! -f "$baseline/../baseline.freeze.env" ]] ||
             ! rg -q '^classification=PASS$' "$baseline/../baseline.freeze.env" ||
             ! rg -q '^committed_updates=0$' "$baseline/../baseline.freeze.env"; then
            status=BLOCKED; reason=baseline_freeze_manifest_missing_or_invalid
        elif [[ -w "$baseline" ]]; then
            status=BLOCKED; reason=baseline_source_not_read_only
        elif [[ ! -f "$baseline/../preparation_manifest.json" ]] ||
             ! rg -q '"initial_count": 900000' "$baseline/../preparation_manifest.json"; then
            status=BLOCKED; reason=baseline_origin_not_900k
        elif [[ -s "$baseline/../update_id_map.tsv" ]] &&
             [[ "$(wc -l <"$baseline/../update_id_map.tsv")" -gt 1 ]]; then
            status=BLOCKED; reason=baseline_has_committed_update_map
        fi
    fi
    if [[ "$status" == PASS ]] &&
       ! (cd "$repo_dir" && sha256sum -c "$baseline/../baseline.SHA256SUMS") \
           >"$campaign/baseline_sha256_check.stdout" 2>"$campaign/baseline_sha256_check.stderr"; then
        status=BLOCKED; reason=baseline_sha256_failed
    fi
    {
        echo "schema=u1-p0-preflight-v1"
        echo "classification=$status"
        echo "reason=$reason"
        echo "device=$device"
        echo "rotational=$rotational"
        echo "available_bytes=$available"
        echo "baseline=$baseline"
        echo "trace=$trace"
        echo "source_binary_sha256=$(sha256sum "$repo_dir/Release/spfresh" | awk '{print $1}')"
        echo "runner_sha256=$(sha256sum "$0" | awk '{print $1}')"
    } >"$campaign/preflight_status.env"
    find "$campaign" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$campaign/SHA256SUMS"
    echo "classification=$status reason=$reason"
    [[ "$status" == PASS ]]
}

overhead_smoke() {
    baseline="small_functional_fixture_only"
    trace="generated_deterministic_test_fixture"
    write_frozen_campaign
    {
        echo "smoke_scope=profiler_overhead_only_not_slope_evidence"
        echo "smoke_updates=16"
        echo "smoke_pair_order=repeat_odd_off_on,repeat_even_on_off"
    } >>"$campaign/campaign.env"
    [[ -x "$test_binary" ]] || { echo "Missing $test_binary" >&2; exit 1; }
    for repeat in 1 2 3 4 5; do
        if (( repeat % 2 == 1 )); then variants=(off on); else variants=(on off); fi
        for variant in "${variants[@]}"; do
            sample="$campaign/repeat_$repeat/$variant"
            mkdir -p "$sample"
            telemetry=""
            [[ "$variant" == on ]] && telemetry="$sample/control_plane.tsv"
            start_ns="$(date +%s%N)"
            set +e
            SPTAG_P0_OVERHEAD_SMOKE="$variant" SPTAG_CONTROL_PLANE_TELEMETRY_PATH="$telemetry" \
                "$test_binary" --run_test=BlockDeltaDirectoryUnitTest/FileAppendBatchDurabilityAndReload \
                --log_level=message >"$sample/stdout" 2>"$sample/stderr"
            exit_code=$?
            set -e
            end_ns="$(date +%s%N)"
            append_us="$(sed -n 's/.*U1_P0_OVERHEAD_SMOKE,.*append_us=\([0-9]*\).*/\1/p' "$sample/stdout" | tail -1)"
            records="$(sed -n 's/.*U1_P0_OVERHEAD_SMOKE,.*telemetry_records=\([0-9]*\).*/\1/p' "$sample/stdout" | tail -1)"
            {
                echo "schema=u1-p0-overhead-sample-v1"
                echo "repeat=$repeat"
                echo "variant=$variant"
                echo "exit=$exit_code"
                echo "start_ns=$start_ns"
                echo "end_ns=$end_ns"
                echo "wall_us=$(((end_ns - start_ns) / 1000))"
                echo "append_us=${append_us:-0}"
                echo "telemetry_records=${records:-0}"
            } >"$sample/status.env"
            find "$sample" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$sample/SHA256SUMS"
            if [[ "$exit_code" -ne 0 || -z "$append_us" ]]; then
                if [[ -d "$repo_dir/block_delta_append_batch_durable" ]]; then
                    mv "$repo_dir/block_delta_append_batch_durable" "$sample/failure_index"
                fi
                echo "overhead sample failed: repeat=$repeat variant=$variant" >&2
                exit 1
            fi
        done
    done
    python3 "$analysis" "$campaign" --output "$campaign/summary.json" >"$campaign/analysis.stdout" 2>"$campaign/analysis.stderr"
    find "$campaign" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$campaign/SHA256SUMS"
    cat "$campaign/summary.json"
}

formal_canary() {
    if [[ ! -f "$campaign/preflight_status.env" ]] ||
       ! rg -q '^classification=PASS$' "$campaign/preflight_status.env"; then
        preflight
    else
        write_frozen_campaign
    fi
    repeat="${U1_P0_REPEAT:-1}"
    window_start="${U1_P0_WINDOW_START:-0}"
    window_end="${U1_P0_WINDOW_END:-1000}"
    [[ "$repeat" =~ ^[1-5]$ && "$window_start" =~ ^(0|9000|19000)$ &&
       "$window_end" =~ ^(1000|10000|20000)$ && $((window_end - window_start)) -eq 1000 ]] || {
        echo "Invalid frozen repeat/window: repeat=$repeat window=$window_start-$window_end" >&2
        exit 2
    }
    sample="$campaign/repeat_${repeat}/window_${window_start}_${window_end}"
    run_end=10000
    [[ "$window_end" == 20000 ]] && run_end=20000
    [[ ! -e "$sample" ]] || { echo "Refusing to overwrite existing canary: $sample" >&2; exit 1; }
    mkdir -p "$sample"
    cp -a "$baseline" "$sample/baseline_index"
    chmod -R u+w "$sample/baseline_index"
    cp "$baseline/../build_initial.ini" "$baseline/../indexloader.random.ini" \
       "$baseline/../preparation_manifest.json" "$sample/"
    ln -s "$baseline/../data" "$sample/data"
    ln -s "$baseline/../traces" "$sample/traces"
    sed -i "s|^IndexDirectory=.*|IndexDirectory=$sample/baseline_index|" "$sample/indexloader.random.ini"
    sed -i "s|^PersistentBufferPath=.*|PersistentBufferPath=$sample/baseline_index|" "$sample/indexloader.random.ini"
    sed -i "s|^UpdateFilePrefix=.*|UpdateFilePrefix=$sample/traces/random|" "$sample/indexloader.random.ini"
    cp "$sample/indexloader.random.ini" "$sample/baseline_index/indexloader.ini"
    sample_device="$(findmnt -no SOURCE --target "$repo_dir")"
    sample_device="${sample_device%%\[*}"
    sample_parent="$(lsblk -no PKNAME "$sample_device" 2>/dev/null | head -1 || true)"
    [[ -n "$sample_parent" ]] || sample_parent="$(basename "$sample_device" | sed 's/[0-9]*$//')"
    {
        date -Ins
        cat /proc/meminfo
        cat /proc/vmstat
        cat "/sys/block/$sample_parent/stat"
    } >"$sample/cache_device_before.txt"
    du -B1 -s "$sample/baseline_index" >"$sample/clone_allocated_before.txt"
    du -B1 --apparent-size -s "$sample/baseline_index" >"$sample/clone_logical_before.txt"
    start_ns="$(date +%s%N)"
    U1_SCALE_SKIP_PREPARE=1 U1_SCALE_INITIAL_COUNT=900000 U1_SCALE_FINAL_COUNT=1000000 \
      U1_SCALE_QUERY_COUNT=100 U1_SCALE_THREADS=6 U1_SCALE_INSERT_THREADS=6 \
      U1_SCALE_CHECKPOINT_INTERVAL=10000 U1_SCALE_MEASUREMENT_INTERVAL=1000 U1_SCALE_PROGRESS_INTERVAL=1000 \
      U1_SCALE_SEARCH_DURING_UPDATE=true U1_SCALE_TELEMETRY_INTERVAL_SEC=1 \
      U1_SCALE_BUILD_TIMEOUT_SEC=3600 U1_SCALE_MIN_FREE_BYTES=30000000000 \
      U1_SCALE_MAX_WRITE_BYTES=3000000000 U1_SCALE_MAX_RSS_KB=8000000 \
      U1_SCALE_MAX_ROOT_GENERATIONS=3000 U1_SCALE_MAX_STDOUT_BYTES=5000000 \
      U1_SCALE_CONTROL_PLANE_TELEMETRY_PATH="$sample/control_plane.tsv" \
      SPTAG_SCALE_STOP_AFTER_SEGMENTS=$((run_end / 1000)) \
      "$repo_dir/Script_AE/run_u1_scale_pilot.sh" update-smoke "$sample" \
      >"$sample/driver.stdout" 2>"$sample/driver.stderr"
    update_exit=$?
    timeout --signal=TERM --kill-after=60 600 "$repo_dir/Release/spfresh" \
      "$sample/baseline_index" --reopen-only >"$sample/canary_reopen.stdout" \
      2>"$sample/canary_reopen.stderr"
    reopen_exit=$?
    python3 "$repo_dir/Script_AE/analyze_u1_control_plane.py" "$sample/control_plane.tsv" \
      --window-start "$window_start" --window-end "$window_end" --expected-updates 1000 \
      --minimum-explained 0.90 \
      --output "$sample/control_plane_summary.json" >"$sample/control_plane_analysis.stdout" \
      2>"$sample/control_plane_analysis.stderr"
    analysis_exit=$?
    end_ns="$(date +%s%N)"
    {
        echo "schema=u1-p0-formal-sample-v1"
        echo "classification=$([[ $update_exit == 0 && $reopen_exit == 0 && $analysis_exit == 0 ]] && echo PASS || echo FAIL)"
        echo "update_exit=$update_exit"
        echo "reopen_exit=$reopen_exit"
        echo "analysis_exit=$analysis_exit"
        echo "start_ns=$start_ns"
        echo "end_ns=$end_ns"
        echo "wall_us=$(((end_ns - start_ns) / 1000))"
        echo "repeat=$repeat"
        echo "window=$window_start-$window_end"
        echo "run_end=$run_end"
        echo "independent_clone=true"
        echo "source_baseline=$baseline"
    } >"$sample/canary_status.env"
    find "$sample" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$sample/SHA256SUMS"
    [[ "$update_exit" == 0 && "$reopen_exit" == 0 && "$analysis_exit" == 0 ]]
}

formal() {
    write_frozen_campaign
    orders=(
      "0:1000 9000:10000 19000:20000"
      "9000:10000 19000:20000 0:1000"
      "19000:20000 0:1000 9000:10000"
      "0:1000 19000:20000 9000:10000"
      "9000:10000 0:1000 19000:20000"
    )
    for repeat in 1 2 3 4 5; do
        for window in ${orders[$((repeat - 1))]}; do
            start="${window%%:*}"
            end="${window##*:}"
            U1_P0_REPEAT="$repeat" U1_P0_WINDOW_START="$start" U1_P0_WINDOW_END="$end" formal_canary
            sample="$campaign/repeat_${repeat}/window_${start}_${end}"
            scratch="$sample/baseline_index"
            [[ -d "$scratch" && -f "$sample/SHA256SUMS" ]] || {
                echo "successful sample is missing scratch or SHA manifest: $sample" >&2
                exit 1
            }
            "$repo_dir/Script_AE/clean_scratch.sh" "$sample"
            {
                echo "last_completed_repeat=$repeat"
                echo "last_completed_window=$start-$end"
                echo "updated_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
            } >"$campaign/progress.env.tmp"
            mv "$campaign/progress.env.tmp" "$campaign/progress.env"
        done
    done
    python3 "$campaign_analysis" "$campaign" --output "$campaign/summary.json" \
        >"$campaign/analysis.stdout" 2>"$campaign/analysis.stderr"
    find "$campaign" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$campaign/SHA256SUMS"
    cat "$campaign/summary.json"
}

case "$mode" in
    init) write_frozen_campaign ;;
    preflight) preflight ;;
    overhead-smoke) overhead_smoke ;;
    formal-canary) formal_canary ;;
    formal) formal ;;
esac
