#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mode="${1:-curve}"
campaign="${2:-$repo_dir/raw/u1_p1_batch_probe_$(date +%Y%m%d%H%M%S)}"
baseline="${U1_P1_BASELINE:-$repo_dir/raw/u1_p0_pristine_900k_baseline_build_20260902/baseline_index}"
trace="$baseline/../traces/random0"
trace_sha="93c9ddba25bba6b2b61010a5482c31bdc50e429039602412f1d53c62cb9e777d"

[[ "$mode" == curve || "$mode" == slope ]] || { echo "usage: $0 {curve|slope} [campaign]" >&2; exit 2; }
mkdir -p "$campaign"
if [[ ! -f "$campaign/campaign.env" ]]; then
    {
        echo "schema=u1-p1-fixed-batch-probe-v1"
        echo "classification=preregistered_not_started"
        echo "baseline=$baseline"
        echo "trace=$trace"
        echo "trace_sha256=$trace_sha"
        echo "batch_sizes=1,8,32,64,128,512"
        echo "curve_updates_per_repeat=1024"
        echo "independent_repeats=5"
        echo "windows=0-1000,9000-10000,19000-20000"
        echo "checkpoint_interval=10000"
        echo "measurement_interval_curve=1024"
        echo "measurement_interval_slope=1000"
        echo "insert_threads=6"
        echo "query_threads=6"
        echo "search_during_update=true"
        echo "device_rotational_required=1"
        echo "minimum_free_bytes=15000000000"
        echo "c20_c10_gate=1.15"
        echo "paired_bootstrap_ci95_upper_gate=1.25"
        echo "paired_bootstrap_seed=20260902"
        echo "paired_bootstrap_resamples=100000"
        echo "theil_sen_gate_percent_per_1k=1.5"
        echo "explained_ratio_gate=0.90"
        echo "B512_root_commit_seconds_gate=2.5"
        echo "cleanup_entry_sha256=$(sha256sum "$repo_dir/Script_AE/clean_scratch.sh" | awk '{print $1}')"
        echo "cleanup_verifier_sha256=$(sha256sum "$repo_dir/Script_AE/verify_u1_scratch_cleanup.sh" | awk '{print $1}')"
    } >"$campaign/campaign.env.tmp"
    mv "$campaign/campaign.env.tmp" "$campaign/campaign.env"
fi

[[ -d "$baseline" && ! -w "$baseline" ]] || { echo "baseline missing or writable" >&2; exit 1; }
[[ "$(sha256sum "$trace" | awk '{print $1}')" == "$trace_sha" ]] || { echo "trace hash mismatch" >&2; exit 1; }
device="$(findmnt -no SOURCE --target "$repo_dir")"; device="${device%%\[*}"
parent="$(lsblk -no PKNAME "$device" 2>/dev/null | head -1 || true)"
[[ -n "$parent" ]] || parent="$(basename "$device" | sed 's/[0-9]*$//')"
[[ "$(cat "/sys/block/$parent/queue/rotational")" == 1 ]] || { echo "non-rotational device" >&2; exit 1; }

run_sample() {
    local batch="$1" repeat="$2" start="$3" end="$4" run_end="$5" interval="$6" sample="$7"
    [[ ! -e "$sample" ]] || { echo "refusing overwrite: $sample" >&2; exit 1; }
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
    local start_ns end_ns update_exit update_ok reopen_exit analysis_exit
    start_ns="$(date +%s%N)"
    set +e
    local query_threads="${U1_P1_QUERY_THREADS:-6}"
    SPTAG_P1_FIXED_BATCH_PROBE=1 SPTAG_P1_FIXED_BATCH_UPDATES="$batch" \
      U1_SCALE_SKIP_PREPARE=1 U1_SCALE_INITIAL_COUNT=900000 U1_SCALE_FINAL_COUNT=1000000 \
      U1_SCALE_QUERY_COUNT=100 U1_SCALE_THREADS="$query_threads" U1_SCALE_INSERT_THREADS=6 \
      U1_SCALE_CHECKPOINT_INTERVAL=10000 U1_SCALE_MEASUREMENT_INTERVAL="$interval" \
      U1_SCALE_PROGRESS_INTERVAL="$interval" U1_SCALE_SEARCH_DURING_UPDATE=true \
      U1_SCALE_TELEMETRY_INTERVAL_SEC=1 U1_SCALE_BUILD_TIMEOUT_SEC=3600 \
      U1_SCALE_MIN_FREE_BYTES=15000000000 U1_SCALE_MAX_WRITE_BYTES=3000000000 \
      U1_SCALE_MAX_RSS_KB=8000000 U1_SCALE_MAX_ROOT_GENERATIONS=3000 \
      U1_SCALE_MAX_STDOUT_BYTES=5000000 U1_SCALE_CONTROL_PLANE_TELEMETRY_PATH="$sample/control_plane.tsv" \
      SPTAG_SCALE_STOP_AFTER_SEGMENTS=$((run_end / interval)) \
      "$repo_dir/Script_AE/run_u1_scale_pilot.sh" update-smoke "$sample" \
      >"$sample/driver.stdout" 2>"$sample/driver.stderr"
    update_exit=$?
    update_ok=0
    if [[ $update_exit == 0 ]]; then
        update_ok=1
    elif [[ "$run_end" -lt 10000 && -f "$sample/update_smoke_status.env" ]] &&
         rg -q '^update_exit=75$' "$sample/update_smoke_status.env" &&
         rg -q '^controlled_segment_gate=true$' "$sample/update_smoke_status.env" &&
         rg -q '^guardrail_gate=true$' "$sample/update_smoke_status.env" &&
         rg -q "^segment_completed=$run_end$" "$sample/update_smoke_status.env"; then
        # The shared P0 runner requires a checkpoint generation drain even when
        # a curve sample intentionally stops before the unchanged 10K interval.
        # Accept only its explicit controlled-stop state; all data/reopen/schema
        # gates below remain mandatory.
        update_ok=1
    fi
    timeout --signal=TERM --kill-after=60 600 "$repo_dir/Release/spfresh" \
      "$sample/baseline_index" --reopen-only >"$sample/reopen.stdout" 2>"$sample/reopen.stderr"
    reopen_exit=$?
    python3 "$repo_dir/Script_AE/analyze_u1_control_plane.py" "$sample/control_plane.tsv" \
      --window-start "$start" --window-end "$end" --expected-updates $((end-start)) \
      --minimum-explained 0.90 --output "$sample/control_plane_summary.json" \
      >"$sample/analysis.stdout" 2>"$sample/analysis.stderr"
    analysis_exit=$?
    set -e
    end_ns="$(date +%s%N)"
    {
        echo "schema=u1-p1-fixed-batch-sample-v1"
        echo "classification=$([[ $update_ok == 1 && $reopen_exit == 0 && $analysis_exit == 0 ]] && echo PASS || echo FAIL)"
        echo "batch=$batch"
        echo "repeat=$repeat"
        echo "window=$start-$end"
        echo "run_end=$run_end"
        echo "update_exit=$update_exit"
        echo "update_controlled_stop_accepted=$update_ok"
        echo "reopen_exit=$reopen_exit"
        echo "analysis_exit=$analysis_exit"
        echo "wall_us=$(((end_ns-start_ns)/1000))"
    } >"$sample/canary_status.env"
    [[ $update_ok == 1 && $reopen_exit == 0 && $analysis_exit == 0 ]] || return 1
    find "$sample" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$sample/SHA256SUMS"
    "$repo_dir/Script_AE/clean_scratch.sh" "$sample"
}

if [[ "$mode" == curve ]]; then
    for batch in 1 8 32 64 128 512; do
        for repeat in 1 2 3 4 5; do
            run_sample "$batch" "$repeat" 0 1024 1024 1024 "$campaign/B_${batch}/repeat_${repeat}"
        done
    done
    python3 "$repo_dir/Script_AE/summarize_u1_p1_batch_curve.py" "$campaign" \
      --output "$campaign/curve_summary.json" >"$campaign/curve_analysis.stdout" 2>"$campaign/curve_analysis.stderr"
else
    orders=(
      "5000:6000 9000:10000 15000:16000 19000:20000"
      "9000:10000 15000:16000 19000:20000 5000:6000"
      "15000:16000 19000:20000 5000:6000 9000:10000"
      "19000:20000 5000:6000 9000:10000 15000:16000"
      "5000:6000 19000:20000 15000:16000 9000:10000"
    )
    for repeat in 1 2 3 4 5; do
        for window in ${orders[$((repeat-1))]}; do
            start="${window%%:*}"; end="${window##*:}"; run_end="$end"
            run_sample 512 "$repeat" "$start" "$end" "$run_end" 1000 \
              "$campaign/repeat_${repeat}/window_${start}_${end}"
        done
    done
    python3 "$repo_dir/Script_AE/summarize_u1_p0_control_plane.py" "$campaign" \
      --output "$campaign/slope_summary.json" >"$campaign/slope_analysis.stdout" 2>"$campaign/slope_analysis.stderr" || true
fi
find "$campaign" -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >"$campaign/SHA256SUMS"
