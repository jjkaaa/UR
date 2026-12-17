#!/usr/bin/env bash
set -euo pipefail

# Launch a Section 41 job through the user systemd manager so it is not tied
# to an interactive shell or the benchmark caller's watchdog.
repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
test_bin="$repo_dir/Release/SPTAGTest"
job="${1:-}"

if [[ ! -x "$test_bin" ]]; then
    echo "Missing executable: $test_bin" >&2
    exit 1
fi

common_env=(
    "U1_STAGE1_INSERTS=${U1_STAGE1_INSERTS:-5000}"
    "U1_STAGE1_DELETES=${U1_STAGE1_DELETES:-1000}"
    "U1_STAGE1_QUERY_THREADS=${U1_STAGE1_QUERY_THREADS:-2}"
    "U1_STAGE1_UPDATE_BATCH=${U1_STAGE1_UPDATE_BATCH:-64}"
    U1_STAGE1_PHASE_SECONDS=2
    U1_STAGE1_HOT_ROUTE=0
)

if [[ -n "${U1_STAGE1_RECALL_DIAG_BUDGET:-}" ]]; then
    common_env+=("U1_STAGE1_RECALL_DIAG_BUDGET=$U1_STAGE1_RECALL_DIAG_BUDGET")
fi

case "$job" in
    u0)
        rounds="${2:-5}"
        test_case="SPFreshTest/U1Stage1ConcurrentGate"
        job_env=("${common_env[@]}" "U1_STAGE1_ROUNDS=$rounds" U1_STAGE1_INCLUDE_U0=1 U1_STAGE1_VARIANTS=none)
        ;;
    u1a)
        rounds="${2:-5}"
        test_case="SPFreshTest/U1Stage1ConcurrentGate"
        job_env=("${common_env[@]}" "U1_STAGE1_ROUNDS=$rounds" U1_STAGE1_INCLUDE_U0=0 U1_STAGE1_UPDATE_THREADS=1 U1_STAGE1_VARIANTS=U1a)
        ;;
    u1b-4k)
        rounds="${2:-5}"
        test_case="SPFreshTest/U1Stage1ConcurrentGate"
        job_env=("${common_env[@]}" "U1_STAGE1_ROUNDS=$rounds" U1_STAGE1_INCLUDE_U0=0 U1_STAGE1_UPDATE_THREADS=1 U1_STAGE1_VARIANTS=U1b U1_STAGE1_THRESHOLDS=4096)
        ;;
    u1c-sweep)
        search_budget="${2:?Usage: $0 u1c-sweep <search-budget>}"
        test_case="SPFreshTest/U1Stage1GlobalRebuildReference"
        job_env=("${common_env[@]}" U1_STAGE1_ROUNDS=1 U1_STAGE1_U1C_POSTING_PAGES=64 "U1_STAGE1_U1C_SEARCH_INTERNAL=$search_budget" "U1_STAGE1_U1C_SEARCH_PAGES=$search_budget")
        ;;
    u1c)
        search_budget="${2:?Usage: $0 u1c <selected-search-budget> [rounds]}"
        rounds="${3:-5}"
        test_case="SPFreshTest/U1Stage1GlobalRebuildReference"
        job_env=("${common_env[@]}" "U1_STAGE1_ROUNDS=$rounds" U1_STAGE1_U1C_POSTING_PAGES=64 "U1_STAGE1_U1C_SEARCH_INTERNAL=$search_budget" "U1_STAGE1_U1C_SEARCH_PAGES=$search_budget")
        ;;
    h1-arithmetic)
        test_case="SPFreshTest/H1ArithmeticPreRegistration"
        job_env=("H1_ARITHMETIC_INSERTS=${H1_ARITHMETIC_INSERTS:-5000}" "H1_ARITHMETIC_DELETES=${H1_ARITHMETIC_DELETES:-1000}" "H1_ARITHMETIC_SEARCH_INTERNAL=${H1_ARITHMETIC_SEARCH_INTERNAL:-64}" "H1_ARITHMETIC_SEARCH_PAGES=${H1_ARITHMETIC_SEARCH_PAGES:-64}" "H1_ARITHMETIC_RECALL_TOLERANCE=${H1_ARITHMETIC_RECALL_TOLERANCE:-0.01}" "H1_ARITHMETIC_MIN_RECOVERABLE_PAGES=${H1_ARITHMETIC_MIN_RECOVERABLE_PAGES:-9}")
        ;;
    *)
        echo "Usage: $0 {u0 [rounds]|u1a [rounds]|u1b-4k [rounds]|u1c-sweep <search-budget>|u1c <search-budget> [rounds]|h1-arithmetic}" >&2
        exit 2
        ;;
esac

unit="spann-u1-${job//[^a-zA-Z0-9]/-}-$(date +%Y%m%d%H%M%S)"
raw_dir="raw/$unit"
systemd-run --user --unit="$unit" --collect \
    --working-directory="$repo_dir" \
    --property=TimeoutStartSec=infinity \
    --property=RuntimeMaxSec=infinity \
    --property=StandardOutput=journal \
    --property=StandardError=journal \
    /usr/bin/env "U1_STAGE1_RAW_DIR=$raw_dir" /bin/bash -c '"$@"; test_status=$?; if [[ -d "$U1_STAGE1_RAW_DIR" ]]; then find "$U1_STAGE1_RAW_DIR" -type f -name "*.jsonl.zst" -exec sha256sum {} +; fi; sha256sum perftest_vector.bin perftest_query.bin perftest_addvector.bin; exit "$test_status"' \
    bash /usr/bin/env "${job_env[@]}" "U1_STAGE1_RAW_DIR=$raw_dir" "$test_bin" --run_test="$test_case" --log_level=message

echo "Started $unit.service"
echo "Monitor: systemctl --user status $unit.service"
echo "Results: journalctl --user -u $unit.service --no-pager"
