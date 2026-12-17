#!/usr/bin/env bash
set -euo pipefail

# Verification-only guard. This script never deletes data. The only supported
# deletion caller is clean_scratch.sh, which requires this script's zero exit
# status and explicit cleanup_authorized=true result.
repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
allowlist="$repo_dir/Script_AE/test_scratch_cleanup_allowlist.tsv"
protected_paths="$repo_dir/Script_AE/test_scratch_protected_paths.txt"

reject() {
    echo "cleanup_refused=$1${2:+ $2}" >&2
    exit 1
}

lookup_test_scratch() {
    local basename="$1"
    awk -F'|' -v name="$basename" '$0 !~ /^#/ && $1 == name { print; found=1 } END { if (!found) exit 1 }' "$allowlist"
}

resolve_test_scratch() {
    local supplied="$1"
    [[ ! "$supplied" =~ (^|/)\.\.(/|$) ]] || reject path_traversal "target=$supplied"
    local candidate="$supplied"
    [[ "$candidate" == /* ]] || candidate="$repo_dir/$candidate"
    [[ ! -L "$candidate" ]] || reject symlink_target "target=$candidate"
    [[ -d "$candidate" ]] || reject missing_test_scratch "target=$candidate"
    candidate="$(realpath -e -- "$candidate")"

    local protected
    while IFS= read -r protected; do
        [[ -n "$protected" && "$protected" != \#* ]] || continue
        protected="$(realpath -e -- "$protected")"
        if [[ "$candidate" == "$protected" || "$candidate" == "$protected/"* || "$protected" == "$candidate/"* ]]; then
            reject protected_path_overlap "target=$candidate protected=$protected"
        fi
    done <"$protected_paths"

    [[ "$(dirname "$candidate")" == "$repo_dir" ]] || reject test_scratch_outside_repo_root "target=$candidate"
    lookup_test_scratch "$(basename "$candidate")" >/dev/null || reject test_scratch_not_allowlisted "target=$candidate"
    printf '%s\n' "$candidate"
}

verify_test_scratch() {
    [[ "$#" -eq 1 ]] || {
        echo "Usage: $0 --test-scratch TARGET" >&2
        exit 2
    }
    [[ -f "$allowlist" && -f "$protected_paths" ]] || reject missing_test_scratch_policy
    local target entry basename expected_bytes evidence marker bound_target summary oracle manifest actual_bytes
    target="$(resolve_test_scratch "$1")"
    basename="$(basename "$target")"
    entry="$(lookup_test_scratch "$basename")"
    IFS='|' read -r _ expected_bytes evidence marker bound_target summary oracle manifest <<<"$entry"
    actual_bytes="$(du -B1 -s "$target" | awk '{print $1}')"
    [[ "$actual_bytes" == "$expected_bytes" ]] || reject test_scratch_size_mismatch "target=$target expected=$expected_bytes actual=$actual_bytes"

    # Legacy gate-9 entries omit the strict absolute binding and evidence fields.
    # New entries must bind all evidence to the one canonical path in the policy.
    if [[ -n "${bound_target:-}" ]]; then
        [[ "$target" == "$bound_target" ]] || reject test_scratch_absolute_path_mismatch "target=$target expected=$bound_target"
        [[ "$bound_target" == "$repo_dir/"* ]] || reject test_scratch_policy_path_outside_repo "target=$bound_target"
        [[ -n "${summary:-}" && -n "${oracle:-}" && -n "${manifest:-}" ]] || reject incomplete_test_scratch_evidence_binding "target=$target"
    else
        summary="raw/u1_gate5_route_cap_fix_20260906/report.md"
        oracle="raw/u1_gate5_route_cap_fix_20260906/batch4.log"
        manifest="raw/u1_gate5_route_cap_fix_20260906/SHA256SUMS"
    fi

    evidence="$repo_dir/$evidence"
    summary="$repo_dir/$summary"
    oracle="$repo_dir/$oracle"
    manifest="$repo_dir/$manifest"
    [[ -f "$summary" && -f "$oracle" && -f "$evidence" && -f "$manifest" ]] || reject missing_test_scratch_evidence "target=$target"
    rg -q '^(状态：\*\*PASS\*\*|最终状态：\*\*PASS)' "$summary" || reject test_scratch_summary_not_pass "summary=$summary"
    rg -q 'Test case "SPFreshTest/QueryRootCoordinatorDurableDecisionCrashRecovery" has passed' "$oracle" || reject test_scratch_oracle_not_pass "oracle=$oracle"
    rg -q '88 assertions out of 88 passed' "$oracle" || reject test_scratch_oracle_not_88 "oracle=$oracle"
    rg -Fq "$marker" "$evidence" || reject test_scratch_test_marker_missing "evidence=$evidence"
    rg -Fq "$target" "$evidence" || reject test_scratch_path_binding_missing "target=$target evidence=$evidence"

    local verification expected verified
    verification="$(mktemp)"
    trap 'rm -f "$verification"' RETURN
    (cd "$repo_dir" && sha256sum -c "$manifest") >"$verification" || {
        cat "$verification"
        reject sha256_verification_failed "manifest=$manifest"
    }
    expected="$(wc -l <"$manifest")"
    verified="$(rg -c ': OK$' "$verification")"
    [[ "$verified" == "$expected" ]] || reject incomplete_sha_verification "expected=$expected verified=$verified"

    echo "cleanup_authorized=true"
    echo "profile=test-scratch"
    echo "target=$target"
    echo "target_bytes=$actual_bytes"
    echo "summary_evidence=$summary"
    echo "reopen_oracle_evidence=$oracle"
    echo "test_evidence=$evidence"
    echo "sha_manifest=$manifest"
    echo "sha_verified_files=$verified"
    echo "protected_path_overlap=false"
}

if [[ "${1:-}" == --test-scratch ]]; then
    shift
    verify_test_scratch "$@"
    exit 0
fi

campaign="${1:-}"
[[ "$#" -eq 1 ]] || {
    echo "Usage: $0 CAMPAIGN_DIRECTORY" >&2
    exit 2
}
[[ -n "$campaign" && -d "$campaign" ]] || {
    echo "Usage: $0 CAMPAIGN_DIRECTORY" >&2
    exit 2
}
[[ -d "$campaign/baseline_index" ]] || {
    echo "cleanup_refused=missing_baseline_index" >&2
    exit 1
}
profile=""
if [[ -f "$campaign/canary_status.env" ]]; then
    status="$campaign/canary_status.env"
    [[ -f "$campaign/control_plane_summary.json" ]] || {
        echo "cleanup_refused=missing_control_plane_summary" >&2
        exit 1
    }
    rg -q '^classification=PASS$' "$status" &&
        rg -q '^reopen_exit=0$' "$status" &&
        rg -q '^analysis_exit=0$' "$status" || {
        echo "cleanup_refused=canary_or_reopen_or_analysis_not_pass" >&2
        exit 1
    }
    if rg -q '^schema=u1-p0-formal-sample-v1$' "$status"; then
        rg -q '^update_exit=0$' "$status" || {
            echo "cleanup_refused=p0_update_not_pass" >&2
            exit 1
        }
        [[ -f "$campaign/canary_reopen.stdout" && -f "$campaign/canary_reopen.stderr" ]] || {
            echo "cleanup_refused=missing_p0_reopen_evidence" >&2
            exit 1
        }
        profile="p0_formal_sample"
    elif rg -q '^schema=u1-p1-fixed-batch-sample-v1$' "$status"; then
        rg -q '^update_controlled_stop_accepted=1$' "$status" || {
            echo "cleanup_refused=p1_update_not_accepted" >&2
            exit 1
        }
        [[ -f "$campaign/reopen.stdout" && -f "$campaign/reopen.stderr" ]] || {
            echo "cleanup_refused=missing_p1_reopen_evidence" >&2
            exit 1
        }
        profile="p1_fixed_batch_sample"
    else
        echo "cleanup_refused=unsupported_canary_schema" >&2
        exit 1
    fi
elif [[ -f "$campaign/update_smoke_status.env" ]]; then
    status="$campaign/update_smoke_status.env"
    [[ -f "$campaign/summary.json" ]] || {
        echo "cleanup_refused=missing_summary" >&2
        exit 1
    }
    [[ -f "$campaign/reopen.stdout" && -f "$campaign/reopen.stderr" ]] || {
        echo "cleanup_refused=missing_reopen_evidence" >&2
        exit 1
    }
    rg -q '^reopen_exit=0$' "$status" &&
        rg -q '^classification=update_checkpoint_reopen_exact_recall_complete$' "$status" || {
        echo "cleanup_refused=oracle_or_campaign_not_complete" >&2
        exit 1
    }
    profile="scale_probe"
else
    echo "cleanup_refused=missing_supported_status" >&2
    exit 1
fi

manifest="$campaign/SHA256SUMS"
[[ -f "$manifest" ]] || manifest="$campaign/pre_cleanup.SHA256SUMS"
[[ -f "$manifest" ]] || {
    echo "cleanup_refused=missing_sha256sums" >&2
    exit 1
}
verification="$(mktemp)"
trap 'rm -f "$verification"' EXIT
(cd "$repo_dir" && sha256sum -c "$manifest") >"$verification" || {
    cat "$verification"
    echo "cleanup_refused=sha256_verification_failed" >&2
    exit 1
}
cat "$verification"
expected="$(wc -l <"$manifest")"
verified="$(rg -c ': OK$' "$verification")"
[[ "$verified" == "$expected" ]] || {
    echo "cleanup_refused=incomplete_sha_verification expected=$expected verified=$verified" >&2
    exit 1
}
echo "cleanup_authorized=true"
echo "campaign=$campaign"
echo "profile=$profile"
echo "manifest=$manifest"
echo "verified_files=$verified"
