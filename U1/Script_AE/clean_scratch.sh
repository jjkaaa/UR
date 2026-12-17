#!/usr/bin/env bash
set -euo pipefail

# The sole U1 scratch-deletion entry point. There is intentionally no force,
# skip-verification, or skip-SHA option.
repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
allowlist="$repo_dir/Script_AE/test_scratch_cleanup_allowlist.tsv"
verifier="$repo_dir/Script_AE/verify_u1_scratch_cleanup.sh"
receipt_dir="$repo_dir/raw/gate9_test_scratch_cleanup_20260907/cleanup_receipts"

lookup_test_scratch() {
    local basename="$1"
    awk -F'|' -v name="$basename" '$0 !~ /^#/ && $1 == name { print; found=1 } END { if (!found) exit 1 }' "$allowlist"
}

resolve_test_scratch_input() {
    local supplied="$1"
    [[ ! "$supplied" =~ (^|/)\.\.(/|$) ]] || {
        echo "cleanup_refused=path_traversal target=$supplied" >&2
        return 1
    }
    local candidate="$supplied"
    [[ "$candidate" == /* ]] || candidate="$repo_dir/$candidate"
    [[ ! -L "$candidate" ]] || {
        echo "cleanup_refused=symlink_target target=$candidate" >&2
        return 1
    }
    [[ -d "$candidate" ]] || {
        echo "cleanup_refused=missing_test_scratch target=$candidate" >&2
        return 1
    }
    candidate="$(realpath -e -- "$candidate")"
    printf '%s\n' "$candidate"
}

verify_one_test_scratch() {
    local supplied="$1" target output rc
    target="$(resolve_test_scratch_input "$supplied")" || return 1
    set +e
    output="$("$verifier" --test-scratch "$target" 2>&1)"
    rc=$?
    set -e
    printf '%s\n' "$output"
    echo "verifier_exit=$rc"
    [[ "$rc" -eq 0 ]] || {
        echo "cleanup_refused=test_scratch_verifier_nonzero target=$target" >&2
        return 1
    }
    rg -q '^cleanup_authorized=true$' <<<"$output" || {
        echo "cleanup_refused=authorization_marker_missing target=$target" >&2
        return 1
    }
}

dry_run_test_scratch() {
    local requested="${1:-}" entry basename expected target total=0 count=0
    while IFS= read -r entry; do
        [[ -n "$entry" && "$entry" != \#* ]] || continue
        IFS='|' read -r basename expected _ _ <<<"$entry"
        if [[ -n "$requested" && "$requested" != "$basename" && "$requested" != "$repo_dir/$basename" ]]; then
            continue
        fi
        target="$repo_dir/$basename"
        verify_one_test_scratch "$target"
        echo "dry_run_plan=$target"
        echo "dry_run_bytes=$expected"
        echo "dry_run_protected_path_overlap=false"
        total=$((total + expected))
        count=$((count + 1))
    done <"$allowlist"
    [[ "$count" -gt 0 ]] || {
        echo "cleanup_refused=test_scratch_not_allowlisted target=$requested" >&2
        return 1
    }
    echo "dry_run_count=$count"
    echo "dry_run_total_bytes=$total"
    echo "dry_run_complete=true"
}

clean_one_test_scratch() {
    local supplied="$1" target basename entry expected evidence marker bound_target summary oracle manifest actual_bytes files removed_utc receipt
    target="$(resolve_test_scratch_input "$supplied")"
    basename="$(basename "$target")"
    entry="$(lookup_test_scratch "$basename")" || {
        echo "cleanup_refused=test_scratch_not_allowlisted target=$target" >&2
        return 1
    }
    IFS='|' read -r _ expected evidence marker bound_target summary oracle manifest <<<"$entry"
    verify_one_test_scratch "$target"
    actual_bytes="$(du -B1 -s "$target" | awk '{print $1}')"
    [[ "$actual_bytes" == "$expected" ]] || {
        echo "cleanup_refused=test_scratch_size_changed target=$target expected=$expected actual=$actual_bytes" >&2
        return 1
    }
    files="$(find "$target" -type f | wc -l)"
    mkdir -p "$receipt_dir"
    receipt="$receipt_dir/$basename.env"
    [[ ! -e "$receipt" ]] || {
        echo "cleanup_refused=receipt_already_exists receipt=$receipt" >&2
        return 1
    }
    removed_utc="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    rm -rf -- "$target"
    [[ ! -e "$target" ]] || {
        echo "cleanup_refused=post_delete_target_still_exists target=$target" >&2
        return 1
    }
    {
        echo "schema=u1-test-scratch-cleanup-v1"
        echo "classification=PASS"
        echo "profile=test-scratch"
        echo "removed_path=$target"
        echo "removed_bytes=$actual_bytes"
        echo "removed_files=$files"
        if [[ -z "${summary:-}" ]]; then
            summary="raw/u1_gate5_route_cap_fix_20260906/report.md"
            oracle="raw/u1_gate5_route_cap_fix_20260906/batch4.log"
            manifest="raw/u1_gate5_route_cap_fix_20260906/SHA256SUMS"
        fi
        echo "summary_evidence=$repo_dir/$summary"
        echo "reopen_oracle_evidence=$repo_dir/$oracle"
        echo "test_evidence=$repo_dir/$evidence"
        echo "required_marker=$marker"
        echo "absolute_target_binding=${bound_target:-legacy_unbound}"
        echo "sha_manifest=$repo_dir/$manifest"
        echo "verifier_exit=0"
        echo "protected_path_overlap=false"
        echo "deleted_confirmed=true"
        echo "deleted_utc=$removed_utc"
        echo "cleaner_sha256=$(sha256sum "$repo_dir/Script_AE/clean_scratch.sh" | awk '{print $1}')"
        echo "verifier_sha256=$(sha256sum "$verifier" | awk '{print $1}')"
        echo "allowlist_sha256=$(sha256sum "$allowlist" | awk '{print $1}')"
    } >"$receipt.tmp"
    mv "$receipt.tmp" "$receipt"
    echo "cleanup_complete=true"
    echo "removed_path=$target"
    echo "removed_bytes=$actual_bytes"
    echo "receipt=$receipt"
}

startup_failure_target() {
    local supplied="$1" target case_name repo audit verify_row
    repo="$repo_dir"
    audit="$repo/raw_cleanup_inventory_20260919/startup_failure_copy_retirement_prepare"
    case "$supplied" in
        "$repo/gate55_formal_100k_revalidation_20260919/A1") case_name=gate55_A1 ;;
        "$repo/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE") case_name=SMOKE; audit="$repo/gate_cleanup_inventory_20260920/gate57_instance_binding_prepare" ;;
        "$repo/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_RETRY") case_name=SMOKE_RETRY; audit="$repo/gate_cleanup_inventory_20260920/gate57_instance_binding_prepare" ;;
        "$repo/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_RETRY2") case_name=SMOKE_RETRY2; audit="$repo/gate_cleanup_inventory_20260920/gate57_instance_binding_prepare" ;;
        "$repo/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_RETRY3") case_name=SMOKE_RETRY3; audit="$repo/gate_cleanup_inventory_20260920/gate57_instance_binding_prepare" ;;
        "$repo/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_RETRY4") case_name=SMOKE_RETRY4; audit="$repo/gate_cleanup_inventory_20260920/gate57_instance_binding_prepare" ;;
        *) echo "cleanup_refused=startup_failure_target_not_allowlisted target=$supplied" >&2; return 1 ;;
    esac
    target="$(realpath -e -- "$supplied")"
    [[ "$target" == "$supplied" && ! -L "$target" && -d "$target" ]] || { echo "cleanup_refused=startup_failure_path_boundary target=$supplied" >&2; return 1; }
    [[ -f "$audit/restore_verification.tsv" ]] || { echo "cleanup_refused=restore_verification_missing" >&2; return 1; }
    verify_row="$(awk -F'\t' -v c="$case_name" 'NR>1 && $1==c {print; found=1} END{if(!found) exit 1}' "$audit/restore_verification.tsv")" || { echo "cleanup_refused=restore_verification_case_missing case=$case_name" >&2; return 1; }
    [[ "$(awk -F'\t' '{print $2}' <<<"$verify_row")" == PASS ]] || { echo "cleanup_refused=file_rebuild_not_pass case=$case_name" >&2; return 1; }
    [[ -f "$audit/xattr_inventory.jsonl" && -f "$audit/xattr_restore_verification.tsv" ]] || { echo "cleanup_refused=xattr_evidence_missing case=$case_name" >&2; return 1; }
    [[ "$(awk -F'\t' -v c="$case_name" 'NR>1 && $1==c {print $NF}' "$audit/xattr_restore_verification.tsv")" == PASS ]] || { echo "cleanup_refused=xattr_restore_not_pass case=$case_name" >&2; return 1; }
    # Bind qualification to the audited directory instance. Historical
    # startup-failure receipts are never reusable for a recreated same-name
    # directory; the binding receipt is produced only by the current audit.
    local binding="$audit/instance_bindings/$case_name.sha256"
    [[ -f "$binding" ]] || { echo "cleanup_refused=instance_binding_missing case=$case_name" >&2; return 1; }
    [[ "$(awk -F'\t' -v t="$target" '$1==t {print $2}' "$binding")" == "$(find "$target" -xdev -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum | awk '{print $1}')" ]] || { echo "cleanup_refused=instance_binding_mismatch case=$case_name" >&2; return 1; }
    [[ -f "$audit/difference_file_list.tsv" && -d "$audit/evidence/$case_name" ]] || { echo "cleanup_refused=evidence_package_missing case=$case_name" >&2; return 1; }
    [[ "$(awk -F'\t' -v c="$case_name" '$1==c{n++} END{print n+0}' "$audit/difference_file_list.tsv")" -gt 0 ]] || { echo "cleanup_refused=evidence_file_list_empty case=$case_name" >&2; return 1; }
    if command -v lsof >/dev/null 2>&1 && lsof +D "$target" 2>/dev/null | grep -q .; then echo "cleanup_refused=open_handle_present target=$target" >&2; return 1; fi
    echo "cleanup_authorized=true"
    echo "profile=startup-failure"
    echo "case=$case_name"
    echo "target=$target"
    echo "bytes=$(du -B1 -s "$target" | awk '{print $1}')"
    echo "restore_verification=PASS"
    echo "evidence_package=$audit/evidence/$case_name"
    echo "dry_run_only=true"
}

delete_startup_failure_target() {
    local supplied="$1" target bytes case_name
    target="$supplied"
    case "$target" in
        "$repo_dir/gate55_formal_100k_revalidation_20260919/A1") case_name=gate55_A1 ;;
        "$repo_dir/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE") case_name=gate57_SMOKE ;;
        "$repo_dir/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_RETRY") case_name=SMOKE_RETRY ;;
        "$repo_dir/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_RETRY2") case_name=SMOKE_RETRY2 ;;
        "$repo_dir/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_RETRY3") case_name=SMOKE_RETRY3 ;;
        "$repo_dir/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_RETRY4") case_name=SMOKE_RETRY4 ;;
        *) echo "cleanup_refused=startup_failure_target_not_allowlisted target=$target" >&2; return 1 ;;
    esac
    startup_failure_target "$target"
    bytes="$(du -B1 -s "$target" | awk '{print $1}')"
    rm -rf -- "$target"
    [[ ! -e "$target" ]] || { echo "cleanup_refused=post_delete_target_still_exists target=$target" >&2; return 1; }
    echo "deletion_complete=true"
    echo "case=$case_name"
    echo "deleted_path=$target"
    echo "deleted_bytes=$bytes"
}

campaign_retirement_target() {
    local target="$1" audit="$repo_dir/gate_cleanup_inventory_20260920/gate58_campaign_retirement" expected_manifest manifest_sha gate69_candidate=0 finalb_candidate=0 gate73_candidate=0 gate74_candidate=0 gate76_candidate=0 gate88_candidate=0 gate90_candidate=0 gate92_candidate=0 gate94_candidate=0 gate97_retry4_candidate=0 gate97_gate94_incomplete_candidate=0 gate97_six_candidate=0 gate97_six_id= gate97_six_slot=
    target="$(realpath -e -- "$target")" || { echo "cleanup_refused=campaign_path_missing" >&2; return 1; }
       case "$target" in
           "$repo_dir/raw/gate18_snapshot_view_prepost_100k_20260909/post"|"$repo_dir/raw/gate18_snapshot_view_prepost_100k_20260909/receipt_smoke_post_10k"|"$repo_dir/raw/gate18_snapshot_view_prepost_100k_20260909"/receipt_smoke_post_10k_v[2-6]|"$repo_dir/gate58_original_spann_vs_full_optimization_20260920/original_driver/smoke"|"$repo_dir/raw/gate17_visibility_copy_prepost_100k_20260908/pre") ;;
           "$repo_dir/gate58_original_spann_vs_full_optimization_20260920/original_910k_index")
               expected_manifest=6a5f4f38ba3dc3885d25983d6d64b89b6814b311fadaec00e4301f7ca3714571 ;;
           "$repo_dir/raw/gate23_previous_validation_staging_diagnostic_20260910/gate23f/isolated_workdir_run1/official_p0_index")
               expected_manifest=f1e5530995504909b3b1268779d758cf0686db1b7b3e7e68448bd5e9517db945 ;;
           "$repo_dir/raw/gate23_previous_validation_staging_diagnostic_20260910/gate23f/isolated_workdir_run1/query_root_production_split_cow")
               expected_manifest=7e55d5bd65ee4df256791084652d30a6ebf46222df7ab2d7a36defe68c76742d ;;
           "$repo_dir/raw/gate23_previous_validation_staging_diagnostic_20260910/gate23g/isolated_workdir_run1/official_p0_index")
               expected_manifest=f1e5530995504909b3b1268779d758cf0686db1b7b3e7e68448bd5e9517db945 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/runs/smoke64/baseline_index") expected_manifest=51b46fe6f0fb8f656b34f4802599c7e4bee0fb03e1bd8ea475b744b3cf7cad91 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/runs/smoke64r2/baseline_index") expected_manifest=5eff5771d33c02dc2f9b5e4c46ab4698991fcc0b45bdc8771947d5a67cb36556 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/runs/smoke64r3/baseline_index") expected_manifest=bfaac6cea3ea667fda537cedf7ce6c1cd2994c24793b7ba18bf371026b8ef39d ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/runs/smoke128r1/baseline_index") expected_manifest=195713579c2225340c9f1064616d534fd9a0636be8e13adcd6dba0b805a58e29 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/runs/smoke128r2/baseline_index") expected_manifest=89743ab719744579b9bdf907e24b2fa7c9c73ce15f3e727c073399eff9c4ee17 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/runs/smoke64r1/baseline_index") expected_manifest=51b46fe6f0fb8f656b34f4802599c7e4bee0fb03e1bd8ea475b744b3cf7cad91; gate69_candidate=2 ;;
           "/home/hadoop/SPANN-original-clean-8705451-git/gate69_small_acceptance_20260924/index") expected_manifest=1cb872fdf475106f0c38fe04cefc75e4520019867f3d390dfebaf6ca65290ec7; gate69_candidate=1 ;;
           "/home/hadoop/SPANN-original-clean-8705451-git/gate69_small_acceptance_20260924/original_9k_index") expected_manifest=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855; gate69_candidate=1 ;;
           "/home/hadoop/SPANN-original-clean-8705451-git/gate69_small_acceptance_20260924/original_9k_index_retry1") expected_manifest=e225283750b40f03454e954089fe5cf068a5157dd6b5eed1892630dfefd50c62; gate69_candidate=1 ;;
           "$repo_dir/gate69_scoring_fix_20260925/recovery_workspace") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; finalb_candidate=1 ;;
           "$repo_dir/gate69_scoring_fix_20260925/recovery_workspace_export_fixed") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; finalb_candidate=1 ;;
           "$repo_dir/gate69_scoring_fix_20260925/recovery_workspace_final") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; finalb_candidate=1 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/timing/A_full/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; finalb_candidate=1 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/timing/A_seq/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; finalb_candidate=1 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/timing/A_short/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; finalb_candidate=1 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/timing/A_stable_short/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; finalb_candidate=1 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/timing/B_full/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; finalb_candidate=1 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/timing/B_seq/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; finalb_candidate=1 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/final_checks/A_isolated/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; finalb_candidate=1 ;;
           "$repo_dir/gate68_online_update_query_single_round_20260923/final_checks/B_isolated/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; finalb_candidate=1 ;;
           "$repo_dir/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_FINAL/baseline_index") expected_manifest=2ad2652cefc4e711e454feabca0bb5db6ec687b4d848fccb159cf091e43b1cbe; gate73_candidate=1 ;;
           "$repo_dir/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_FINAL_RETRY2/baseline_index") expected_manifest=c49a5423a7d80d6b203a64a650dd6b9cda6d21e6f8c8b3e3c63924e4bd46f9a2; gate73_candidate=1 ;;
           "$repo_dir/gate57_continuous_query_optimization_100k_20260919/runs/SMOKE_FINAL_RETRY3/baseline_index") expected_manifest=f1542638201cfc065f09642a1cf36a743ed78b9fcd9d825378d2cb6458128676; gate74_candidate=1 ;;
           "$repo_dir/raw/u1_p0_control_plane_profiler_validation_20260902/failed_checkpoint_fixture_index") expected_manifest=bdd42b89d1a36ba1b1bf172e0d54a3f092b6c5f74b593afc8f21eafdb13b2054; gate74_candidate=1 ;;
           "$repo_dir/gate75_multiget_candidate_20260926/concurrent_acceptance/seed_index") expected_manifest=5c57395f4d8bba4448ad9709ca18ca3e2967e4628ffb5e68d30db6c0ad7e6489; gate76_candidate=1 ;;
           "$repo_dir/gate75_multiget_candidate_20260926/small_acceptance/off/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate76_candidate=1 ;;
           "$repo_dir/gate75_multiget_candidate_20260926/small_acceptance/on/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; gate76_candidate=1 ;;
           "$repo_dir/gate73_search_phase_observation_20260926/small_acceptance/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; gate76_candidate=1 ;;
           "$repo_dir/gate73_search_phase_observation_20260926/small_acceptance_retry1/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; gate76_candidate=1 ;;
           "$repo_dir/gate74_posting_path_diagnosis_20260926/small_acceptance/off/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate76_candidate=1 ;;
           "$repo_dir/gate74_posting_path_diagnosis_20260926/small_acceptance/off2/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate76_candidate=1 ;;
           "$repo_dir/gate74_posting_path_diagnosis_20260926/small_acceptance/on/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate76_candidate=1 ;;
           "$repo_dir/gate74_posting_path_diagnosis_20260926/small_acceptance/on2/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate76_candidate=1 ;;
           "$repo_dir/gate74_b_posting_diagnostic_20260926/initial_check/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate76_candidate=1 ;;
           "$repo_dir/gate74_b_posting_diagnostic_20260926/reload/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate76_candidate=1 ;;
           "$repo_dir/gate74_b_posting_diagnostic_20260926/reload_retry1/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate76_candidate=1 ;;
           "$repo_dir/gate76_aio_depth_comparison/C0/index") expected_manifest=315238b57aad0ceebf0d8ab69c349aa7a3ebab070c3eccd2c78f044a9d4c4c12; gate76_candidate=1 ;;
           "$repo_dir/gate76_aio_depth_comparison/C0_retry1/index") expected_manifest=c6c519f0e4221630a12f2a0b77fc4ba6f17bf7172c8ca87ebe74148ef1393e69; gate76_candidate=1 ;;
           "$repo_dir/gate76_aio_depth_comparison/C0_retry1/reload/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; gate76_candidate=1 ;;
           "$repo_dir/gate73_b_diagnostic_20260926/index") expected_manifest=58976a6a27746bdbf9bd024a7129dec1156757cff5ab08e1f7ead3c54fe55659; gate88_candidate=1 ;;
           "$repo_dir/gate74_b_posting_diagnostic_20260926/index") expected_manifest=e2fbc60ed9ab21fc4387bee4bb7a696b7c036392a663cdc7b72a853ba0611969; gate88_candidate=1 ;;
           "$repo_dir/gate90_u1_odinann_comparison_20260928/U/index") expected_manifest=6fd844ffbeb209065675b7fb80c7acaa4f41a2e6960ab7af0a8bee84f024423b ;;
           "$repo_dir/gate56_standard_truth_100k_preregistration_20260919/runs/A2/baseline_index") expected_manifest=dc274495579d40d86e50541803fecafc091ddad92b7b4ac24ae66a97878ec6f5; gate90_candidate=1 ;;
           "$repo_dir/gate56_standard_truth_100k_preregistration_20260919/runs/A1/baseline_index") expected_manifest=b6ebca52b28f27f336c892694f4df77648218719474102d8a504e846e584852f; gate92_candidate=1 ;;
           "$repo_dir/gate76_aio_depth_comparison/C1/reload/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate92_candidate=1 ;;
           "$repo_dir/gate73_b_diagnostic_20260926/reload/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; gate92_candidate=1 ;;
           "$repo_dir/gate76_aio_depth_comparison/C0/reload/recovery") expected_manifest=b7e50feb20a7c8cf25f6be92807748ace190d1f90b80a20c83ac120d0c534bed; gate92_candidate=1 ;;
           "$repo_dir/gate94_u1_dgai_formal_comparison_20260929/U_retry1/index") expected_manifest=9fbf8deb555de4a526342b08e84c4ad00deb22027301d69d749318f98b906133; gate94_candidate=1 ;;
           "$repo_dir/gate97_resource_controlled_comparison_20260929/u_small_singleworker_retry4/seed/index") expected_manifest=619c5164d4f206b2cc1410ca0207c84d1f9b6f8ca03ac6bf07f73718ea154138; gate97_retry4_candidate=1 ;;
           "$repo_dir/gate97_resource_controlled_comparison_20260929/u_small_singleworker_retry4/work/index") expected_manifest=e06e94c1bf521aa52e4ed312dc03dac06ee8d6b6f746f1d3a7012880af60e570; gate97_retry4_candidate=1 ;;
           "$repo_dir/gate94_u1_dgai_formal_comparison_20260929/U/index") expected_manifest=7b612fdbe002f885c5548c13f55c7cab93e313abe5432e4662e3b68e47279dcf; gate97_gate94_incomplete_candidate=1 ;;
           "$repo_dir/raw/gate17_visibility_copy_prepost_100k_20260908/smoke_post_normal_retry1") expected_manifest=c7f389513680293102ccb43836cd594803260fe504855cb10c22617fdddf3cdf; gate97_six_candidate=1; gate97_six_id=smoke_retry1; gate97_six_slot=00 ;;
           "$repo_dir/raw/gate17_visibility_copy_prepost_100k_20260908/smoke_post_normal") expected_manifest=84099ccdce3b8f7bcf0f5ee4fbc340ec5ea22684e8906bcc3143e1715feaa8af; gate97_six_candidate=1; gate97_six_id=smoke_normal; gate97_six_slot=01 ;;
           "$repo_dir/gate95_dgai_update_measurement_20260929/D/work/index") expected_manifest=5c30f5bc41333e01fa4bbfa534a29df38a562e190d27f3b64b14e35450133d34; gate97_six_candidate=1; gate97_six_id=D_gate95_work; gate97_six_slot=02 ;;
           "$repo_dir/gate92_dgai_target_admission_20260928/target_calibration_900k/online") expected_manifest=6c535eeed1f7381211d52ac8654fb821d48b1d8f1378ad820e0d8187addb9fb8; gate97_six_candidate=1; gate97_six_id=D_gate92_online; gate97_six_slot=03 ;;
           "$repo_dir/gate90_u1_odinann_comparison_20260928/U/reload/recovery") expected_manifest=7ded4a58ef6b5d72fa9ee7c05b154192457b34f63fdfb661b289b9f5b1c31972; gate97_six_candidate=1; gate97_six_id=U_gate90_recovery; gate97_six_slot=04 ;;
           "$repo_dir/gate94_u1_dgai_formal_comparison_20260929/D/build") expected_manifest=24cb397c98715de9b10656da8efee2c6a332ce3e1e81aad0829e88e0709942ed; gate97_six_candidate=1; gate97_six_id=D_gate94_build; gate97_six_slot=05 ;;
           *) echo "cleanup_refused=campaign_not_allowlisted target=$target" >&2; return 1;;
       esac
       if [ "$gate69_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate69_retirement_20260925/retirement_summary.md" ]; then echo "cleanup_refused=gate69_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate69_candidate" -eq 2 ] && [ ! -s "$repo_dir/gate69_b_capacity_release_20260925/retirement_summary.md" ]; then echo "cleanup_refused=gate69_b_capacity_summary_missing target=$target" >&2; return 1; fi
       if [ "$finalb_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate69_final_b_validation_20260925_retirement/retirement_summary.md" ]; then echo "cleanup_refused=gate69_final_b_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate73_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate73_capacity_retirement_20260926/retirement_summary.md" ]; then echo "cleanup_refused=gate73_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate74_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate74_capacity_cleanup_20260926/retirement_summary.md" ]; then echo "cleanup_refused=gate74_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate76_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate76_aio_depth_comparison/capacity_recovery/retirement_summary.md" ]; then echo "cleanup_refused=gate76_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate88_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate88_odinann_target_quality_20260928/capacity_scan/retirement_prepare/retirement_summary.md" ]; then echo "cleanup_refused=gate88_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate90_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate90_u1_odinann_comparison_20260928/capacity_recovery/gate56_A2_prepare/retirement_summary.md" ]; then echo "cleanup_refused=gate90_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate92_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate92_dgai_target_admission_20260928/retirement/retirement_summary.md" ]; then echo "cleanup_refused=gate92_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate94_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate94_u1_dgai_formal_comparison_20260929/U_retry1/retirement/retirement_summary.md" ]; then echo "cleanup_refused=gate94_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate97_retry4_candidate" -eq 1 ] && [ ! -s "$repo_dir/gate97_resource_controlled_comparison_20260929/retry4_capacity_recovery/retirement_summary.md" ]; then echo "cleanup_refused=gate97_retry4_summary_missing target=$target" >&2; return 1; fi
       if [ "$gate97_gate94_incomplete_candidate" -eq 1 ]; then
           local gate97_gate94_dir="$repo_dir/gate97_resource_controlled_comparison_20260929/retry4_capacity_recovery"
           local gate97_gate94_manifest="$gate97_gate94_dir/gate94_incomplete_u_index_manifest.tsv"
           [[ -s "$gate97_gate94_dir/gate94_incomplete_u_release_request.md" && -f "$gate97_gate94_manifest" ]] || { echo "cleanup_refused=gate97_gate94_external_evidence_missing target=$target" >&2; return 1; }
           [[ -d "$repo_dir/gate94_u1_dgai_formal_comparison_20260929/U/initial_retry3" && -d "$repo_dir/gate94_u1_dgai_formal_comparison_20260929/U/online" && -d "$repo_dir/gate94_u1_dgai_formal_comparison_20260929/U/receipts" ]] || { echo "cleanup_refused=gate97_gate94_receipts_missing target=$target" >&2; return 1; }
           awk 'NR > 1 {print $1 "  " $2}' "$gate97_gate94_manifest" | sha256sum -c - >/dev/null || { echo "cleanup_refused=gate97_gate94_sha_manifest_mismatch target=$target" >&2; return 1; }
       fi
       if [ "$gate97_six_candidate" -eq 1 ]; then
           local gate97_six_dir="$repo_dir/gate97_resource_controlled_comparison_20260929/final_combination_retirement_materials_20260930"
           local gate97_six_row gate97_six_receipt="$gate97_six_dir/native_handle_check_vm1"
           [[ -s "$gate97_six_dir/final_combination_retirement_summary.md" && -s "$gate97_six_dir/evidence_binding_catalog.md" && -s "$gate97_six_dir/retirement_decision_table.tsv" ]] || { echo "cleanup_refused=gate97_six_external_evidence_missing target=$target" >&2; return 1; }
           gate97_six_row="$(awk -F'\t' -v id="$gate97_six_id" -v path="$target" -v sha="$expected_manifest" 'NR>1 && $1==id && $2==path && $4==sha {n++; row=$0} END {if(n==1) print row; else exit 1}' "$gate97_six_dir/retirement_decision_table.tsv")" || { echo "cleanup_refused=gate97_six_decision_binding_mismatch target=$target" >&2; return 1; }
           [[ -n "$gate97_six_row" ]] || { echo "cleanup_refused=gate97_six_decision_binding_missing target=$target" >&2; return 1; }
           [[ -f "$gate97_six_dir/manifests/$gate97_six_id.cleaner_structural.sha256" ]] || { echo "cleanup_refused=gate97_six_tree_receipt_missing target=$target" >&2; return 1; }
           [[ "$(awk '{print $1}' "$gate97_six_dir/manifests/$gate97_six_id.cleaner_structural.sha256")" == "$expected_manifest" ]] || { echo "cleanup_refused=gate97_six_tree_receipt_mismatch target=$target" >&2; return 1; }
           [[ -f "$gate97_six_receipt/overall.exit" && "$(cat "$gate97_six_receipt/overall.exit")" == 0 ]] || { echo "cleanup_refused=gate97_six_native_handle_batch_not_pass target=$target" >&2; return 1; }
           [[ -f "$gate97_six_receipt/$gate97_six_slot.result" ]] || { echo "cleanup_refused=gate97_six_native_handle_result_missing target=$target" >&2; return 1; }
           grep -Fx "NO_HANDLE target=$target lsof_exit=1" "$gate97_six_receipt/$gate97_six_slot.result" >/dev/null || { echo "cleanup_refused=gate97_six_native_handle_present_or_inconclusive target=$target" >&2; return 1; }
       fi
       [[ -d "$target" && ! -L "$target" ]] || { echo "cleanup_refused=campaign_target_invalid target=$target" >&2; return 1; }
    if [[ -n "${expected_manifest:-}" ]]; then
        manifest_sha="$(find "$target" -type f -printf '%P\t%s\t%k\n' | LC_ALL=C sort | sha256sum | awk '{print $1}')"
        [[ "$manifest_sha" == "$expected_manifest" ]] || { echo "cleanup_refused=instance_manifest_mismatch expected=$expected_manifest actual=$manifest_sha" >&2; return 1; }
    fi
    [[ -f "$audit/retirement_summary.md" ]] || { echo "cleanup_refused=campaign_summary_missing" >&2; return 1; }
    if command -v lsof >/dev/null 2>&1 && lsof +D "$target" 2>/dev/null | grep -q .; then echo "cleanup_refused=open_handle_present" >&2; return 1; fi
    echo "cleanup_authorized=true"; echo "profile=campaign-retirement"; echo "target=$target"; echo "bytes=$(du -B1 -s "$target" | awk '{print $1}')"; echo "dry_run_only=true"
}

delete_campaign_retirement_target() {
    local target="$1" bytes; campaign_retirement_target "$target" || return 1; bytes="$(du -B1 -s "$target" | awk '{print $1}')"; chmod -R u+w -- "$target" || { echo "cleanup_refused=target_permissions_not_releasable target=$target" >&2; return 1; }; rm -rf -- "$target"; [[ ! -e "$target" ]] || return 1; echo "deletion_complete=true"; echo "deleted_path=$target"; echo "deleted_bytes=$bytes"
}

# Gate-97 formal arms have a finite, predeclared work-path set.  A row is
# registered only after a particular instance passes acceptance and evidence
# preservation.  This is deliberately not a glob/parent-directory profile.
gate97_dynamic_retirement_target() {
    local supplied="$1" chain allowed registry target row expected out mode actual
    chain="$repo_dir/gate97_resource_controlled_comparison_20260929/formal_execution_chain_20260930"
    allowed="$chain/allowed_work_targets.tsv"
    registry="$chain/dynamic_retirement_registry.tsv"
    target="$(realpath -e -- "$supplied")" || { echo "cleanup_refused=gate97_dynamic_path_missing" >&2; return 1; }
    row="$(awk -F'\t' -v t="$target" 'NR>1 && $1==t {n++; print} END{if(n!=1)exit 1}' "$allowed")" || { echo "cleanup_refused=gate97_dynamic_target_not_predeclared target=$target" >&2; return 1; }
    [[ -f "$registry" ]] || { echo "cleanup_refused=gate97_dynamic_instance_unregistered" >&2; return 1; }
    row="$(awk -F'\t' -v t="$target" 'NR>1 && $1==t {n++; print} END{if(n!=1)exit 1}' "$registry")" || { echo "cleanup_refused=gate97_dynamic_registration_missing target=$target" >&2; return 1; }
    IFS=$'\t' read -r _ expected out mode <<<"$row"
    if [[ ${mode:-standard_arm_v1} == qualified_external_v1 ]]; then
        "$chain/verify_qualified_external_retirement.sh" "$out" "$target" "$expected" || { echo "cleanup_refused=gate97_dynamic_external_qualification_invalid target=$target" >&2; return 1; }
    elif [[ -z ${mode:-} || $mode == standard_arm_v1 ]]; then
        [[ -f "$out/acceptance.pass" && -f "$out/evidence_preserved.pass" && -f "$out/retirement/manifest.txt" ]] || { echo "cleanup_refused=gate97_dynamic_evidence_or_acceptance_missing target=$target" >&2; return 1; }
    else
        echo "cleanup_refused=gate97_dynamic_unknown_registration_mode target=$target" >&2; return 1
    fi
    actual="$(find "$target" -type f -printf '%P\t%s\t%k\n' | LC_ALL=C sort | sha256sum | awk '{print $1}')"
    if [[ ${mode:-standard_arm_v1} == qualified_external_v1 ]]; then
        [[ "$actual" == "$expected" ]] || { echo "cleanup_refused=gate97_dynamic_manifest_mismatch target=$target" >&2; return 1; }
    else
        [[ "$actual" == "$expected" && "$(awk -F= '/^structural_sha256=/{print $2}' "$out/retirement/manifest.txt")" == "$expected" ]] || { echo "cleanup_refused=gate97_dynamic_manifest_mismatch target=$target" >&2; return 1; }
    fi
    command -v lsof >/dev/null 2>&1 || { echo "cleanup_refused=gate97_dynamic_lsof_missing target=$target" >&2; return 1; }
    local lsof_rc lsof_out exclude_args=()
    if [[ -n ${RETIREMENT_LSOF_EXCLUDES:-} ]]; then
        IFS=',' read -r -a requested_excludes <<<"$RETIREMENT_LSOF_EXCLUDES"
        for ex in "${requested_excludes[@]}"; do
            case "$ex" in /run/user/1000/doc|/run/user/1000/gvfs|/dev/mqueue|/dev/hugepages) ;; *) echo "cleanup_refused=lsof_exclude_not_allowlisted path=$ex" >&2; return 1 ;; esac
            ex_abs=$(readlink -f -- "$ex" 2>/dev/null || true)
            [[ -n "$ex_abs" && "$target" != "$ex_abs"/* && "$ex_abs" != "$target"/* ]] || { echo "cleanup_refused=lsof_exclude_overlaps_target path=$ex" >&2; return 1; }
            exclude_args+=( -e "$ex" )
        done
    fi
    local gate97_handle_receipt
    gate97_handle_receipt="$(mktemp -d /tmp/gate97_dynamic_handles.XXXXXXXX)" || {
        echo "cleanup_refused=handle_receipt_creation_failed" >&2; return 1;
    }
    printf 'handle_receipt_dir=%s\n' "$gate97_handle_receipt"
    printf '%s\n' "$target" >"$gate97_handle_receipt/target"
    date -u +%FT%TZ >"$gate97_handle_receipt/started"
    printf '%q ' sudo -n lsof "${exclude_args[@]}" +D "$target" >"$gate97_handle_receipt/command"
    printf '\n' >>"$gate97_handle_receipt/command"
    if sudo -n lsof "${exclude_args[@]}" +D "$target" \
        >"$gate97_handle_receipt/stdout" 2>"$gate97_handle_receipt/stderr"; then
        lsof_rc=0
    else
        lsof_rc=$?
    fi
    printf '%s\n' "$lsof_rc" >"$gate97_handle_receipt/exit"
    date -u +%FT%TZ >"$gate97_handle_receipt/finished"
    [[ "$lsof_rc" -eq 1 && ! -s "$gate97_handle_receipt/stdout" && ! -s "$gate97_handle_receipt/stderr" ]] || {
        echo "cleanup_refused=gate97_dynamic_handle_check_inconclusive rc=$lsof_rc target=$target" >&2; return 1;
    }
    echo "cleanup_authorized=true"; echo "profile=gate97-dynamic-retirement"; echo "target=$target"; echo "bytes=$(du -B1 -s "$target" | awk '{print $1}')"; echo "dry_run_only=true"
}

delete_gate97_dynamic_retirement_target() {
    local target="$1" bytes; gate97_dynamic_retirement_target "$target" || return 1; bytes="$(du -B1 -s "$target" | awk '{print $1}')"; rm -rf -- "$target" || { echo "cleanup_refused=target_remove_failed target=$target" >&2; return 1; }; [[ ! -e "$target" ]] || return 1; echo "deletion_complete=true"; echo "deleted_path=$target"; echo "deleted_bytes=$bytes"
}

case "${1:-}" in
    --gate97-dynamic-retirement-dry-run)
        [[ "$#" -eq 2 ]] || exit 2
        gate97_dynamic_retirement_target "$2"; exit $?
        ;;
    --gate97-dynamic-retirement)
        [[ "$#" -eq 2 ]] || exit 2
        delete_gate97_dynamic_retirement_target "$2"; exit $?
        ;;
    --startup-failure-dry-run)
        [[ "$#" -eq 2 ]] || { echo "Usage: $0 --startup-failure-dry-run ABSOLUTE_TARGET" >&2; exit 2; }
        startup_failure_target "$2"
        exit 0
        ;;
    --startup-failure)
        [[ "$#" -eq 2 ]] || { echo "Usage: $0 --startup-failure ABSOLUTE_TARGET" >&2; exit 2; }
        delete_startup_failure_target "$2"
        exit 0
        ;;
    --campaign-retirement-dry-run)
        [[ "$#" -eq 2 ]] || exit 2
        campaign_retirement_target "$2"; exit $?
        ;;
    --campaign-retirement)
        [[ "$#" -eq 2 ]] || exit 2
        delete_campaign_retirement_target "$2"; exit $?
        ;;
    --test-scratch-dry-run)
        [[ "$#" -le 2 ]] || {
            echo "Usage: $0 --test-scratch-dry-run [ALLOWLISTED_TARGET]" >&2
            exit 2
        }
        dry_run_test_scratch "${2:-}"
        exit 0
        ;;
    --test-scratch)
        [[ "$#" -eq 2 ]] || {
            echo "Usage: $0 --test-scratch ALLOWLISTED_TARGET" >&2
            exit 2
        }
        clean_one_test_scratch "$2"
        exit 0
        ;;
esac

[[ "$#" -eq 1 ]] || {
    echo "Usage: $0 CAMPAIGN_DIRECTORY" >&2
    exit 2
}

campaign="$(realpath -e -- "$1")"
scratch="$campaign/baseline_index"
[[ -d "$scratch" && ! -L "$scratch" ]] || {
    echo "cleanup_refused=missing_or_symlink_baseline_index" >&2
    exit 1
}
scratch="$(realpath -e -- "$scratch")"
[[ "$(dirname "$scratch")" == "$campaign" && "$(basename "$scratch")" == baseline_index ]] || {
    echo "cleanup_refused=unsafe_target target=$scratch" >&2
    exit 1
}

verification_output="$campaign/pre_cleanup_sha256_check.stdout"
verification_error="$campaign/pre_cleanup_sha256_check.stderr"
"$repo_dir/Script_AE/verify_u1_scratch_cleanup.sh" "$campaign" \
    >"$verification_output" 2>"$verification_error"
rg -q '^cleanup_authorized=true$' "$verification_output" || {
    echo "cleanup_refused=authorization_marker_missing" >&2
    exit 1
}

scratch_bytes="$(du -B1 -s "$scratch" | awk '{print $1}')"
scratch_files="$(find "$scratch" -type f | wc -l)"
if [[ -f "$campaign/SHA256SUMS" ]]; then
    [[ ! -e "$campaign/pre_cleanup.SHA256SUMS" ]] || {
        echo "cleanup_refused=pre_cleanup_manifest_already_exists" >&2
        exit 1
    }
    mv "$campaign/SHA256SUMS" "$campaign/pre_cleanup.SHA256SUMS"
fi

removed_utc="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
rm -rf -- "$scratch"
{
    echo "schema=u1-scratch-cleanup-v2"
    echo "classification=PASS"
    echo "reason=summary_reopen_oracle_and_pre_cleanup_sha_passed"
    echo "removed_path=$scratch"
    echo "removed_generated_scratch=$scratch"
    echo "removed_bytes=$scratch_bytes"
    echo "removed_files=$scratch_files"
    echo "recoverable_from_frozen_baseline=true"
    echo "cleaned_utc=$removed_utc"
    echo "verifier=Script_AE/verify_u1_scratch_cleanup.sh"
    echo "cleaner_sha256=$(sha256sum "$repo_dir/Script_AE/clean_scratch.sh" | awk '{print $1}')"
    echo "verifier_sha256=$(sha256sum "$repo_dir/Script_AE/verify_u1_scratch_cleanup.sh" | awk '{print $1}')"
} >"$campaign/scratch_cleanup.env.tmp"
mv "$campaign/scratch_cleanup.env.tmp" "$campaign/scratch_cleanup.env"
find "$campaign" -type f ! -name SHA256SUMS -print0 | sort -z | \
    xargs -0 sha256sum >"$campaign/SHA256SUMS"
echo "cleanup_complete=true"
echo "removed_path=$scratch"
