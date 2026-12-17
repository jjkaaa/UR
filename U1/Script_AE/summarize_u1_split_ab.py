#!/usr/bin/env python3
"""Summarize independent U1 Split A/B shards without third-party packages."""

import csv
import json
import math
import random
import statistics
import sys
from collections import defaultdict
from pathlib import Path


QUERY_METRICS = (
    "recall",
    "qps",
    "p50_us",
    "p95_us",
    "p99_us",
    "mean_pages",
    "mean_route_candidates",
    "mean_scanned",
)
STATE_METRICS = (
    "append_vps",
    "append_process_write_bytes",
    "root_generation_count",
    "root_artifact_total_bytes",
    "metadata_generation_count",
    "metadata_artifact_bytes",
    "metadata_allocated_bytes",
    "bkt_generation_count",
    "bkt_artifact_bytes",
    "bkt_allocated_bytes",
    "disk_logical_bytes",
    "disk_allocated_bytes",
)


def parse_record(line):
    line = line.strip()
    if not line.startswith("U1_SPLIT_AB_"):
        return None
    parts = line.split(",")
    record = {"record_type": parts[0]}
    for part in parts[1:]:
        if "=" in part:
            key, value = part.split("=", 1)
            record[key] = value
    return record


def number(record, key):
    try:
        return float(record[key])
    except (KeyError, TypeError, ValueError):
        return math.nan


def percentile(values, fraction):
    ordered = sorted(values)
    if not ordered:
        return math.nan
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * fraction
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def bootstrap_median_ci(values, samples=10000):
    if not values:
        return [math.nan, math.nan]
    rng = random.Random(20260731)
    medians = []
    for _ in range(samples):
        medians.append(statistics.median(rng.choice(values) for _ in values))
    return [percentile(medians, 0.025), percentile(medians, 0.975)]


def describe(values):
    values = [value for value in values if math.isfinite(value)]
    if not values:
        return {"n": 0}
    median = statistics.median(values)
    return {
        "n": len(values),
        "median": median,
        "p95": percentile(values, 0.95),
        "min": min(values),
        "max": max(values),
        "iqr": percentile(values, 0.75) - percentile(values, 0.25),
        "mad": statistics.median(abs(value - median) for value in values),
        "bootstrap_median_95ci": bootstrap_median_ci(values),
    }


def mean_records(records, metrics):
    result = {}
    for metric in metrics:
        values = [number(record, metric) for record in records]
        values = [value for value in values if math.isfinite(value)]
        result[metric] = statistics.mean(values) if values else math.nan
    return result


def paired_delta(control, treatment, metric):
    before = control[metric]
    after = treatment[metric]
    if metric == "recall":
        return after - before
    return 0.0 if before == 0 else 100.0 * (after - before) / before


def read_status(path):
    status = {}
    if not path.exists():
        return status
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            status[key] = value
    return status


def format_number(value):
    if value is None or not math.isfinite(value):
        return "NA"
    return f"{value:.6g}"


def main():
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <campaign-directory>", file=sys.stderr)
        return 2
    campaign = Path(sys.argv[1]).resolve()
    campaign_config = read_status(campaign / "campaign.env")
    target_valid_repeats = int(campaign_config.get("target_valid_repeats", "10"))
    repeat_dirs = sorted(path for path in campaign.glob("repeat_*") if path.is_dir())
    raw_records = []
    statuses = {}
    invalid = []
    valid_repeat_ids = []

    for repeat_dir in repeat_dirs:
        status = read_status(repeat_dir / "status.env")
        repeat_id = status.get("repeat_id", repeat_dir.name.removeprefix("repeat_"))
        statuses[repeat_id] = status
        records = []
        stdout_path = repeat_dir / "stdout.log"
        if stdout_path.exists():
            for line in stdout_path.read_text(encoding="utf-8", errors="replace").splitlines():
                record = parse_record(line)
                if record is not None:
                    records.append(record)
                    raw_records.append(record)
        gates = [record for record in records if record["record_type"] == "U1_SPLIT_AB_GATE"]
        query_records = [record for record in records if record["record_type"] == "U1_SPLIT_AB_QUERY"]
        expected_rounds = int(status.get("rounds", "0") or 0)
        expected_queries = 4 * expected_rounds
        reasons = []
        if status.get("classification") != "valid":
            reasons.append(status.get("classification", "missing_status"))
        if len(gates) != 1 or gates[0].get("status") != "PASS":
            reasons.append("missing_pass_gate")
        if expected_queries and len(query_records) != expected_queries:
            reasons.append(f"query_records_{len(query_records)}_expected_{expected_queries}")
        if reasons:
            invalid.append({"repeat_id": repeat_id, "reasons": reasons})
        else:
            valid_repeat_ids.append(repeat_id)

    records_csv = campaign / "records.csv"
    fieldnames = sorted({key for record in raw_records for key in record})
    if fieldnames:
        with records_csv.open("w", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(output, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(raw_records)

    query_by_repeat = defaultdict(lambda: defaultdict(list))
    state_by_repeat = defaultdict(dict)
    split_by_repeat = {}
    for record in raw_records:
        repeat_id = record.get("repeat_id")
        if repeat_id not in valid_repeat_ids:
            continue
        if record["record_type"] == "U1_SPLIT_AB_QUERY":
            query_by_repeat[repeat_id][(record.get("workload"), record.get("variant"))].append(record)
        elif record["record_type"] == "U1_SPLIT_AB_STATE":
            state_by_repeat[repeat_id][record.get("variant")] = record
        elif record["record_type"] == "U1_SPLIT_AB_SPLIT":
            split_by_repeat[repeat_id] = record

    query_summary = defaultdict(dict)
    paired_summary = defaultdict(dict)
    for workload in ("random", "split_head"):
        run_means = {"control": [], "treatment": []}
        paired = defaultdict(list)
        for repeat_id in valid_repeat_ids:
            control = mean_records(query_by_repeat[repeat_id][(workload, "control")], QUERY_METRICS)
            treatment = mean_records(query_by_repeat[repeat_id][(workload, "treatment")], QUERY_METRICS)
            if not all(math.isfinite(control[key]) and math.isfinite(treatment[key]) for key in QUERY_METRICS):
                invalid.append({"repeat_id": repeat_id, "reasons": [f"incomplete_{workload}_metrics"]})
                continue
            run_means["control"].append(control)
            run_means["treatment"].append(treatment)
            for metric in QUERY_METRICS:
                paired[metric].append(paired_delta(control, treatment, metric))
        for variant in ("control", "treatment"):
            for metric in QUERY_METRICS:
                query_summary[workload][f"{variant}.{metric}"] = describe(
                    [run[metric] for run in run_means[variant]])
        for metric in QUERY_METRICS:
            paired_summary[workload][metric] = describe(paired[metric])

    state_summary = defaultdict(dict)
    state_paired_summary = {}
    for variant in ("control", "treatment"):
        for metric in STATE_METRICS:
            state_summary[variant][metric] = describe([
                number(state_by_repeat[repeat_id].get(variant, {}), metric)
                for repeat_id in valid_repeat_ids
            ])
    for metric in STATE_METRICS:
        values = []
        for repeat_id in valid_repeat_ids:
            control = number(state_by_repeat[repeat_id].get("control", {}), metric)
            treatment = number(state_by_repeat[repeat_id].get("treatment", {}), metric)
            if math.isfinite(control) and math.isfinite(treatment):
                values.append(treatment - control if metric.endswith("bytes") or metric.endswith("count")
                              else (0.0 if control == 0 else 100.0 * (treatment - control) / control))
        state_paired_summary[metric] = describe(values)

    split_metrics = (
        "duration_us",
        "process_write_bytes",
        "disk_logical_bytes_before",
        "disk_logical_bytes_after",
        "disk_allocated_bytes_before",
        "disk_allocated_bytes_after",
    )
    split_summary = {
        metric: describe([number(split_by_repeat.get(repeat_id, {}), metric) for repeat_id in valid_repeat_ids])
        for metric in split_metrics
    }
    split_summary["disk_logical_growth_bytes"] = describe([
        number(split_by_repeat.get(repeat_id, {}), "disk_logical_bytes_after") -
        number(split_by_repeat.get(repeat_id, {}), "disk_logical_bytes_before")
        for repeat_id in valid_repeat_ids
    ])
    split_summary["disk_allocated_growth_bytes"] = describe([
        number(split_by_repeat.get(repeat_id, {}), "disk_allocated_bytes_after") -
        number(split_by_repeat.get(repeat_id, {}), "disk_allocated_bytes_before")
        for repeat_id in valid_repeat_ids
    ])

    summary = {
        "schema": "u1-split-ab-summary-v1",
        "campaign": str(campaign),
        "repeat_directories": len(repeat_dirs),
        "target_valid_repeats": target_valid_repeats,
        "valid_repeats": valid_repeat_ids,
        "invalid_repeats": invalid,
        "valid_sample_target_met": len(valid_repeat_ids) >= target_valid_repeats,
        "correctness_gate_pass": len(invalid) == 0 and len(valid_repeat_ids) >= target_valid_repeats,
        "query_by_workload_variant": query_summary,
        "paired_treatment_delta": paired_summary,
        "state_by_variant": state_summary,
        "paired_state_delta": state_paired_summary,
        "split_cost": split_summary,
        "paired_delta_units": {metric: ("absolute" if metric == "recall" else "percent")
                               for metric in QUERY_METRICS},
        "dispersion": "IQR and median absolute deviation across independent repeat means",
        "bootstrap": "10000 deterministic resamples of independent-repeat medians, seed 20260731",
    }
    (campaign / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")

    lines = [
        "# U1 Split A/B Summary",
        "",
        f"Valid independent repeats: {len(valid_repeat_ids)} / {len(repeat_dirs)} "
        f"(target: {target_valid_repeats})",
        "",
        f"Formal correctness gate: {'PASS' if not invalid and len(valid_repeat_ids) >= target_valid_repeats else 'FAIL'}",
        "",
        "The metric tables are conditional on valid repeats. If the correctness gate fails, they are descriptive and cannot justify enabling Split.",
        "",
        "Paired deltas use the mean of measured rounds within each repeat. Recall is an absolute delta; other query metrics are percent deltas.",
        "",
        "| Workload | Metric | Paired median | P95 | IQR | Bootstrap median 95% CI |",
        "|---|---|---:|---:|---:|---:|",
    ]
    for workload in ("random", "split_head"):
        for metric in QUERY_METRICS:
            stats = paired_summary[workload][metric]
            ci = stats.get("bootstrap_median_95ci", [math.nan, math.nan])
            lines.append(
                f"| {workload} | {metric} | {format_number(stats.get('median'))} | "
                f"{format_number(stats.get('p95'))} | {format_number(stats.get('iqr'))} | "
                f"[{format_number(ci[0])}, {format_number(ci[1])}] |"
            )
    lines.extend([
        "",
        "| Split cost | Median | P95 | IQR |",
        "|---|---:|---:|---:|",
    ])
    for metric, stats in split_summary.items():
        lines.append(f"| {metric} | {format_number(stats.get('median'))} | "
                     f"{format_number(stats.get('p95'))} | {format_number(stats.get('iqr'))} |")
    if invalid:
        lines.extend(["", "## Invalid repeats", ""])
        for item in invalid:
            lines.append(f"- {item['repeat_id']}: {', '.join(item['reasons'])}")
    (campaign / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    print(f"U1_SPLIT_AB_SUMMARY,campaign={campaign},valid={len(valid_repeat_ids)},invalid={len(invalid)}")
    return 0 if len(invalid) == 0 and len(valid_repeat_ids) >= target_valid_repeats else 1


if __name__ == "__main__":
    sys.exit(main())
