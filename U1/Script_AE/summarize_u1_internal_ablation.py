#!/usr/bin/env python3
"""Summarize paired delta-only, stop-the-world, and QueryRoot COW shards."""

import json
import math
import random
import statistics
import sys
from pathlib import Path


VARIANTS = ("delta_only", "stop_the_world", "queryroot_cow")
CYCLE_METRICS = (
    "query_qps", "query_p50_us", "query_p95_us", "query_p99_us", "query_max_us", "mean_pages",
    "stable_recall", "stable_query_qps", "stable_query_p99_us",
    "writer_us", "split_us", "split_admission_wait_us", "split_blocked_queries",
    "checkpoint_us", "reload_verify_us", "cycle_us",
)
RESOURCE_METRICS = (
    "index_logical_bytes", "index_allocated_bytes", "postings_logical_bytes",
    "postings_allocated_bytes", "root_logical_bytes", "metadata_logical_bytes",
    "bkt_logical_bytes", "head_count", "route_count", "physical_base_count",
    "delta_routes", "delta_records", "delta_bytes",
)
COMPARISONS = (
    ("stop_the_world_vs_delta_only", "delta_only", "stop_the_world"),
    ("queryroot_cow_vs_delta_only", "delta_only", "queryroot_cow"),
    ("queryroot_cow_vs_stop_the_world", "stop_the_world", "queryroot_cow"),
)
ABSOLUTE_CYCLE_METRICS = {
    "stable_recall", "split_us", "split_admission_wait_us", "split_blocked_queries"
}


def finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else math.nan
    except (TypeError, ValueError):
        return math.nan


def percentile(values, fraction):
    values = sorted(value for value in values if math.isfinite(value))
    if not values:
        return math.nan
    position = (len(values) - 1) * fraction
    lower, upper = math.floor(position), math.ceil(position)
    if lower == upper:
        return values[lower]
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


def describe(values):
    values = [value for value in values if math.isfinite(value)]
    if not values:
        return {"n": 0}
    rng = random.Random(20260831)
    medians = sorted(statistics.median(rng.choices(values, k=len(values))) for _ in range(10000))
    return {
        "n": len(values),
        "median": statistics.median(values),
        "min": min(values),
        "max": max(values),
        "bootstrap_median_95ci": [medians[249], medians[9749]],
    }


def metric(summary, section, name):
    return finite(summary.get(section, {}).get(name, {}).get("median"))


def read_summary(path):
    return json.loads((path / "summary.json").read_text(encoding="utf-8"))


def percent_delta(before, after):
    return math.nan if not math.isfinite(before) or before == 0 else (after / before - 1.0) * 100.0


def main():
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <campaign-directory>", file=sys.stderr)
        return 2
    root = Path(sys.argv[1]).resolve()
    repeats = []
    invalid = []
    for repeat_dir in sorted(root.glob("repeat_*")):
        if not repeat_dir.is_dir():
            continue
        missing = [variant for variant in VARIANTS if not (repeat_dir / variant / "summary.json").exists()]
        if missing:
            invalid.append({"repeat": repeat_dir.name, "reasons": ["missing:" + ",".join(missing)]})
            continue
        summaries = {variant: read_summary(repeat_dir / variant) for variant in VARIANTS}
        reasons = [f"{variant}:{summaries[variant].get('classification')}" for variant in VARIANTS
                   if summaries[variant].get("classification") != "valid"]
        for variant in VARIANTS:
            configured = summaries[variant].get("config", {}).get("ablation_mode")
            if configured != variant:
                reasons.append(f"{variant}:mode={configured}")
        delta_split = metric(summaries["delta_only"], "cycle_metrics", "split_us")
        stw_split = metric(summaries["stop_the_world"], "cycle_metrics", "split_us")
        cow_split = metric(summaries["queryroot_cow"], "cycle_metrics", "split_us")
        stw_blocked = metric(summaries["stop_the_world"], "cycle_metrics", "split_blocked_queries")
        cow_wait = metric(summaries["queryroot_cow"], "cycle_metrics", "split_admission_wait_us")
        heads = {variant: metric(summaries[variant], "stable_resource_metrics", "head_count")
                 for variant in VARIANTS}
        writes = {variant: finite(summaries[variant].get("cumulative_successful_writes"))
                  for variant in VARIANTS}
        recalls = {variant: metric(summaries[variant], "cycle_metrics", "stable_recall")
                   for variant in VARIANTS}
        if delta_split != 0 or not stw_split > 0 or not cow_split > 0:
            reasons.append("split_execution_contract")
        if not stw_blocked > 0 or cow_wait != 0:
            reasons.append("concurrency_contract")
        if not heads["stop_the_world"] > heads["delta_only"] or not heads["queryroot_cow"] > heads["delta_only"]:
            reasons.append("durable_split_head_contract")
        if len(set(writes.values())) != 1:
            reasons.append("unequal_successful_writes")
        if not all(math.isfinite(value) for value in recalls.values()) or \
                max(recalls.values()) - min(recalls.values()) > 0.01:
            reasons.append("recall_operating_point_mismatch")
        if reasons:
            invalid.append({"repeat": repeat_dir.name, "reasons": reasons})
            continue
        repeats.append({"repeat": repeat_dir.name, "summaries": summaries})

    variants = {variant: {} for variant in VARIANTS}
    comparisons = {name: {} for name, _, _ in COMPARISONS}
    for name in CYCLE_METRICS:
        for variant in VARIANTS:
            variants[variant][name] = describe([
                metric(repeat["summaries"][variant], "cycle_metrics", name) for repeat in repeats
            ])
        for comparison, before, after in COMPARISONS:
            comparisons[comparison][name] = describe([
                (metric(repeat["summaries"][after], "cycle_metrics", name) -
                 metric(repeat["summaries"][before], "cycle_metrics", name))
                if name in ABSOLUTE_CYCLE_METRICS else
                percent_delta(metric(repeat["summaries"][before], "cycle_metrics", name),
                              metric(repeat["summaries"][after], "cycle_metrics", name))
                for repeat in repeats
            ])
    for name in RESOURCE_METRICS:
        for variant in VARIANTS:
            variants[variant][name] = describe([
                metric(repeat["summaries"][variant], "stable_resource_metrics", name) for repeat in repeats
            ])
        for comparison, before, after in COMPARISONS:
            comparisons[comparison][name] = describe([
                metric(repeat["summaries"][after], "stable_resource_metrics", name) -
                metric(repeat["summaries"][before], "stable_resource_metrics", name)
                for repeat in repeats
            ])

    result = {
        "schema": "u1-internal-ablation-summary-v1",
        "valid_repeat_count": len(repeats),
        "invalid_repeats": invalid,
        "correctness_gate_pass": bool(repeats) and not invalid,
        "variant_metrics": variants,
        "paired_comparisons": comparisons,
        "cycle_comparison_units": {
            name: ("absolute" if name in ABSOLUTE_CYCLE_METRICS else "percent")
            for name in CYCLE_METRICS
        },
        "resource_comparison_unit": "absolute",
    }
    (root / "summary.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    lines = [
        "# U1 Internal Ablation", "", f"- Valid repeats: {len(repeats)}",
        f"- Correctness gate: `{'PASS' if result['correctness_gate_pass'] else 'FAIL'}`", "",
        "## Paired Cycle Deltas", "",
        "| Comparison | Metric | Median | Bootstrap median 95% CI |",
        "|---|---|---:|---:|",
    ]
    for comparison, _, _ in COMPARISONS:
        for name in CYCLE_METRICS:
            item = comparisons[comparison][name]
            ci = item.get("bootstrap_median_95ci", [math.nan, math.nan])
            unit = "" if name in ABSOLUTE_CYCLE_METRICS else "%"
            lines.append(f"| {comparison} | {name} | {item.get('median', math.nan):.6g}{unit} | "
                         f"[{ci[0]:.6g}{unit}, {ci[1]:.6g}{unit}] |")
    if invalid:
        lines.extend(["", "## Invalid Repeats", ""])
        lines.extend(f"- `{item['repeat']}`: {', '.join(item['reasons'])}" for item in invalid)
    (root / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 0 if result["correctness_gate_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
