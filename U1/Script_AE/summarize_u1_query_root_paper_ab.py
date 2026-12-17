#!/usr/bin/env python3
"""Paired summary for the fixed-write QueryRoot Split COW paper campaign."""

import json
import math
import random
import statistics
import sys
from pathlib import Path


CYCLE_METRICS = (
    "query_qps", "query_p50_us", "query_p95_us", "query_p99_us", "mean_pages",
    "writer_us", "checkpoint_us", "noop_checkpoint_us", "reload_verify_us", "cycle_us",
)
STABLE_METRICS = (
    "rss_kb", "pss_anon_kb", "pss_file_kb", "private_dirty_kb",
    "index_logical_bytes", "index_allocated_bytes", "postings_logical_bytes",
    "postings_allocated_bytes", "root_logical_bytes", "root_allocated_bytes",
    "metadata_logical_bytes", "metadata_allocated_bytes", "bkt_logical_bytes",
    "bkt_allocated_bytes", "other_logical_bytes", "other_allocated_bytes",
    "head_count", "route_count", "physical_base_count", "delta_routes", "delta_records", "delta_bytes",
)


def finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else math.nan
    except (TypeError, ValueError):
        return math.nan


def bootstrap_median(values, seed=20260802):
    values = [value for value in values if math.isfinite(value)]
    if not values:
        return [math.nan, math.nan]
    rng = random.Random(seed)
    samples = [statistics.median(rng.choices(values, k=len(values))) for _ in range(10000)]
    samples.sort()
    return [samples[249], samples[9749]]


def describe(values):
    values = [value for value in values if math.isfinite(value)]
    if not values:
        return {"n": 0}
    return {
        "n": len(values), "median": statistics.median(values), "min": min(values), "max": max(values),
        "bootstrap_median_95ci": bootstrap_median(values),
    }


def load_summary(path):
    return json.loads((path / "summary.json").read_text(encoding="utf-8"))


def main():
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <campaign-directory>", file=sys.stderr)
        return 2
    root = Path(sys.argv[1]).resolve()
    pairs = []
    for repeat_dir in sorted(root.glob("repeat_*")):
        off_path, on_path = repeat_dir / "split_off", repeat_dir / "split_on"
        if not (off_path / "summary.json").exists() or not (on_path / "summary.json").exists():
            continue
        off, on = load_summary(off_path), load_summary(on_path)
        record = {"repeat": repeat_dir.name, "classification": [off["classification"], on["classification"]]}
        for metric in CYCLE_METRICS:
            control = finite(off["cycle_metrics"][metric].get("median"))
            treatment = finite(on["cycle_metrics"][metric].get("median"))
            record[metric] = {"split_off": control, "split_on": treatment,
                              "paired_percent": (treatment / control - 1.0) * 100.0 if control else math.nan}
        for metric in STABLE_METRICS:
            control_item = off["stable_resource_metrics"][metric]
            treatment_item = on["stable_resource_metrics"][metric]
            control, treatment = finite(control_item.get("last")), finite(treatment_item.get("last"))
            record[metric] = {
                "split_off_last": control, "split_on_last": treatment,
                "paired_delta": treatment - control,
                "split_off_growth": finite(control_item.get("last_minus_first")),
                "split_on_growth": finite(treatment_item.get("last_minus_first")),
                "split_off_per_insert": finite(control_item.get("slope_per_insert")),
                "split_on_per_insert": finite(treatment_item.get("slope_per_insert")),
            }
        for metric in ("read_bytes", "write_bytes"):
            control = finite(off["resource_metrics"][metric].get("last_minus_first"))
            treatment = finite(on["resource_metrics"][metric].get("last_minus_first"))
            record[f"process_{metric}"] = {"split_off": control, "split_on": treatment,
                                              "paired_percent": (treatment / control - 1.0) * 100.0 if control else math.nan}
        pairs.append(record)

    valid_pairs = [pair for pair in pairs if pair["classification"] == ["valid", "valid"]]
    aggregate = {}
    for metric in CYCLE_METRICS:
        aggregate[metric] = describe([pair[metric]["paired_percent"] for pair in valid_pairs])
    for metric in STABLE_METRICS:
        aggregate[f"{metric}_last_delta"] = describe([pair[metric]["paired_delta"] for pair in valid_pairs])
        aggregate[f"{metric}_growth_delta"] = describe([
            pair[metric]["split_on_growth"] - pair[metric]["split_off_growth"] for pair in valid_pairs
        ])
    for metric in ("process_read_bytes", "process_write_bytes"):
        aggregate[metric] = describe([pair[metric]["paired_percent"] for pair in valid_pairs])

    summary = {"schema": "u1-query-root-paper-ab-summary-v1", "pair_count": len(pairs),
               "valid_pair_count": len(valid_pairs), "pairs": pairs, "aggregate": aggregate}
    (root / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    lines = ["# QueryRoot Fixed-Write Paper A/B", "", f"- Complete pairs: {len(pairs)}",
             f"- Valid pairs: {len(valid_pairs)}", "", "## Paired Performance", "",
             "| Metric | Median split-on delta | Bootstrap median 95% CI | Min | Max |",
             "|---|---:|---:|---:|---:|"]
    for metric in CYCLE_METRICS:
        item = aggregate[metric]
        ci = item.get("bootstrap_median_95ci", [math.nan, math.nan])
        lines.append(f"| {metric} | {item.get('median', math.nan):.4g}% | [{ci[0]:.4g}%, {ci[1]:.4g}%] | "
                     f"{item.get('min', math.nan):.4g}% | {item.get('max', math.nan):.4g}% |")
    lines.extend(["", "## Stable Resource Delta", "",
                  "Positive values mean split-on is larger at the final post-reload state.", "",
                  "| Metric | Median final delta | Median growth delta |", "|---|---:|---:|"])
    for metric in STABLE_METRICS:
        last = aggregate[f"{metric}_last_delta"].get("median", math.nan)
        growth = aggregate[f"{metric}_growth_delta"].get("median", math.nan)
        lines.append(f"| {metric} | {last:.6g} | {growth:.6g} |")
    lines.extend(["", "## Process I/O", "", "| Metric | Median split-on delta |", "|---|---:|"])
    for metric in ("process_read_bytes", "process_write_bytes"):
        lines.append(f"| {metric} | {aggregate[metric].get('median', math.nan):.4g}% |")
    (root / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 0 if pairs and len(valid_pairs) == len(pairs) else 1


if __name__ == "__main__":
    raise SystemExit(main())
