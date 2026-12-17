#!/usr/bin/env python3
"""Summarize a QueryRoot soak campaign using only the Python standard library."""

import csv
import json
import math
import statistics
import sys
from pathlib import Path


CYCLE_METRICS = (
    "cycle_writes",
    "query_qps",
    "query_p50_us",
    "query_p95_us",
    "query_p99_us",
    "query_max_us",
    "disk_read_p95_ms",
    "disk_read_p99_ms",
    "mean_pages",
    "stable_recall",
    "stable_query_qps",
    "stable_query_p99_us",
    "writer_us",
    "split_us",
    "split_admission_wait_us",
    "split_blocked_queries",
    "checkpoint_us",
    "reader_join_us",
    "noop_checkpoint_us",
    "reload_verify_us",
    "cycle_us",
    "footprint",
    "fd",
    "threads",
)

RESOURCE_METRICS = (
    "rss_kb",
    "threads",
    "fds",
    "read_bytes",
    "write_bytes",
    "io_some_avg10",
    "io_full_avg10",
    "load1",
    "index_logical_bytes",
    "index_allocated_bytes",
    "root_generations",
    "metadata_generations",
    "bkt_generations",
)

STABLE_RESOURCE_METRICS = (
    "rss_kb",
    "pss_anon_kb",
    "pss_file_kb",
    "private_dirty_kb",
    "index_logical_bytes",
    "index_allocated_bytes",
    "postings_logical_bytes",
    "postings_allocated_bytes",
    "root_logical_bytes",
    "root_allocated_bytes",
    "metadata_logical_bytes",
    "metadata_allocated_bytes",
    "bkt_logical_bytes",
    "bkt_allocated_bytes",
    "other_logical_bytes",
    "other_allocated_bytes",
    "head_count",
    "route_count",
    "physical_base_count",
    "delta_routes",
    "delta_records",
    "delta_bytes",
)


def parse_key_values(line):
    record = {}
    for field in line.strip().split(",")[1:]:
        if "=" in field:
            key, value = field.split("=", 1)
            record[key] = value
    return record


def read_env(path):
    values = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    return values


def number(record, key):
    try:
        return float(record[key])
    except (KeyError, TypeError, ValueError):
        return math.nan


def percentile(values, fraction):
    ordered = sorted(value for value in values if math.isfinite(value))
    if not ordered:
        return math.nan
    position = (len(ordered) - 1) * fraction
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def slope(values):
    finite = [(index, value) for index, value in enumerate(values) if math.isfinite(value)]
    if len(finite) < 2:
        return math.nan
    mean_x = statistics.mean(item[0] for item in finite)
    mean_y = statistics.mean(item[1] for item in finite)
    denominator = sum((item[0] - mean_x) ** 2 for item in finite)
    if denominator == 0:
        return 0.0
    return sum((item[0] - mean_x) * (item[1] - mean_y) for item in finite) / denominator


def slope_xy(xs, ys):
    finite = [(x, y) for x, y in zip(xs, ys) if math.isfinite(x) and math.isfinite(y)]
    if len(finite) < 2:
        return math.nan
    mean_x = statistics.mean(item[0] for item in finite)
    mean_y = statistics.mean(item[1] for item in finite)
    denominator = sum((item[0] - mean_x) ** 2 for item in finite)
    if denominator == 0:
        return math.nan
    return sum((item[0] - mean_x) * (item[1] - mean_y) for item in finite) / denominator


def describe(values):
    finite = [value for value in values if math.isfinite(value)]
    if not finite:
        return {"n": 0}
    return {
        "n": len(finite),
        "median": statistics.median(finite),
        "p95": percentile(finite, 0.95),
        "min": min(finite),
        "max": max(finite),
        "first": finite[0],
        "last": finite[-1],
        "last_minus_first": finite[-1] - finite[0],
        "slope_per_sample": slope(finite),
    }


def fmt(value):
    if value is None or not math.isfinite(value):
        return "NA"
    return f"{value:.6g}"


def main():
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <campaign-directory>", file=sys.stderr)
        return 2
    campaign = Path(sys.argv[1]).resolve()
    status = read_env(campaign / "status.env")
    config = read_env(campaign / "campaign.env")

    cycles = []
    stdout_path = campaign / "stdout.log"
    if stdout_path.exists():
        for line in stdout_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("U1_QUERY_ROOT_SOAK,cycle="):
                cycles.append(parse_key_values(line))

    resources = []
    telemetry_path = campaign / "telemetry.csv"
    if telemetry_path.exists():
        with telemetry_path.open(newline="", encoding="utf-8") as source:
            resources.extend(csv.DictReader(source))

    stable_resources = []
    if stdout_path.exists():
        for line in stdout_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("U1_QUERY_ROOT_RESOURCE,cycle="):
                stable_resources.append(parse_key_values(line))

    cycle_summary = {
        metric: describe([number(record, metric) for record in cycles])
        for metric in CYCLE_METRICS
    }
    resource_summary = {
        metric: describe([number(record, metric) for record in resources])
        for metric in RESOURCE_METRICS
    }
    inserted = [number(record, "inserted") for record in stable_resources]
    stable_resource_summary = {}
    for metric in STABLE_RESOURCE_METRICS:
        values = [number(record, metric) for record in stable_resources]
        item = describe(values)
        item["slope_per_insert"] = slope_xy(inserted, values)
        stable_resource_summary[metric] = item
    query_count = sum(number(record, "queries") for record in cycles)
    write_successes = number(cycles[-1], "inserted") if cycles else math.nan
    fallback_cycles = sum(1 for record in cycles if number(record, "capacity_fallbacks") > 0)

    summary = {
        "schema": "u1-query-root-soak-summary-v1",
        "classification": status.get("classification", "missing_status"),
        "config": config,
        "status": status,
        "cycle_count": len(cycles),
        "query_count": query_count,
        "cumulative_successful_writes": write_successes,
        "capacity_fallback_cycles": fallback_cycles,
        "cycle_metrics": cycle_summary,
        "resource_metrics": resource_summary,
        "stable_resource_metrics": stable_resource_summary,
    }
    (campaign / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    lines = [
        "# QueryRoot Soak Summary",
        "",
        f"- Classification: `{summary['classification']}`",
        f"- Cycles: {len(cycles)}",
        f"- Queries: {fmt(query_count)}",
        f"- Cumulative successful writes: {fmt(write_successes)}",
        f"- Capacity-fallback cycles: {fallback_cycles}",
        "",
        "## Cycle Metrics",
        "",
        "| Metric | Median | P95 | Max | Last - first | Slope/sample |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for metric in CYCLE_METRICS:
        item = cycle_summary[metric]
        lines.append(
            f"| {metric} | {fmt(item.get('median'))} | {fmt(item.get('p95'))} | "
            f"{fmt(item.get('max'))} | {fmt(item.get('last_minus_first'))} | "
            f"{fmt(item.get('slope_per_sample'))} |"
        )
    lines.extend([
        "",
        "## Resource Metrics",
        "",
        "| Metric | Median | P95 | Max | Last - first |",
        "|---|---:|---:|---:|---:|",
    ])
    for metric in RESOURCE_METRICS:
        item = resource_summary[metric]
        lines.append(
            f"| {metric} | {fmt(item.get('median'))} | {fmt(item.get('p95'))} | "
            f"{fmt(item.get('max'))} | {fmt(item.get('last_minus_first'))} |"
        )
    lines.extend([
        "",
        "## Stable Post-Reload Resources",
        "",
        "| Metric | Median | P95 | Max | Last - first | Per inserted vector |",
        "|---|---:|---:|---:|---:|---:|",
    ])
    for metric in STABLE_RESOURCE_METRICS:
        item = stable_resource_summary[metric]
        lines.append(
            f"| {metric} | {fmt(item.get('median'))} | {fmt(item.get('p95'))} | "
            f"{fmt(item.get('max'))} | {fmt(item.get('last_minus_first'))} | "
            f"{fmt(item.get('slope_per_insert'))} |"
        )
    (campaign / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 0 if cycles and resources and stable_resources else 1


if __name__ == "__main__":
    raise SystemExit(main())
