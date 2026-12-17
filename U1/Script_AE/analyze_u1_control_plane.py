#!/usr/bin/env python3
"""Validate and summarize opt-in U1 control-plane telemetry."""

import argparse
import csv
import json
import statistics
from pathlib import Path


REQUIRED = {
    "sequence", "kind", "success", "batch_id", "root_version", "tasks", "updates", "records",
    "touched_routes", "queue_wait_us", "total_us", "profiler_setup_us", "block_delta_us", "root_dispatch_us", "root_commit_us", "ack_us", "durable_latency_us",
    "visibility_copy_us", "metadata_copy_us", "populate_us", "route_export_us", "codec_hash_us",
    "validation_us", "artifact_write_us", "journal_write_us", "file_fsync_us", "directory_fsync_us",
    "manifest_barrier_us", "publish_ack_us", "checkpoint_us", "reclaim_us", "artifact_bytes",
    "artifact_files", "journal_bytes", "journal_records", "file_fsync_calls", "directory_fsync_calls",
}


def percentile(values, fraction):
    if not values:
        return 0.0
    ordered = sorted(values)
    position = fraction * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("telemetry", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--expected-updates", type=int)
    parser.add_argument("--window-start", type=int, default=0)
    parser.add_argument("--window-end", type=int)
    parser.add_argument("--minimum-explained", type=float, default=0.0)
    args = parser.parse_args()

    with args.telemetry.open(newline="") as source:
        reader = csv.DictReader(source, delimiter="\t")
        missing = REQUIRED.difference(reader.fieldnames or [])
        if missing:
            raise SystemExit("missing telemetry columns: " + ",".join(sorted(missing)))
        rows = [{key: int(value) for key, value in row.items()} for row in reader]

    sequences = [row["sequence"] for row in rows]
    if sequences != sorted(sequences) or len(sequences) != len(set(sequences)):
        raise SystemExit("telemetry sequence is not strictly unique and ordered")
    all_appends = [row for row in rows if row["kind"] == 1]
    checkpoints = [row for row in rows if row["kind"] == 2]
    if not all_appends:
        raise SystemExit("no append telemetry records")
    if any(row["success"] != 1 or row["updates"] <= 0 or row["root_version"] <= 0 for row in all_appends):
        raise SystemExit("failed or incomplete append telemetry record")
    roots = [row["root_version"] for row in all_appends]
    if any(current <= previous for previous, current in zip(roots, roots[1:])):
        raise SystemExit("append root versions are not strictly increasing")

    window_end = args.window_end if args.window_end is not None else sum(row["updates"] for row in all_appends)
    if args.window_start < 0 or window_end <= args.window_start:
        raise SystemExit("invalid telemetry window")
    appends = []
    committed = 0
    for row in all_appends:
        next_committed = committed + row["updates"]
        if next_committed > args.window_start and committed < window_end:
            if committed < args.window_start or next_committed > window_end:
                raise SystemExit("batch crosses a frozen measurement window boundary")
            appends.append(row)
        committed = next_committed
    if committed < window_end:
        raise SystemExit(f"telemetry ends before window: committed={committed},window_end={window_end}")

    updates = sum(row["updates"] for row in appends)
    if args.expected_updates is not None and updates != args.expected_updates:
        raise SystemExit(f"committed updates mismatch: actual={updates},expected={args.expected_updates}")
    total_us = sum(row["total_us"] for row in appends)
    explained_us = sum(
        row["block_delta_us"] + row["root_dispatch_us"] + row["root_commit_us"] + row["ack_us"]
        for row in appends
    )
    summary = {
        "schema": "u1-control-plane-summary-v1",
        "classification": "telemetry_valid",
        "window_start": args.window_start,
        "window_end": window_end,
        "append_batches": len(appends),
        "checkpoint_events": len(checkpoints),
        "committed_updates": updates,
        "roots_per_update": len(appends) / updates,
        "batch_updates_p50": percentile([row["updates"] for row in appends], 0.50),
        "batch_updates_p99": percentile([row["updates"] for row in appends], 0.99),
        "queue_wait_us_p50": percentile([row["queue_wait_us"] for row in appends], 0.50),
        "queue_wait_us_p99": percentile([row["queue_wait_us"] for row in appends], 0.99),
        "control_us_per_update": total_us / updates,
        "control_us_p50": percentile([row["total_us"] for row in appends], 0.50),
        "control_us_p99": percentile([row["total_us"] for row in appends], 0.99),
        "explained_ratio": explained_us / total_us if total_us else 0.0,
    }
    sum_fields = [
        "profiler_setup_us", "block_delta_us", "root_dispatch_us", "root_commit_us", "ack_us", "durable_latency_us", "visibility_copy_us", "metadata_copy_us", "populate_us",
        "route_export_us", "codec_hash_us", "validation_us", "artifact_write_us", "journal_write_us",
        "file_fsync_us", "directory_fsync_us", "manifest_barrier_us", "publish_ack_us", "artifact_bytes",
        "artifact_files", "journal_bytes", "journal_records", "file_fsync_calls", "directory_fsync_calls",
    ]
    for field in sum_fields:
        summary[field] = sum(row[field] for row in appends)
        if field.endswith("_us"):
            summary[field + "_per_update"] = summary[field] / updates
    summary["checkpoint_us"] = sum(row["checkpoint_us"] for row in checkpoints)
    summary["reclaim_us"] = sum(row["reclaim_us"] for row in checkpoints)
    summary["checkpoint_success"] = all(row["success"] == 1 for row in checkpoints)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    temporary.replace(args.output)
    print(json.dumps(summary, sort_keys=True))
    if summary["explained_ratio"] < args.minimum_explained:
        raise SystemExit(
            f"explained ratio gate failed: actual={summary['explained_ratio']},minimum={args.minimum_explained}"
        )


if __name__ == "__main__":
    main()
