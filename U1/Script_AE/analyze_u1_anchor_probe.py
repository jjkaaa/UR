#!/usr/bin/env python3
"""Summarize a U1 fixed-batch checkpoint/anchor feasibility run."""

from __future__ import annotations

import argparse
import csv
import json
import re
from pathlib import Path


SEGMENT_RE = re.compile(
    r"U1_SCALE_SEGMENT_CHECKPOINT,segment=(\d+),start=(\d+),completed=(\d+),"
    r"total=(\d+),status=(\d+),root=(\d+),elapsed_ms=(\d+)"
)
QUERY_RE = re.compile(
    r"U1_QUERY_TELEMETRY,qps=([0-9.]+),queries=(\d+),p50_ms=([0-9.]+),"
    r"p95_ms=([0-9.]+),p99_ms=([0-9.]+),max_ms=([0-9.]+),"
    r"query_errors=(\d+),checksum_failures=(\d+)"
)
SCHEDULE_RE = re.compile(
    r"U1_SCALE_QUERY_SCHEDULE,completed_updates=(\d+),query_count=(\d+),every_updates=(\d+)"
)


def proportional_window(rows: list[dict[str, str]], start: int, end: int) -> float:
    cursor = 0
    weighted = 0.0
    covered = 0
    for row in rows:
        updates = int(row["updates"])
        row_start, row_end = cursor, cursor + updates
        overlap = max(0, min(end, row_end) - max(start, row_start))
        if overlap:
            weighted += float(row["total_us"]) * overlap / updates
            covered += overlap
        cursor = row_end
    if covered != end - start:
        raise ValueError(f"window {start}--{end} covers {covered}, expected {end-start}")
    return weighted / covered


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--predicted-bytes", default="")
    parser.add_argument("--predicted-wall-min", type=float, default=0)
    parser.add_argument("--predicted-wall-max", type=float, default=0)
    parser.add_argument("--allowed-deviation", type=float, default=0.15)
    args = parser.parse_args()

    stdout = (args.campaign / "update_smoke.stdout").read_text(errors="replace").splitlines()
    segments = []
    previous_ms = 0
    pending_query = None
    scheduled_queries = []
    all_queries = []
    for line in stdout:
        match = SEGMENT_RE.search(line)
        if match:
            number, start, completed, total, status, root, elapsed = map(int, match.groups())
            segments.append({
                "segment": number, "start": start, "completed": completed, "total": total,
                "status": status, "root": root, "elapsed_ms": elapsed,
                "wall_ms": elapsed - previous_ms,
            })
            previous_ms = elapsed
        match = QUERY_RE.search(line)
        if match:
            values = match.groups()
            pending_query = {
                "qps": float(values[0]), "queries": int(values[1]), "p50_ms": float(values[2]),
                "p95_ms": float(values[3]), "p99_ms": float(values[4]), "max_ms": float(values[5]),
                "query_errors": int(values[6]), "checksum_failures": int(values[7]),
            }
            all_queries.append(pending_query)
        match = SCHEDULE_RE.search(line)
        if match:
            if pending_query is None:
                raise ValueError("query schedule has no preceding telemetry record")
            record = dict(pending_query)
            record.update({
                "completed_updates": int(match.group(1)), "configured_queries": int(match.group(2)),
                "every_updates": int(match.group(3)),
            })
            scheduled_queries.append(record)
            pending_query = None

    with (args.campaign / "control_plane.tsv").open(newline="") as stream:
        records = list(csv.DictReader(stream, delimiter="\t"))
    roots = [row for row in records if row["kind"] == "1" and row["success"] == "1"]
    checkpoints = [row for row in records if row["kind"] == "2" and row["success"] == "1"]
    checkpoint_summary = [{
        "ordinal": index + 1,
        "root_version": int(row["root_version"]),
        "checkpoint_us": int(row["checkpoint_us"]),
        "reclaim_us": int(row["reclaim_us"]),
        "artifact_bytes": int(row["artifact_bytes"]),
        "artifact_files": int(row["artifact_files"]),
        "file_fsync_calls": int(row["file_fsync_calls"]),
        "directory_fsync_calls": int(row["directory_fsync_calls"]),
        "block_delta_mode": "full",
        "block_delta_mode_basis": "checkpoint kind plus CommitAndPublishQueryRoot(true); diagnostic line absent",
    } for index, row in enumerate(checkpoints)]

    adjacent_windows = []
    if roots and sum(int(row["updates"]) for row in roots) >= 100000:
        mid = [proportional_window(roots, base + 5000, base + 6000) for base in range(0, 100000, 10000)]
        edge = [proportional_window(roots, base + 9000, base + 10000) for base in range(0, 100000, 10000)]
        for index in range(9):
            adjacent_windows.append({
                "pair": f"segment_{index+1}_to_{index+2}",
                "mid_windows": [f"{index*10+5}--{index*10+6}K", f"{index*10+15}--{index*10+16}K"],
                "edge_windows": [f"{index*10+9}--{index*10+10}K", f"{index*10+19}--{index*10+20}K"],
                "mid_control_us_per_update": [mid[index], mid[index + 1]],
                "edge_control_us_per_update": [edge[index], edge[index + 1]],
                "mid_ratio": mid[index + 1] / mid[index],
                "edge_ratio": edge[index + 1] / edge[index],
            })

    predicted = [int(value) for value in args.predicted_bytes.split(",") if value]
    actual = [row["artifact_bytes"] for row in checkpoint_summary]
    byte_deviation = [(got / want - 1.0) for got, want in zip(actual, predicted)]
    wall_seconds = segments[-1]["elapsed_ms"] / 1000.0 if segments else 0.0
    wall_prediction_pass = True
    if args.predicted_wall_min and args.predicted_wall_max:
        wall_prediction_pass = (
            args.predicted_wall_min * (1 - args.allowed_deviation) <= wall_seconds <=
            args.predicted_wall_max * (1 + args.allowed_deviation)
        )
    bytes_prediction_pass = len(actual) == len(predicted) and all(
        abs(value) <= args.allowed_deviation for value in byte_deviation
    )

    filefrag = {}
    for path in sorted(args.campaign.glob("filefrag_*.txt")):
        text = path.read_text(errors="replace")
        requested = re.search(r"requested_completed_updates=(\d+)", text)
        observed = re.search(r"observed_completed_updates=(\d+)", text)
        extents = re.findall(r"([^\n:]+): (\d+) extents? found", text)
        filefrag[path.stem.removeprefix("filefrag_")] = {
            "requested_completed_updates": int(requested.group(1)) if requested else None,
            "observed_completed_updates": int(observed.group(1)) if observed else None,
            "extent_counts": {Path(name).name: int(count) for name, count in extents},
        }

    min_available = None
    telemetry_path = args.campaign / "update_telemetry.tsv"
    if telemetry_path.is_file():
        with telemetry_path.open(newline="") as stream:
            samples = list(csv.DictReader(stream, delimiter="\t"))
        if samples:
            min_available = min(int(row["available_bytes"]) for row in samples)

    result = {
        "schema": "u1-anchor-probe-summary-v1",
        "campaign": str(args.campaign),
        "segments": segments,
        "checkpoint_records": checkpoint_summary,
        "checkpoint_artifact_bytes_total": sum(actual),
        "predicted_checkpoint_bytes": predicted,
        "checkpoint_byte_deviation_fraction": byte_deviation,
        "bytes_prediction_pass": bytes_prediction_pass,
        "update_to_last_checkpoint_wall_seconds": wall_seconds,
        "predicted_wall_seconds": [args.predicted_wall_min, args.predicted_wall_max],
        "wall_prediction_pass": wall_prediction_pass,
        "prediction_gate_pass": bytes_prediction_pass and wall_prediction_pass,
        "scheduled_query_records": scheduled_queries,
        "scheduled_query_errors": sum(row["query_errors"] for row in scheduled_queries),
        "scheduled_checksum_failures": sum(row["checksum_failures"] for row in scheduled_queries),
        "all_query_records": all_queries,
        "offline_adjacent_four_windows": adjacent_windows,
        "filefrag": filefrag,
        "minimum_available_bytes": min_available,
    }
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    temporary.replace(args.output)
    return 0 if result["prediction_gate_pass"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
