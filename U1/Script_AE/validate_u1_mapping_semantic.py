#!/usr/bin/env python3
"""Validate the post-run semantic contract for a U1 scale mapping."""

from __future__ import annotations

import argparse
import hashlib
import json
import struct
from pathlib import Path


def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()


def env_value(path: Path, key: str) -> str:
    prefix = f"{key}="
    for line in path.read_text(encoding="ascii").splitlines():
        if line.startswith(prefix):
            return line[len(prefix):]
    return ""


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--mapping", type=Path, required=True)
    parser.add_argument("--status", type=Path, required=True)
    parser.add_argument("--counters", type=Path, required=True)
    parser.add_argument("--output-prefix", type=Path, required=True)
    args = parser.parse_args()

    manifest = json.loads(args.manifest.read_text(encoding="ascii"))
    expected = int(manifest["updates"])
    trace = args.manifest.parent / "traces" / "random0"
    with trace.open("rb") as stream:
        (trace_count,) = struct.unpack("<I", stream.read(4))
        payload = stream.read(trace_count * 4)
    if len(payload) != trace_count * 4:
        raise SystemExit("short trace payload")
    sources = list(struct.unpack(f"<{trace_count}I", payload))

    rows: list[tuple[int, int]] = []
    with args.mapping.open("r", encoding="ascii") as stream:
        header = stream.readline().rstrip("\n")
        if header != "source_id\tvector_id":
            raise SystemExit("invalid mapping header")
        for line in stream:
            pieces = line.rstrip("\n").split("\t")
            if len(pieces) != 2:
                raise SystemExit("invalid mapping row")
            rows.append((int(pieces[0]), int(pieces[1])))

    mapped_sources = [source for source, _ in rows]
    vids = [vid for _, vid in rows]
    lower = 900000
    upper = lower + expected - 1
    source_order = mapped_sources == sources
    source_unique = len(set(mapped_sources)) == expected
    vid_unique = len(set(vids)) == expected
    vid_range = bool(vids) and min(vids) == lower and max(vids) == upper and all(lower <= vid <= upper for vid in vids)

    status = {
        key: env_value(args.status, key)
        for key in ("classification", "update_exit", "reopen_exit", "final_search_exit", "segment_completed", "query_errors", "checksum_failures")
    }
    counters = {key: env_value(args.counters, key) for key in ("stage", "range", "replay_invocation", "late_guard_checks", "late_rejection", "early_rejection")}
    truth = args.manifest.parent / "data" / "truth_final_committed_exact_k10_0"
    truth_exists = truth.is_file()
    runtime_association = (
        status["classification"] == "update_checkpoint_reopen_exact_recall_complete"
        and status["reopen_exit"] == "0"
        and status["final_search_exit"] == "0"
        and status["segment_completed"] == str(expected)
        and counters["stage"] == "update_drained_after_final_checkpoint"
        and counters["range"] == "cumulative_process_lifetime"
        and truth_exists
    )
    accepted = trace_count == expected and len(rows) == expected and source_order and source_unique and vid_unique and vid_range and runtime_association
    result = {
        "schema": "u1-scale-mapping-semantic-v1",
        "mapping_contract": "semantic",
        "trace_records": trace_count,
        "mapping_records": len(rows),
        "source_order_matches_trace": source_order,
        "source_unique": source_unique,
        "vid_min": min(vids) if vids else None,
        "vid_max": max(vids) if vids else None,
        "vid_unique": vid_unique,
        "vid_range_exact": vid_range,
        "mapping_sha256": digest(args.mapping),
        "source_sha256": manifest["source"]["sha256"],
        "query_sha256": manifest["query_source"]["sha256"],
        "truth_source_sha256": manifest["truth_source"]["sha256"],
        "final_truth_exists": truth_exists,
        "final_truth_sha256": digest(truth) if truth_exists else "",
        "visibility_metadata_truth_association": runtime_association,
        "status": status,
        "counters": counters,
        "semantic_acceptance": accepted,
    }
    json_output = args.output_prefix.with_suffix(".json")
    env_output = args.output_prefix.with_suffix(".env")
    temp = json_output.with_suffix(".json.tmp")
    temp.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="ascii")
    temp.replace(json_output)
    env_lines = [
        "schema=u1-scale-mapping-semantic-v1",
        "mapping_contract=semantic",
        f"trace_records={result['trace_records']}",
        f"mapping_records={result['mapping_records']}",
        f"source_order_matches_trace={str(source_order).lower()}",
        f"source_unique={str(source_unique).lower()}",
        f"vid_min={result['vid_min']}",
        f"vid_max={result['vid_max']}",
        f"vid_unique={str(vid_unique).lower()}",
        f"vid_range_exact={str(vid_range).lower()}",
        f"mapping_sha256={result['mapping_sha256']}",
        f"source_sha256={result['source_sha256']}",
        f"query_sha256={result['query_sha256']}",
        f"truth_source_sha256={result['truth_source_sha256']}",
        f"final_truth_exists={str(truth_exists).lower()}",
        f"visibility_metadata_truth_association={str(runtime_association).lower()}",
        f"semantic_acceptance={str(accepted).lower()}",
    ]
    temp = env_output.with_suffix(".env.tmp")
    temp.write_text("\n".join(env_lines) + "\n", encoding="ascii")
    temp.replace(env_output)
    return 0 if accepted else 1


if __name__ == "__main__":
    raise SystemExit(main())
