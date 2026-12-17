#!/usr/bin/env python3
"""Attribute pre/post scale-smoke Recall misses using search diagnostics."""

import argparse
import csv
import json
import struct
from collections import defaultdict
from pathlib import Path


def read_vectors(path: Path) -> tuple[int, list[bytes]]:
    payload = path.read_bytes()
    if len(payload) < 8:
        raise ValueError(f"short vector file: {path}")
    count, dimension = struct.unpack_from("<ii", payload)
    expected = 8 + count * dimension
    if len(payload) != expected:
        raise ValueError(f"unexpected UInt8 vector layout: {path}")
    return dimension, [payload[8 + i * dimension:8 + (i + 1) * dimension]
                       for i in range(count)]


def read_mapping(path: Path) -> tuple[dict[int, int], dict[int, int]]:
    source_to_vid: dict[int, int] = {}
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            source_to_vid[int(row["source_id"])] = int(row["vector_id"])
    return source_to_vid, {vid: source for source, vid in source_to_vid.items()}


def parse_values(value: str) -> list[int]:
    return [] if not value else [int(item) for item in value.split(",")]


def read_evidence(path: Path) -> dict[int, dict]:
    queries: dict[int, dict] = defaultdict(lambda: {
        "truth": [], "result": [], "records": defaultdict(list), "heads": []
    })
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            query = int(row["query"])
            record = row["record"]
            if record in ("truth", "result"):
                queries[query][record].append({
                    "rank": int(row["rank"]),
                    "vid": int(row["vid"]),
                    "distance": float(row["distance"]) if row["distance"] else None,
                })
            elif record == "head":
                queries[query]["heads"].append({
                    "rank": int(row["rank"]),
                    "head_id": int(row["head_id"]),
                    "route_id": int(row["route_id"]),
                    "admitted": row["admitted"] == "1",
                    "route_valid": row["route_valid"] == "1",
                })
            elif record.endswith(("_scanned", "_deleted", "_deduplicated", "_topk_admitted")):
                queries[query]["records"][record].append({
                    "route_id": int(row["route_id"]),
                    "vids": parse_values(row["values"]),
                })
    return queries


def squared_l2(left: bytes, right: bytes) -> int:
    return sum((a - b) * (a - b) for a, b in zip(left, right))


def routes_containing(records: dict, record: str, vid: int) -> list[int]:
    return sorted({entry["route_id"] for entry in records.get(record, [])
                   if vid in entry["vids"]})


def classify_miss(records: dict, vid: int) -> tuple[str, dict]:
    stages = {}
    for storage in ("base", "delta"):
        for action in ("scanned", "deleted", "deduplicated", "topk_admitted"):
            key = f"{storage}_{action}"
            routes = routes_containing(records, key, vid)
            if routes:
                stages[key] = routes
    if any(key.endswith("_deleted") for key in stages):
        cause = "visibility_deleted"
    elif any(key.endswith("_topk_admitted") for key in stages):
        cause = "admitted_then_displaced"
    elif any(key.endswith("_scanned") for key in stages):
        if any(key.endswith("_deduplicated") for key in stages):
            cause = "scanned_dedup_or_distance_rejection"
        else:
            cause = "scanned_distance_rejection"
    else:
        cause = "not_scanned_route_or_posting_admission"
    return cause, stages


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--initial-evidence", type=Path, required=True)
    parser.add_argument("--final-evidence", type=Path, required=True)
    parser.add_argument("--mapping", type=Path, required=True)
    parser.add_argument("--base-vectors", type=Path, required=True)
    parser.add_argument("--queries", type=Path, required=True)
    parser.add_argument("--initial-count", type=int, required=True)
    parser.add_argument("--output-prefix", type=Path, required=True)
    args = parser.parse_args()

    dimension, base_vectors = read_vectors(args.base_vectors)
    query_dimension, query_vectors = read_vectors(args.queries)
    if dimension != query_dimension:
        raise ValueError("base/query dimension mismatch")
    _, committed_to_source = read_mapping(args.mapping)
    initial = read_evidence(args.initial_evidence)
    final = read_evidence(args.final_evidence)

    def source_id(vid: int, is_final: bool) -> int:
        return committed_to_source.get(vid, vid) if is_final else vid

    per_query = []
    misses = []
    for query in sorted(set(initial) | set(final)):
        initial_truth = {entry["vid"] for entry in initial[query]["truth"]}
        initial_results = {entry["vid"] for entry in initial[query]["result"] if entry["vid"] >= 0}
        final_truth = {entry["vid"] for entry in final[query]["truth"]}
        final_results = {entry["vid"] for entry in final[query]["result"] if entry["vid"] >= 0}
        initial_hits = len(initial_truth & initial_results)
        final_hits = len(final_truth & final_results)
        truth_distances = {
            vid: squared_l2(query_vectors[query], base_vectors[source_id(vid, True)])
            for vid in final_truth
        }
        cutoff = max(truth_distances.values())
        per_query.append({
            "query": query,
            "initial_hits": initial_hits,
            "final_hits": final_hits,
            "hit_delta": final_hits - initial_hits,
            "initial_misses": len(initial_truth) - initial_hits,
            "final_misses": len(final_truth) - final_hits,
            "exact_cutoff_squared_l2": cutoff,
            "admitted_routes": sum(head["admitted"] for head in final[query]["heads"]),
            "invalid_routes": sum(not head["route_valid"] for head in final[query]["heads"]),
        })
        for vid in sorted(final_truth - final_results, key=lambda item: truth_distances[item]):
            source = source_id(vid, True)
            cause, stages = classify_miss(final[query]["records"], vid)
            misses.append({
                "query": query,
                "committed_vid": vid,
                "source_id": source,
                "source_class": "new" if source >= args.initial_count else "base",
                "exact_squared_l2": truth_distances[vid],
                "exact_cutoff_squared_l2": cutoff,
                "attribution": cause,
                "evidence": stages,
            })

    summary = {
        "schema": "u1-recall-diagnostics-v1",
        "initial_hits": sum(row["initial_hits"] for row in per_query),
        "final_hits": sum(row["final_hits"] for row in per_query),
        "additional_misses": sum(row["initial_hits"] - row["final_hits"] for row in per_query),
        "queries_regressed": [row["query"] for row in per_query if row["hit_delta"] < 0],
        "per_query": per_query,
        "final_misses": misses,
    }
    args.output_prefix.parent.mkdir(parents=True, exist_ok=True)
    args.output_prefix.with_suffix(".json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="ascii")
    with args.output_prefix.with_suffix(".tsv").open("w", newline="") as stream:
        fields = ["query", "committed_vid", "source_id", "source_class", "exact_squared_l2",
                  "exact_cutoff_squared_l2", "attribution", "evidence"]
        writer = csv.DictWriter(stream, fieldnames=fields, delimiter="\t")
        writer.writeheader()
        for miss in misses:
            row = dict(miss)
            row["evidence"] = json.dumps(row["evidence"], sort_keys=True, separators=(",", ":"))
            writer.writerow(row)
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
