#!/usr/bin/env python3
"""Audit reserve routing and create route-aware U1 pilot trace orderings."""

from __future__ import annotations

import argparse
import collections
import hashlib
import json
import os
import struct
from pathlib import Path


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_trace(path: Path, ids: list[int]) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("wb") as stream:
        stream.write(struct.pack("<i", len(ids)))
        stream.write(struct.pack(f"<{len(ids)}i", *ids))
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--routes", type=Path, required=True)
    parser.add_argument("--ssdinfo", type=Path, required=True)
    parser.add_argument("--trace-dir", type=Path, required=True)
    parser.add_argument("--first-id", type=int, required=True)
    parser.add_argument("--posting-vector-limit", type=int, default=118)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    route_bytes = args.routes.read_bytes()
    count, k = struct.unpack_from("<ii", route_bytes)
    if k != 1 or len(route_bytes) != 8 + count * 8:
        raise ValueError("expected binary K=1 route-search output")
    routes = [struct.unpack_from("<i", route_bytes, 8 + index * 8)[0] for index in range(count)]

    info_bytes = args.ssdinfo.read_bytes()
    route_count, width = struct.unpack_from("<ii", info_bytes)
    if width != 1 or len(info_bytes) != 8 + route_count * 4:
        raise ValueError("unexpected ssdinfo layout")
    posting_sizes = struct.unpack_from(f"<{route_count}i", info_bytes, 8)
    if any(route < 0 or route >= route_count for route in routes):
        raise ValueError("route ID outside ssdinfo range")

    counts = collections.Counter(routes)
    ids_by_route: dict[int, list[int]] = collections.defaultdict(list)
    for offset, route in enumerate(routes):
        ids_by_route[route].append(args.first_id + offset)

    hot_route_order = sorted(counts, key=lambda route: (-counts[route], route))
    hot_ids = [vector_id for route in hot_route_order for vector_id in ids_by_route[route]]

    def capacity_key(route: int) -> tuple[int, int, int]:
        remaining = args.posting_vector_limit - posting_sizes[route]
        crosses = remaining > 0 and counts[route] >= remaining
        return (0 if crosses else 1, max(remaining, 0), route)

    capacity_route_order = sorted(counts, key=capacity_key)
    capacity_ids = [vector_id for route in capacity_route_order for vector_id in ids_by_route[route]]
    expected = set(range(args.first_id, args.first_id + count))
    if set(hot_ids) != expected or set(capacity_ids) != expected:
        raise ValueError("route-aware trace lost or duplicated vector IDs")

    hot_path = args.trace_dir / "hot_route0"
    capacity_path = args.trace_dir / "capacity_imbalance0"
    write_trace(hot_path, hot_ids)
    write_trace(capacity_path, capacity_ids)

    threshold_crossings = sum(
        posting_sizes[route] < args.posting_vector_limit <= posting_sizes[route] + route_count_value
        for route, route_count_value in counts.items()
    )
    top = counts.most_common(20)
    summary = {
        "schema": "u1-scale-route-audit-v1",
        "reserve_vectors": count,
        "unique_routes": len(counts),
        "max_route_count": top[0][1],
        "max_route_share": top[0][1] / count,
        "singleton_routes": sum(value == 1 for value in counts.values()),
        "posting_vector_limit": args.posting_vector_limit,
        "threshold_crossings": threshold_crossings,
        "top_routes": [{"route": route, "count": value, "base_posting": posting_sizes[route]}
                       for route, value in top],
        "admission": {
            "random": "ready",
            "hot_route": "limited_route_grouped_burst_only",
            "capacity_imbalance": "ready" if threshold_crossings else "blocked_no_threshold_crossing",
        },
        "artifacts": {
            "routes_sha256": sha256(args.routes),
            "hot_route_sha256": sha256(hot_path),
            "capacity_imbalance_sha256": sha256(capacity_path),
        },
    }
    args.output.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="ascii")
    print(json.dumps(summary["admission"], sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
