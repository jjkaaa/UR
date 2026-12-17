#!/usr/bin/env python3
"""Summarize preregistered paired profiler overhead smoke samples."""

import argparse
import json
import statistics
from pathlib import Path


def read_status(path):
    values = {}
    for line in path.read_text().splitlines():
        key, value = line.split("=", 1)
        values[key] = value
    return values


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    ratios = []
    pairs = []
    for repeat in range(1, 6):
        off = read_status(args.campaign / f"repeat_{repeat}" / "off" / "status.env")
        on = read_status(args.campaign / f"repeat_{repeat}" / "on" / "status.env")
        if off.get("exit") != "0" or on.get("exit") != "0":
            raise SystemExit(f"repeat {repeat} contains a failed sample")
        off_us = int(off["append_us"])
        on_us = int(on["append_us"])
        ratio = on_us / off_us
        ratios.append(ratio)
        pairs.append({"repeat": repeat, "off_us": off_us, "on_us": on_us, "ratio": ratio})
    median = statistics.median(ratios)
    result = {
        "schema": "u1-profiler-overhead-smoke-v1",
        "classification": "PASS" if median <= 1.03 else "FAIL",
        "gate_ratio": 1.03,
        "paired_repeats": 5,
        "median_ratio": median,
        "pairs": pairs,
    }
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    temporary.replace(args.output)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
