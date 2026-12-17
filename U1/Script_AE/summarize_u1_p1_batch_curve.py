#!/usr/bin/env python3
"""Summarize fixed-submission P1 prototype telemetry and fit S(B)=F+B*v."""

import argparse
import csv
import json
import statistics
from pathlib import Path


BATCHES = (1, 8, 32, 64, 128, 512)
FIELDS = (
    "root_commit_us", "codec_hash_us", "artifact_write_us", "file_fsync_us",
    "manifest_barrier_us", "publish_ack_us", "ack_us", "block_delta_us",
    "route_export_us", "metadata_copy_us", "durable_latency_us", "touched_routes",
)


def percentile(values, fraction):
    ordered = sorted(values)
    if not ordered:
        return 0.0
    index = fraction * (len(ordered) - 1)
    lower = int(index)
    upper = min(lower + 1, len(ordered) - 1)
    weight = index - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def fit(xs, ys):
    xmean, ymean = statistics.mean(xs), statistics.mean(ys)
    denominator = sum((x - xmean) ** 2 for x in xs)
    slope = sum((x - xmean) * (y - ymean) for x, y in zip(xs, ys)) / denominator
    intercept = ymean - slope * xmean
    residual = sum((y - (intercept + slope * x)) ** 2 for x, y in zip(xs, ys))
    total = sum((y - ymean) ** 2 for y in ys)
    return {"intercept": intercept, "slope": slope,
            "r_squared": 1.0 - residual / total if total else 1.0}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    repeats = {}
    for batch in BATCHES:
        repeats[str(batch)] = []
        for repeat in range(1, 6):
            path = args.campaign / f"B_{batch}" / f"repeat_{repeat}" / "control_plane.tsv"
            with path.open(newline="") as source:
                rows = [{key: int(value) for key, value in row.items()}
                        for row in csv.DictReader(source, delimiter="\t")]
            appends = [row for row in rows if row["kind"] == 1]
            expected_roots = 1024 // batch
            if len(appends) != expected_roots or any(
                    row["success"] != 1 or row["updates"] != batch for row in appends):
                raise SystemExit(f"not an exact fixed-B sample: B={batch},repeat={repeat}")
            sample = {"roots": len(appends), "updates": sum(row["updates"] for row in appends)}
            for field in FIELDS:
                values = [row[field] for row in appends]
                sample[field + "_per_root"] = statistics.mean(values)
                sample[field + "_per_update"] = sum(values) / sample["updates"]
                if field == "durable_latency_us":
                    sample[field + "_p50"] = percentile(values, 0.50)
                    sample[field + "_p95"] = percentile(values, 0.95)
            repeats[str(batch)].append(sample)

    curve = {}
    for batch in BATCHES:
        samples = repeats[str(batch)]
        curve[str(batch)] = {
            key: statistics.median(sample[key] for sample in samples)
            for key in samples[0]
        }
    xs = list(BATCHES)
    root_ys = [curve[str(batch)]["root_commit_us_per_root"] for batch in BATCHES]
    root_fit = fit(xs, root_ys)
    root_fit.update({"F_ms": root_fit["intercept"] / 1000.0,
                     "v_ms_per_update": root_fit["slope"] / 1000.0})

    nonlinear = {}
    small_xs = list(BATCHES[:-1])
    for field in ("root_commit_us", "touched_routes", "metadata_copy_us", "route_export_us", "codec_hash_us"):
        key = field + "_per_root"
        model = fit(small_xs, [curve[str(batch)][key] for batch in BATCHES[:-1]])
        predicted = model["intercept"] + model["slope"] * 512
        observed = curve["512"][key]
        nonlinear[field] = {
            "fit_B_le_128": model, "predicted_B512": predicted, "observed_B512": observed,
            "relative_residual": (observed - predicted) / predicted if predicted else 0.0,
        }
    result = {
        "schema": "u1-p1-fixed-batch-curve-v1",
        "classification": "PASS",
        "batch_sizes": BATCHES,
        "independent_repeats": 5,
        "updates_per_repeat": 1024,
        "repeat_results": repeats,
        "median_curve": curve,
        "S_B_root_commit_fit": root_fit,
        "B512_nonlinearity": nonlinear,
        "B512_root_commit_seconds": curve["512"]["root_commit_us_per_root"] / 1_000_000.0,
        "B512_2_5_second_gate": curve["512"]["root_commit_us_per_root"] <= 2_500_000.0,
    }
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    temporary.replace(args.output)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
