#!/usr/bin/env python3
"""Summarize the preregistered U1 P0 control-plane slope campaign."""

import argparse
import json
import random
import statistics
from pathlib import Path


WINDOWS = ((0, 1000), (9000, 10000), (19000, 20000))
X_K_UPDATES = (0.5, 9.5, 19.5)


def read_env(path):
    values = {}
    for line in path.read_text().splitlines():
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    return values


def percentile_nearest_rank(values, fraction):
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int(fraction * len(ordered) + 0.999999999) - 1))
    return ordered[index]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    frozen = read_env(args.campaign / "campaign.env")
    ratio_gate = float(frozen["c20_c10_gate"])
    ci_gate = float(frozen["paired_bootstrap_ci95_upper_gate"])
    slope_gate = float(frozen["theil_sen_gate_percent_per_1k"])
    explained_gate = float(frozen["explained_ratio_gate"])
    seed = int(frozen["paired_bootstrap_seed"])
    resamples = int(frozen["paired_bootstrap_resamples"])

    samples = {}
    for repeat in range(1, 6):
        samples[repeat] = {}
        for start, end in WINDOWS:
            sample = args.campaign / f"repeat_{repeat}" / f"window_{start}_{end}"
            status = read_env(sample / "canary_status.env")
            cleanup = read_env(sample / "scratch_cleanup.env")
            summary = json.loads((sample / "control_plane_summary.json").read_text())
            if status.get("classification") != "PASS" or cleanup.get("classification") != "PASS":
                raise SystemExit(f"sample gate did not pass: {sample}")
            if summary["committed_updates"] != 1000 or summary["explained_ratio"] < explained_gate:
                raise SystemExit(f"summary invariant failed: {sample}")
            samples[repeat][f"{start}-{end}"] = summary

    costs = {
        label: [samples[repeat][label]["control_us_per_update"] for repeat in range(1, 6)]
        for label in ("0-1000", "9000-10000", "19000-20000")
    }
    medians = {label: statistics.median(values) for label, values in costs.items()}
    ratio = medians["19000-20000"] / medians["9000-10000"]

    rng = random.Random(seed)
    bootstrap_ratios = []
    repeat_ids = tuple(range(5))
    for _ in range(resamples):
        selected = [rng.choice(repeat_ids) for _ in repeat_ids]
        c10 = statistics.median(costs["9000-10000"][index] for index in selected)
        c20 = statistics.median(costs["19000-20000"][index] for index in selected)
        bootstrap_ratios.append(c20 / c10)
    bootstrap_ci = [
        percentile_nearest_rank(bootstrap_ratios, 0.025),
        percentile_nearest_rank(bootstrap_ratios, 0.975),
    ]

    ys = [medians["0-1000"], medians["9000-10000"], medians["19000-20000"]]
    slopes = [
        (ys[j] - ys[i]) / (X_K_UPDATES[j] - X_K_UPDATES[i])
        for i in range(3) for j in range(i + 1, 3)
    ]
    theil_sen = statistics.median(slopes)
    slope_percent = 100.0 * theil_sen / statistics.median(ys)

    gates = {
        "c20_c10": ratio <= ratio_gate,
        "paired_bootstrap_ci95_upper": bootstrap_ci[1] <= ci_gate,
        "theil_sen_percent_per_1k": slope_percent <= slope_gate,
        "all_sample_explained_ratios": all(
            samples[repeat][label]["explained_ratio"] >= explained_gate
            for repeat in samples for label in samples[repeat]
        ),
    }
    result = {
        "schema": "u1-p0-control-plane-campaign-summary-v1",
        "classification": "PASS" if all(gates.values()) else "FAIL",
        "window_control_us_per_update": costs,
        "window_medians": medians,
        "c20_c10_ratio": ratio,
        "paired_bootstrap": {
            "seed": seed,
            "resamples": resamples,
            "statistic": "median(C20 resample) / median(C10 resample), paired by repeat",
            "ci95_nearest_rank": bootstrap_ci,
        },
        "theil_sen": {
            "x_k_updates": X_K_UPDATES,
            "window_medians": ys,
            "pairwise_slopes": slopes,
            "slope_us_per_update_per_1k": theil_sen,
            "normalizer": "median of three window medians",
            "normalized_percent_per_1k": slope_percent,
        },
        "gates": gates,
        "thresholds": {
            "c20_c10": ratio_gate,
            "paired_bootstrap_ci95_upper": ci_gate,
            "theil_sen_percent_per_1k": slope_gate,
            "minimum_explained_ratio": explained_gate,
        },
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    temporary.replace(args.output)
    print(json.dumps(result, sort_keys=True))
    if result["classification"] != "PASS":
        raise SystemExit("P0 slope campaign gate failed")


if __name__ == "__main__":
    main()
