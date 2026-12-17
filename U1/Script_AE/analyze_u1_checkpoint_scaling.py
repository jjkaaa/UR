#!/usr/bin/env python3
"""Fit checkpoint time/byte scaling and emit a reproducible 1M extrapolation."""

from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path


def linear_fit(xs: list[float], ys: list[float]) -> dict[str, object]:
    xmean, ymean = sum(xs) / len(xs), sum(ys) / len(ys)
    slope = sum((x - xmean) * (y - ymean) for x, y in zip(xs, ys)) / sum(
        (x - xmean) ** 2 for x in xs
    )
    intercept = ymean - slope * xmean
    predicted = [intercept + slope * x for x in xs]
    sse = sum((actual - estimate) ** 2 for actual, estimate in zip(ys, predicted))
    sst = sum((actual - ymean) ** 2 for actual in ys)
    return {
        "slope": slope,
        "intercept": intercept,
        "r_squared": 1.0 - sse / sst,
        "sse": sse,
        "predicted": predicted,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    summary = json.loads((args.campaign / "summary.json").read_text())
    checkpoints = summary["checkpoint_records"]
    predicted_bytes = summary["predicted_checkpoint_bytes"]
    bytes_mb = [point["artifact_bytes"] / 1_000_000 for point in checkpoints]
    times_s = [point["checkpoint_us"] / 1_000_000 for point in checkpoints]

    affine = linear_fit(bytes_mb, times_s)
    log_fit = linear_fit([math.log(value) for value in bytes_mb], [math.log(value) for value in times_s])
    exponent = float(log_fit["slope"])
    coefficient = math.exp(float(log_fit["intercept"]))
    power_predictions = [coefficient * value**exponent for value in bytes_mb]
    mean_time = sum(times_s) / len(times_s)
    power_sse = sum((actual - estimate) ** 2 for actual, estimate in zip(times_s, power_predictions))
    power_r2_original = 1.0 - power_sse / sum((actual - mean_time) ** 2 for actual in times_s)

    log_x = [math.log(value) for value in bytes_mb]
    log_y = [math.log(value) for value in times_s]
    xmean = sum(log_x) / len(log_x)
    residuals = [
        y - (float(log_fit["intercept"]) + exponent * x) for x, y in zip(log_x, log_y)
    ]
    exponent_se = math.sqrt(
        sum(value * value for value in residuals)
        / (len(log_x) - 2)
        / sum((x - xmean) ** 2 for x in log_x)
    )
    # t(0.975, df=8) = 2.306.
    exponent_ci = [exponent - 2.306 * exponent_se, exponent + 2.306 * exponent_se]

    through_origin_slope = sum(x * y for x, y in zip(bytes_mb, times_s)) / sum(
        x * x for x in bytes_mb
    )
    through_origin_predictions = [through_origin_slope * value for value in bytes_mb]
    through_origin_sse = sum(
        (actual - estimate) ** 2 for actual, estimate in zip(times_s, through_origin_predictions)
    )
    through_origin_r2 = 1.0 - through_origin_sse / sum(
        (actual - mean_time) ** 2 for actual in times_s
    )

    with (args.campaign / "control_plane.tsv").open(newline="") as stream:
        telemetry = [
            row for row in csv.DictReader(stream, delimiter="\t")
            if row["kind"] == "2" and row["success"] == "1"
        ]
    stage_fields = [
        "root_commit_us", "route_export_us", "codec_hash_us", "validation_us",
        "artifact_write_us", "journal_write_us", "file_fsync_us", "directory_fsync_us",
        "manifest_barrier_us", "publish_ack_us", "reclaim_us",
    ]
    total_checkpoint_us = sum(int(row["checkpoint_us"]) for row in telemetry)
    stage_diagnostics = {}
    for field in stage_fields:
        values = [int(row[field]) for row in telemetry]
        stage_log_fit = linear_fit([math.log(value) for value in bytes_mb], [math.log(value) for value in values])
        stage_diagnostics[field] = {
            "sum_us": sum(values),
            "ratio_to_checkpoint_sum": sum(values) / total_checkpoint_us,
            "last_ratio_to_checkpoint": values[-1] / int(telemetry[-1]["checkpoint_us"]),
            "effective_power_exponent": stage_log_fit["slope"],
            "nested_not_additive": True,
        }

    # Full anchor size inferred from the registered/measured sequence:
    # 10.75 MB fixed + 1.05 MB per 1K cumulative updates.
    one_million_bytes_mb = [10.75 + 10.5 * ordinal for ordinal in range(1, 101)]
    one_million_power_times_s = [coefficient * value**exponent for value in one_million_bytes_mb]
    measured_checkpoint_s = sum(times_s)
    measured_noncheckpoint_s = summary["update_to_last_checkpoint_wall_seconds"] - measured_checkpoint_s
    extrapolated_noncheckpoint_s = measured_noncheckpoint_s * 10
    old_checkpoint_s = 2.424 / 21.25 * sum(one_million_bytes_mb)
    old_total_wall_s = old_checkpoint_s + 3.5 * 100
    new_checkpoint_s = sum(one_million_power_times_s)
    new_total_wall_s = new_checkpoint_s + extrapolated_noncheckpoint_s

    table = []
    for ordinal, (checkpoint, predicted, actual_mb, actual_s) in enumerate(
        zip(checkpoints, predicted_bytes, bytes_mb, times_s), start=1
    ):
        table.append({
            "ordinal": ordinal,
            "predicted_bytes": predicted,
            "actual_bytes": checkpoint["artifact_bytes"],
            "byte_deviation_fraction": checkpoint["artifact_bytes"] / predicted - 1.0,
            "checkpoint_seconds": actual_s,
        })

    result = {
        "schema": "u1-checkpoint-scaling-analysis-v1",
        "source_campaign": str(args.campaign),
        "checkpoint_table": table,
        "actual_bytes_total": sum(point["artifact_bytes"] for point in checkpoints),
        "predicted_bytes_total": sum(predicted_bytes),
        "actual_checkpoint_seconds_total": measured_checkpoint_s,
        "affine_linear_fit_seconds_from_mb": affine,
        "proportional_through_origin_fit_seconds_from_mb": {
            "slope": through_origin_slope,
            "r_squared": through_origin_r2,
            "sse": through_origin_sse,
        },
        "power_fit_seconds_from_mb": {
            "coefficient_a": coefficient,
            "exponent_b": exponent,
            "exponent_standard_error": exponent_se,
            "exponent_95pct_ci_df8": exponent_ci,
            "r_squared_log_space": log_fit["r_squared"],
            "r_squared_original_space": power_r2_original,
            "sse_original_space": power_sse,
        },
        "stage_diagnostics": stage_diagnostics,
        "one_million_i10k_extrapolation": {
            "checkpoint_count": 100,
            "checkpoint_bytes_total_mb": sum(one_million_bytes_mb),
            "peak_checkpoint_artifact_mb": one_million_bytes_mb[-1],
            "two_generation_transient_artifact_upper_mb": one_million_bytes_mb[-2] + one_million_bytes_mb[-1],
            "power_checkpoint_seconds_total": new_checkpoint_s,
            "power_peak_checkpoint_seconds": one_million_power_times_s[-1],
            "noncheckpoint_seconds_scaled_from_100k": extrapolated_noncheckpoint_s,
            "power_total_wall_seconds": new_total_wall_s,
            "old_byte_proportional_checkpoint_seconds_total": old_checkpoint_s,
            "old_byte_proportional_total_wall_seconds": old_total_wall_s,
            "checkpoint_time_reduction_fraction": 1.0 - new_checkpoint_s / old_checkpoint_s,
            "total_wall_reduction_fraction": 1.0 - new_total_wall_s / old_total_wall_s,
            "out_of_sample_warning": "peak byte size is 9.16x the largest fitted point",
        },
    }
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    temporary.replace(args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
