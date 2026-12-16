"""Calculations and reporting for worker scaling experiments."""

from __future__ import annotations

import statistics

import csv
from pathlib import Path
from typing import Any


def calculate_metrics(
    *,
    workers: int,
    processed_events: int,
    failed_events: int,
    elapsed_seconds: float,
    baseline_throughput: float | None = None,
    avg_processing_time_ms: float = 0.0,
    avg_event_latency_ms: float = 0.0,
) -> dict[str, Any]:
    """Calculate throughput, speedup, and parallel efficiency."""



    throughput = (
        processed_events / elapsed_seconds
        if elapsed_seconds > 0
        else 0.0
    )

    speedup = (
        throughput / baseline_throughput
        if baseline_throughput and baseline_throughput > 0
        else None
    )

    efficiency = (
        speedup / workers
        if speedup is not None and workers > 0
        else None
    )

    return {
        "workers": workers,
        "processed_events": processed_events,
        "failed_events": failed_events,
        "elapsed_seconds": round(elapsed_seconds, 4),
        "throughput_events_per_second": round(throughput, 2),
        "speedup": round(speedup, 3) if speedup is not None else None,
        "parallel_efficiency": (
            round(efficiency, 3) if efficiency is not None else None
        ),
        "avg_processing_time_ms": round(avg_processing_time_ms, 3),
        "avg_event_latency_ms": round(avg_event_latency_ms, 3),
    }


def calculate_processing_window_throughput(
    processed_events: int,
    processing_span_seconds: float,
) -> float:
    """Calculate throughput during the actual processing window."""

    if processing_span_seconds <= 0:
        return 0.0

    return round(processed_events / processing_span_seconds, 2)




def build_report(
    results: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Add speedup and efficiency using the one-worker baseline."""

    baseline_values = [
        float(item["throughput_events_per_second"])
        for item in results
        if int(item["workers"]) == 1
        and float(item["throughput_events_per_second"]) > 0
    ]

    if not baseline_values:
        raise ValueError("A valid one-worker baseline is required.")

    baseline = statistics.mean(baseline_values)
    report = []

    for item in results:
        row = dict(item)
        throughput = float(row["throughput_events_per_second"])
        workers = int(row["workers"])

        speedup = throughput / baseline
        row["speedup"] = round(speedup, 3)
        row["parallel_efficiency"] = round(speedup / workers, 3)

        report.append(row)

    return report


def export_csv(
    results: list[dict[str, Any]],
    output_path: str | Path,
) -> Path:
    """Export experiment results to CSV."""

    if not results:
        raise ValueError("Cannot export an empty experiment report.")

    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    fieldnames = list(dict.fromkeys(
        key for row in results for key in row
    ))

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    return path

