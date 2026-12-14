"""Statistical analysis and CSV utilities for performance experiments."""

from __future__ import annotations

import csv
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from statistics import mean, stdev
from typing import Any, Iterable


RUN_FIELDS = [
    "experiment_id", "workers", "run", "events", "cpu_work",
    "correct", "total_time_s", "throughput_eps", "speedup",
    "efficiency", "peak_system_cpu", "mean_system_cpu",
    "peak_workers_rss_mb", "peak_system_ram_percent",
    "max_lag", "processed_events", "failed_events",
]


@dataclass(frozen=True)
class Summary:
    mean: float
    std: float
    count: int


@dataclass(frozen=True)
class Sample:
    timestamp: float = 0.0
    system_cpu_percent: float | None = None
    worker_cpu_percent: float | None = None
    system_ram_percent: float | None = None
    worker_rss_mb: float | None = None
    lag: int | None = None


@dataclass(frozen=True)
class ScalingRow:
    workers: int
    time: Summary
    throughput: float
    speedup: float
    efficiency: float
    runs: int


def summarize(values: Iterable[float]) -> Summary:
    values = [float(value) for value in values]
    if not values:
        raise ValueError("Cannot summarize an empty collection.")
    return Summary(
        mean=mean(values),
        std=stdev(values) if len(values) > 1 else 0.0,
        count=len(values),
    )


def _throughput(row: dict[str, Any]) -> float:
    for key in ("throughput_eps", "throughput_events_per_second", "throughput"):
        if row.get(key) is not None:
            return float(row[key])
    events = float(row.get("events", row.get("processed_events", 0)) or 0)
    elapsed = float(row.get("total_time_s", row.get("elapsed_seconds", 0)) or 0)
    return events / elapsed if elapsed > 0 else 0.0


def _is_correct(row: dict[str, Any]) -> bool:
    value = row.get("correct", True)
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes", "pass"}
    return bool(value)


def scaling_table(rows: list[dict[str, Any]]) -> list[ScalingRow]:
    """Summarize correct benchmark runs and calculate baseline speedup."""
    grouped: dict[int, list[dict[str, Any]]] = {}

    for row in rows:
        if not _is_correct(row):
            continue
        workers = int(row["workers"])
        grouped.setdefault(workers, []).append(row)

    if 1 not in grouped:
        raise ValueError("A valid one-worker baseline is required.")

    baseline_values = [_throughput(row) for row in grouped[1]]
    baseline_values = [value for value in baseline_values if value > 0]
    if not baseline_values:
        raise ValueError("The one-worker baseline has no valid throughput.")

    baseline = mean(baseline_values)
    result = []

    for workers in sorted(grouped):
        group = grouped[workers]
        throughputs = [_throughput(row) for row in group]
        throughputs = [value for value in throughputs if value > 0]
        if not throughputs:
            continue

        times = [
            float(row.get("total_time_s", row.get("elapsed_seconds", 0)))
            for row in group
            if float(row.get("total_time_s", row.get("elapsed_seconds", 0))) > 0
        ]
        if not times:
            continue

        throughput = mean(throughputs)
        speedup = throughput / baseline
        result.append(
            ScalingRow(
                workers=workers,
                time=summarize(times),
                throughput=throughput,
                speedup=speedup,
                efficiency=speedup / workers,
                runs=len(throughputs),
            )
        )

    return result


def format_scaling_table(rows: list[ScalingRow]) -> str:
    lines = [
        "Workers | Runs | Mean time (s) | Std dev (s) | Throughput (events/s) | Speedup | Efficiency",
        "-------:|-----:|--------------:|------------:|---------------------:|--------:|----------:",
    ]
    for row in rows:
        lines.append(
            f"{row.workers:7d} | {row.runs:4d} | "
            f"{row.time.mean:13.4f} | {row.time.std:11.4f} | "
            f"{row.throughput:21.2f} | {row.speedup:7.3f} | "
            f"{row.efficiency:10.3f}"
        )
    return "\n".join(lines)


def build_schedule(
    workers: Iterable[int],
    runs: int,
    mode: str = "interleaved",
) -> list[tuple[int, int]]:
    """Build a reproducible worker/run schedule."""
    worker_counts = list(workers)
    if runs < 1:
        raise ValueError("runs must be positive.")
    if mode == "interleaved":
        return [
            (worker, run)
            for run in range(1, runs + 1)
            for worker in worker_counts
        ]
    if mode == "sequential":
        return [
            (worker, run)
            for worker in worker_counts
            for run in range(1, runs + 1)
        ]
    raise ValueError("mode must be 'interleaved' or 'sequential'.")


def partition_lag(
    start_offsets: dict[int, int],
    end_offsets: dict[int, int],
    committed_offsets: dict[int, int],
) -> dict[int, int]:
    """Return non-negative unprocessed lag for each partition."""
    result = {}
    for partition, end in end_offsets.items():
        committed = committed_offsets.get(partition, start_offsets.get(partition, 0))
        result[partition] = max(int(end) - int(committed), 0)
    return result


def parse_final_stats(output: str) -> dict[str, Any] | None:
    """Parse the final JSON statistics record from command output."""
    if not output:
        return None

    for line in reversed(output.splitlines()):
        line = line.strip()
        if not line:
            continue
        try:
            value = json.loads(line)
            if isinstance(value, dict):
                return value
        except (json.JSONDecodeError, TypeError):
            pass

        match = re.search(r"\{.*\}", line)
        if match:
            try:
                value = json.loads(match.group(0))
                if isinstance(value, dict):
                    return value
            except json.JSONDecodeError:
                pass

    return None


def summarize_samples(samples: Iterable[Sample | dict[str, Any]]) -> dict[str, float | int | None]:
    """Summarize resource-monitor samples."""
    normalized = []
    for sample in samples:
        if isinstance(sample, dict):
            normalized.append(sample)
        else:
            normalized.append(vars(sample))

    def values(*keys: str) -> list[float]:
        result = []
        for sample in normalized:
            for key in keys:
                value = sample.get(key)
                if value is not None:
                    result.append(float(value))
                    break
        return result

    cpu = values("system_cpu_percent", "system_cpu", "cpu_percent")
    rss = values("worker_rss_mb", "workers_rss_mb", "peak_workers_rss_mb")
    ram = values("system_ram_percent", "system_ram_percent_used", "ram_percent")
    lag = values("lag", "total_lag", "consumer_lag")

    return {
        "max_lag": int(max(lag)) if lag else None,
        "peak_system_cpu": max(cpu) if cpu else None,
        "mean_system_cpu": mean(cpu) if cpu else None,
        "peak_workers_rss_mb": max(rss) if rss else None,
        "peak_system_ram_percent": max(ram) if ram else None,
    }


def accounted_for(
    produced: int,
    processed: int,
    failed: int,
) -> bool:
    """Check that every delivered event was processed or rejected."""
    return produced == processed + failed


def append_csv(
    path: str | Path,
    rows: list[dict[str, Any]],
    fields: list[str] | None = None,
) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        return path

    fieldnames = fields or list(dict.fromkeys(
        key for row in rows for key in row
    ))
    write_header = not path.exists() or path.stat().st_size == 0

    with path.open("a", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames, extrasaction="ignore")
        if write_header:
            writer.writeheader()
        writer.writerows(rows)

    return path


def _convert_value(value: str) -> Any:
    if value == "":
        return None
    lowered = value.lower()
    if lowered in {"true", "false"}:
        return lowered == "true"
    try:
        if re.fullmatch(r"-?\d+", value):
            return int(value)
        number = float(value)
        if math.isfinite(number):
            return number
    except ValueError:
        pass
    return value


def load_runs(path: str | Path) -> list[dict[str, Any]]:
    path = Path(path)
    if not path.exists():
        return []
    with path.open("r", newline="", encoding="utf-8-sig") as file:
        return [
            {key: _convert_value(value) for key, value in row.items()}
            for row in csv.DictReader(file)
        ]


def load_series(path: str | Path) -> list[dict[str, Any]]:
    return load_runs(path)


def load_thread_rows(path: str | Path) -> list[dict[str, Any]]:
    return load_runs(path)


def thread_speedups(rows: list[dict[str, Any]]) -> dict[str, float]:
    """Calculate thread-mode speedups against the single-thread baseline."""
    valid = [
        row for row in rows
        if _is_correct(row)
        and str(row.get("mode", "")).lower() in {"thread", "threads", "threaded"}
    ]
    baseline_rows = [
        row for row in valid
        if int(row.get("consumers", row.get("threads", row.get("workers", 0)))) == 1
    ]
    baseline_values = [_throughput(row) for row in baseline_rows]
    baseline_values = [value for value in baseline_values if value > 0]
    if not baseline_values:
        return {}

    baseline = mean(baseline_values)
    result = {}
    for row in valid:
        count = int(row.get("consumers", row.get("threads", row.get("workers", 0))))
        throughput = _throughput(row)
        if count > 0 and throughput > 0:
            result[str(count)] = throughput / baseline
    return result


def latest_experiment_id(rows: list[dict[str, Any]]) -> str | None:
    if not rows:
        return None
    for row in reversed(rows):
        value = row.get("experiment_id")
        if value:
            return str(value)
    return None


def write_summary_csv(
    rows: list[ScalingRow],
    path: str | Path,
) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "workers", "runs", "mean_time_s", "std_time_s",
        "throughput_eps", "speedup", "efficiency",
    ]
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({
                "workers": row.workers,
                "runs": row.runs,
                "mean_time_s": row.time.mean,
                "std_time_s": row.time.std,
                "throughput_eps": row.throughput,
                "speedup": row.speedup,
                "efficiency": row.efficiency,
            })
    return path
