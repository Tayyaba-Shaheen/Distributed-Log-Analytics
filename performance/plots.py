"""Generate benchmark scaling and resource visualizations."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

PROJECT_ROOT = Path(__file__).resolve().parents[1]
from performance.analysis import (
    format_scaling_table,
    latest_experiment_id,
    load_runs,
    load_series,
    load_thread_rows,
    scaling_table,
    thread_speedups,
    write_summary_csv,
)


def make_graphs(
    runs: list[dict[str, Any]],
    series: list[dict[str, Any]],
    output_dir: str | Path,
    thread_rows: list[dict[str, Any]] | None = None,
) -> list[Path]:
    """Generate graphs from benchmark run and time-series records."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    table = scaling_table(runs)
    workers = [row.workers for row in table]

    chart_specs = [
        ("time_vs_workers.png", "Mean execution time", "Seconds",
         [row.time.mean for row in table]),
        ("throughput_vs_workers.png", "Throughput", "Events per second",
         [row.throughput for row in table]),
        ("speedup_vs_workers.png", "Speedup", "Speedup",
         [row.speedup for row in table]),
        ("efficiency_vs_workers.png", "Parallel efficiency", "Efficiency",
         [row.efficiency for row in table]),
    ]

    generated = []

    for filename, title, ylabel, values in chart_specs:
        fig, ax = plt.subplots(figsize=(8, 5))
        ax.plot(workers, values, marker="o")
        ax.set_title(title + " vs worker count")
        ax.set_xlabel("Worker processes")
        ax.set_ylabel(ylabel)
        ax.set_xticks(workers)
        ax.grid(True, alpha=0.3)
        fig.tight_layout()

        path = output_dir / filename
        fig.savefig(path, dpi=150)
        plt.close(fig)
        generated.append(path)

    if series:
        grouped: dict[int, list[dict[str, Any]]] = {}
        for point in series:
            worker_count = int(point.get("workers", 0))
            grouped.setdefault(worker_count, []).append(point)

        fig, ax = plt.subplots(figsize=(9, 5))
        for worker_count, points in sorted(grouped.items()):
            points = sorted(points, key=lambda item: float(item.get("t_s", 0)))
            times = [float(item.get("t_s", 0)) for item in points]
            lags = [float(item.get("lag", 0) or 0) for item in points]
            ax.plot(times, lags, label=f"{worker_count} worker(s)")

        ax.set_title("Consumer lag over time")
        ax.set_xlabel("Elapsed time (seconds)")
        ax.set_ylabel("Consumer lag (events)")
        ax.legend()
        ax.grid(True, alpha=0.3)
        fig.tight_layout()

        path = output_dir / "lag_over_time.png"
        fig.savefig(path, dpi=150)
        plt.close(fig)
        generated.append(path)

    if thread_rows:
        speedups = thread_speedups(thread_rows)
        if speedups:
            labels = list(speedups)
            values = [speedups[key] for key in labels]

            fig, ax = plt.subplots(figsize=(8, 5))
            ax.bar(labels, values)
            ax.set_title("Thread scaling speedup")
            ax.set_xlabel("Thread count")
            ax.set_ylabel("Speedup")
            ax.grid(True, axis="y", alpha=0.3)
            fig.tight_layout()

            path = output_dir / "threads_vs_processes.png"
            fig.savefig(path, dpi=150)
            plt.close(fig)
            generated.append(path)

    return generated


def generate_for_experiment(
    experiment_id: str,
    results_dir: str | Path | None = None,
) -> list[Path]:
    results_dir = Path(results_dir or PROJECT_ROOT / "results")
    runs_path = results_dir / "benchmark_runs.csv"
    series_path = results_dir / "benchmark_timeseries.csv"
    thread_path = results_dir / "docs" / "thread_benchmark.csv"

    runs = [
        row for row in load_runs(runs_path)
        if str(row.get("experiment_id", "")) == str(experiment_id)
    ]
    series = [
        row for row in load_series(series_path)
        if str(row.get("experiment_id", "")) == str(experiment_id)
    ]
    thread_rows = load_thread_rows(thread_path)

    if not runs:
        raise ValueError(f"No benchmark runs found for {experiment_id!r}.")

    output_dir = results_dir / "graphs" / str(experiment_id)
    generated = make_graphs(runs, series, output_dir, thread_rows)

    table = scaling_table(runs)
    write_summary_csv(table, output_dir / "scaling_summary.csv")
    print(format_scaling_table(table))
    return generated


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate benchmark graphs.")
    parser.add_argument("--experiment-id")
    parser.add_argument("--results-dir", type=Path)
    args = parser.parse_args(argv)

    results_dir = Path(args.results_dir or PROJECT_ROOT / "results")
    rows = load_runs(results_dir / "benchmark_runs.csv")

    experiment_id = args.experiment_id or latest_experiment_id(rows)
    if not experiment_id:
        parser.error("No experiment ID supplied or found in benchmark data.")

    generated = generate_for_experiment(experiment_id, results_dir)
    print("Generated graphs:")
    for path in generated:
        print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

