"""Benchmark serial and threaded log analysis."""
from __future__ import annotations

import argparse
import csv
import os
import statistics
import sys
import time
from datetime import datetime
from pathlib import Path

from analyzer.logformat import DEFAULT_LOG, ROOT
from analyzer.pipeline import MODES, run_pipeline
from analyzer.serial import analyze

HEADER = (
    "timestamp", "python", "gil_enabled", "cpu_count", "file",
    "lines", "mode", "producers", "consumers", "run",
    "seconds", "correct",
)


def same_results(first, second) -> bool:
    return (
        first.total_lines == second.total_lines
        and first.valid_lines == second.valid_lines
        and first.invalid_lines == second.invalid_lines
        and first.status_counts == second.status_counts
        and first.ip_counts == second.ip_counts
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark serial and threaded log analysis"
    )
    parser.add_argument("--file", default=str(DEFAULT_LOG))
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--consumers", type=int, nargs="+", default=[1, 2, 4])
    parser.add_argument("--producers", type=int, default=1)
    parser.add_argument("--modes", nargs="+", choices=MODES, default=list(MODES))
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument(
        "--csv", default=str(ROOT / "results" / "thread_benchmark.csv")
    )
    args = parser.parse_args(argv)

    if args.runs < 1 or args.producers < 1:
        parser.error("runs and producers must be at least 1")
    if any(value < 1 for value in args.consumers):
        parser.error("consumer counts must be at least 1")
    if args.warmup < 0:
        parser.error("warmup cannot be negative")

    path = Path(args.file)
    if not path.is_file():
        print(f"[FAIL] File not found: {path}")
        return 1

    gil_enabled = (
        sys._is_gil_enabled()
        if hasattr(sys, "_is_gil_enabled")
        else True
    )
    timestamp = datetime.now().isoformat(timespec="seconds")
    metadata = (
        timestamp,
        sys.version.split()[0],
        gil_enabled,
        os.cpu_count(),
        path.name,
    )

    rows = []
    summaries = []

    for _ in range(args.warmup):
        analyze(path)

    reference = None
    serial_times = []

    for run_number in range(1, args.runs + 1):
        counts, elapsed = analyze(path)
        reference = counts
        serial_times.append(elapsed)
        rows.append((
            *metadata, counts.total_lines, "serial", 0, 0,
            run_number, round(elapsed, 6), True,
        ))

    serial_mean = statistics.fmean(serial_times)
    summaries.append((
        "serial", 0, 0, serial_times, serial_mean, 1.0, True
    ))

    print(
        f"Serial baseline: {reference.total_lines:,} lines, "
        f"mean {serial_mean:.3f} seconds",
        flush=True,
    )

    all_correct = True

    for mode in args.modes:
        for consumers in args.consumers:
            times = []
            configuration_correct = True

            for run_number in range(1, args.runs + 1):
                result = run_pipeline(
                    [path],
                    producers=args.producers,
                    consumers=consumers,
                    mode=mode,
                )

                correct = same_results(result.counts, reference)
                configuration_correct &= correct
                times.append(result.seconds)

                rows.append((
                    *metadata,
                    reference.total_lines,
                    mode,
                    args.producers,
                    consumers,
                    run_number,
                    round(result.seconds, 6),
                    correct,
                ))

            mean = statistics.fmean(times)
            speedup = serial_mean / mean
            all_correct &= configuration_correct

            summaries.append((
                mode, args.producers, consumers,
                times, mean, speedup, configuration_correct,
            ))

            print(
                f"{mode:<8} consumers={consumers}: "
                f"mean {mean:.3f} seconds",
                flush=True,
            )

    print(
        f"\nPython {metadata[1]} | GIL enabled: {gil_enabled} | "
        f"CPU count: {metadata[3]} | "
        f"File: {path.name} ({reference.total_lines:,} lines)\n"
    )

    print(
        f"{'Mode':<9}{'Prod':>6}{'Cons':>6}  "
        f"{'Run times (s)':<25}{'Mean':>9}{'Speedup':>10}  Correct"
    )

    for mode, producers, consumers, times, mean, speedup, correct in summaries:
        run_text = "  ".join(f"{value:.3f}" for value in times)
        print(
            f"{mode:<9}{producers:>6}{consumers:>6}  "
            f"{run_text:<25}{mean:>9.3f}{speedup:>9.2f}x  "
            f"{'yes' if correct else 'NO'}"
        )

    print(
        "\nSpeedup = serial mean / threaded mean. "
        "Below 1.00x means slower than serial."
    )

    target = Path(args.csv)
    target.parent.mkdir(parents=True, exist_ok=True)
    new_file = not target.exists()

    with target.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        if new_file:
            writer.writerow(HEADER)
        writer.writerows(rows)

    print(f"Saved {len(rows)} measurement rows to {target}")
    return 0 if all_correct else 1


if __name__ == "__main__":
    sys.exit(main())
