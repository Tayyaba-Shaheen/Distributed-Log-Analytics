
"""Measure CPU workload duration for worker performance experiments."""

from __future__ import annotations

import argparse
import statistics
import time

from worker.processing import simulate_cpu_work


def calibrate(iterations: int, repeats: int) -> None:
    timings = []

    for run in range(repeats):
        started = time.perf_counter()
        simulate_cpu_work(iterations)
        elapsed_ms = (time.perf_counter() - started) * 1000
        timings.append(elapsed_ms)

        print(f"Run {run + 1}: {elapsed_ms:.3f} ms")

    print("\nCalibration results")
    print(f"Iterations: {iterations:,}")
    print(f"Repeats: {repeats}")
    print(f"Average: {statistics.mean(timings):.3f} ms")
    print(f"Median: {statistics.median(timings):.3f} ms")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Calibrate simulated worker CPU workload"
    )
    parser.add_argument(
        "--iterations",
        type=int,
        default=10000,
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=5,
    )

    args = parser.parse_args()

    if args.iterations < 0:
        parser.error("--iterations must be >= 0")

    if args.repeats <= 0:
        parser.error("--repeats must be positive")

    calibrate(args.iterations, args.repeats)


if __name__ == "__main__":
    main()
