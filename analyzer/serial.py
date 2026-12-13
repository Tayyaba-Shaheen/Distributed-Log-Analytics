"""Single-threaded baseline log analyzer."""
from __future__ import annotations

import argparse
import time
from pathlib import Path

from analyzer.counting import count_file
from analyzer.logformat import DEFAULT_LOG


def analyze(path: str | Path):
    started = time.perf_counter()
    counts = count_file(path)
    elapsed = time.perf_counter() - started
    return counts, elapsed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Serial access-log analyzer")
    parser.add_argument("--input", default=str(DEFAULT_LOG))
    args = parser.parse_args(argv)

    path = Path(args.input)
    if not path.is_file():
        parser.error(f"log file does not exist: {path}")

    counts, elapsed = analyze(path)

    print("\nSERIAL LOG ANALYSIS")
    print("-------------------")
    print(f"File:          {path}")
    print(f"Total lines:   {counts.total_lines:,}")
    print(f"Valid lines:   {counts.valid_lines:,}")
    print(f"Invalid lines: {counts.invalid_lines:,}")
    print(f"Execution:     {elapsed:.6f} seconds")

    print("\nHTTP status counts:")
    for status, amount in sorted(counts.status_counts.items()):
        print(f"  {status}: {amount:,}")

    print("\nTop 10 IP addresses:")
    for ip, amount in counts.top_ips(10):
        print(f"  {ip}: {amount:,}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
