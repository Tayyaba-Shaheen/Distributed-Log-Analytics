"""Threaded producer-consumer access-log analyzer."""
from __future__ import annotations

import argparse
import os
import queue
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Iterator

from analyzer.counting import LogCounts, count_file
from analyzer.logformat import DEFAULT_LOG

QUEUE_SIZE = 1000
MODES = ("private", "shared")


class LockedCounts:
    """Shared counters protected by a lock."""

    def __init__(self):
        self.counts = LogCounts()
        self.lock = threading.Lock()

    def add_line(self, line: str) -> None:
        local = LogCounts()
        local.add_line(line)
        with self.lock:
            self.counts.merge(local)


@dataclass
class PipelineRun:
    counts: LogCounts
    seconds: float
    producers: int
    consumers: int
    mode: str
    queue_size: int
    per_consumer: list[int]


def split_ranges(path: Path | str, parts: int) -> list[tuple[int, int]]:
    """Divide a file into byte ranges aligned to line boundaries."""
    if parts < 1:
        raise ValueError("parts must be at least 1")

    size = os.path.getsize(path)
    if size == 0:
        return []

    bounds = [0]
    with open(path, "rb") as handle:
        for index in range(1, parts):
            handle.seek(size * index // parts)
            handle.readline()
            bounds.append(handle.tell())

    bounds.append(size)
    return [
        (start, end)
        for start, end in zip(bounds, bounds[1:])
        if end > start
    ]


def read_range(
    path: Path | str, start: int, end: int
) -> Iterator[str]:
    """Read complete lines within a byte range."""
    with open(path, "rb") as handle:
        handle.seek(start)
        position = start

        while position < end:
            raw = handle.readline()
            if not raw:
                break
            position += len(raw)
            yield raw.decode("utf-8", errors="replace")


def build_units(
    paths: Iterable[Path | str], producers: int
) -> list[tuple[Path | str, int, int]]:
    return [
        (path, start, end)
        for path in paths
        for start, end in split_ranges(path, producers)
    ]


def _produce(work: queue.Queue, lines_q: queue.Queue,
             errors: list[Exception]) -> None:
    try:
        while True:
            try:
                path, start, end = work.get_nowait()
            except queue.Empty:
                return

            for line in read_range(path, start, end):
                lines_q.put(line)
    except Exception as exc:
        errors.append(exc)


def _consume(
    lines_q: queue.Queue,
    counts: LogCounts,
    shared: LockedCounts | None,
    handled: list[int],
    index: int,
) -> None:
    total = 0

    while True:
        line = lines_q.get()
        if line is None:
            break

        if shared is None:
            counts.add_line(line)
        else:
            shared.add_line(line)

        total += 1

    handled[index] = total


def run_pipeline(
    paths: Iterable[Path | str],
    *,
    producers: int = 1,
    consumers: int = 2,
    mode: str = "private",
    queue_size: int = QUEUE_SIZE,
) -> PipelineRun:
    if producers < 1 or consumers < 1:
        raise ValueError("producers and consumers must each be at least 1")
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    if queue_size < 1:
        raise ValueError("queue_size must be at least 1")

    started = time.perf_counter()

    work = queue.Queue()
    for unit in build_units(list(paths), producers):
        work.put(unit)

    lines_q = queue.Queue(maxsize=queue_size)
    shared = LockedCounts() if mode == "shared" else None
    partials = [LogCounts() for _ in range(consumers)]
    handled = [0] * consumers
    errors: list[Exception] = []

    consumer_threads = [
        threading.Thread(
            target=_consume,
            args=(lines_q, partials[i], shared, handled, i),
            name=f"consumer-{i}",
            daemon=True,
        )
        for i in range(consumers)
    ]

    producer_threads = [
        threading.Thread(
            target=_produce,
            args=(work, lines_q, errors),
            name=f"producer-{i}",
            daemon=True,
        )
        for i in range(producers)
    ]

    for thread in consumer_threads + producer_threads:
        thread.start()

    for thread in producer_threads:
        thread.join()

    for _ in range(consumers):
        lines_q.put(None)

    for thread in consumer_threads:
        thread.join()

    if errors:
        raise RuntimeError("A producer thread failed") from errors[0]

    if shared is not None:
        merged = shared.counts
    else:
        merged = LogCounts()
        for partial in partials:
            merged.merge(partial)

    return PipelineRun(
        merged,
        time.perf_counter() - started,
        producers,
        consumers,
        mode,
        queue_size,
        handled,
    )


def print_report(counts: LogCounts, seconds: float, top: int) -> None:
    print("\nLOG ANALYSIS")
    print("------------")
    print(f"Total lines:   {counts.total_lines:,}")
    print(f"Valid lines:   {counts.valid_lines:,}")
    print(f"Invalid lines: {counts.invalid_lines:,}")
    print(f"Execution:     {seconds:.6f} seconds")

    print("\nHTTP status counts:")
    for status, amount in sorted(counts.status_counts.items()):
        print(f"  {status}: {amount:,}")

    print(f"\nTop {top} IP addresses:")
    for ip, amount in counts.top_ips(top):
        print(f"  {ip}: {amount:,}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Threaded producer-consumer log analyzer"
    )
    parser.add_argument("files", nargs="*")
    parser.add_argument("--producers", type=int, default=1)
    parser.add_argument("--consumers", type=int, default=2)
    parser.add_argument("--mode", choices=MODES, default="private")
    parser.add_argument("--queue-size", type=int, default=QUEUE_SIZE)
    parser.add_argument("--top", type=int, default=10)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args(argv)

    if not 1 <= args.producers <= 32:
        parser.error("producers must be between 1 and 32")
    if not 1 <= args.consumers <= 64:
        parser.error("consumers must be between 1 and 64")
    if args.queue_size < 1:
        parser.error("queue size must be at least 1")
    if args.top < 1:
        parser.error("top must be at least 1")

    files = [Path(item) for item in args.files] or [DEFAULT_LOG]
    missing = [str(path) for path in files if not path.is_file()]
    if missing:
        print(f"[FAIL] Missing log file(s): {', '.join(missing)}")
        return 1

    run = run_pipeline(
        files,
        producers=args.producers,
        consumers=args.consumers,
        mode=args.mode,
        queue_size=args.queue_size,
    )

    print(
        f"Pipeline: {run.producers} producer(s), "
        f"{run.consumers} consumer(s), "
        f"queue maxsize {run.queue_size}, mode {run.mode}"
    )
    print(
        "Lines handled per consumer: "
        + "  ".join(f"{amount:,}" for amount in run.per_consumer)
    )

    print_report(run.counts, run.seconds, args.top)

    if not args.verify:
        return 0

    serial_started = time.perf_counter()
    serial = LogCounts()
    for path in files:
        serial.merge(count_file(path))
    serial_seconds = time.perf_counter() - serial_started

    same = (
        run.counts.total_lines == serial.total_lines
        and run.counts.valid_lines == serial.valid_lines
        and run.counts.invalid_lines == serial.invalid_lines
        and run.counts.status_counts == serial.status_counts
        and run.counts.ip_counts == serial.ip_counts
    )

    print(
        f"\nSerial: {serial_seconds:.3f} s | "
        f"Pipeline: {run.seconds:.3f} s"
    )
    print(
        "[PASS] Pipeline results match serial results"
        if same
        else "[FAIL] Pipeline results differ from serial results"
    )
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
