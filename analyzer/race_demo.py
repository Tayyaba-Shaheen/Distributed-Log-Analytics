"""Demonstrate a race condition and its correction using threading.Lock."""
from __future__ import annotations

import argparse
import sys
import threading
import time

EXPLANATION = """
Why it happens
  A counter increment involves reading a value, adding one, and writing it back.
  Threads can overlap these operations. Two threads may read the same old value
  and overwrite each other's updates. This causes lost increments.

How the lock fixes it
  threading.Lock allows only one thread at a time to perform the complete
  read-modify-write operation. Every increment sees the previous update.
"""


class SharedCounter:
    def __init__(self) -> None:
        self.value = 0


def _unsafe_worker(
    counter: SharedCounter, times: int, pause: float
) -> None:
    for _ in range(times):
        current = counter.value
        time.sleep(pause)
        counter.value = current + 1


def _safe_worker(
    counter: SharedCounter,
    lock: threading.Lock,
    times: int,
    pause: float,
) -> None:
    for _ in range(times):
        with lock:
            current = counter.value
            time.sleep(pause)
            counter.value = current + 1


def _run(threads: list[threading.Thread]) -> None:
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


def run_unsafe(
    threads: int = 4, times: int = 100, pause: float = 0.001
) -> int:
    counter = SharedCounter()
    workers = [
        threading.Thread(
            target=_unsafe_worker,
            args=(counter, times, pause),
        )
        for _ in range(threads)
    ]
    _run(workers)
    return counter.value


def run_safe(
    threads: int = 4, times: int = 100, pause: float = 0.001
) -> int:
    counter = SharedCounter()
    lock = threading.Lock()
    workers = [
        threading.Thread(
            target=_safe_worker,
            args=(counter, lock, times, pause),
        )
        for _ in range(threads)
    ]
    _run(workers)
    return counter.value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Demonstrate a race condition and its fix"
    )
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--times", type=int, default=100)
    parser.add_argument("--pause", type=float, default=0.001)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args(argv)

    if not 1 <= args.threads <= 64:
        parser.error("threads must be between 1 and 64")
    if not 1 <= args.times <= 10_000:
        parser.error("times must be between 1 and 10,000")
    if args.pause < 0:
        parser.error("pause cannot be negative")
    if not 1 <= args.rounds <= 20:
        parser.error("rounds must be between 1 and 20")

    expected = args.threads * args.times
    print(
        f"{args.threads} threads each increment {args.times} times. "
        f"Expected final value: {expected}\n"
    )

    print("WITHOUT a lock")
    for number in range(1, args.rounds + 1):
        value = run_unsafe(
            args.threads, args.times, args.pause
        )
        print(
            f"  round {number}: final value {value:>6} "
            f"lost updates: {expected - value}"
        )

    print("\nWITH threading.Lock")
    all_correct = True

    for number in range(1, args.rounds + 1):
        value = run_safe(
            args.threads, args.times, args.pause
        )
        correct = value == expected
        all_correct = all_correct and correct
        print(
            f"  round {number}: final value {value:>6} "
            f"{'correct' if correct else 'WRONG'}"
        )

    print("\n" + EXPLANATION)
    return 0 if all_correct else 1


if __name__ == "__main__":
    sys.exit(main())
