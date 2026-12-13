"""Generate realistic web-server access logs."""
from __future__ import annotations

import argparse
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from itertools import accumulate
from pathlib import Path
from typing import Iterator

from analyzer.logformat import DEFAULT_LOG, format_log_time

STATUS_CODES = (200, 404, 500)
STATUS_WEIGHTS = (88, 9, 3)
PAGES = (
    "/", "/index.html", "/products", "/products/{id}",
    "/products/{id}", "/search?q={word}", "/login", "/register",
    "/cart", "/checkout", "/payment", "/about", "/contact",
    "/images/logo.png", "/api/orders",
)
POST_PAGES = {"/login", "/register", "/checkout", "/payment"}
WORDS = ("laptop", "phone", "headphones", "keyboard",
         "mouse", "monitor", "watch", "camera")


def make_ip_pool(rng: random.Random, size: int) -> list[str]:
    pool: set[str] = set()
    while len(pool) < size:
        pool.add(
            f"{rng.randint(1, 223)}."
            f"{rng.randint(0, 255)}."
            f"{rng.randint(0, 255)}."
            f"{rng.randint(1, 254)}"
        )
    ips = sorted(pool)
    rng.shuffle(ips)
    return ips


def generate_lines(
    count: int,
    seed: int | None = None,
    ip_pool_size: int = 2000,
    start: datetime | None = None,
) -> Iterator[str]:
    rng = random.Random(seed)
    ips = make_ip_pool(rng, ip_pool_size)
    ip_weights = list(
        accumulate(1.0 / (rank + 1) for rank in range(len(ips)))
    )
    status_weights = list(accumulate(STATUS_WEIGHTS))
    moment = start or datetime(2026, 12, 1, tzinfo=timezone.utc)

    for _ in range(count):
        moment += timedelta(seconds=rng.random() * 2)
        ip = rng.choices(ips, cum_weights=ip_weights)[0]
        page = rng.choice(PAGES).format(
            id=rng.randint(1, 500),
            word=rng.choice(WORDS),
        )
        method = "POST" if page in POST_PAGES else "GET"
        status = rng.choices(
            STATUS_CODES, cum_weights=status_weights
        )[0]
        size = (
            rng.randint(200, 50_000)
            if status == 200
            else rng.randint(150, 600)
        )

        yield (
            f'{ip} - - [{format_log_time(moment)}] '
            f'"{method} {page} HTTP/1.1" {status} {size}'
        )


def generate_file(
    path: Path | str,
    lines: int,
    seed: int | None = None,
    ip_pool_size: int = 2000,
) -> int:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    written = 0

    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for line in generate_lines(lines, seed, ip_pool_size):
            handle.write(line + "\n")
            written += 1

    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate a web-server access log"
    )
    parser.add_argument("--lines", type=int, default=200_000)
    parser.add_argument("--output", default=str(DEFAULT_LOG))
    parser.add_argument("--seed", type=int)
    parser.add_argument("--ips", type=int, default=2000)
    args = parser.parse_args(argv)

    if not 1 <= args.lines <= 10_000_000:
        parser.error("--lines must be between 1 and 10,000,000")
    if not 1 <= args.ips <= 100_000:
        parser.error("--ips must be between 1 and 100,000")

    started = time.perf_counter()
    written = generate_file(
        args.output, args.lines, args.seed, args.ips
    )
    size_mb = Path(args.output).stat().st_size / 1024 / 1024

    print(
        f"Wrote {written:,} lines ({size_mb:.1f} MB) "
        f"to {args.output} in {time.perf_counter() - started:.1f} s"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
