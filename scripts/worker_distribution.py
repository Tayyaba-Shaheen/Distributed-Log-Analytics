"""Count processed events per worker from Kafka."""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid

from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Iterable, Iterator

from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaException,
    TopicPartition,
)

from common.config import load_kafka_settings
from common.logging_setup import setup_logging


def count_by_worker(
    events: Iterable[dict],
    since: datetime | None = None,
) -> Counter:
    counts = Counter()

    for event in events:
        worker = event.get("worker_id")

        if not worker:
            continue

        if since is not None:
            try:
                timestamp = datetime.fromisoformat(
                    event["processed_timestamp"]
                )

                if timestamp < since:
                    continue

            except (KeyError, ValueError, TypeError):
                continue

        counts[worker] += 1

    return counts


def read_topic(
    bootstrap: str,
    topic: str,
    idle_limit: float = 10.0,
) -> Iterator[dict]:

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"distribution-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )

    try:
        partitions = consumer.list_topics(
            topic,
            timeout=10,
        ).topics[topic].partitions

        last_offset = {}

        for partition in partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition),
                timeout=10,
            )

            if high > low:
                last_offset[partition] = high - 1

        if not last_offset:
            return

        consumer.assign(
            [
                TopicPartition(topic, partition, OFFSET_BEGINNING)
                for partition in last_offset
            ]
        )

        remaining = set(last_offset)
        last_progress = time.monotonic()

        while remaining and time.monotonic() - last_progress < idle_limit:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                continue

            last_progress = time.monotonic()

            try:
                yield json.loads(message.value())
            except ValueError:
                pass

            if message.offset() >= last_offset[message.partition()]:
                remaining.discard(message.partition())

    finally:
        consumer.close()


def main(argv: list[str] | None = None) -> int:

    parser = argparse.ArgumentParser(
        description="Count events processed by each worker"
    )

    parser.add_argument(
        "--since-minutes",
        type=float,
        help="only count recent events",
    )

    args = parser.parse_args(argv)

    if args.since_minutes is not None and args.since_minutes <= 0:
        parser.error("--since-minutes must be greater than zero")

    setup_logging("worker_distribution")

    settings = load_kafka_settings()

    since = (
        datetime.now(timezone.utc)
        - timedelta(minutes=args.since_minutes)
        if args.since_minutes
        else None
    )

    try:
        counts = count_by_worker(
            read_topic(
                settings.bootstrap_servers,
                settings.output_topic,
            ),
            since,
        )

    except KafkaException as exc:
        print(f"[FAIL] Kafka error: {exc}")
        return 1

    total = sum(counts.values())

    window = (
        f"last {args.since_minutes:g} min"
        if since
        else "all time"
    )

    print(f"Events per worker ({settings.output_topic}, {window}):")

    for worker, count in sorted(counts.items()):
        percentage = count / total if total else 0
        print(f"  {worker:<14}{count:>8}  ({percentage:6.1%})")

    print(f"  {'total':<14}{total:>8}")

    return 0


if __name__ == "__main__":
    sys.exit(main())