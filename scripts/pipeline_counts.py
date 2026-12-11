
"""Snapshot and compare Kafka pipeline counters and PostgreSQL event counts."""

from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, TopicPartition

from common.config import load_database_settings, load_kafka_settings
from common.db import create_connection_pool
from common.group_info import get_group_snapshot


@dataclass
class PipelineSnapshot:
    timestamp: float
    input_offsets: dict[str, dict[str, int]]
    output_offsets: dict[str, dict[str, int]]
    failed_offsets: dict[str, dict[str, int]]
    database_events: int
    worker_lag: int
    aggregator_lag: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _topic_offsets(bootstrap_servers: str, topic: str) -> dict[str, dict[str, int]]:
    """Read low/high Kafka offsets for every partition."""
    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": f"pipeline-counts-{int(time.time() * 1000)}",
        "enable.auto.commit": False,
    })

    try:
        metadata = consumer.list_topics(topic, timeout=10)
        topic_metadata = metadata.topics.get(topic)

        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(f"Kafka topic unavailable: {topic}")

        result = {}

        for partition in sorted(topic_metadata.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition),
                timeout=10,
            )
            result[str(partition)] = {"low": low, "high": high}

        return result
    finally:
        consumer.close()


def _database_count() -> int:
    """Return the total number of distinct processed event IDs."""
    pool = create_connection_pool()

    try:
        with pool.connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) FROM processed_events")
                row = cursor.fetchone()
                return int(row[0])
    finally:
        pool.close()


def take_snapshot() -> PipelineSnapshot:
    """Capture Kafka offsets, consumer lag, and PostgreSQL row count."""
    kafka = load_kafka_settings()

    worker_group = kafka.consumer_group
    aggregator_group = "aggregator-group"

    input_offsets = _topic_offsets(
        kafka.bootstrap_servers,
        kafka.input_topic,
    )
    output_offsets = _topic_offsets(
        kafka.bootstrap_servers,
        kafka.output_topic,
    )
    failed_offsets = _topic_offsets(
        kafka.bootstrap_servers,
        kafka.failed_topic,
    )

    worker = get_group_snapshot(
        kafka.bootstrap_servers,
        worker_group,
        kafka.input_topic,
    )
    aggregator = get_group_snapshot(
        kafka.bootstrap_servers,
        aggregator_group,
        kafka.output_topic,
    )

    return PipelineSnapshot(
        timestamp=time.time(),
        input_offsets=input_offsets,
        output_offsets=output_offsets,
        failed_offsets=failed_offsets,
        database_events=_database_count(),
        worker_lag=worker.total_lag,
        aggregator_lag=aggregator.total_lag,
    )


def save_snapshot(snapshot: PipelineSnapshot, path: Path) -> None:
    """Write a snapshot as JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(snapshot.to_dict(), indent=2),
        encoding="utf-8",
    )


def load_snapshot(path: Path) -> PipelineSnapshot:
    """Load a previously saved snapshot."""
    data = json.loads(path.read_text(encoding="utf-8"))
    return PipelineSnapshot(**data)


def _total_messages(offsets: dict[str, dict[str, int]]) -> int:
    """Calculate the total end offset across all partitions."""
    return sum(values["high"] for values in offsets.values())


def compare_snapshots(
    before: PipelineSnapshot,
    after: PipelineSnapshot,
    sent: int,
    invalid: int,
) -> dict[str, Any]:
    """Compare snapshots against expected generated and valid event counts."""
    if sent < 0 or invalid < 0 or invalid > sent:
        raise ValueError("sent/invalid counts are inconsistent")

    input_delta = (
        _total_messages(after.input_offsets)
        - _total_messages(before.input_offsets)
    )
    output_delta = (
        _total_messages(after.output_offsets)
        - _total_messages(before.output_offsets)
    )
    failed_delta = (
        _total_messages(after.failed_offsets)
        - _total_messages(before.failed_offsets)
    )
    database_delta = after.database_events - before.database_events

    valid = sent - invalid

    checks = {
        "input_matches_sent": input_delta == sent,
        "database_matches_valid": database_delta == valid,
        "output_contains_valid_events": output_delta >= valid,
        "failed_contains_invalid_events": failed_delta >= invalid,
        "worker_lag_zero": after.worker_lag == 0,
        "aggregator_lag_zero": after.aggregator_lag == 0,
    }

    return {
        "sent": sent,
        "invalid": invalid,
        "expected_valid": valid,
        "input_delta": input_delta,
        "output_delta": output_delta,
        "failed_delta": failed_delta,
        "database_delta": database_delta,
        "worker_lag": after.worker_lag,
        "aggregator_lag": after.aggregator_lag,
        "checks": checks,
        "passed": all(checks.values()),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Snapshot and compare Kafka/PostgreSQL pipeline counts"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    snapshot_parser = subparsers.add_parser(
        "snapshot",
        help="Capture a pipeline snapshot",
    )
    snapshot_parser.add_argument(
        "--output",
        type=Path,
        default=Path("runtime/pipeline_before.json"),
    )

    compare_parser = subparsers.add_parser(
        "compare",
        help="Compare two snapshots against a generator run",
    )
    compare_parser.add_argument("--before", type=Path, required=True)
    compare_parser.add_argument("--after", type=Path, required=True)
    compare_parser.add_argument("--sent", type=int, required=True)
    compare_parser.add_argument("--invalid", type=int, default=0)

    args = parser.parse_args(argv)

    try:
        if args.command == "snapshot":
            snapshot = take_snapshot()
            save_snapshot(snapshot, args.output)
            print(json.dumps(snapshot.to_dict(), indent=2))
            print(f"\nSnapshot saved: {args.output}")
            return 0

        before = load_snapshot(args.before)
        after = load_snapshot(args.after)

        result = compare_snapshots(
            before,
            after,
            sent=args.sent,
            invalid=args.invalid,
        )
        print(json.dumps(result, indent=2))
        return 0 if result["passed"] else 1

    except Exception as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
