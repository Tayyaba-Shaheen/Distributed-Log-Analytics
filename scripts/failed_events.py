
"""Inspect, inject, and safely replay failed Kafka events."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from common.config import load_kafka_settings
from common.events import EventFactory, parse_event, serialize_event
from worker.processing import build_failure

log = logging.getLogger("failed_events")

DEFAULT_LEDGER = Path("runtime/replayed_failures.json")


def extract_event(record_value: bytes) -> tuple[bytes | None, bytes]:
    """Extract and validate an original event from a failure record."""
    try:
        failure = json.loads(record_value)
    except (json.JSONDecodeError, UnicodeError):
        raise ValueError("failure record is not valid JSON") from None

    if not isinstance(failure, dict):
        raise ValueError("failure record is not a JSON object")

    raw_payload = failure.get("raw_payload")
    if not isinstance(raw_payload, str):
        raise ValueError("raw_payload is missing or is not a string")

    parse_event(raw_payload)

    original_key = failure.get("key")
    if original_key is not None and not isinstance(original_key, str):
        raise ValueError("original key is not a string")

    key = original_key.encode("utf-8") if original_key else None
    return key, raw_payload.encode("utf-8")


def load_ledger(path: Path) -> dict[str, Any]:
    """Load the replay ledger, or return an empty ledger."""
    if not path.exists():
        return {}

    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Cannot read replay ledger {path}: {exc}") from exc

    if not isinstance(data, dict):
        raise RuntimeError("Replay ledger must contain a JSON object")

    return data


def save_ledger(path: Path, ledger: dict[str, Any]) -> None:
    """Atomically save the replay ledger."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(ledger, temporary, indent=2)
            temporary.write("\n")
            temporary.flush()
            os.fsync(temporary.fileno())

        os.replace(temporary_path, path)

    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def scan_failed_topic(
    max_records: int = 0,
):
    """Yield failed-topic records from their current retained offsets."""
    settings = load_kafka_settings()
    group_id = "failed-events-inspector"

    consumer = Consumer({
        "bootstrap.servers": settings.bootstrap_servers,
        "group.id": group_id,
        "client.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    try:
        metadata = consumer.list_topics(settings.failed_topic, timeout=10)
        topic_metadata = metadata.topics.get(settings.failed_topic)

        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(
                f"Cannot access failed topic: {settings.failed_topic}"
            )

        assignments = []
        end_offsets = {}
        progress = {}

        for partition in sorted(topic_metadata.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(settings.failed_topic, partition),
                timeout=10,
            )
            assignments.append(
                TopicPartition(settings.failed_topic, partition, low)
            )
            end_offsets[partition] = high
            progress[partition] = low

        if not assignments:
            return

        consumer.assign(assignments)

        scanned = 0

        while not all(
            progress[p] >= end_offsets[p]
            for p in end_offsets
        ):
            if max_records and scanned >= max_records:
                break

            message = consumer.poll(0.5)

            if message is None:
                for position in consumer.position(assignments):
                    if position.offset >= 0:
                        progress[position.partition] = max(
                            progress[position.partition],
                            position.offset,
                        )
                continue

            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    progress[message.partition()] = max(
                        progress[message.partition()],
                        message.offset(),
                    )
                    continue
                raise RuntimeError(str(message.error()))

            partition = message.partition()
            progress[partition] = message.offset() + 1
            scanned += 1

            yield message

    finally:
        consumer.close()


def command_summary(args: argparse.Namespace) -> int:
    """Summarize valid and invalid failed records."""
    stats = {
        "scanned": 0,
        "valid": 0,
        "invalid": 0,
    }

    for message in scan_failed_topic(args.max_records):
        stats["scanned"] += 1

        try:
            extract_event(message.value())
            stats["valid"] += 1
        except (ValueError, TypeError):
            stats["invalid"] += 1

    print("Failed-event summary")
    for name, value in stats.items():
        print(f"{name}: {value}")

    print(f"replayable: {stats['valid']}")
    return 0


def command_show(args: argparse.Namespace) -> int:
    """Display selected failed records without publishing them."""
    shown = 0

    for message in scan_failed_topic(args.max_records):
        try:
            failure = json.loads(message.value())
        except (json.JSONDecodeError, UnicodeError):
            failure = {"error": "Malformed failure record"}

        try:
            extract_event(message.value())
            validity = "VALID"
        except (ValueError, TypeError):
            validity = "INVALID"

        print(
            f"\nPartition: {message.partition()} "
            f"Offset: {message.offset()} Status: {validity}"
        )
        print(json.dumps(failure, indent=2, ensure_ascii=False))
        shown += 1

    print(f"\nRecords displayed: {shown}")
    return 0


def command_inject_demo(args: argparse.Namespace) -> int:
    """Inject controlled valid events wrapped as failure records."""
    settings = load_kafka_settings()
    factory = EventFactory(seed=args.seed)

    producer = Producer({
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": "stage9-failed-event-demo",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    })

    stats = {"created": 0, "delivered": 0, "errors": 0}

    def on_delivery(error, message):
        if error is not None:
            stats["errors"] += 1
            log.error("Demo failure delivery error: %s", error)
        else:
            stats["delivered"] += 1

    try:
        for _ in range(args.count):
            event = factory.create_event()
            payload = serialize_event(event)
            key = event["user_id"].encode("utf-8")

            failure = build_failure(
                raw=payload,
                key=key,
                reason="stage9 controlled replay demonstration",
                worker_id="stage9-demo",
                topic=settings.input_topic,
                partition=-1,
                offset=-1,
            )

            while True:
                try:
                    producer.produce(
                        settings.failed_topic,
                        key=key,
                        value=json.dumps(failure).encode("utf-8"),
                        on_delivery=on_delivery,
                    )
                    stats["created"] += 1
                    break
                except BufferError:
                    producer.poll(0.5)

            producer.poll(0)

        remaining = producer.flush(30)
        if remaining:
            stats["errors"] += remaining

    except Exception:
        producer.flush(10)
        raise

    print("Demo injection summary")
    for name, value in stats.items():
        print(f"{name}: {value}")

    return 1 if stats["errors"] else 0


def command_replay(args: argparse.Namespace) -> int:
    """Replay valid failed events, tracking successful deliveries."""
    settings = load_kafka_settings()
    ledger = load_ledger(args.ledger)

    stats = {
        "scanned": 0,
        "valid": 0,
        "invalid": 0,
        "already_replayed": 0,
        "would_replay": 0,
        "delivered": 0,
        "delivery_errors": 0,
    }

    producer = None
    if args.execute:
        producer = Producer({
            "bootstrap.servers": settings.bootstrap_servers,
            "client.id": "stage9-failed-event-replay",
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 30000,
        })

    for message in scan_failed_topic(args.max_records):
        stats["scanned"] += 1
        record_id = f"{message.partition()}:{message.offset()}"

        try:
            key, payload = extract_event(message.value())
        except (ValueError, TypeError):
            stats["invalid"] += 1
            continue

        stats["valid"] += 1

        if record_id in ledger:
            stats["already_replayed"] += 1
            continue

        stats["would_replay"] += 1

        if producer is None:
            continue

        delivery_result = {"done": False, "error": None}

        def on_delivery(error, delivered_message):
            delivery_result["done"] = True
            delivery_result["error"] = error

        while True:
            try:
                producer.produce(
                    settings.input_topic,
                    key=key,
                    value=payload,
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.5)

        while not delivery_result["done"]:
            producer.poll(0.5)

        if delivery_result["error"] is not None:
            stats["delivery_errors"] += 1
            log.error(
                "Replay failed for failed-topic record %s: %s",
                record_id,
                delivery_result["error"],
            )
            continue

        # Persist only after Kafka confirms successful delivery.
        event = parse_event(payload)
        ledger[record_id] = {
            "event_id": event["event_id"],
            "replayed_at": datetime.now(timezone.utc).isoformat(),
        }
        save_ledger(args.ledger, ledger)
        stats["delivered"] += 1

    if producer is not None:
        remaining = producer.flush(30)
        if remaining:
            stats["delivery_errors"] += remaining

    print("Replay summary")
    for name, value in stats.items():
        print(f"{name}: {value}")

    if not args.execute:
        print("DRY RUN: nothing was published.")
        print("Use --execute to publish valid, not-yet-replayed records.")

    return 1 if stats["delivery_errors"] else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Inspect and safely replay failed Kafka events."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    summary_parser = subparsers.add_parser(
        "summary",
        help="Count valid and invalid failed records.",
    )
    summary_parser.add_argument("--max-records", type=int, default=0)
    summary_parser.set_defaults(func=command_summary)

    show_parser = subparsers.add_parser(
        "show",
        help="Display failed records.",
    )
    show_parser.add_argument("--max-records", type=int, default=20)
    show_parser.set_defaults(func=command_show)

    inject_parser = subparsers.add_parser(
        "inject-demo",
        help="Inject valid demonstration events into the failed topic.",
    )
    inject_parser.add_argument("--count", type=int, default=20)
    inject_parser.add_argument("--seed", type=int, default=903)
    inject_parser.set_defaults(func=command_inject_demo)

    replay_parser = subparsers.add_parser(
        "replay",
        help="Preview or execute safe replay of valid failed events.",
    )
    replay_parser.add_argument("--execute", action="store_true")
    replay_parser.add_argument("--max-records", type=int, default=0)
    replay_parser.add_argument("--ledger", type=Path, default=DEFAULT_LEDGER)
    replay_parser.set_defaults(func=command_replay)

    args = parser.parse_args(argv)

    if hasattr(args, "max_records") and args.max_records < 0:
        parser.error("--max-records cannot be negative")

    if args.command == "inject-demo" and args.count <= 0:
        parser.error("--count must be positive")

    try:
        return args.func(args)
    except Exception as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
