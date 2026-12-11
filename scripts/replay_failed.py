"""Safely inspect and optionally replay valid failed Kafka events."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import uuid

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from common.config import load_kafka_settings
from common.events import EventValidationError, parse_event

log = logging.getLogger("replay_failed")


def extract_event(record_value: bytes):
    """Extract and validate the original event from a failed-event record."""
    try:
        try:
            failure = json.loads(record_value)
        except json.JSONDecodeError as exc:
            raise ValueError(f"failure record is not valid JSON: {exc}") from None
        if not isinstance(failure, dict):
            raise ValueError("failure record is not a JSON object")

        raw_payload = failure.get("raw_payload")
        if not isinstance(raw_payload, str):
            raise ValueError("raw_payload is missing or is not a string")

        parse_event(raw_payload)

        original_key = failure.get("key")
        key = original_key.encode("utf-8") if original_key else None

        return key, raw_payload.encode("utf-8")

    except (ValueError, TypeError, UnicodeError) as exc:
        raise ValueError(str(exc)) from None


def main():
    parser = argparse.ArgumentParser(
        description="Inspect or replay valid events from failed-events."
    )
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Actually publish valid events to application-logs.",
    )
    parser.add_argument(
        "--max-records",
        type=int,
        default=0,
        help="Maximum records to inspect; 0 means all available records.",
    )
    args = parser.parse_args()

    if args.max_records < 0:
        parser.error("--max-records cannot be negative")

    settings = load_kafka_settings()
    group_id = f"failed-replay-{uuid.uuid4().hex}"

    consumer = Consumer({
        "bootstrap.servers": settings.bootstrap_servers,
        "group.id": group_id,
        "client.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    producer = None
    if args.publish:
        producer = Producer({
            "bootstrap.servers": settings.bootstrap_servers,
            "client.id": "failed-event-replay",
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 20000,
        })

    stats = {
        "scanned": 0,
        "valid": 0,
        "invalid": 0,
        "delivered": 0,
        "delivery_errors": 0,
    }

    def on_delivery(error, message):
        if error is not None:
            stats["delivery_errors"] += 1
            log.error("Replay delivery failed: %s", error)
        else:
            stats["delivered"] += 1

    try:
        metadata = consumer.list_topics(
            settings.failed_topic, timeout=10
        )
        topic_metadata = metadata.topics.get(settings.failed_topic)

        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(
                f"Cannot access topic {settings.failed_topic}"
            )

        assignments = []
        end_offsets = {}

        for partition in topic_metadata.partitions:
            tp = TopicPartition(settings.failed_topic, partition)
            low, high = consumer.get_watermark_offsets(
                tp, timeout=10
            )
            assignments.append(
                TopicPartition(settings.failed_topic, partition, low)
            )
            end_offsets[partition] = high

        consumer.assign(assignments)

        print(f"Failed topic: {settings.failed_topic}")
        print(f"Destination topic: {settings.input_topic}")
        print(f"Mode: {'PUBLISH' if args.publish else 'DRY RUN'}")
        print(f"Partitions: {len(assignments)}")
        print(f"Records available at start: "
              f"{sum(end_offsets[p] - tp.offset for p, tp in
                     ((tp.partition, tp) for tp in assignments))}")

        while True:
            if args.max_records and stats["scanned"] >= args.max_records:
                break

            positions = consumer.position(assignments)
            if all(
                position.offset >= end_offsets[position.partition]
                for position in positions
            ):
                break

            message = consumer.poll(0.5)
            if message is None:
                continue

            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(str(message.error()))

            stats["scanned"] += 1

            try:
                key, value = extract_event(message.value())
            except (ValueError, TypeError) as exc:
                stats["invalid"] += 1
                print(f"SKIP offset {message.offset()}: {exc}")
                continue

            stats["valid"] += 1

            if not args.publish:
                print(f"VALID offset {message.offset()} (dry run)")
                continue

            while True:
                try:
                    producer.produce(
                        settings.input_topic,
                        key=key,
                        value=value,
                        on_delivery=on_delivery,
                    )
                    break
                except BufferError:
                    producer.poll(0.5)

            producer.poll(0)

        if producer is not None:
            remaining = producer.flush(30)
            if remaining:
                stats["delivery_errors"] += remaining

    finally:
        consumer.close()

    print("\nReplay summary")
    for name, value in stats.items():
        print(f"{name}: {value}")

    if not args.publish:
        print("Nothing was published. Use --publish to replay valid records.")

    if stats["delivery_errors"]:
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())


