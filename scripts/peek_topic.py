"""Look inside a topic without disturbing any consumer group.

    python -m scripts.peek_topic application-logs --max 5
"""
from __future__ import annotations

import argparse
import sys
import uuid

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, TopicPartition

from common.config import load_kafka_settings
from common.logging_setup import setup_logging


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Show message counts per partition and a few sample messages")
    ap.add_argument("topic")
    ap.add_argument("--max", type=int, default=5, help="how many sample messages to print")
    args = ap.parse_args(argv)
    setup_logging("peek_topic")

    bootstrap = load_kafka_settings().bootstrap_servers
    # A throw-away group id and no offset commits: peeking never affects real consumers.
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"peek-{uuid.uuid4().hex[:8]}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    try:
        topic_meta = consumer.list_topics(args.topic, timeout=10).topics.get(args.topic)
        if topic_meta is None or topic_meta.error is not None:
            print(f"Topic {args.topic!r} not found")
            return 1

        partitions = sorted(topic_meta.partitions)
        print(f"Topic {args.topic}: {len(partitions)} partition(s)")
        total = 0
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(args.topic, p), timeout=10)
            print(f"  partition {p}: {high - low} messages")
            total += high - low
        print(f"  total: {total}")
        if total == 0 or args.max <= 0:
            return 0

        consumer.assign([TopicPartition(args.topic, p, OFFSET_BEGINNING) for p in partitions])
        print("\nSample messages:")
        shown, empty_polls = 0, 0
        while shown < args.max and empty_polls < 5:
            msg = consumer.poll(1.0)
            if msg is None:
                empty_polls += 1
                continue
            if msg.error():
                print(f"  error: {msg.error()}")
                continue
            shown += 1
            text = msg.value().decode("utf-8", "replace")
            print(f"  [partition {msg.partition()} offset {msg.offset()}] key={msg.key()!r}")
            print(f"    {text[:300]}")
        return 0
    except KafkaException as exc:
        print(f"[FAIL] Kafka error: {exc}")
        return 1
    finally:
        consumer.close()


if __name__ == "__main__":
    sys.exit(main())