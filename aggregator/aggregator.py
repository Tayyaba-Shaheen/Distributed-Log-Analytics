
"""Aggregator: consumes processed events, calculates statistics and stores them.

Offsets are committed only after the sink confirms the batch write.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, KafkaException, TopicPartition

from aggregator.sinks import JsonlSink, NullSink, PostgresSink, Sink, SinkError
from aggregator.stats import StatsCollector
from common.config import load_kafka_settings
from common.logging_setup import setup_logging
from common.shutdown import install_signal_handlers

log = logging.getLogger("aggregator")

PROJECT_ROOT = Path(__file__).resolve().parent.parent

REQUIRED_FIELDS = (
    "event_id",
    "event_type",
    "user_id",
    "service",
    "status",
    "worker_id",
    "processing_time_ms",
    "event_timestamp",
    "processed_timestamp",
)


def parse_processed_event(raw: bytes | None) -> dict[str, Any]:
    """Decode and validate one processed event."""
    try:
        data = json.loads(raw or b"")
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError(f"not valid JSON: {exc}") from None

    if not isinstance(data, dict):
        raise ValueError("record is not a JSON object")

    missing = [
        field for field in REQUIRED_FIELDS
        if data.get(field) is None or data.get(field) == ""
    ]

    if missing:
        raise ValueError(f"missing fields: {', '.join(missing)}")

    processing_ms = data["processing_time_ms"]

    if (
        isinstance(processing_ms, bool)
        or not isinstance(processing_ms, (int, float))
    ):
        raise ValueError("processing_time_ms is not a number")

    return data


def build_consumer(
    bootstrap_servers: str,
    group_id: str,
    client_id: str = "aggregator",
) -> Consumer:
    return Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "client.id": client_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 10000,
        "heartbeat.interval.ms": 3000,
        "max.poll.interval.ms": 300000,
    })


class Aggregator:
    def __init__(
        self,
        consumer,
        topic: str,
        sink: Sink,
        stats: StatsCollector | None = None,
        *,
        batch_size: int = 500,
        max_events: int | None = None,
        idle_exit: float | None = None,
        report_every: float = 5.0,
        retry_initial_delay: float = 1.0,
        retry_max_delay: float = 15.0,
    ):
        self.consumer = consumer
        self.topic = topic
        self.sink = sink
        self.stats = stats if stats is not None else StatsCollector()
        self.batch_size = batch_size
        self.max_events = max_events
        self.idle_exit = idle_exit
        self.report_every = report_every
        self.retry_initial_delay = retry_initial_delay
        self.retry_max_delay = retry_max_delay

        self.stop = threading.Event()
        self.rejected = 0
        self.consumed = 0
        self.sink_errors = 0

    def run(self) -> int:
        self.consumer.subscribe(
            [self.topic],
            on_assign=lambda c, p: log.info(
                "Assigned partitions: %s",
                sorted(x.partition for x in p),
            ),
            on_revoke=lambda c, p: log.info(
                "Partitions revoked: %s",
                sorted(x.partition for x in p),
            ),
        )

        log.info(
            "Aggregator started: topic=%s batch=%d sink=%s",
            self.topic,
            self.batch_size,
            type(self.sink).__name__,
        )

        started = time.monotonic()
        last_activity = started
        next_report = started + self.report_every

        try:
            while not self.stop.is_set():
                wanted = self.batch_size

                if self.max_events is not None:
                    wanted = min(
                        wanted,
                        self.max_events - self.consumed,
                    )

                    if wanted <= 0:
                        break

                batch = self._usable(
                    self.consumer.consume(
                        num_messages=wanted,
                        timeout=1.0,
                    )
                )

                now = time.monotonic()

                if batch:
                    last_activity = now

                    if not self._process_batch(batch):
                        break

                elif (
                    self.idle_exit is not None
                    and now - last_activity >= self.idle_exit
                ):
                    log.info(
                        "No messages for %.0f s; exiting (--idle-exit)",
                        self.idle_exit,
                    )
                    break

                if now >= next_report:
                    log.info(
                        "\n%s",
                        self.stats.format_summary(
                            now - started,
                            self.rejected,
                        ),
                    )
                    next_report = now + self.report_every

        finally:
            self._shutdown(started)

        return 0

    @staticmethod
    def _usable(messages) -> list:
        usable = []

        for msg in messages:
            err = msg.error()

            if err is None:
                usable.append(msg)
            elif err.fatal():
                raise KafkaException(err)
            else:
                log.warning("Consumer error: %s", err)

        return usable

    def _process_batch(self, batch: list) -> bool:
        """Store the batch before updating statistics and committing offsets."""
        events = []

        for msg in batch:
            try:
                events.append(parse_processed_event(msg.value()))
            except ValueError as exc:
                self.rejected += 1
                log.warning(
                    "Rejected record at partition %d offset %d: %s",
                    msg.partition(),
                    msg.offset(),
                    exc,
                )

        if events and not self._write_with_retry(events):
            return False

        for event in events:
            self.stats.add(event)

        self.consumed += len(batch)

        # Commit only after the sink confirms the write.
        self._commit(batch)

        return True

    def _write_with_retry(self, events: list[dict]) -> bool:
        delay = self.retry_initial_delay

        while True:
            try:
                self.sink.write(events)
                return True

            except SinkError as exc:
                self.sink_errors += 1

                log.error(
                    "Sink write failed: %s. Batch of %d NOT committed; "
                    "retrying in %.1f s",
                    exc,
                    len(events),
                    delay,
                )

                if self.stop.wait(delay):
                    log.warning(
                        "Stopping during retry: batch left uncommitted; "
                        "it will be re-delivered"
                    )
                    return False

                delay = min(
                    delay * 2,
                    self.retry_max_delay,
                )

    def _commit(self, batch: list) -> None:
        last: dict[tuple[str, int], int] = {}

        for msg in batch:
            key = (msg.topic(), msg.partition())
            last[key] = max(
                last.get(key, -1),
                msg.offset(),
            )

        offsets = [
            TopicPartition(topic, partition, offset + 1)
            for (topic, partition), offset in last.items()
        ]

        try:
            self.consumer.commit(
                offsets=offsets,
                asynchronous=False,
            )
        except KafkaException as exc:
            log.warning(
                "Offset commit failed (%s); records may be re-delivered",
                exc,
            )

    def _shutdown(self, started: float) -> None:
        log.info("Shutting down...")

        try:
            self.consumer.close()
        except Exception:
            log.exception("Error closing consumer")

        try:
            self.sink.close()
        except Exception:
            log.exception("Error closing sink")

        log.info(
            "\n%s",
            self.stats.format_summary(
                time.monotonic() - started,
                self.rejected,
            ),
        )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Processed-events aggregator"
    )

    parser.add_argument(
        "--sink",
        choices=("jsonl", "none", "postgres"),
        default="jsonl",
    )
    parser.add_argument(
        "--output",
        default=str(
            PROJECT_ROOT / "runtime" / "processed_events.jsonl"
        ),
        help="File used by the JSONL sink",
    )
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--max-events", type=int)
    parser.add_argument("--idle-exit", type=float)
    parser.add_argument("--report-every", type=float, default=5.0)

    args = parser.parse_args(argv)

    if args.batch_size <= 0:
        parser.error("--batch-size must be positive")

    if args.max_events is not None and args.max_events <= 0:
        parser.error("--max-events must be positive")

    if args.idle_exit is not None and args.idle_exit <= 0:
        parser.error("--idle-exit must be positive")

    if args.report_every <= 0:
        parser.error("--report-every must be positive")

    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    setup_logging("aggregator")

    settings = load_kafka_settings()

    group = (
        os.getenv("AGGREGATOR_GROUP", "aggregator-group").strip()
        or "aggregator-group"
    )

    consumer = build_consumer(
        settings.bootstrap_servers,
        group,
    )

    try:
        topics = consumer.list_topics(timeout=5).topics
    except KafkaException as exc:
        log.error(
            "Cannot reach Kafka at %s: %s",
            settings.bootstrap_servers,
            exc,
        )
        consumer.close()
        return 1

    if settings.output_topic not in topics:
        log.error(
            "Topic %s is missing. Run: python -m scripts.create_topics",
            settings.output_topic,
        )
        consumer.close()
        return 1

    if args.sink == "none":
        sink: Sink = NullSink()
    elif args.sink == "postgres":
        try:
            sink = PostgresSink()
        except Exception as exc:
            log.error(
                "Cannot start the PostgreSQL sink: %s. "
                "Check PostgreSQL with: docker compose ps",
                exc,
            )
            consumer.close()
            return 1
    else:
        sink = JsonlSink(args.output)

    aggregator = Aggregator(
        consumer,
        settings.output_topic,
        sink,
        batch_size=args.batch_size,
        max_events=args.max_events,
        idle_exit=args.idle_exit,
        report_every=args.report_every,
    )

    install_signal_handlers(aggregator.stop)

    try:
        return aggregator.run()
    except KafkaException as exc:
        log.error("Fatal Kafka error: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
