
"""Kafka worker: consumes, processes and publishes log events."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import threading
import time
from dataclasses import dataclass

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from common.config import KafkaSettings, get_worker_id, load_kafka_settings
from common.events import (
    EventValidationError,
    serialize_event,
    utc_now_iso,
)
from common.logging_setup import setup_logging
from common.shutdown import install_signal_handlers
from worker.heartbeat import ResourceSampler, build_heartbeat
from worker.processing import build_failure, process_message

log = logging.getLogger("log_worker")

REPORT_INTERVAL_S = 5.0


class PublishError(Exception):
    """Raised when Kafka does not confirm all published messages."""


@dataclass
class WorkerStats:
    processed: int = 0
    failed: int = 0
    publish_errors: int = 0
    commit_errors: int = 0
    batches: int = 0
    total_processing_ms: float = 0.0

    @property
    def total(self) -> int:
        return self.processed + self.failed

    @property
    def avg_processing_ms(self) -> float:
        return (
            self.total_processing_ms / self.processed
            if self.processed else 0.0
        )


@dataclass
class BatchResult:
    processed: int = 0
    failed: int = 0
    processing_ms: float = 0.0


def _log_kafka_error(err) -> None:
    log.warning("Kafka client error: %s", err)


def build_consumer(settings: KafkaSettings, worker_id: str) -> Consumer:
    return Consumer({
        "bootstrap.servers": settings.bootstrap_servers,
        "group.id": settings.consumer_group,
        "client.id": worker_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 10000,
        "heartbeat.interval.ms": 3000,
        "max.poll.interval.ms": 300000,
        "error_cb": _log_kafka_error,
    })


def build_producer(settings: KafkaSettings, worker_id: str) -> Producer:
    return Producer({
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": f"{worker_id}-producer",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 50000,
        "message.timeout.ms": 20000,
        "error_cb": _log_kafka_error,
    })


class LogWorker:

    def __init__(
        self,
        settings,
        worker_id: str,
        consumer,
        producer,
        *,
        batch_size: int = 100,
        cpu_work: int = 0,
        max_events: int | None = None,
        idle_exit: float | None = None,
        retry_initial_delay: float = 1.0,
        retry_max_delay: float = 15.0,
        heartbeat_interval: float = 5.0,
    ):
        self.settings = settings
        self.worker_id = worker_id
        self.consumer = consumer
        self.producer = producer
        self.batch_size = batch_size
        self.cpu_work = cpu_work
        self.max_events = max_events
        self.idle_exit = idle_exit
        self.retry_initial_delay = retry_initial_delay
        self.retry_max_delay = retry_max_delay
        self.stop = threading.Event()
        self.stats = WorkerStats()
        self._started = time.monotonic()
        self._heartbeat_interval = heartbeat_interval
        self._partitions: list[int] = []
        self._started_at = utc_now_iso()
        self._resource_sampler = ResourceSampler()
        self._next_heartbeat = time.monotonic() + heartbeat_interval

    def run(self) -> int:
        self.consumer.subscribe(
            [self.settings.input_topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
            on_lost=self._on_lost,
        )

        log.info(
            "Worker %s started: group=%s topic=%s batch=%d cpu_work=%d",
            self.worker_id,
            self.settings.consumer_group,
            self.settings.input_topic,
            self.batch_size,
            self.cpu_work,
        )

        self._started = time.monotonic()
        last_activity = self._started
        next_report = self._started + REPORT_INTERVAL_S

        try:
            while not self.stop.is_set():
                wanted = self.batch_size

                if self.max_events is not None:
                    wanted = min(
                        wanted,
                        self.max_events - self.stats.total,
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
                    self._process_batch(batch)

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
                    self._log_progress()
                    next_report = now + REPORT_INTERVAL_S
                if (
                    self._heartbeat_interval > 0
                    and now >= self._next_heartbeat
                ):
                    self._send_heartbeat("running")
                    self._next_heartbeat = now + self._heartbeat_interval

        finally:
            self._shutdown()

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

    def _process_batch(self, batch: list) -> None:
        delay = self.retry_initial_delay

        while True:
            try:
                result = self._publish_batch(batch)
                break

            except PublishError as exc:
                self.stats.publish_errors += 1

                log.error(
                    "Publish failed: %s. Batch NOT committed; retrying in %.1f s",
                    exc,
                    delay,
                )

                if self.stop.wait(delay):
                    log.warning(
                        "Stopping during retry; batch will be re-delivered"
                    )
                    return

                delay = min(delay * 2, self.retry_max_delay)

        self.stats.processed += result.processed
        self.stats.failed += result.failed
        self.stats.total_processing_ms += result.processing_ms
        self.stats.batches += 1

        self._commit(batch)

    def _publish_batch(self, batch: list) -> BatchResult:
        errors = []

        def on_delivery(err, _msg) -> None:
            if err is not None:
                errors.append(err)

        result = BatchResult()

        for msg in batch:
            topic, value, processing_ms = self._transform(msg)

            self._produce(
                topic,
                msg.key(),
                value,
                on_delivery,
            )

            if processing_ms is None:
                result.failed += 1
            else:
                result.processed += 1
                result.processing_ms += processing_ms

        remaining = self.producer.flush(30)

        if remaining > 0:
            raise PublishError(
                f"{remaining} message(s) not acknowledged within 30 s"
            )

        if errors:
            raise PublishError(
                f"{len(errors)} delivery error(s); first: {errors[0]}"
            )

        return result

    def _transform(self, msg):
        raw = msg.value() or b""

        try:
            processed = process_message(
                raw,
                worker_id=self.worker_id,
                partition=msg.partition(),
                offset=msg.offset(),
                cpu_work=self.cpu_work,
            )

            return (
                self.settings.output_topic,
                serialize_event(processed),
                processed["processing_time_ms"],
            )

        except EventValidationError as exc:
            reason = f"invalid_event: {exc}"

        except Exception as exc:
            log.exception(
                "Unexpected error at %s[%d]@%d",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )
            reason = (
                f"processing_error: {type(exc).__name__}: {exc}"
            )

        failure = build_failure(
            raw=raw,
            key=msg.key(),
            reason=reason,
            worker_id=self.worker_id,
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
        )

        return (
            self.settings.failed_topic,
            serialize_event(failure),
            None,
        )

    def _produce(self, topic, key, value, on_delivery) -> None:
        while True:
            try:
                self.producer.produce(
                    topic,
                    key=key,
                    value=value,
                    on_delivery=on_delivery,
                )
                return

            except BufferError:
                self.producer.poll(0.5)

    def _commit(self, batch: list) -> None:
        last = {}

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
            self.stats.commit_errors += 1
            log.warning(
                "Offset commit failed; events may be re-delivered: %s",
                exc,
            )


    def _send_heartbeat(self, status: str) -> None:
        """Publish worker health telemetry without affecting event processing."""

        topic = getattr(self.settings, "heartbeat_topic", None)

        if not topic:
            return

        try:
            heartbeat = build_heartbeat(
                worker_id=self.worker_id,
                status=status,
                partitions=sorted(self._partitions),
                stats=self.stats,
                started_at=self._started_at,
                resources=self._resource_sampler.sample(),
            )

            self.producer.produce(
                topic,
                key=self.worker_id.encode("utf-8"),
                value=serialize_event(heartbeat),
                on_delivery=lambda err, _msg: (
                    log.warning("Heartbeat delivery failed: %s", err)
                    if err is not None else None
                ),
            )
            self.producer.poll(0)

        except Exception:
            log.exception("Could not publish %s heartbeat", status)


    def _on_assign(self, consumer, partitions) -> None:
        self._partitions = sorted(p.partition for p in partitions)

        log.info(
            "Assigned partitions: %s",
            self._partitions,
        )

    def _on_revoke(self, consumer, partitions) -> None:
        revoked = {p.partition for p in partitions}
        self._partitions = [
            p for p in self._partitions if p not in revoked
        ]

        log.info("Partitions revoked: %s", sorted(revoked))

    def _on_lost(self, consumer, partitions) -> None:
        lost = {p.partition for p in partitions}
        self._partitions = [
            p for p in self._partitions if p not in lost
        ]

        log.warning("Partitions lost: %s", sorted(lost))

    def _log_progress(self) -> None:
        elapsed = max(time.monotonic() - self._started, 1e-9)
        stats = self.stats

        log.info(
            "worker=%s processed=%d failed=%d "
            "avg_processing=%.3f ms rate=%.0f events/s "
            "publish_errors=%d",
            self.worker_id,
            stats.processed,
            stats.failed,
            stats.avg_processing_ms,
            stats.total / elapsed,
            stats.publish_errors,
        )

    def _shutdown(self) -> None:
        log.info("Shutting down...")
        self._send_heartbeat("stopped")

        try:
            self.producer.flush(10)
        except Exception:
            log.exception("Error flushing producer")

        try:
            self.consumer.close()
        except Exception:
            log.exception("Error closing consumer")

        stats = self.stats

        log.info(
            "Final stats: worker=%s processed=%d failed=%d "
            "batches=%d publish_errors=%d commit_errors=%d",
            self.worker_id,
            stats.processed,
            stats.failed,
            stats.batches,
            stats.publish_errors,
            stats.commit_errors,
        )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kafka log worker"
    )

    parser.add_argument("--worker-id")
    parser.add_argument(
        "--batch-size",
        type=int,
        default=int(os.getenv("WORKER_BATCH_SIZE", "100")),
    )
    parser.add_argument(
        "--cpu-work",
        type=int,
        default=int(os.getenv("WORKER_CPU_WORK", "0")),
    )
    parser.add_argument("--max-events", type=int)
    parser.add_argument("--idle-exit", type=float)

    args = parser.parse_args(argv)

    if args.batch_size <= 0:
        parser.error("--batch-size must be positive")

    if args.cpu_work < 0:
        parser.error("--cpu-work must be >= 0")

    if args.max_events is not None and args.max_events <= 0:
        parser.error("--max-events must be positive")

    if args.idle_exit is not None and args.idle_exit <= 0:
        parser.error("--idle-exit must be positive")

    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    setup_logging("log_worker")

    settings = load_kafka_settings()
    worker_id = args.worker_id or get_worker_id()

    consumer = build_consumer(settings, worker_id)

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

    required = (
        settings.input_topic,
        settings.output_topic,
        settings.failed_topic,
    )

    missing = [topic for topic in required if topic not in topics]

    if missing:
        log.error(
            "Missing topics %s. Run: python -m scripts.create_topics",
            missing,
        )
        consumer.close()
        return 1

    worker = LogWorker(
        settings,
        worker_id,
        consumer,
        build_producer(settings, worker_id),
        batch_size=args.batch_size,
        cpu_work=args.cpu_work,
        max_events=args.max_events,
        idle_exit=args.idle_exit,
    )

    install_signal_handlers(worker.stop)

    try:
        return worker.run()
    except KafkaException as exc:
        log.error("Fatal Kafka error: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
