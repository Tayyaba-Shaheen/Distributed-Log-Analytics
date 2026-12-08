
"""Collect worker heartbeats from Kafka and store them in PostgreSQL."""

from __future__ import annotations

import argparse
import json
import logging
import math
import threading
import time
from datetime import datetime

from confluent_kafka import Consumer, KafkaException

from common.config import load_kafka_settings
from common.db import create_connection_pool
from common.logging_setup import setup_logging
from common.shutdown import install_signal_handlers

log = logging.getLogger("heartbeat_collector")


def parse_heartbeat(raw: bytes | None) -> dict:
    """Decode and validate a heartbeat message."""

    try:
        data = json.loads(raw or b"")
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError(f"Invalid heartbeat JSON: {exc}") from None

    if not isinstance(data, dict):
        raise ValueError("Heartbeat must be a JSON object")

    worker_id = data.get("worker_id")
    status = data.get("status")

    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ValueError("Missing or invalid worker_id")

    if status not in ("running", "stopped"):
        raise ValueError("Invalid worker status")

    partitions = data.get("partitions", [])

    if (
        not isinstance(partitions, list)
        or any(
            isinstance(p, bool) or not isinstance(p, int) or p < 0
            for p in partitions
        )
    ):
        raise ValueError("Invalid partitions")

    def optional_number(field: str):
        value = data.get(field)

        if value is None:
            return None

        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            raise ValueError(f"Invalid numeric field: {field}")

        if value < 0:
            raise ValueError(f"Negative numeric field: {field}")

        if field == "cpu_percent" and value > 100:
            raise ValueError("cpu_percent cannot exceed 100")

        return value

    started_at = data.get("started_at")

    if started_at is not None:
        if not isinstance(started_at, str):
            raise ValueError("Invalid started_at")

        try:
            started_at = datetime.fromisoformat(
                started_at.replace("Z", "+00:00")
            )
        except ValueError:
            raise ValueError("Invalid started_at timestamp") from None

    def optional_integer(field: str):
        value = data.get(field)

        if value is None:
            return 0

        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"Invalid integer field: {field}")

        return value

    host = data.get("host")

    if host is not None and not isinstance(host, str):
        raise ValueError("Invalid host")

    pid = data.get("pid")

    if pid is not None and (
        isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0
    ):
        raise ValueError("Invalid pid")

    return {
        "worker_id": worker_id.strip(),
        "host": host,
        "pid": pid,
        "status": status,
        "partitions": partitions,
        "events_processed": optional_integer("events_processed"),
        "events_failed": optional_integer("events_failed"),
        "error_count": optional_integer("error_count"),
        "avg_processing_time_ms": optional_number("avg_processing_ms"),
        "cpu_percent": optional_number("cpu_percent"),
        "rss_mb": optional_number("rss_mb"),
        "started_at": started_at,
    }


class HeartbeatWriter:
    """Persist heartbeat history in PostgreSQL."""

    INSERT_QUERY = """
        INSERT INTO worker_stats (
            worker_id,
            host,
            pid,
            status,
            partitions,
            events_processed,
            events_failed,
            error_count,
            avg_processing_time_ms,
            cpu_percent,
            rss_mb,
            started_at
        )
        VALUES (
            %(worker_id)s,
            %(host)s,
            %(pid)s,
            %(status)s,
            %(partitions)s,
            %(events_processed)s,
            %(events_failed)s,
            %(error_count)s,
            %(avg_processing_time_ms)s,
            %(cpu_percent)s,
            %(rss_mb)s,
            %(started_at)s
        )
    """

    def __init__(self, pool=None):
        self.pool = pool if pool is not None else create_connection_pool()

    def write_heartbeats(self, heartbeats: list[dict]) -> None:
        if not heartbeats:
            return

        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(self.INSERT_QUERY, heartbeats)
            conn.commit()

    def prune_history(self, retention_hours: int = 24) -> int:
        if retention_hours <= 0:
            raise ValueError("retention_hours must be positive")

        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM worker_stats
                    WHERE status IS NOT NULL
                        AND recorded_at < NOW() - (%s * INTERVAL '1 hour')
                    """,
                    (retention_hours,),
                )
                deleted = cur.rowcount
            conn.commit()

        return deleted

    def close(self) -> None:
        self.pool.close()


def build_consumer(bootstrap_servers: str, group_id: str) -> Consumer:
    return Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "client.id": "heartbeat-collector",
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 1000,
        "auto.offset.reset": "latest",
        "session.timeout.ms": 10000,
    })


def run_collector(
    consumer: Consumer,
    writer: HeartbeatWriter,
    topic: str,
    stop: threading.Event,
    *,
    batch_size: int = 100,
    retention_hours: int = 24,
    prune_interval: float = 600,
) -> None:
    """Consume heartbeats and periodically prune old history."""

    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    if retention_hours <= 0:
        raise ValueError("retention_hours must be positive")

    if prune_interval <= 0:
        raise ValueError("prune_interval must be positive")

    consumer.subscribe([topic])

    log.info("Heartbeat collector subscribed to %s", topic)

    next_prune = time.monotonic() + prune_interval

    while not stop.is_set():
        try:
            messages = consumer.consume(
                num_messages=batch_size,
                timeout=1.0,
            )
        except KafkaException:
            log.exception("Kafka consume failed; retrying in 2 seconds")
            stop.wait(2.0)
            continue

        heartbeats = []

        for message in messages:
            if message.error():
                log.warning("Kafka consumer error: %s", message.error())
                continue

            try:
                heartbeats.append(parse_heartbeat(message.value()))
            except ValueError as exc:
                log.warning("Discarding invalid heartbeat: %s", exc)

        if heartbeats:
            try:
                writer.write_heartbeats(heartbeats)
                log.info("Stored %d worker heartbeats", len(heartbeats))
            except Exception:
                log.exception(
                    "Could not store %d heartbeats; dropping telemetry batch",
                    len(heartbeats),
                )

        now = time.monotonic()

        if now >= next_prune:
            try:
                deleted = writer.prune_history(retention_hours)
                log.info("Pruned %d old worker records", deleted)
            except Exception:
                log.exception("Could not prune heartbeat history")

            next_prune = now + prune_interval


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Collect worker heartbeats from Kafka into PostgreSQL."
    )
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--retention-hours", type=int, default=24)
    args = parser.parse_args()

    if args.batch_size <= 0 or args.retention_hours <= 0:
        parser.error("Batch size and retention hours must be positive")

    setup_logging("heartbeat_collector")

    consumer = None
    writer = None
    stop = threading.Event()

    try:
        settings = load_kafka_settings()

        if not settings.heartbeat_topic:
            log.warning("Heartbeat topic is not configured; collector disabled")
            return 0

        consumer = build_consumer(
            settings.bootstrap_servers,
            "heartbeat-collector-group",
        )
        writer = HeartbeatWriter()

        install_signal_handlers(stop)

        log.info(
            "Starting heartbeat collector: topic=%s",
            settings.heartbeat_topic,
        )

        run_collector(
            consumer,
            writer,
            settings.heartbeat_topic,
            stop,
            batch_size=args.batch_size,
            retention_hours=args.retention_hours,
        )

        return 0

    except KeyboardInterrupt:
        log.info("Heartbeat collector interrupted")
        return 0

    except Exception:
        log.exception("Heartbeat collector failed")
        return 1

    finally:
        if consumer is not None:
            consumer.close()

        if writer is not None:
            writer.close()


if __name__ == "__main__":
    raise SystemExit(main())
