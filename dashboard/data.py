
"""Read-only data collection for the Streamlit analytics dashboard."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import psutil
from confluent_kafka import Consumer, TopicPartition
from psycopg.conninfo import make_conninfo
from psycopg_pool import ConnectionPool

from common.config import (
    KafkaSettings,
    load_database_settings,
)
from common.group_info import get_group_snapshot

log = logging.getLogger(__name__)

# Dashboard monitoring settings.
STALE_AFTER_S = 15.0
RATE_WINDOW_S = 10
LATENCY_WINDOW_S = 60
BUCKET_S = 5
SERIES_WINDOW_S = 300
WORKER_HISTORY_MIN = 30

# Existing project consumer groups.
WORKER_GROUP_ID = "log-processing-group"
AGGREGATOR_GROUP_ID = "aggregator-group"
COLLECTOR_GROUP_ID = "heartbeat-collector-group"

# Prime psutil's CPU measurement.
psutil.cpu_percent(interval=None)


# ---------------------------------------------------------------------
# SQL queries
# ---------------------------------------------------------------------

STATS_SQL = """
    SELECT
        COUNT(*) AS total_stored,
        COUNT(*) FILTER (
            WHERE ingested_at >= NOW() - INTERVAL '10 seconds'
        ) AS recent_count,
        AVG(latency_ms) FILTER (
            WHERE ingested_at >= NOW() - INTERVAL '60 seconds'
        ) AS avg_latency_ms,
        AVG(processing_time_ms) AS avg_processing_ms,
        COALESCE(SUM(processing_time_ms), 0) / 1000.0
            AS total_processing_seconds
    FROM processed_events
"""

SERIES_SQL = """
    SELECT
        to_timestamp(
            FLOOR(EXTRACT(EPOCH FROM ingested_at) / 5) * 5
        ) AS bucket,
        COUNT(*) AS event_count
    FROM processed_events
    WHERE ingested_at >= NOW() - INTERVAL '305 seconds'
    GROUP BY bucket
    ORDER BY bucket
"""

BY_TYPE_SQL = """
    SELECT event_type, COUNT(*) AS event_count
    FROM processed_events
    GROUP BY event_type
    ORDER BY event_count DESC
"""

WORKERS_SQL = """
    SELECT DISTINCT ON (worker_id)
        worker_id,
        status,
        host,
        partitions,
        events_processed,
        events_failed,
        error_count,
        avg_processing_time_ms,
        cpu_percent,
        rss_mb,
        EXTRACT(EPOCH FROM (NOW() - recorded_at)) AS age_seconds
    FROM worker_stats
    WHERE recorded_at >= NOW() - (%s * INTERVAL '1 minute')
    ORDER BY worker_id, recorded_at DESC
"""


# ---------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------

@dataclass
class WorkerRow:
    worker_id: str
    state: str
    host: str
    partitions: list[int]
    processed: int
    failed: int
    errors: int
    avg_ms: float | None
    cpu: float | None
    rss_mb: float | None
    age_s: float | None


@dataclass
class Snapshot:
    taken_at: datetime
    kafka_ok: bool
    db_ok: bool

    generated: int = 0
    processed_ok: int = 0
    failed: int = 0
    stored: int = 0

    lag_total: int = 0
    lag_by_partition: dict[int, int] = field(default_factory=dict)

    events_per_s: float = 0.0
    latency_ms: float | None = None
    avg_processing_ms: float | None = None
    total_processing_s: float = 0.0

    workers: list[WorkerRow] = field(default_factory=list)
    series: list[dict[str, Any]] = field(default_factory=list)
    by_type: list[dict[str, Any]] = field(default_factory=list)

    cpu_percent: float = 0.0
    ram_percent: float = 0.0
    ram_used_gb: float = 0.0

    errors: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------
# Pure helper functions
# ---------------------------------------------------------------------

def _float(value: Any) -> float | None:
    """Convert a database value to float safely."""
    if value is None:
        return None

    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def classify_worker(
    status: str | None,
    age_seconds: float | None,
    stale_after: float = STALE_AFTER_S,
) -> str:
    """Classify a worker using its latest heartbeat."""
    if (status or "").lower() == "stopped":
        return "stopped"

    if age_seconds is None or age_seconds > stale_after:
        return "offline"

    return "online"


def overall_status(kafka_ok: bool, db_ok: bool) -> str:
    """Return the overall infrastructure status."""
    if kafka_ok and db_ok:
        return "Healthy"

    if kafka_ok or db_ok:
        return "Degraded"

    return "Down"


def lag_for_partition(
    high: int,
    committed: int | None,
    low: int = 0,
) -> int:
    """Calculate partition lag without modifying consumer offsets."""
    start = low if committed is None or committed < 0 else committed
    return max(high - start, 0)


def worker_from_row(row: Any) -> WorkerRow:
    """Convert a database row into a dashboard worker record."""
    if hasattr(row, "keys"):
        get = row.get
    else:
        names = (
            "worker_id",
            "status",
            "host",
            "partitions",
            "events_processed",
            "events_failed",
            "error_count",
            "avg_processing_time_ms",
            "cpu_percent",
            "rss_mb",
            "age_seconds",
        )
        values = dict(zip(names, row))
        get = values.get

    age = _float(get("age_seconds"))
    status = get("status")

    partitions = get("partitions") or []

    return WorkerRow(
        worker_id=str(get("worker_id") or "unknown"),
        state=classify_worker(status, age),
        host=str(get("host") or "Unknown"),
        partitions=list(partitions),
        processed=int(get("events_processed") or 0),
        failed=int(get("events_failed") or 0),
        errors=int(get("error_count") or 0),
        avg_ms=_float(get("avg_processing_time_ms")),
        cpu=_float(get("cpu_percent")),
        rss_mb=_float(get("rss_mb")),
        age_s=age,
    )


def online_workers(workers: list[WorkerRow]) -> int:
    """Count workers whose latest heartbeat is recent."""
    return sum(worker.state == "online" for worker in workers)


def build_rate_series(
    rows: list[tuple[datetime, int]],
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Build a complete five-second event-rate series.

    The currently filling bucket is excluded because its count is
    incomplete. Missing completed buckets are represented by zero.
    """
    now = now or datetime.now(timezone.utc)
    now_epoch = now.timestamp()
    current_bucket = int(now_epoch // BUCKET_S) * BUCKET_S

    counts: dict[int, int] = {}

    for timestamp, count in rows:
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)

        bucket = int(timestamp.timestamp() // BUCKET_S) * BUCKET_S

        if bucket < current_bucket:
            counts[bucket] = counts.get(bucket, 0) + int(count)

    result = []

    first_bucket = current_bucket - SERIES_WINDOW_S

    for bucket in range(
        first_bucket,
        current_bucket,
        BUCKET_S,
    ):
        count = counts.get(bucket, 0)

        result.append({
            "timestamp": datetime.fromtimestamp(
                bucket, tz=timezone.utc
            ),
            "events": count,
            "events_per_s": count / BUCKET_S,
        })

    return result


# ---------------------------------------------------------------------
# Database connection
# ---------------------------------------------------------------------

def make_pool() -> ConnectionPool:
    """Create a small, read-only PostgreSQL connection pool."""
    settings = load_database_settings()

    conninfo = make_conninfo(
        host=settings.host,
        port=settings.port,
        dbname=settings.name,
        user=settings.user,
        password=settings.password,
        options="-c default_transaction_read_only=on",
    )

    pool = ConnectionPool(
        conninfo=conninfo,
        min_size=1,
        max_size=2,
        timeout=3,
        open=False,
    )

    # Do not block the dashboard while the pool initializes.
    pool.open(wait=False)

    return pool


# ---------------------------------------------------------------------
# Monitoring service
# ---------------------------------------------------------------------

class Monitor:
    """Collect Kafka, PostgreSQL and local system metrics."""

    def __init__(
        self,
        kafka_settings: KafkaSettings,
        pool: ConnectionPool | None,
    ) -> None:
        self.kafka_settings = kafka_settings
        self.pool = pool

    def _read_kafka(self) -> dict[str, Any]:
        """Read topic offsets and worker consumer-group lag."""
        settings = self.kafka_settings

        consumer = Consumer({
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": "dashboard-readonly-probe",
            "client.id": "dashboard-monitor",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        })

        totals: dict[str, int] = {}

        topics = {
            "generated": settings.input_topic,
            "processed_ok": settings.output_topic,
            "failed": settings.failed_topic,
        }

        try:
            for label, topic in topics.items():
                metadata = consumer.list_topics(
                    topic,
                    timeout=5,
                )

                topic_metadata = metadata.topics.get(topic)

                if topic_metadata is None or topic_metadata.error:
                    raise RuntimeError(
                        f"Unable to read Kafka topic: {topic}"
                    )

                total = 0

                for partition in topic_metadata.partitions:
                    low, high = consumer.get_watermark_offsets(
                        TopicPartition(topic, partition),
                        timeout=5,
                    )
                    total += high

                totals[label] = total

        finally:
            consumer.close()

        group = get_group_snapshot(
            bootstrap_servers=settings.bootstrap_servers,
            group_id=WORKER_GROUP_ID,
            topic=settings.input_topic,
            timeout=5,
        )

        return {
            **totals,
            "lag_total": group.total_lag,
            "lag_by_partition": group.lag,
        }

    def _read_database(self) -> dict[str, Any]:
        """Read dashboard statistics using read-only SQL."""
        if self.pool is None:
            raise RuntimeError("PostgreSQL connection pool is unavailable")

        with self.pool.connection(timeout=3) as connection:
            with connection.cursor() as cursor:
                cursor.execute(STATS_SQL)
                stats = cursor.fetchone()

                cursor.execute(SERIES_SQL)
                series_rows = cursor.fetchall()

                cursor.execute(BY_TYPE_SQL)
                type_rows = cursor.fetchall()

                cursor.execute(
                    WORKERS_SQL,
                    (WORKER_HISTORY_MIN,),
                )
                worker_rows = cursor.fetchall()

        (
            stored,
            recent_count,
            latency,
            avg_processing,
            total_processing,
        ) = stats

        series = build_rate_series(
            [(row[0], row[1]) for row in series_rows]
        )

        by_type = [
            {"event_type": row[0], "count": row[1]}
            for row in type_rows
        ]

        workers = [worker_from_row(row) for row in worker_rows]

        return {
            "stored": int(stored or 0),
            "events_per_s": (int(recent_count or 0) / RATE_WINDOW_S),
            "latency_ms": _float(latency),
            "avg_processing_ms": _float(avg_processing),
            "total_processing_s": float(total_processing or 0),
            "series": series,
            "by_type": by_type,
            "workers": workers,
        }

    @staticmethod
    def _read_system() -> dict[str, float]:
        """Read resource usage on the dashboard host."""
        memory = psutil.virtual_memory()

        return {
            "cpu_percent": psutil.cpu_percent(interval=None),
            "ram_percent": memory.percent,
            "ram_used_gb": memory.used / (1024 ** 3),
        }

    def snapshot(self) -> Snapshot:
        """Return one monitoring snapshot.

        Kafka and PostgreSQL are handled independently so an outage
        in one service does not hide the state of the other.
        """
        result = Snapshot(
            taken_at=datetime.now(timezone.utc),
            kafka_ok=False,
            db_ok=False,
        )

        try:
            kafka = self._read_kafka()

            result.kafka_ok = True
            result.generated = kafka["generated"]
            result.processed_ok = kafka["processed_ok"]
            result.failed = kafka["failed"]
            result.lag_total = kafka["lag_total"]
            result.lag_by_partition = kafka["lag_by_partition"]

        except Exception as exc:
            log.warning("Kafka monitoring failed: %s", exc)
            result.errors.append(f"Kafka: {exc}")

        try:
            database = self._read_database()

            result.db_ok = True
            result.stored = database["stored"]
            result.events_per_s = database["events_per_s"]
            result.latency_ms = database["latency_ms"]
            result.avg_processing_ms = database["avg_processing_ms"]
            result.total_processing_s = database["total_processing_s"]
            result.series = database["series"]
            result.by_type = database["by_type"]
            result.workers = database["workers"]

        except Exception as exc:
            log.warning("Database monitoring failed: %s", exc)
            result.errors.append(f"PostgreSQL: {exc}")

        try:
            system = self._read_system()

            result.cpu_percent = system["cpu_percent"]
            result.ram_percent = system["ram_percent"]
            result.ram_used_gb = system["ram_used_gb"]

        except Exception as exc:
            log.warning("System monitoring failed: %s", exc)
            result.errors.append(f"System metrics: {exc}")

        return result
