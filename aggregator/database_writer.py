"""PostgreSQL storage for processed events."""
from __future__ import annotations

from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from common.db import create_connection_pool


class DatabaseWriter:
    """Writes processed events to PostgreSQL in batches."""

    COLUMNS = (
        "event_id",
        "event_type",
        "user_id",
        "service",
        "status",
        "event_timestamp",
        "processed_timestamp",
        "worker_id",
        "category",
        "severity",
        "amount",
        "latency_ms",
        "source_partition",
        "source_offset",
        "details",
        "processing_time_ms",
    )

    QUERY = """
        INSERT INTO processed_events (
            event_id, event_type, user_id, service, status,
            event_timestamp, processed_timestamp, worker_id,
            category, severity, amount, latency_ms,
            source_partition, source_offset, details,
            processing_time_ms
        )
        VALUES (
            %(event_id)s, %(event_type)s, %(user_id)s,
            %(service)s, %(status)s, %(event_timestamp)s,
            %(processed_timestamp)s, %(worker_id)s,
            %(category)s, %(severity)s, %(amount)s,
            %(latency_ms)s, %(source_partition)s,
            %(source_offset)s, %(details)s,
            %(processing_time_ms)s
        )
        ON CONFLICT (event_id) DO NOTHING
    """

    def __init__(self, pool=None):
        self.pool = pool or create_connection_pool()

    def write_events(self, events: list[dict[str, Any]]) -> None:
        if not events:
            return

        rows = []

        for event in events:
            row = {
                column: event.get(column)
                for column in self.COLUMNS
            }

            for field in ("event_timestamp", "processed_timestamp"):
                value = row[field]
                if isinstance(value, str):
                    row[field] = datetime.fromisoformat(
                        value.replace("Z", "+00:00")
                    )

            details = row["details"]
            if isinstance(details, (dict, list)):
                row["details"] = Jsonb(details)
            elif details is not None:
                row["details"] = Jsonb({"value": details})

            rows.append(row)

        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(self.QUERY, rows)
            conn.commit()

    def close(self) -> None:
        self.pool.close()