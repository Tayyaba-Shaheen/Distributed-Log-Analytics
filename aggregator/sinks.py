"""Storage destinations for the aggregator."""
from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Protocol

import psycopg
from psycopg_pool import PoolTimeout

from aggregator.database_writer import DatabaseWriter


log = logging.getLogger(__name__)

# Retry these errors because the database connection may recover.
TRANSIENT_ERRORS = (
    psycopg.OperationalError,
    psycopg.InterfaceError,
    PoolTimeout,
)

# Retrying the same invalid data will not fix it.
BAD_DATA_ERRORS = (
    psycopg.DataError,
    psycopg.IntegrityError,
    ValueError,
    TypeError,
)


class SinkError(Exception):
    """Raised when the sink cannot store a batch."""


class Sink(Protocol):
    def write(self, events: list[dict]) -> None: ...
    def close(self) -> None: ...


class NullSink:
    """Discards events. Useful for testing the Kafka consumer."""

    def write(self, events: list[dict]) -> None:
        pass

    def close(self) -> None:
        pass


class JsonlSink:
    """Appends one JSON object per line."""

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def write(self, events: list[dict]) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)

            with self.path.open("a", encoding="utf-8") as handle:
                for event in events:
                    handle.write(
                        json.dumps(event, separators=(",", ":")) + "\n"
                    )

        except OSError as exc:
            raise SinkError(
                f"cannot write {self.path}: {exc}"
            ) from None

    def close(self) -> None:
        pass


class PostgresSink:
    """Stores processed events in PostgreSQL."""

    def __init__(self, writer: DatabaseWriter | None = None):
        self.writer = writer or DatabaseWriter()
        self.skipped = 0

    def write(self, events: list[dict]) -> None:
        if not events:
            return

        try:
            self.writer.write_events(events)
            return

        except TRANSIENT_ERRORS as exc:
            raise SinkError(
                f"database unavailable: {exc}"
            ) from exc

        except BAD_DATA_ERRORS as exc:
            log.warning(
                "Batch rejected (%s); retrying events individually",
                exc,
            )

        # Isolate invalid records so they cannot block valid events.
        for event in events:
            try:
                self.writer.write_events([event])

            except TRANSIENT_ERRORS as exc:
                raise SinkError(
                    f"database unavailable: {exc}"
                ) from exc

            except BAD_DATA_ERRORS as exc:
                self.skipped += 1
                log.warning(
                    "Dropped event %s: %s",
                    event.get("event_id"),
                    exc,
                )

    def close(self) -> None:
        log.info(
            "PostgresSink skipped %d unusable events",
            self.skipped,
        )
        self.writer.close()
