"""Storage destinations for the aggregator."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Protocol

from aggregator.database_writer import DatabaseWriter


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

    def write(self, events: list[dict]) -> None:
        try:
            self.writer.write_events(events)
        except Exception as exc:
            raise SinkError(
                f"PostgreSQL sink write failed: {exc}"
            ) from exc

    def close(self) -> None:
        self.writer.close()