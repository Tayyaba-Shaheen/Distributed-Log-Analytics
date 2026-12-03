
"""In-memory running statistics for processed events.

Bounded memory: only counters, no event storage.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Any


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


@dataclass
class WorkerAgg:
    events: int = 0
    processing_ms: float = 0.0

    @property
    def avg_processing_ms(self) -> float:
        return self.processing_ms / self.events if self.events else 0.0


class StatsCollector:
    def __init__(self) -> None:
        self.total = 0
        self.by_type: Counter[str] = Counter()
        self.by_status: Counter[str] = Counter()
        self.workers: dict[str, WorkerAgg] = {}
        self.payment_total = 0.0
        self._processing_ms = 0.0
        self._latency_ms = 0.0
        self._latency_n = 0

    def add(self, event: dict[str, Any]) -> None:
        """Add one validated processed event."""
        self.total += 1
        self.by_type[event["event_type"]] += 1
        self.by_status[event["status"]] += 1

        processing = float(event["processing_time_ms"])
        worker = self.workers.setdefault(
            event["worker_id"], WorkerAgg()
        )
        worker.events += 1
        worker.processing_ms += processing
        self._processing_ms += processing

        latency = event.get("latency_ms")
        if _is_number(latency):
            self._latency_ms += latency
            self._latency_n += 1

        amount = event.get("amount")
        if _is_number(amount):
            self.payment_total += amount

    @property
    def avg_processing_ms(self) -> float:
        return self._processing_ms / self.total if self.total else 0.0

    @property
    def avg_latency_ms(self) -> float:
        return (
            self._latency_ms / self._latency_n
            if self._latency_n else 0.0
        )

    def format_summary(self, elapsed: float, rejected: int = 0) -> str:
        rate = self.total / elapsed if elapsed > 0 else 0.0

        return "\n".join([
            f"=== Aggregator summary | elapsed {elapsed:.0f} s ===",
            f"events {self.total} ({rate:.1f}/s) | rejected {rejected} | "
            f"avg processing {self.avg_processing_ms:.3f} ms | "
            f"avg latency {self.avg_latency_ms:.1f} ms | "
            f"payments ${self.payment_total:,.2f}",
            "by type  : " + "  ".join(
                f"{k}={v}" for k, v in sorted(self.by_type.items())
            ),
            "by status: " + "  ".join(
                f"{k}={v}" for k, v in sorted(self.by_status.items())
            ),
            "by worker: " + "  ".join(
                f"{w}={a.events} (avg {a.avg_processing_ms:.2f} ms)"
                for w, a in sorted(self.workers.items())
            ),
        ])
