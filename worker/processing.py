"""Pure processing logic for the worker. No Kafka connection is needed."""

from __future__ import annotations

import hashlib
import time
from datetime import datetime, timezone
from typing import Any

from common.events import parse_event, utc_now_iso

MAX_RAW_PAYLOAD_CHARS = 8192

_CATEGORY = {
    "user_login": "authentication",
    "user_registration": "authentication",
    "product_search": "browsing",
    "order_creation": "orders",
    "payment_success": "payments",
    "payment_failed": "payments",
    "application_error": "system",
}

_SEVERITY = {
    "user_login": "info",
    "user_registration": "info",
    "product_search": "info",
    "order_creation": "info",
    "payment_success": "info",
    "payment_failed": "warning",
    "application_error": "error",
}


def simulate_cpu_work(iterations: int) -> None:
    """Simulate CPU work using repeated SHA-256 hashing."""
    digest = b"seed"

    for _ in range(iterations):
        digest = hashlib.sha256(digest).digest()


def process_message(
    raw: bytes,
    *,
    worker_id: str,
    partition: int,
    offset: int,
    cpu_work: int = 0,
) -> dict[str, Any]:
    """Validate and enrich one event."""
    started = time.perf_counter()

    event = parse_event(raw)
    simulate_cpu_work(cpu_work)

    now = datetime.now(timezone.utc)
    event_time = datetime.fromisoformat(event["timestamp"])
    details = event.get("details", {})
    event_type = event["event_type"]

    processed = {
        "event_id": event["event_id"],
        "event_type": event_type,
        "user_id": event["user_id"],
        "service": event["service"],
        "status": event["status"],
        "event_timestamp": event["timestamp"],
        "processed_timestamp": now.isoformat(timespec="milliseconds"),
        "worker_id": worker_id,
        "category": _CATEGORY[event_type],
        "severity": _SEVERITY[event_type],
        "amount": (
            details.get("amount")
            if event_type == "payment_success"
            else None
        ),
        "latency_ms": round(
            (now - event_time).total_seconds() * 1000, 1
        ),
        "source_partition": partition,
        "source_offset": offset,
        "details": details,
    }

    processed["processing_time_ms"] = round(
        (time.perf_counter() - started) * 1000, 3
    )

    return processed


def build_failure(
    *,
    raw: bytes,
    key: bytes | None,
    reason: str,
    worker_id: str,
    topic: str,
    partition: int,
    offset: int,
) -> dict[str, Any]:
    """Build a failure record while preserving the original payload."""
    return {
        "failed_at": utc_now_iso(),
        "worker_id": worker_id,
        "reason": reason,
        "source_topic": topic,
        "source_partition": partition,
        "source_offset": offset,
        "key": key.decode("utf-8", "replace") if key else None,
        "raw_payload": raw.decode("utf-8", "replace")[
            :MAX_RAW_PAYLOAD_CHARS
        ],
    }