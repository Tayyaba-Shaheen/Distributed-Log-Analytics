
"""Classify worker status using its latest heartbeat."""

from __future__ import annotations

STALE_AFTER_S = 15.0


def classify_worker(
    status: str | None,
    age_seconds: float | None,
    stale_after: float = STALE_AFTER_S,
) -> str:
    """Return online, stopped or offline."""

    if status == "stopped":
        return "stopped"

    if age_seconds is None or age_seconds > stale_after:
        return "offline"

    return "online"
