
"""Worker heartbeat messages and resource monitoring."""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass
from typing import Any

import psutil

from common.events import utc_now_iso


@dataclass(frozen=True)
class Resources:
    cpu_percent: float | None
    rss_mb: float | None


class ResourceSampler:
    """Monitor CPU and memory usage of this worker process."""

    def __init__(self) -> None:
        self._process = psutil.Process()
        self._process.cpu_percent(None)

    def sample(self) -> Resources:
        try:
            return Resources(
                cpu_percent=round(self._process.cpu_percent(None), 1),
                rss_mb=round(
                    self._process.memory_info().rss / 1024 / 1024, 1
                ),
            )
        except psutil.Error:
            return Resources(None, None)


def build_heartbeat(
    *,
    worker_id: str,
    status: str,
    partitions: list[int],
    stats: Any,
    started_at: str,
    resources: Resources,
) -> dict[str, Any]:
    """Build a worker heartbeat message."""

    return {
        "type": "heartbeat",
        "worker_id": worker_id,
        "host": socket.gethostname(),
        "pid": os.getpid(),
        "status": status,
        "partitions": list(partitions),
        "events_processed": stats.processed,
        "events_failed": stats.failed,
        "error_count": stats.publish_errors + stats.commit_errors,
        "avg_processing_ms": round(stats.avg_processing_ms, 3),
        "cpu_percent": resources.cpu_percent,
        "rss_mb": resources.rss_mb,
        "started_at": started_at,
        "timestamp": utc_now_iso(),
    }
