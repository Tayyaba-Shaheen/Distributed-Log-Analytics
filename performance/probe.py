"""System and worker resource monitoring for performance experiments."""

from __future__ import annotations

import statistics
import time
from dataclasses import asdict, dataclass
from typing import Any

import psutil


@dataclass(frozen=True)
class ResourceSample:
    timestamp: float
    system_cpu_percent: float
    system_ram_used_mb: float
    system_ram_available_mb: float
    worker_cpu_percent: float
    worker_rss_mb: float


class ResourceProbe:
    """Collect system-wide and managed-worker resource measurements."""

    def __init__(self) -> None:
        self.samples: list[ResourceSample] = []
        psutil.cpu_percent(interval=None)

    def sample(self, controller: Any) -> ResourceSample:
        """Take one system and worker resource sample."""
        system_cpu = psutil.cpu_percent(interval=0.2)
        memory = psutil.virtual_memory()

        processes = controller.status(sample_cpu=True)

        workers = [
            process
            for process in processes
            if process.kind == "worker" and process.state == "running"
        ]

        worker_cpu = sum(
            process.cpu_percent or 0.0 for process in workers
        )
        worker_rss = sum(
            process.rss_mb or 0.0 for process in workers
        )

        result = ResourceSample(
            timestamp=time.time(),
            system_cpu_percent=system_cpu,
            system_ram_used_mb=memory.used / 1024 / 1024,
            system_ram_available_mb=memory.available / 1024 / 1024,
            worker_cpu_percent=worker_cpu,
            worker_rss_mb=worker_rss,
        )

        self.samples.append(result)
        return result

    def summary(self) -> dict[str, float | int]:
        """Return average and peak resource measurements."""
        if not self.samples:
            return {
                "sample_count": 0,
                "system_cpu_avg_percent": 0.0,
                "system_cpu_peak_percent": 0.0,
                "system_ram_used_avg_mb": 0.0,
                "system_ram_used_peak_mb": 0.0,
                "worker_cpu_avg_percent": 0.0,
                "worker_cpu_peak_percent": 0.0,
                "worker_rss_avg_mb": 0.0,
                "worker_rss_peak_mb": 0.0,
            }

        def values(field: str) -> list[float]:
            return [float(getattr(item, field)) for item in self.samples]

        def average(field: str) -> float:
            return round(statistics.mean(values(field)), 2)

        def peak(field: str) -> float:
            return round(max(values(field)), 2)

        return {
            "sample_count": len(self.samples),
            "system_cpu_avg_percent": average("system_cpu_percent"),
            "system_cpu_peak_percent": peak("system_cpu_percent"),
            "system_ram_used_avg_mb": average("system_ram_used_mb"),
            "system_ram_used_peak_mb": peak("system_ram_used_mb"),
            "worker_cpu_avg_percent": average("worker_cpu_percent"),
            "worker_cpu_peak_percent": peak("worker_cpu_percent"),
            "worker_rss_avg_mb": average("worker_rss_mb"),
            "worker_rss_peak_mb": peak("worker_rss_mb"),
        }

    def rows(self) -> list[dict[str, Any]]:
        """Return individual samples for CSV export."""
        return [asdict(sample) for sample in self.samples]