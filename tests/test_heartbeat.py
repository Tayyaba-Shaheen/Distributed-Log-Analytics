import os
import socket

from worker.heartbeat import (
    ResourceSampler,
    Resources,
    build_heartbeat,
)
from worker.log_worker import WorkerStats


def test_resource_sampler_returns_cpu_and_memory():
    sampler = ResourceSampler()

    resources = sampler.sample()

    assert isinstance(resources, Resources)
    assert resources.cpu_percent is None or resources.cpu_percent >= 0
    assert resources.rss_mb is None or resources.rss_mb > 0


def test_build_heartbeat_contains_worker_information():
    stats = WorkerStats(
        processed=100,
        failed=5,
        publish_errors=2,
        commit_errors=1,
        total_processing_ms=250.0,
    )

    resources = Resources(
        cpu_percent=25.5,
        rss_mb=120.0,
    )

    heartbeat = build_heartbeat(
        worker_id="worker-1",
        status="running",
        partitions=[0, 2],
        stats=stats,
        started_at="2026-12-08T08:00:00+00:00",
        resources=resources,
    )

    assert heartbeat["type"] == "heartbeat"
    assert heartbeat["worker_id"] == "worker-1"
    assert heartbeat["host"] == socket.gethostname()
    assert heartbeat["pid"] == os.getpid()
    assert heartbeat["status"] == "running"
    assert heartbeat["partitions"] == [0, 2]
    assert heartbeat["events_processed"] == 100
    assert heartbeat["events_failed"] == 5
    assert heartbeat["error_count"] == 3
    assert heartbeat["avg_processing_ms"] == 2.5
    assert heartbeat["cpu_percent"] == 25.5
    assert heartbeat["rss_mb"] == 120.0
    assert heartbeat["started_at"] == "2026-12-08T08:00:00+00:00"
    assert "timestamp" in heartbeat