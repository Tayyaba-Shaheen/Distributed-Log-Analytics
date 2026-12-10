
from datetime import datetime, timezone

from dashboard.data import (
    WorkerRow,
    build_rate_series,
    classify_worker,
    lag_for_partition,
    online_workers,
    overall_status,
    worker_from_row,
)


def test_worker_online_when_heartbeat_is_recent():
    assert classify_worker("running", 5) == "online"


def test_worker_offline_when_heartbeat_is_stale():
    assert classify_worker("running", 20) == "offline"


def test_worker_offline_when_heartbeat_is_missing():
    assert classify_worker("running", None) == "offline"


def test_stopped_worker_remains_stopped():
    assert classify_worker("stopped", 2) == "stopped"


def test_worker_online_at_stale_threshold():
    assert classify_worker("running", 15) == "online"


def test_overall_status_healthy():
    assert overall_status(True, True) == "Healthy"


def test_overall_status_degraded_when_one_service_fails():
    assert overall_status(True, False) == "Degraded"
    assert overall_status(False, True) == "Degraded"


def test_overall_status_down():
    assert overall_status(False, False) == "Down"


def test_lag_with_committed_offset():
    assert lag_for_partition(high=100, committed=80) == 20


def test_lag_without_committed_offset():
    assert lag_for_partition(high=100, committed=None, low=10) == 90


def test_lag_never_becomes_negative():
    assert lag_for_partition(high=100, committed=120) == 0


def test_worker_from_database_row():
    row = {
        "worker_id": "worker-1",
        "status": "running",
        "host": "main-laptop",
        "partitions": [0, 1],
        "events_processed": 500,
        "events_failed": 5,
        "error_count": 2,
        "avg_processing_time_ms": 3.5,
        "cpu_percent": 25.0,
        "rss_mb": 120.0,
        "age_seconds": 4.0,
    }

    worker = worker_from_row(row)

    assert isinstance(worker, WorkerRow)
    assert worker.worker_id == "worker-1"
    assert worker.state == "online"
    assert worker.partitions == [0, 1]
    assert worker.processed == 500
    assert worker.failed == 5
    assert worker.errors == 2
    assert worker.avg_ms == 3.5


def test_worker_from_database_tuple():
    row = (
        "worker-2",
        "running",
        "remote-laptop",
        [2, 3],
        300,
        4,
        1,
        4.2,
        30.0,
        150.0,
        3.0,
    )

    worker = worker_from_row(row)

    assert worker.worker_id == "worker-2"
    assert worker.state == "online"
    assert worker.host == "remote-laptop"
    assert worker.partitions == [2, 3]
    assert worker.processed == 300


def test_online_worker_count():
    workers = [
        WorkerRow("worker-1", "online", "host", [0], 10, 0, 0, 2.0, 10.0, 50.0, 2.0),
        WorkerRow("worker-2", "offline", "host", [1], 20, 0, 0, 2.0, 10.0, 50.0, 30.0),
        WorkerRow("worker-3", "online", "host", [2], 30, 0, 0, 2.0, 10.0, 50.0, 3.0),
        WorkerRow("worker-4", "stopped", "host", [3], 40, 0, 0, 2.0, 10.0, 50.0, 1.0),
    ]

    assert online_workers(workers) == 2


def test_rate_series_has_60_completed_buckets():
    now = datetime(2026, 12, 10, 12, 0, 2, tzinfo=timezone.utc)

    series = build_rate_series([], now=now)

    assert len(series) == 60
    assert all(item["events"] == 0 for item in series)


def test_rate_series_counts_events_in_completed_bucket():
    now = datetime(2026, 12, 10, 12, 0, 2, tzinfo=timezone.utc)

    rows = [
        (datetime(2026, 12, 10, 11, 59, 55, tzinfo=timezone.utc), 25),
        (datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc), 10),
    ]

    series = build_rate_series(rows, now=now)

    matching_bucket = next(
        item for item in series
        if item["timestamp"] == datetime(
            2026, 12, 10, 11, 59, 55, tzinfo=timezone.utc
        )
    )

    assert matching_bucket["events"] == 25
    assert matching_bucket["events_per_s"] == 5.0

    # The currently filling bucket is excluded.
    assert all(
        item["timestamp"] < datetime(
            2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc
        )
        for item in series
    )
