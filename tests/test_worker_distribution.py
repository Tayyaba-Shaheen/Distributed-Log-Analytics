from datetime import datetime, timedelta, timezone

from scripts.worker_distribution import count_by_worker


def _event(worker, minutes_ago=0):
    timestamp = datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)

    return {
        "worker_id": worker,
        "processed_timestamp": timestamp.isoformat(timespec="milliseconds"),
    }


def test_counts_per_worker():
    events = (
        [_event("worker-1")] * 3
        + [_event("worker-2")] * 2
    )

    assert dict(count_by_worker(events)) == {
        "worker-1": 3,
        "worker-2": 2,
    }


def test_since_filter_ignores_old_events():
    events = [
        _event("worker-1", minutes_ago=30),
        _event("worker-1", minutes_ago=1),
    ]

    since = datetime.now(timezone.utc) - timedelta(minutes=10)

    assert dict(count_by_worker(events, since)) == {"worker-1": 1}


def test_events_without_worker_or_timestamp_are_skipped():
    since = datetime.now(timezone.utc) - timedelta(minutes=10)

    assert count_by_worker(
        [{"x": 1}, {"worker_id": "worker-1"}],
        since,
    ) == {}