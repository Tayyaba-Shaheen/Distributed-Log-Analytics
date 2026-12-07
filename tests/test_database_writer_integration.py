"""Real PostgreSQL tests for duplicate event protection."""
import socket
import uuid

import pytest

from aggregator.database_writer import DatabaseWriter
from common.config import load_database_settings
from common.db import create_connection_pool

pytestmark = pytest.mark.integration


def make_event(event_id: str) -> dict:
    return {
        "event_id": event_id,
        "event_type": "user_login",
        "user_id": "user-1",
        "service": "auth-service",
        "status": "success",
        "event_timestamp": "2026-12-03T10:00:00.000+00:00",
        "processed_timestamp": "2026-12-03T10:00:00.005+00:00",
        "worker_id": "worker-1",
        "category": "authentication",
        "severity": "info",
        "amount": None,
        "latency_ms": 5.0,
        "source_partition": 0,
        "source_offset": 1,
        "details": {"device": "ios"},
        "processing_time_ms": 1.0,
    }


def _reachable() -> bool:
    try:
        settings = load_database_settings()
        with socket.create_connection(
            (settings.host, settings.port), timeout=2
        ):
            return True
    except Exception:
        return False


@pytest.fixture(scope="module")
def pool():
    if not _reachable():
        pytest.skip("PostgreSQL is not reachable")

    connection_pool = create_connection_pool()
    yield connection_pool
    connection_pool.close()


@pytest.fixture
def prefix(pool):
    value = f"test-{uuid.uuid4().hex[:8]}-"
    yield value

    with pool.connection() as conn:
        conn.execute(
            "DELETE FROM processed_events WHERE event_id LIKE %s",
            (value + "%",),
        )


def count_rows(pool, prefix: str) -> int:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT count(*) FROM processed_events WHERE event_id LIKE %s",
            (prefix + "%",),
        ).fetchone()[0]


def test_writing_the_same_events_twice_creates_no_duplicates(pool, prefix):
    writer = DatabaseWriter(pool)
    events = [make_event(f"{prefix}{i}") for i in range(5)]

    writer.write_events(events)
    writer.write_events(events)

    assert count_rows(pool, prefix) == 5


def test_duplicates_inside_one_batch_are_ignored(pool, prefix):
    event = make_event(f"{prefix}1")

    DatabaseWriter(pool).write_events([event, event])

    assert count_rows(pool, prefix) == 1
