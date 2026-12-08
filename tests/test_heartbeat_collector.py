
import json
import threading
from contextlib import contextmanager
from unittest.mock import MagicMock

import pytest

from aggregator.heartbeat_collector import (
    HeartbeatWriter,
    parse_heartbeat,
    run_collector,
)


def test_parse_valid_heartbeat():
    heartbeat = {
        "worker_id": "worker-1",
        "status": "running",
        "partitions": [0, 2],
        "events_processed": 100,
        "events_failed": 5,
        "error_count": 2,
        "avg_processing_ms": 2.5,
        "cpu_percent": 25.5,
        "rss_mb": 120.0,
        "started_at": "2026-12-08T08:00:00+00:00",
    }

    result = parse_heartbeat(json.dumps(heartbeat).encode())

    assert result["worker_id"] == "worker-1"
    assert result["status"] == "running"
    assert result["partitions"] == [0, 2]
    assert result["events_processed"] == 100
    assert result["events_failed"] == 5
    assert result["error_count"] == 2
    assert result["avg_processing_time_ms"] == 2.5
    assert result["cpu_percent"] == 25.5
    assert result["rss_mb"] == 120.0
    assert result["started_at"].year == 2026


def test_parse_heartbeat_with_optional_fields_missing():
    result = parse_heartbeat(
        b'{"worker_id": "worker-2", "status": "stopped"}'
    )

    assert result["worker_id"] == "worker-2"
    assert result["partitions"] == []
    assert result["events_processed"] == 0
    assert result["events_failed"] == 0
    assert result["error_count"] == 0
    assert result["started_at"] is None


@pytest.mark.parametrize(
    "raw",
    [
        b"invalid-json",
        b"[]",
        b'{"status": "running"}',
        b'{"worker_id": "worker-1", "status": "unknown"}',
        b'{"worker_id": "worker-1", "status": "running", "partitions": [-1]}',
        b'{"worker_id": "worker-1", "status": "running", "events_processed": -1}',
    ],
)
def test_invalid_heartbeat_is_rejected(raw):
    with pytest.raises(ValueError):
        parse_heartbeat(raw)


@pytest.mark.parametrize(
    "field,value",
    [
        ("cpu_percent", -1),
        ("cpu_percent", 100.1),
        ("rss_mb", -1),
        ("avg_processing_ms", -1),
        ("cpu_percent", float("nan")),
        ("cpu_percent", float("inf")),
        ("rss_mb", float("-inf")),
    ],
)
def test_invalid_numeric_heartbeat_values_are_rejected(field, value):
    heartbeat = {
        "worker_id": "worker-1",
        "status": "running",
        field: value,
    }

    raw = json.dumps(heartbeat).encode()

    with pytest.raises(ValueError):
        parse_heartbeat(raw)


class FakeCursor:
    def __init__(self):
        self.query = None
        self.params = None
        self.rowcount = 3

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def executemany(self, query, params):
        self.query = query
        self.params = params

    def execute(self, query, params):
        self.query = query
        self.params = params


class FakeConnection:
    def __init__(self):
        self.fake_cursor = FakeCursor()
        self.committed = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def cursor(self):
        return self.fake_cursor

    def commit(self):
        self.committed = True


class FakePool:
    def __init__(self):
        self.conn = FakeConnection()
        self.closed = False

    @contextmanager
    def connection(self):
        yield self.conn

    def close(self):
        self.closed = True


def test_writer_stores_heartbeat_batch():
    pool = FakePool()
    writer = HeartbeatWriter(pool)

    records = [
        {
            "worker_id": "worker-1",
            "status": "running",
            "partitions": [0, 1],
        }
    ]

    writer.write_heartbeats(records)

    assert pool.conn.fake_cursor.params == records
    assert "INSERT INTO worker_stats" in pool.conn.fake_cursor.query
    assert pool.conn.committed is True


def test_writer_prunes_only_heartbeat_history():
    pool = FakePool()
    writer = HeartbeatWriter(pool)

    deleted = writer.prune_history(retention_hours=24)

    assert deleted == 3
    assert "status IS NOT NULL" in pool.conn.fake_cursor.query
    assert "recorded_at" in pool.conn.fake_cursor.query
    assert pool.conn.committed is True


def test_writer_rejects_invalid_retention_period():
    writer = HeartbeatWriter(FakePool())

    with pytest.raises(ValueError):
        writer.prune_history(retention_hours=0)


def test_writer_closes_connection_pool():
    pool = FakePool()
    writer = HeartbeatWriter(pool)

    writer.close()

    assert pool.closed is True


def test_collector_stores_valid_heartbeats():
    consumer = MagicMock()
    writer = MagicMock()
    stop = threading.Event()

    message = MagicMock()
    message.error.return_value = None
    message.value.return_value = (
        b'{"worker_id":"worker-1","status":"running"}'
    )

    def consume_once(**kwargs):
        stop.set()
        return [message]

    consumer.consume.side_effect = consume_once

    run_collector(consumer, writer, "worker-heartbeats", stop)

    writer.write_heartbeats.assert_called_once()
    records = writer.write_heartbeats.call_args.args[0]
    assert records[0]["worker_id"] == "worker-1"
    assert records[0]["status"] == "running"
    consumer.subscribe.assert_called_once_with(["worker-heartbeats"])


def test_collector_discards_invalid_heartbeats():
    consumer = MagicMock()
    writer = MagicMock()
    stop = threading.Event()

    message = MagicMock()
    message.error.return_value = None
    message.value.return_value = b"invalid-json"

    consumer.consume.side_effect = [[message], []]
    stop.set()

    run_collector(consumer, writer, "worker-heartbeats", stop)

    writer.write_heartbeats.assert_not_called()


def test_collector_continues_after_database_write_failure():
    consumer = MagicMock()
    writer = MagicMock()
    stop = threading.Event()

    message = MagicMock()
    message.error.return_value = None
    message.value.return_value = (
        b'{"worker_id":"worker-1","status":"running"}'
    )

    def consume_once(**kwargs):
        stop.set()
        return [message]

    consumer.consume.side_effect = consume_once
    writer.write_heartbeats.side_effect = RuntimeError(
        "Database unavailable"
    )

    run_collector(consumer, writer, "worker-heartbeats", stop)

    writer.write_heartbeats.assert_called_once()
    consumer.subscribe.assert_called_once_with(["worker-heartbeats"])


def test_collector_rejects_invalid_batch_size():
    consumer = MagicMock()
    writer = MagicMock()
    stop = threading.Event()

    with pytest.raises(ValueError, match="batch_size"):
        run_collector(
            consumer,
            writer,
            "worker-heartbeats",
            stop,
            batch_size=0,
        )

    consumer.subscribe.assert_not_called()
