
import json

import pytest

from common.events import EventFactory, EventValidationError
from worker.processing import (
    build_failure,
    process_message,
    simulate_cpu_work,
)


def make_valid_event() -> bytes:
    factory = EventFactory(seed=42)
    return factory.next_message().value


def test_process_message_adds_worker_metadata():
    result = process_message(
        make_valid_event(),
        worker_id="worker-test",
        partition=2,
        offset=15,
    )

    assert result["worker_id"] == "worker-test"
    assert result["source_partition"] == 2
    assert result["source_offset"] == 15
    assert result["processing_time_ms"] >= 0
    assert result["category"]
    assert result["severity"]


def test_process_message_preserves_event_id():
    raw = make_valid_event()
    original = json.loads(raw)

    result = process_message(
        raw,
        worker_id="worker-test",
        partition=0,
        offset=1,
    )

    assert result["event_id"] == original["event_id"]


def test_process_message_includes_latency():
    result = process_message(
        make_valid_event(),
        worker_id="worker-test",
        partition=0,
        offset=1,
    )

    assert isinstance(result["latency_ms"], (int, float))


def test_process_message_rejects_invalid_json():
    with pytest.raises(EventValidationError):
        process_message(
            b"not-json",
            worker_id="worker-test",
            partition=0,
            offset=1,
        )


def test_process_message_rejects_unknown_event_type():
    event = json.loads(make_valid_event())
    event["event_type"] = "unknown_type"

    with pytest.raises(EventValidationError):
        process_message(
            json.dumps(event).encode(),
            worker_id="worker-test",
            partition=0,
            offset=1,
        )


def test_simulate_cpu_work_accepts_zero_iterations():
    assert simulate_cpu_work(0) is None


def test_simulate_cpu_work_runs_iterations():
    assert simulate_cpu_work(100) is None


def test_build_failure_preserves_source_information():
    failure = build_failure(
        raw=b'{"bad": true}',
        key=b"user-1",
        reason="invalid_event",
        worker_id="worker-test",
        topic="application-logs",
        partition=2,
        offset=10,
    )

    assert failure["worker_id"] == "worker-test"
    assert failure["source_topic"] == "application-logs"
    assert failure["source_partition"] == 2
    assert failure["source_offset"] == 10
    assert failure["key"] == "user-1"
    assert failure["raw_payload"] == '{"bad": true}'
    assert failure["reason"] == "invalid_event"


def test_build_failure_handles_missing_key():
    failure = build_failure(
        raw=b"bad",
        key=None,
        reason="invalid_event",
        worker_id="worker-test",
        topic="application-logs",
        partition=0,
        offset=0,
    )

    assert failure["key"] is None
