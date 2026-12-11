
"""Tests for failed-event inspection and replay utilities."""

import json

import pytest

from common.events import EventFactory, serialize_event
from scripts.failed_events import (
    extract_event,
    load_ledger,
    save_ledger,
)


def make_failure_record():
    event = EventFactory(seed=903).create_event()
    return {
        "worker_id": "test-worker",
        "reason": "controlled test failure",
        "source_topic": "application-logs",
        "source_partition": 0,
        "source_offset": 10,
        "key": event["user_id"],
        "raw_payload": serialize_event(event).decode("utf-8"),
    }


def test_extract_valid_event():
    failure = make_failure_record()

    key, payload = extract_event(
        json.dumps(failure).encode("utf-8")
    )

    assert key == failure["key"].encode("utf-8")
    assert json.loads(payload)["event_id"] == json.loads(
        failure["raw_payload"]
    )["event_id"]


def test_extract_malformed_failure_json():
    with pytest.raises(ValueError, match="not valid JSON"):
        extract_event(b"{broken json")


def test_extract_non_object_failure_record():
    with pytest.raises(ValueError, match="not a JSON object"):
        extract_event(b"[]")


def test_extract_missing_raw_payload():
    with pytest.raises(ValueError, match="raw_payload"):
        extract_event(json.dumps({"key": "user-1"}).encode())


def test_extract_invalid_original_event():
    failure = make_failure_record()
    failure["raw_payload"] = '{"event_id":"invalid"}'

    with pytest.raises(ValueError):
        extract_event(json.dumps(failure).encode())


def test_load_missing_ledger_returns_empty(tmp_path):
    path = tmp_path / "ledger.json"

    assert load_ledger(path) == {}


def test_ledger_save_and_load_round_trip(tmp_path):
    path = tmp_path / "ledger.json"
    ledger = {
        "0:10": {"event_id": "event-1"},
        "0:11": {"event_id": "event-2"},
    }

    save_ledger(path, ledger)

    assert load_ledger(path) == ledger


def test_corrupt_ledger_raises_runtime_error(tmp_path):
    path = tmp_path / "ledger.json"
    path.write_text("{broken", encoding="utf-8")

    with pytest.raises(RuntimeError, match="Cannot read replay ledger"):
        load_ledger(path)


def test_ledger_save_leaves_no_temporary_files(tmp_path):
    path = tmp_path / "ledger.json"

    save_ledger(path, {"0:10": {"event_id": "event-1"}})

    assert path.exists()
    assert list(tmp_path.glob("*.tmp")) == []
