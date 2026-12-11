"""Tests for safe failed-event extraction and validation."""

import json

import pytest

from common.events import EventFactory, parse_event, serialize_event
from scripts.replay_failed import extract_event


def make_failure_record(event, key="user-42"):
    return json.dumps({
        "raw_payload": serialize_event(event).decode("utf-8"),
        "key": key,
    }).encode("utf-8")


def test_extract_valid_event_preserves_key_and_payload():
    event = EventFactory(seed=42).create_event()
    record = make_failure_record(event)

    key, payload = extract_event(record)

    assert key == b"user-42"
    assert parse_event(payload) == event


def test_extract_event_without_original_key():
    event = EventFactory(seed=42).create_event()
    record = make_failure_record(event, key=None)

    key, payload = extract_event(record)

    assert key is None
    assert parse_event(payload) == event


def test_rejects_malformed_failure_json():
    with pytest.raises(ValueError, match="not valid JSON"):
        extract_event(b'{"raw_payload":')


def test_rejects_non_object_failure_record():
    with pytest.raises(ValueError, match="not a JSON object"):
        extract_event(b'["not", "an", "object"]')


def test_rejects_missing_raw_payload():
    record = json.dumps({"key": "user-42"}).encode("utf-8")

    with pytest.raises(ValueError, match="raw_payload"):
        extract_event(record)


def test_rejects_invalid_original_event():
    event = EventFactory(seed=42).create_event()
    event["timestamp"] = "not-a-timestamp"
    record = make_failure_record(event)

    with pytest.raises(ValueError, match="timestamp"):
        extract_event(record)
