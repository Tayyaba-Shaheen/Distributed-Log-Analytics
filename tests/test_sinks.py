
import json

import pytest

from aggregator.sinks import JsonlSink, NullSink, SinkError


def test_jsonl_sink_writes_one_line_per_event(tmp_path):
    sink = JsonlSink(tmp_path / "out" / "events.jsonl")

    sink.write([
        {"event_id": "a"},
        {"event_id": "b"},
    ])

    lines = (
        tmp_path / "out" / "events.jsonl"
    ).read_text(encoding="utf-8").splitlines()

    assert [json.loads(line)["event_id"] for line in lines] == ["a", "b"]


def test_jsonl_sink_appends_across_writes(tmp_path):
    sink = JsonlSink(tmp_path / "events.jsonl")

    sink.write([{"n": 1}])
    sink.write([{"n": 2}])

    lines = (
        tmp_path / "events.jsonl"
    ).read_text(encoding="utf-8").splitlines()

    assert len(lines) == 2


def test_jsonl_sink_raises_sink_error_when_path_is_unusable(tmp_path):
    with pytest.raises(SinkError):
        JsonlSink(tmp_path).write([{"n": 1}])


def test_null_sink_accepts_events():
    NullSink().write([{"n": 1}])
