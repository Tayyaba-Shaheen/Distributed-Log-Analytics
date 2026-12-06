"""PostgresSink error handling with a fake writer (no database needed)."""
import psycopg
import pytest

from aggregator.sinks import PostgresSink, SinkError


class FakeWriter:
    def __init__(self, bad_ids=(), down=False, crash=False):
        self.bad_ids = set(bad_ids)
        self.down = down
        self.crash = crash
        self.stored = []

    def write_events(self, events):
        if self.crash:
            raise RuntimeError("programming mistake")
        if self.down:
            raise psycopg.OperationalError("connection refused")
        if any(e["event_id"] in self.bad_ids for e in events):
            raise ValueError("bad row")
        self.stored.extend(events)

    def close(self):
        pass


def events(*ids):
    return [{"event_id": event_id} for event_id in ids]


def test_good_batch_is_stored():
    writer = FakeWriter()
    PostgresSink(writer).write(events("a", "b", "c"))
    assert [e["event_id"] for e in writer.stored] == ["a", "b", "c"]


def test_connection_problem_becomes_sink_error():
    with pytest.raises(SinkError):
        PostgresSink(FakeWriter(down=True)).write(events("a"))


def test_one_bad_event_is_skipped_and_the_rest_are_stored():
    writer = FakeWriter(bad_ids={"b"})
    sink = PostgresSink(writer)
    sink.write(events("a", "b", "c"))
    assert [e["event_id"] for e in writer.stored] == ["a", "c"]
    assert sink.skipped == 1


def test_unexpected_errors_are_not_swallowed():
    with pytest.raises(RuntimeError):
        PostgresSink(FakeWriter(crash=True)).write(events("a"))
