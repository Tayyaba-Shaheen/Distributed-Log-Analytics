
import json

import pytest

from aggregator.aggregator import Aggregator, parse_processed_event
from aggregator.sinks import SinkError


def make_event(i: int, worker: str = "worker-1") -> dict:
    return {
        "event_id": f"id-{i}",
        "event_type": "user_login",
        "user_id": "user-1",
        "service": "auth-service",
        "status": "success",
        "worker_id": worker,
        "processing_time_ms": 1.5,
        "latency_ms": 5.0,
        "event_timestamp": "2026-12-03T10:00:00.000+00:00",
        "processed_timestamp": "2026-12-03T10:00:00.005+00:00",
    }


class FakeMessage:
    def __init__(self, partition, offset, value):
        self._p, self._o, self._v = partition, offset, value

    def topic(self):
        return "processed-events"

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def value(self):
        return self._v

    def error(self):
        return None


class FakeConsumer:
    def __init__(self, batches, journal):
        self._batches = list(batches)
        self.journal = journal
        self.commits = []

    def subscribe(self, topics, **callbacks):
        pass

    def consume(self, num_messages=1, timeout=1.0):
        return self._batches.pop(0) if self._batches else []

    def commit(self, offsets=None, asynchronous=True):
        self.journal.append("commit")
        self.commits.append({
            (tp.topic, tp.partition): tp.offset
            for tp in offsets
        })

    def close(self):
        self.journal.append("close")


class FakeSink:
    def __init__(self, journal, fail_times=0):
        self.journal = journal
        self.events = []
        self._fail = fail_times

    def write(self, events):
        self.journal.append("write")

        if self._fail > 0:
            self._fail -= 1
            raise SinkError("database down")

        self.events.extend(events)

    def close(self):
        pass


def good_messages(count, partition=0, start=0):
    return [
        FakeMessage(
            partition,
            start + i,
            json.dumps(make_event(start + i)).encode(),
        )
        for i in range(count)
    ]


def make_aggregator(batches, fail_times=0, **kwargs):
    journal = []
    consumer = FakeConsumer(batches, journal)
    sink = FakeSink(journal, fail_times)

    agg = Aggregator(
        consumer,
        "processed-events",
        sink,
        retry_initial_delay=0.01,
        report_every=999,
        **kwargs,
    )

    return agg, consumer, sink, journal


def test_valid_events_are_written_counted_and_committed():
    agg, consumer, sink, _ = make_aggregator(
        [good_messages(5)],
        max_events=5,
    )

    agg.run()

    assert len(sink.events) == 5
    assert agg.stats.total == 5
    assert agg.rejected == 0
    assert consumer.commits == [
        {("processed-events", 0): 5}
    ]


def test_commit_happens_only_after_the_sink_write():
    agg, _, _, journal = make_aggregator(
        [good_messages(3)],
        max_events=3,
    )

    agg.run()

    assert journal.index("write") < journal.index("commit")


def test_sink_failure_blocks_commit_and_batch_is_retried():
    agg, consumer, sink, journal = make_aggregator(
        [good_messages(4)],
        fail_times=2,
        max_events=4,
    )

    agg.run()

    assert journal[:4] == ["write", "write", "write", "commit"]
    assert len(sink.events) == 4
    assert agg.stats.total == 4
    assert agg.sink_errors == 2
    assert len(consumer.commits) == 1


def test_invalid_records_are_rejected_but_still_committed():
    batch = (
        good_messages(2)
        + [
            FakeMessage(0, 2, b"{bad"),
            FakeMessage(0, 3, None),
        ]
    )

    agg, consumer, sink, _ = make_aggregator(
        [batch],
        max_events=4,
    )

    agg.run()

    assert len(sink.events) == 2
    assert agg.rejected == 2
    assert consumer.commits == [
        {("processed-events", 0): 4}
    ]


def test_stop_flag_prevents_processing():
    agg, consumer, sink, journal = make_aggregator(
        [good_messages(5)]
    )

    agg.stop.set()
    agg.run()

    assert sink.events == []
    assert consumer.commits == []
    assert "close" in journal


def test_parse_accepts_valid_record():
    result = parse_processed_event(
        json.dumps(make_event(1)).encode()
    )

    assert result["event_id"] == "id-1"


@pytest.mark.parametrize("raw", [
    b"",
    b"{bad",
    b"[1, 2]",
    json.dumps({
        k: v
        for k, v in make_event(1).items()
        if k != "worker_id"
    }).encode(),
])
def test_parse_rejects_unusable_records(raw):
    with pytest.raises(ValueError):
        parse_processed_event(raw)
