
"""Reliability tests for worker publish and commit ordering."""

from types import SimpleNamespace

from common.events import EventFactory, serialize_event
from worker.log_worker import LogWorker


SETTINGS = SimpleNamespace(
    bootstrap_servers="localhost:9092",
    consumer_group="log-processing-group",
    input_topic="application-logs",
    output_topic="processed-events",
    failed_topic="failed-events",
)


class Msg:
    def __init__(self, offset, value):
        self._o = offset
        self._v = value

    def topic(self):
        return "application-logs"

    def partition(self):
        return 0

    def offset(self):
        return self._o

    def key(self):
        return b"user-1"

    def value(self):
        return self._v

    def error(self):
        return None


class Consumer:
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
        pass


class Producer:
    def __init__(self, journal, fail_flushes=0):
        self.journal = journal
        self.sent = []
        self._pending = []
        self._fail = fail_flushes

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.sent.append(topic)
        self._pending.append(on_delivery)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        self.journal.append("flush")

        pending, self._pending = self._pending, []

        error = (
            RuntimeError("broker down")
            if self._fail > 0
            else None
        )

        if self._fail > 0:
            self._fail -= 1

        for callback in pending:
            callback(error, None)

        return 0


def make_worker(fail_flushes=0):
    factory = EventFactory(seed=1)

    batch = [
        Msg(i, serialize_event(factory.create_event()))
        for i in range(5)
    ]

    journal = []
    consumer = Consumer([batch], journal)
    producer = Producer(journal, fail_flushes)

    worker = LogWorker(
        SETTINGS,
        "w",
        consumer,
        producer,
        batch_size=10,
        retry_initial_delay=0.01,
        max_events=5,
    )

    return worker, consumer, producer, journal


def test_commit_happens_only_after_flush():
    worker, _, _, journal = make_worker()

    worker.run()

    assert journal.index("flush") < journal.index("commit")


def test_publish_failure_blocks_commit_and_batch_is_retried():
    worker, consumer, producer, journal = make_worker(
        fail_flushes=1
    )

    worker.run()

    assert journal[:3] == ["flush", "flush", "commit"]
    assert len(producer.sent) == 10
    assert worker.stats.publish_errors == 1
    assert len(consumer.commits) == 1
