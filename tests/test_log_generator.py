import threading
import time

import pytest

from common.events import EventFactory
from producer.log_generator import parse_args, run


class FakeProducer:
    """Stands in for confluent_kafka.Producer so these tests need no Kafka."""

    def __init__(self, queue_full_times: int = 0):
        self.messages = []
        self._pending = []
        self._queue_full_times = queue_full_times

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self._queue_full_times > 0:
            self._queue_full_times -= 1
            raise BufferError("local queue full")
        self.messages.append((topic, key, value))
        self._pending.append(on_delivery)

    def poll(self, timeout=0):
        pending, self._pending = self._pending, []
        for callback in pending:
            callback(None, None)  # None error = successful delivery
        return len(pending)

    def flush(self, timeout=None):
        self.poll(0)
        return 0


def test_run_sends_exact_count():
    producer = FakeProducer()
    stats = run(producer, "t", EventFactory(seed=1), rate=0, count=50, duration=None, stop=threading.Event())
    assert stats.sent == stats.delivered == len(producer.messages) == 50
    assert stats.failed == 0


def test_run_retries_when_queue_is_full():
    producer = FakeProducer(queue_full_times=3)
    stats = run(producer, "t", EventFactory(seed=1), rate=0, count=20, duration=None, stop=threading.Event())
    assert stats.sent == len(producer.messages) == 20


def test_run_stops_when_stop_flag_is_set():
    stop = threading.Event()

    class StoppingProducer(FakeProducer):
        def produce(self, *args, **kwargs):
            super().produce(*args, **kwargs)
            if len(self.messages) == 5:
                stop.set()

    stats = run(StoppingProducer(), "t", EventFactory(seed=1), rate=0, count=100, duration=None, stop=stop)
    assert stats.sent == 5


def test_rate_limit_is_respected():
    started = time.monotonic()
    run(FakeProducer(), "t", EventFactory(seed=1), rate=200, count=100, duration=None, stop=threading.Event())
    assert time.monotonic() - started >= 0.45  # 100 events at 200/s need at least ~0.5 s


def test_parse_args_rejects_invalid_ratio():
    with pytest.raises(SystemExit):
        parse_args(["--invalid-ratio", "2"])