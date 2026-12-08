
import json
from unittest.mock import MagicMock

import pytest

from common.events import EventFactory
from worker.log_worker import LogWorker, parse_args


class FakeSettings:
    bootstrap_servers = "localhost:9092"
    consumer_group = "log-processing-group"
    input_topic = "application-logs"
    output_topic = "processed-events"
    failed_topic = "failed-events"


def make_message(raw=None, partition=0, offset=1, key=b"user-1"):
    message = MagicMock()
    message.value.return_value = raw or EventFactory(seed=42).next_message().value
    message.key.return_value = key
    message.partition.return_value = partition
    message.offset.return_value = offset
    message.topic.return_value = "application-logs"
    message.error.return_value = None
    return message


def make_worker():
    consumer = MagicMock()
    producer = MagicMock()
    producer.flush.return_value = 0

    worker = LogWorker(
        FakeSettings(),
        "worker-test",
        consumer,
        producer,
    )
    return worker, consumer, producer


def test_transform_valid_event_uses_output_topic():
    worker, _, _ = make_worker()

    topic, value, processing_ms = worker._transform(make_message())

    result = json.loads(value)

    assert topic == "processed-events"
    assert result["worker_id"] == "worker-test"
    assert processing_ms >= 0


def test_transform_invalid_event_uses_failed_topic():
    worker, _, _ = make_worker()

    topic, value, processing_ms = worker._transform(
        make_message(raw=b"not-json")
    )

    result = json.loads(value)

    assert topic == "failed-events"
    assert result["reason"].startswith("invalid_event:")
    assert processing_ms is None


def test_publish_batch_flushes_messages():
    worker, _, producer = make_worker()
    producer.produce.side_effect = lambda *args, **kwargs: (
        kwargs["on_delivery"](None, None)
    )

    result = worker._publish_batch([make_message()])

    producer.flush.assert_called_once_with(30)
    assert result.processed == 1
    assert result.failed == 0


def test_commit_uses_next_offset():
    worker, consumer, _ = make_worker()

    worker._commit([
        make_message(partition=0, offset=4),
        make_message(partition=0, offset=5),
    ])

    kwargs = consumer.commit.call_args.kwargs
    assert kwargs["asynchronous"] is False
    assert kwargs["offsets"][0].offset == 6


def test_parse_args_defaults():
    args = parse_args([])

    assert args.batch_size == 100
    assert args.cpu_work == 0
    assert args.max_events is None
    assert args.idle_exit is None


def test_parse_args_rejects_invalid_batch_size():
    with pytest.raises(SystemExit):
        parse_args(["--batch-size", "0"])



def test_send_heartbeat_publishes_to_heartbeat_topic():
    worker, _, producer = make_worker()
    worker.settings.heartbeat_topic = "worker-heartbeats"
    worker._partitions = [0, 2]

    worker._send_heartbeat("running")

    producer.produce.assert_called_once()
    args, kwargs = producer.produce.call_args

    assert args[0] == "worker-heartbeats"
    assert kwargs["key"] == b"worker-test"

    heartbeat = json.loads(kwargs["value"])
    assert heartbeat["worker_id"] == "worker-test"
    assert heartbeat["status"] == "running"
    assert heartbeat["partitions"] == [0, 2]

    producer.poll.assert_called_once_with(0)


def test_send_heartbeat_is_skipped_when_topic_is_not_configured():
    worker, _, producer = make_worker()

    worker._send_heartbeat("running")

    producer.produce.assert_not_called()


def test_partition_assignment_tracks_assigned_partitions():
    worker, consumer, _ = make_worker()

    worker._on_assign(
        consumer,
        [MagicMock(partition=0), MagicMock(partition=2)],
    )

    assert worker._partitions == [0, 2]


def test_partition_revocation_removes_revoked_partitions():
    worker, consumer, _ = make_worker()
    worker._partitions = [0, 1, 2]

    worker._on_revoke(
        consumer,
        [MagicMock(partition=1)],
    )

    assert worker._partitions == [0, 2]