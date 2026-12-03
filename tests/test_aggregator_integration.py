
"""Real Kafka integration test for the aggregator."""

import json
import uuid

import pytest
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from aggregator.aggregator import Aggregator, build_consumer
from common.config import load_kafka_settings

pytestmark = pytest.mark.integration


class ListSink:
    def __init__(self):
        self.events = []

    def write(self, events):
        self.events.extend(events)

    def close(self):
        pass


def make_event(i: int) -> dict:
    return {
        "event_id": f"id-{i}",
        "event_type": "user_login",
        "user_id": "user-1",
        "service": "auth-service",
        "status": "success",
        "worker_id": "worker-1",
        "processing_time_ms": 1.0,
        "latency_ms": 5.0,
        "event_timestamp": "2026-12-03T10:00:00.000+00:00",
        "processed_timestamp": "2026-12-03T10:00:00.005+00:00",
    }


@pytest.fixture(scope="module")
def bootstrap():
    server = load_kafka_settings().bootstrap_servers

    try:
        AdminClient(
            {"bootstrap.servers": server}
        ).list_topics(timeout=3)

    except KafkaException:
        pytest.skip("Kafka broker is not running")

    return server


def run_once(bootstrap, topic, group):
    sink = ListSink()

    agg = Aggregator(
        build_consumer(bootstrap, group, "agg-test"),
        topic,
        sink,
        idle_exit=8.0,
        report_every=999,
    )

    agg.run()
    return agg, sink


def test_valid_records_stored_bad_rejected_and_commits_survive_restart(
    bootstrap,
):
    admin = AdminClient({"bootstrap.servers": bootstrap})

    topic = f"agg-test-{uuid.uuid4().hex[:8]}"
    group = f"agg-group-{uuid.uuid4().hex[:8]}"

    admin.create_topics([
        NewTopic(
            topic,
            num_partitions=2,
            replication_factor=1,
        )
    ])[topic].result(15)

    try:
        producer = Producer({
            "bootstrap.servers": bootstrap,
            "acks": "all",
        })

        for i in range(30):
            producer.produce(
                topic,
                key=f"user-{i}".encode(),
                value=json.dumps(make_event(i)).encode(),
            )

        producer.produce(topic, value=b"{broken")
        producer.produce(
            topic,
            value=json.dumps({"event_id": "x"}).encode(),
        )

        assert producer.flush(15) == 0

        first, first_sink = run_once(bootstrap, topic, group)

        assert len(first_sink.events) == 30
        assert first.rejected == 2

        second, second_sink = run_once(bootstrap, topic, group)

        assert second_sink.events == []
        assert second.rejected == 0

    finally:
        try:
            admin.delete_topics(
                [topic],
                operation_timeout=15,
            )[topic].result(15)
        except Exception:
            pass
