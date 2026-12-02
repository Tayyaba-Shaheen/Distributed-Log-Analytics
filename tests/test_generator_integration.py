"""Sends real events through Kafka. Skipped automatically when Kafka is not running."""
import threading
import time
import uuid

import pytest
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from common.config import load_kafka_settings
from common.events import EventFactory, parse_event
from producer.log_generator import build_producer, run

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def bootstrap():
    server = load_kafka_settings().bootstrap_servers
    try:
        AdminClient({"bootstrap.servers": server}).list_topics(timeout=3)
    except KafkaException:
        pytest.skip("Kafka broker is not running")
    return server


def test_generated_events_arrive_valid_and_spread_over_partitions(bootstrap):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    topic = f"gen-test-{uuid.uuid4().hex[:8]}"
    admin.create_topics([NewTopic(topic, num_partitions=4, replication_factor=1)])[topic].result(15)
    try:
        stats = run(build_producer(bootstrap), topic, EventFactory(seed=3),
                    rate=0, count=200, duration=None, stop=threading.Event())
        assert stats.delivered == 200 and stats.failed == 0 and stats.undelivered == 0

        consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": f"gen-test-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        received, partitions = [], set()
        deadline = time.monotonic() + 30
        try:
            consumer.subscribe([topic])
            while len(received) < 200 and time.monotonic() < deadline:
                msg = consumer.poll(1.0)
                if msg is None or msg.error():
                    continue
                received.append(parse_event(msg.value()))
                partitions.add(msg.partition())
        finally:
            consumer.close()

        assert len(received) == 200
        assert len({e["event_id"] for e in received}) == 200
        assert len(partitions) > 1  # keys spread events over several partitions
    finally:
        try:
            admin.delete_topics([topic], operation_timeout=15)[topic].result(15)
        except Exception:
            pass