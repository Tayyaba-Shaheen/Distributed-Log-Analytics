import uuid

import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import NewTopic

from common.config import load_kafka_settings
from common.kafka_utils import make_admin, check_broker


pytestmark = pytest.mark.integration


@pytest.fixture
def kafka_admin():
    settings = load_kafka_settings()
    admin = make_admin(settings.bootstrap_servers)

    try:
        check_broker(settings.bootstrap_servers)
    except KafkaException:
        pytest.skip("Kafka broker is not running")

    return admin


def test_kafka_broker_connection(kafka_admin):
    metadata = kafka_admin.list_topics(timeout=5)

    assert metadata is not None
    assert metadata.brokers


def test_kafka_topic_creation_and_deletion(kafka_admin):
    topic_name = f"integration-test-{uuid.uuid4().hex[:8]}"

    try:
        future = kafka_admin.create_topics(
            [NewTopic(topic_name, num_partitions=1, replication_factor=1)]
        )
        future[topic_name].result(timeout=15)

        metadata = kafka_admin.list_topics(timeout=10)

        assert topic_name in metadata.topics
        assert len(metadata.topics[topic_name].partitions) == 1

    finally:
        kafka_admin.delete_topics([topic_name])[topic_name].result(timeout=15)
