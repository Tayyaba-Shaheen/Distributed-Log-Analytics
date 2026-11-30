from common.config import KafkaSettings
from common.kafka_utils import required_topics


def make_settings():
    return KafkaSettings(
        bootstrap_servers="localhost:9092",
        consumer_group="test-group",
        input_topic="application-logs",
        output_topic="processed-events",
        failed_topic="failed-events",
        heartbeat_topic="worker-heartbeats",
    )


def test_required_topics_names():
    topics = required_topics(make_settings())

    assert [topic.name for topic in topics] == [
        "application-logs",
        "processed-events",
        "failed-events",
        "worker-heartbeats",
    ]


def test_required_topics_partitions():
    topics = required_topics(make_settings())

    assert [topic.partitions for topic in topics] == [4, 4, 1, 1]


def test_required_topics_retention():
    topics = required_topics(make_settings())

    assert topics[0].config["retention.ms"] == str(24 * 60 * 60 * 1000)
    assert topics[1].config["retention.ms"] == str(24 * 60 * 60 * 1000)
    assert topics[2].config["retention.ms"] == str(7 * 24 * 60 * 60 * 1000)
    assert topics[3].config["retention.ms"] == str(60 * 60 * 1000)
