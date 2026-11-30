"""Shared Kafka utilities for the project."""

import logging
from dataclasses import dataclass, field

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from common.config import KafkaSettings

log = logging.getLogger(__name__)

HOUR_MS = 60 * 60 * 1000


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    config: dict = field(default_factory=dict)


def required_topics(settings: KafkaSettings):
    """Return the Kafka topics required by the project."""
    return [
        TopicSpec(
            settings.input_topic,
            4,
            {"retention.ms": str(24 * HOUR_MS)},
        ),
        TopicSpec(
            settings.output_topic,
            4,
            {"retention.ms": str(24 * HOUR_MS)},
        ),
        TopicSpec(
            settings.failed_topic,
            1,
            {"retention.ms": str(7 * 24 * HOUR_MS)},
        ),
        TopicSpec(
            settings.heartbeat_topic,
            1,
            {"retention.ms": str(HOUR_MS)},
        ),
    ]


def make_admin(bootstrap_servers: str):
    """Create a Kafka admin client."""
    return AdminClient({"bootstrap.servers": bootstrap_servers})


def check_broker(bootstrap_servers: str, timeout: float = 5):
    """Check whether the Kafka broker is reachable."""
    admin = make_admin(bootstrap_servers)
    return admin.list_topics(timeout=timeout)


def ensure_topics(admin: AdminClient, specs):
    """Create missing topics and report their status."""
    metadata = admin.list_topics(timeout=10)
    existing = set(metadata.topics.keys())

    outcome = {}

    missing = []
    for spec in specs:
        if spec.name in existing:
            outcome[spec.name] = "exists"
        else:
            missing.append(spec)

    if not missing:
        return outcome

    new_topics = [
        NewTopic(
            spec.name,
            num_partitions=spec.partitions,
            replication_factor=1,
            config=spec.config,
        )
        for spec in missing
    ]

    futures = admin.create_topics(
        new_topics,
        operation_timeout=15,
    )

    for name, future in futures.items():
        try:
            future.result()
            outcome[name] = "created"
            log.info("Created Kafka topic: %s", name)

        except KafkaException as exc:
            error = exc.args[0] if exc.args else None

            if (
                error is not None
                and error.code() == KafkaError.TOPIC_ALREADY_EXISTS
            ):
                outcome[name] = "exists"
            else:
                raise

    return outcome


def describe_partitions(admin: AdminClient, names):
    """Return the partition count for each existing topic."""
    metadata = admin.list_topics(timeout=10)

    return {
        name: len(metadata.topics[name].partitions)
        for name in names
        if name in metadata.topics
    }
