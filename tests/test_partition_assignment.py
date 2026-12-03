"""Test Kafka partition assignment across multiple consumers."""

import time
import uuid

import pytest
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from common.config import load_kafka_settings

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def bootstrap():
    server = load_kafka_settings().bootstrap_servers

    try:
        AdminClient({"bootstrap.servers": server}).list_topics(timeout=3)
    except KafkaException:
        pytest.skip("Kafka broker is not running")

    return server


@pytest.fixture
def topic(bootstrap):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    name = f"assign-test-{uuid.uuid4().hex[:8]}"

    admin.create_topics(
        [NewTopic(name, num_partitions=4, replication_factor=1)]
    )[name].result(15)

    yield name

    try:
        admin.delete_topics(
            [name], operation_timeout=15
        )[name].result(15)
    except Exception:
        pass


def _wait_for_final_assignment(
    consumers,
    expected_active: int,
    timeout: float = 60.0,
) -> list[int]:
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        for consumer in consumers:
            consumer.poll(0.2)

        owned = [
            {tp.partition for tp in consumer.assignment()}
            for consumer in consumers
        ]

        all_partitions = set().union(*owned)

        if (
            all_partitions == {0, 1, 2, 3}
            and sum(len(partitions) for partitions in owned) == 4
            and sum(bool(partitions) for partitions in owned) == expected_active
        ):
            return sorted(len(partitions) for partitions in owned)

    pytest.fail("Partitions were not assigned within the timeout")


@pytest.mark.parametrize(
    "workers, expected_sizes",
    [
        (2, [2, 2]),
        (3, [1, 1, 2]),
        (5, [0, 1, 1, 1, 1]),
    ],
)
def test_partitions_are_shared_and_extra_consumers_stay_idle(
    bootstrap,
    topic,
    workers,
    expected_sizes,
):
    group = f"assign-group-{uuid.uuid4().hex[:8]}"

    consumers = [
        Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": group,
                "client.id": f"test-worker-{i}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        for i in range(workers)
    ]

    try:
        for consumer in consumers:
            consumer.subscribe([topic])

        actual_sizes = _wait_for_final_assignment(
            consumers,
            expected_active=min(workers, 4),
        )

        assert actual_sizes == expected_sizes

    finally:
        for consumer in consumers:
            consumer.close()