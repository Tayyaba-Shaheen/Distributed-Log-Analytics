"""Test Kafka by producing and consuming a temporary message."""

import sys
import time
import uuid

from confluent_kafka import (
    Consumer,
    KafkaException,
    Producer,
)
from confluent_kafka.admin import NewTopic

from common.config import load_kafka_settings
from common.kafka_utils import make_admin
from common.logging_setup import setup_logging


def main():
    setup_logging("kafka_smoke_test")

    settings = load_kafka_settings()
    bootstrap_servers = settings.bootstrap_servers

    topic = f"smoke-test-{uuid.uuid4().hex[:8]}"
    test_message = b"Kafka connectivity test successful"

    admin = make_admin(bootstrap_servers)
    consumer = None

    print("\n===== KAFKA CONNECTIVITY TEST =====\n")

    try:
        # Create a temporary topic.
        admin.create_topics(
            [NewTopic(topic, num_partitions=1, replication_factor=1)]
        )[topic].result()

        print(f"[OK] Temporary topic created: {topic}")

        # Produce a test message.
        producer = Producer({"bootstrap.servers": bootstrap_servers})
        delivery_result = []

        def on_delivery(error, message):
            delivery_result.append((error, message))

        producer.produce(
            topic,
            value=test_message,
            callback=on_delivery,
        )
        producer.flush(10)

        if not delivery_result:
            raise RuntimeError("Message delivery was not confirmed.")

        error, message = delivery_result[0]

        if error is not None:
            raise RuntimeError(f"Message delivery failed: {error}")

        print(
            f"[OK] Message produced: "
            f"partition={message.partition()}, offset={message.offset()}"
        )

        # Consume the test message.
        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": f"smoke-test-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )

        consumer.subscribe([topic])

        received = None
        deadline = time.time() + 15

        while time.time() < deadline:
            received = consumer.poll(1)

            if received is None:
                continue

            if received.error():
                raise KafkaException(received.error())

            break

        if received is None:
            raise RuntimeError("Timed out waiting for the test message.")

        if received.value() != test_message:
            raise RuntimeError("Received message does not match the sent message.")

        print(f"[OK] Message consumed: {received.value().decode()}")
        print("\nKafka connectivity test passed.")
        return 0

    except Exception as exc:
        print(f"[ERROR] Kafka connectivity test failed: {exc}")
        return 1

    finally:
        if consumer is not None:
            consumer.close()

        # Remove the temporary topic.
        try:
            admin.delete_topics([topic])[topic].result(timeout=10)
            print(f"[OK] Temporary topic deleted: {topic}")
        except Exception as exc:
            print(f"[WARNING] Could not delete temporary topic: {exc}")


if __name__ == "__main__":
    sys.exit(main())
