"""Create and verify the Kafka topics required by the project."""

import sys
import time

from confluent_kafka import KafkaException

from common.config import load_kafka_settings
from common.kafka_utils import (
    describe_partitions,
    ensure_topics,
    make_admin,
    required_topics,
)
from common.logging_setup import setup_logging


def main():
    setup_logging("create_topics")

    settings = load_kafka_settings()
    specs = required_topics(settings)
    admin = make_admin(settings.bootstrap_servers)

    print("\n===== KAFKA TOPIC SETUP =====\n")

    try:
        outcome = ensure_topics(admin, specs)

        for name, status in outcome.items():
            print(f"{name}: {status}")

        expected = {spec.name: spec.partitions for spec in specs}
        actual = {}

        # Allow Kafka a few seconds to publish updated metadata.
        for _ in range(10):
            actual = describe_partitions(admin, expected.keys())

            if actual == expected:
                break

            time.sleep(1)

        print("\n===== PARTITION VERIFICATION =====")

        for name, expected_count in expected.items():
            actual_count = actual.get(name)

            if actual_count == expected_count:
                print(f"[OK] {name}: {actual_count} partitions")
            else:
                print(
                    f"[ERROR] {name}: expected {expected_count}, "
                    f"found {actual_count}"
                )

        if actual != expected:
            return 1

        print("\nAll required Kafka topics are ready.")
        return 0

    except KafkaException as exc:
        print(f"[ERROR] Kafka operation failed: {exc}")
        return 1

    except Exception as exc:
        print(f"[ERROR] Unexpected error: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
