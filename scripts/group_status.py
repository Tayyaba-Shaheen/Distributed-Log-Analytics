"""Show Kafka consumer group members, partition assignments, and lag."""

from __future__ import annotations

import argparse
import sys
import time

from confluent_kafka import KafkaException

from common.config import load_kafka_settings
from common.group_info import format_snapshot, get_group_snapshot
from common.logging_setup import setup_logging


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Consumer group status")
    parser.add_argument(
        "--watch",
        type=float,
        metavar="SECONDS",
        help="refresh the status repeatedly",
    )

    args = parser.parse_args(argv)

    setup_logging("group_status")
    settings = load_kafka_settings()

    try:
        while True:
            try:
                snapshot = get_group_snapshot(
                    settings.bootstrap_servers,
                    settings.consumer_group,
                    settings.input_topic,
                )

                print(f"--- {time.strftime('%H:%M:%S')} ---")
                print(format_snapshot(snapshot), flush=True)

            except KafkaException as exc:
                print(f"[FAIL] Kafka error: {exc}")

                if not args.watch:
                    return 1

            if not args.watch:
                return 0

            time.sleep(args.watch)

    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())