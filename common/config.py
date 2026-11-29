import os
import socket
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass
class KafkaSettings:
    bootstrap_servers: str
    consumer_group: str
    input_topic: str
    output_topic: str
    failed_topic: str
    heartbeat_topic: str


@dataclass
class DatabaseSettings:
    host: str
    port: int
    name: str
    user: str
    password: str


def load_kafka_settings() -> KafkaSettings:
    return KafkaSettings(
        bootstrap_servers=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        ),
        consumer_group=os.getenv(
            "KAFKA_CONSUMER_GROUP", "log-processing-group"
        ),
        input_topic=os.getenv(
            "KAFKA_INPUT_TOPIC", "application-logs"
        ),
        output_topic=os.getenv(
            "KAFKA_OUTPUT_TOPIC", "processed-events"
        ),
        failed_topic=os.getenv(
            "KAFKA_FAILED_TOPIC", "failed-events"
        ),
        heartbeat_topic=os.getenv(
            "KAFKA_HEARTBEAT_TOPIC", "worker-heartbeats"
        ),
    )


def load_database_settings() -> DatabaseSettings:
    password = os.getenv("POSTGRES_PASSWORD", "")

    if not password or password == "CHANGE_ME_BEFORE_DATABASE_STAGE":
        raise ValueError(
            "Set a real POSTGRES_PASSWORD in your .env file "
            "before using the database."
        )

    port = int(os.getenv("POSTGRES_PORT", "5432"))

    if not 1 <= port <= 65535:
        raise ValueError("POSTGRES_PORT must be between 1 and 65535.")

    return DatabaseSettings(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=port,
        name=os.getenv("POSTGRES_DB", "log_analytics"),
        user=os.getenv("POSTGRES_USER", "log_admin"),
        password=password,
    )


def get_worker_id() -> str:
    return os.getenv("WORKER_ID") or socket.gethostname()
