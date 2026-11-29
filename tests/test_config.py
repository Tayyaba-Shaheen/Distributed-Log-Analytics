import socket
import pytest

from common.config import (
    load_kafka_settings,
    load_database_settings,
    get_worker_id,
)


def test_kafka_settings():
    import os

    os.environ["KAFKA_BOOTSTRAP_SERVERS"] = "localhost:9092"
    os.environ["KAFKA_INPUT_TOPIC"] = "application-logs"

    settings = load_kafka_settings()

    assert settings.bootstrap_servers == "localhost:9092"
    assert settings.input_topic == "application-logs"


def test_worker_id_from_environment(monkeypatch):
    monkeypatch.setenv("WORKER_ID", "test-worker")
    assert get_worker_id() == "test-worker"


def test_worker_id_fallback(monkeypatch):
    monkeypatch.delenv("WORKER_ID", raising=False)
    monkeypatch.setattr(socket, "gethostname", lambda: "test-host")

    assert get_worker_id() == "test-host"


def test_database_password_required(monkeypatch):
    monkeypatch.setenv(
        "POSTGRES_PASSWORD",
        "CHANGE_ME_BEFORE_DATABASE_STAGE"
    )

    with pytest.raises(ValueError):
        load_database_settings()


def test_invalid_database_port(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "test-password")
    monkeypatch.setenv("POSTGRES_PORT", "70000")

    with pytest.raises(ValueError):
        load_database_settings()
