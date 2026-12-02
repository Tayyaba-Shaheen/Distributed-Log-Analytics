"""Log generator: sends simulated shopping-platform events to Kafka.

Examples (run from the project root):
    python -m producer.log_generator --dry-run --count 5 --seed 1     # print only, no Kafka
    python -m producer.log_generator --rate 100 --count 1000          # 100 events/s, 1000 events
    python -m producer.log_generator --rate 50                        # run until Ctrl+C
    python -m producer.log_generator --rate 0 --count 20000           # as fast as possible
    python -m producer.log_generator --rate 20 --invalid-ratio 0.1    # 10% deliberately broken
"""
from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from dataclasses import dataclass

from confluent_kafka import KafkaException, Producer

from common.config import load_kafka_settings
from common.events import EventFactory, GeneratedMessage
from common.logging_setup import setup_logging

log = logging.getLogger("log_generator")


@dataclass
class RunStats:
    sent: int = 0          # handed to the producer's queue
    delivered: int = 0     # acknowledged by the broker
    failed: int = 0        # broker/producer reported a delivery error
    invalid_sent: int = 0  # deliberately broken events among 'sent'
    undelivered: int = 0   # still unacknowledged when we gave up flushing
    elapsed: float = 0.0


def build_producer(bootstrap_servers: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        "client.id": "log-generator",
        "acks": "all",                           # broker confirms before we count a message delivered
        "enable.idempotence": True,              # producer retries cannot create duplicates
        "linger.ms": 5,                          # small batching window: better throughput
        "compression.type": "lz4",
        "queue.buffering.max.messages": 50000,   # bounded local queue = bounded RAM
        "message.timeout.ms": 30000,
    })


def _produce(producer, topic: str, message: GeneratedMessage, on_delivery, stop: threading.Event) -> bool:
    """Queue one message. While the local queue is full, wait (back-pressure).
    Returns False if a stop was requested while waiting."""
    while not stop.is_set():
        try:
            producer.produce(topic, key=message.key, value=message.value, on_delivery=on_delivery)
            return True
        except BufferError:
            producer.poll(0.5)  # let the broker catch up, then retry
    return False


def run(producer, topic: str, factory: EventFactory, rate: float, count: int | None,
        duration: float | None, stop: threading.Event, report_every: float = 5.0) -> RunStats:
    """Send events until count/duration is reached or stop is set. rate=0 means unlimited."""
    stats = RunStats()

    def on_delivery(err, msg) -> None:  # runs inside producer.poll()/flush()
        if err is not None:
            stats.failed += 1
            log.error("Delivery failed: %s", err)
        else:
            stats.delivered += 1

    start = time.monotonic()
    next_report = start + report_every
    while not stop.is_set():
        if count is not None and stats.sent >= count:
            break
        now = time.monotonic()
        if duration is not None and now - start >= duration:
            break

        if rate > 0:
            wait = start + stats.sent / rate - now  # when should event number 'sent' go out?
            if wait > 0:
                producer.poll(min(wait, 0.2))       # serve callbacks while we wait
                continue

        message = factory.next_message()
        if not _produce(producer, topic, message, on_delivery, stop):
            break
        stats.sent += 1
        if message.invalid_kind:
            stats.invalid_sent += 1
        producer.poll(0)

        if now >= next_report:
            log.info("Progress: sent=%d delivered=%d failed=%d (%.0f/s)",
                     stats.sent, stats.delivered, stats.failed, stats.sent / max(now - start, 1e-9))
            next_report = now + report_every

    stats.undelivered = producer.flush(30)  # wait for outstanding acknowledgements
    stats.elapsed = time.monotonic() - start
    return stats


def install_signal_handlers(stop: threading.Event) -> None:
    """Ctrl+C (and Ctrl+Break on Windows) finish the current work and exit cleanly."""
    def handler(signum, frame) -> None:
        log.info("Stop requested (signal %s), flushing...", signum)
        stop.set()

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is not None:
            signal.signal(sig, handler)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Simulated shopping-platform log generator")
    p.add_argument("--rate", type=float, default=10.0, help="events per second; 0 = unlimited (default 10)")
    p.add_argument("--count", type=int, help="stop after this many events")
    p.add_argument("--duration", type=float, help="stop after this many seconds")
    p.add_argument("--invalid-ratio", type=float, default=0.0, help="fraction (0..1) of deliberately broken events")
    p.add_argument("--seed", type=int, help="make event contents repeatable (event IDs stay random)")
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending them to Kafka")
    args = p.parse_args(argv)

    if args.rate < 0:
        p.error("--rate must be >= 0")
    if not 0.0 <= args.invalid_ratio <= 1.0:
        p.error("--invalid-ratio must be between 0 and 1")
    if args.count is not None and args.count <= 0:
        p.error("--count must be positive")
    if args.duration is not None and args.duration <= 0:
        p.error("--duration must be positive")
    if args.rate == 0 and args.count is None and args.duration is None:
        p.error("--rate 0 (unlimited) requires --count or --duration, to protect your laptop")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    setup_logging("log_generator")
    factory = EventFactory(seed=args.seed, invalid_ratio=args.invalid_ratio)

    if args.dry_run:
        for _ in range(args.count or 10):
            print(factory.next_message().value.decode("utf-8"))
        return 0

    settings = load_kafka_settings()
    producer = build_producer(settings.bootstrap_servers)
    try:
        producer.list_topics(timeout=5)  # fail fast if Kafka is down
    except KafkaException as exc:
        log.error("Cannot reach Kafka at %s: %s", settings.bootstrap_servers, exc)
        return 1

    stop = threading.Event()
    install_signal_handlers(stop)
    log.info("Generating to %s at %s | rate=%s/s count=%s duration=%s invalid_ratio=%.2f",
             settings.input_topic, settings.bootstrap_servers, args.rate, args.count,
             args.duration, args.invalid_ratio)

    stats = run(producer, settings.input_topic, factory, args.rate, args.count, args.duration, stop)
    log.info("Done: sent=%d delivered=%d failed=%d undelivered=%d invalid=%d in %.1f s (%.1f events/s)",
             stats.sent, stats.delivered, stats.failed, stats.undelivered, stats.invalid_sent,
             stats.elapsed, stats.sent / max(stats.elapsed, 1e-9))
    return 0 if stats.failed == 0 and stats.undelivered == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
