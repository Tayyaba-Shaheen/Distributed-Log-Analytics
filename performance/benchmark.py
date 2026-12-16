
"""Kafka worker process-scaling benchmark with PostgreSQL metrics."""

from __future__ import annotations

import argparse
import json
import logging
import re
import statistics
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from confluent_kafka import Consumer, KafkaError, TopicPartition

from common.config import load_database_settings, load_kafka_settings
from common.db import create_connection_pool
from common.group_info import get_group_snapshot
from management.controller import Controller
from performance.analysis import build_schedule, scaling_table, format_scaling_table, write_summary_csv
from performance.probe import ResourceProbe
from performance.plots import make_graphs
from performance.report import (
    calculate_metrics,
    calculate_processing_window_throughput,
    build_report,
    export_csv,
)


log = logging.getLogger("performance.benchmark")

EXPERIMENT_NAME = "kafka_worker_process_scaling_v2"
DEFAULT_WORKERS = [1, 2, 3, 4]
DEFAULT_EVENTS = 10_000
DEFAULT_RUNS = 3
DEFAULT_WARMUP_EVENTS = 500
DEFAULT_BATCH_SIZE = 100
DEFAULT_CPU_WORK = 2000
DEFAULT_INVALID_RATIO = 0.05
DEFAULT_OUTPUT_DIR = Path("runtime/benchmarks")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark Kafka worker process scaling."
    )
    parser.add_argument("--events", type=int, default=DEFAULT_EVENTS)
    parser.add_argument("--runs", type=int, default=DEFAULT_RUNS)
    parser.add_argument("--workers", type=int, nargs="+", default=DEFAULT_WORKERS)
    parser.add_argument("--warmup-events", type=int, default=DEFAULT_WARMUP_EVENTS)
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--cpu-work", type=int, default=DEFAULT_CPU_WORK)
    parser.add_argument("--invalid-ratio", type=float, default=DEFAULT_INVALID_RATIO)
    parser.add_argument("--rate", type=float, default=0)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)

    args = parser.parse_args(argv)

    if args.events < 1 or args.runs < 1:
        parser.error("--events and --runs must be positive")
    if not args.workers or any(w < 1 or w > 4 for w in args.workers):
        parser.error("--workers must contain values from 1 to 4")
    if len(set(args.workers)) != len(args.workers):
        parser.error("--workers cannot contain duplicates")
    if 1 not in args.workers:
        parser.error("--workers must include 1 for baseline speedup")
    if args.warmup_events < 0 or args.batch_size < 1:
        parser.error("Invalid warm-up event count or batch size")
    if args.cpu_work < 0 or args.rate < 0:
        parser.error("--cpu-work and --rate cannot be negative")
    if not 0 <= args.invalid_ratio < 1:
        parser.error("--invalid-ratio must be in [0, 1)")

    return args


def database_health_check(pool: Any) -> None:
    with pool.connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            if cursor.fetchone() != (1,):
                raise RuntimeError("PostgreSQL health check failed.")


def save_experiment(
    pool: Any,
    configuration: dict[str, Any],
    metrics: dict[str, Any],
) -> None:
    query = """
        INSERT INTO experiment_results (
            experiment_name, configuration, metrics
        )
        VALUES (%s, %s::jsonb, %s::jsonb)
    """
    with pool.connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                query,
                (
                    EXPERIMENT_NAME,
                    json.dumps(configuration),
                    json.dumps(metrics),
                ),
            )
        connection.commit()


def get_topic_offsets(topic: str) -> dict[int, tuple[int, int]]:
    settings = load_kafka_settings()
    consumer = Consumer({
        "bootstrap.servers": settings.bootstrap_servers,
        "group.id": "benchmark-offset-probe",
        "client.id": "benchmark-offset-probe",
        "enable.auto.commit": False,
    })

    try:
        metadata = consumer.list_topics(topic, timeout=10)
        info = metadata.topics.get(topic)

        if info is None or info.error is not None:
            raise RuntimeError(f"Cannot access Kafka topic: {topic}")

        result = {}
        for partition in sorted(info.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition),
                timeout=10,
            )
            result[partition] = (low, high)

        return result
    finally:
        consumer.close()


def count_new_failed_events(
    topic: str,
    start_offsets: dict[int, tuple[int, int]],
    end_offsets: dict[int, tuple[int, int]],
) -> int:
    """Count records in bounded Kafka offset ranges."""

    settings = load_kafka_settings()
    consumer = Consumer({
        "bootstrap.servers": settings.bootstrap_servers,
        "group.id": "benchmark-failure-probe",
        "client.id": "benchmark-failure-probe",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })

    assignments = []
    remaining = {}
    count = 0
    deadline = time.monotonic() + 120

    try:
        for partition, (low, start_high) in start_offsets.items():
            if partition not in end_offsets:
                raise RuntimeError(f"Missing ending offset for partition {partition}")

            end_low, end_high = end_offsets[partition]

            if start_high < end_low:
                raise RuntimeError(
                    f"Starting offset for partition {partition} "
                    "has been removed by Kafka retention."
                )

            if end_high < start_high:
                raise RuntimeError("Kafka offsets moved backwards.")

            if end_high > start_high:
                assignments.append(
                    TopicPartition(topic, partition, start_high)
                )
                remaining[partition] = end_high

        if not assignments:
            return 0

        consumer.assign(assignments)

        while remaining:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Failed-event scan timed out; remaining={remaining}"
                )

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    remaining.pop(message.partition(), None)
                    continue
                raise RuntimeError(str(message.error()))

            partition = message.partition()
            end_high = remaining.get(partition)

            if end_high is None:
                continue

            if message.offset() < end_high:
                count += 1

            if message.offset() + 1 >= end_high:
                remaining.pop(partition, None)

        return count
    finally:
        consumer.close()


def get_database_metrics(
    pool: Any,
    start_offsets: dict[int, tuple[int, int]],
    end_offsets: dict[int, tuple[int, int]],
) -> dict[str, Any]:
    """Measure only records belonging to this input-topic offset range."""

    conditions = []
    parameters = []

    for partition, (_, start_high) in start_offsets.items():
        if partition not in end_offsets:
            raise RuntimeError(f"Missing ending offset for partition {partition}")

        end_high = end_offsets[partition][1]

        if end_high < start_high:
            raise RuntimeError("Input topic offsets moved backwards.")

        if end_high > start_high:
            conditions.append(
                "(source_partition = %s AND source_offset >= %s "
                "AND source_offset < %s)"
            )
            parameters.extend([partition, start_high, end_high])

    if not conditions:
        raise RuntimeError("No input events were produced for this run.")

    query = f"""
        SELECT
            COUNT(*),
            AVG(processing_time_ms),
            AVG(latency_ms),
            MIN(processed_timestamp),
            MAX(processed_timestamp),
            COUNT(DISTINCT worker_id)
        FROM processed_events
        WHERE {" OR ".join(conditions)}
    """

    with pool.connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query, parameters)
            row = cursor.fetchone()

    if row is None:
        raise RuntimeError("Database metrics query returned no result.")

    count, avg_processing, avg_latency, first, last, workers = row

    span = 0.0
    if first is not None and last is not None:
        span = max((last - first).total_seconds(), 0.0)

    return {
        "processed_events": int(count or 0),
        "avg_processing_time_ms": float(avg_processing or 0),
        "avg_event_latency_ms": float(avg_latency or 0),
        "processing_span_seconds": span,
        "first_processed": first.isoformat() if first else None,
        "last_processed": last.isoformat() if last else None,
        "workers_observed": int(workers or 0),
    }


def validate_worker_group(
    controller: Controller,
    expected_workers: int,
    timeout_seconds: float = 30,
) -> dict[str, Any]:
    settings = load_kafka_settings()
    expected_ids = set(controller.live_worker_ids())

    if len(expected_ids) != expected_workers:
        raise RuntimeError(
            f"Expected {expected_workers} local workers; found {sorted(expected_ids)}"
        )

    deadline = time.monotonic() + timeout_seconds
    last_problem = "Consumer group has not stabilized."

    while time.monotonic() < deadline:
        snapshot = get_group_snapshot(
            settings.bootstrap_servers,
            settings.consumer_group,
            settings.input_topic,
        )

        actual_ids = {member.client_id for member in snapshot.members}
        assigned = [
            p for member in snapshot.members for p in member.partitions
        ]

        if (
            snapshot.state == "STABLE"
            and actual_ids == expected_ids
            and sorted(assigned) == [0, 1, 2, 3]
        ):
            return {
                "group_id": snapshot.group_id,
                "members": sorted(actual_ids),
                "partitions": sorted(assigned),
                "initial_lag": snapshot.total_lag,
            }

        last_problem = (
            f"state={snapshot.state}, expected={sorted(expected_ids)}, "
            f"actual={sorted(actual_ids)}, assignments={sorted(assigned)}"
        )
        time.sleep(1)

    raise TimeoutError(f"Worker group validation failed: {last_problem}")


def wait_for_group_drain(
    group_id: str,
    topic: str,
    timeout_seconds: float = 180,
) -> dict[str, Any]:
    settings = load_kafka_settings()
    deadline = time.monotonic() + timeout_seconds
    last_status = "Group has not reached zero lag."

    while time.monotonic() < deadline:
        try:
            snapshot = get_group_snapshot(
                settings.bootstrap_servers, group_id, topic
            )
            if snapshot.state == "STABLE" and snapshot.total_lag == 0:
                return {
                    "group_id": snapshot.group_id,
                    "state": snapshot.state,
                    "lag": snapshot.total_lag,
                }
            last_status = (
                f"state={snapshot.state}, lag={snapshot.total_lag}"
            )
        except Exception as exc:
            last_status = str(exc)

        time.sleep(1)

    raise TimeoutError(f"Consumer group {group_id} did not drain: {last_status}")


def wait_for_generator(
    controller: Controller,
    expected_events: int,
    timeout_seconds: float = 900,
) -> dict[str, Any]:
    pattern = re.compile(
        r"Done:\s+sent=(\d+)\s+delivered=(\d+)\s+"
        r"failed=(\d+)\s+undelivered=(\d+)\s+"
        r"invalid=(\d+)\s+in\s+([\d.]+)\s*s"
    )

    deadline = time.monotonic() + timeout_seconds

    while time.monotonic() < deadline:
        match = pattern.search(controller.tail_log("generator", lines=100))

        if match:
            sent, delivered, failed, undelivered, invalid, elapsed = match.groups()
            result = {
                "sent": int(sent),
                "delivered": int(delivered),
                "failed": int(failed),
                "undelivered": int(undelivered),
                "invalid": int(invalid),
                "producer_elapsed_seconds": float(elapsed),
            }

            if result["failed"] or result["undelivered"]:
                raise RuntimeError(f"Producer delivery errors: {result}")

            if result["delivered"] != expected_events:
                raise RuntimeError(
                    f"Expected {expected_events} delivered events; "
                    f"got {result['delivered']}."
                )

            return result

        time.sleep(1)

    raise TimeoutError("Producer did not write its completion statistics.")


def start_generator(
    controller: Controller,
    events: int,
    rate: float,
    invalid_ratio: float,
    seed: int,
) -> None:
    result = controller.start_generator(
        rate=rate,
        count=events,
        invalid_ratio=invalid_ratio,
        seed=seed,
    )
    if not result.ok:
        raise RuntimeError(f"Could not start generator: {result.message}")


def monitor_resources(
    controller: Controller,
    probe: ResourceProbe,
    stop_event: threading.Event,
) -> None:
    while not stop_event.is_set():
        try:
            probe.sample(controller)
        except Exception:
            log.exception("Resource monitoring sample failed.")
        stop_event.wait(1)


def scale_workers(
    controller: Controller,
    count: int,
    cpu_work: int,
    batch_size: int,
) -> None:
    results = controller.scale_workers(
        count,
        cpu_work=cpu_work,
        batch_size=batch_size,
    )
    failures = [result.message for result in results if not result.ok]

    if failures:
        raise RuntimeError(f"Worker scaling failed: {failures}")


def build_run_configuration(
    args: argparse.Namespace,
    workers: int,
    run_number: int,
    seed: int,
) -> dict[str, Any]:
    settings = load_kafka_settings()
    return {
        "experiment": EXPERIMENT_NAME,
        "workers": workers,
        "events": args.events,
        "run_number": run_number,
        "batch_size": args.batch_size,
        "cpu_work": args.cpu_work,
        "invalid_ratio": args.invalid_ratio,
        "rate": args.rate,
        "warmup_events": args.warmup_events,
        "seed": seed,
        "topic": settings.input_topic,
        "consumer_group": settings.consumer_group,
        "timestamp_utc": utc_now().isoformat(),
    }


def validate_run_results(
    metrics: dict[str, Any],
    expected_events: int,
    expected_workers: int,
) -> None:
    processed = metrics["processed_events"]

    if processed < 1 or processed > expected_events:
        raise RuntimeError(f"Invalid processed-event count: {processed}")

    if metrics["workers_observed"] != expected_workers:
        raise RuntimeError(
            f"Expected {expected_workers} workers in database, "
            f"observed {metrics['workers_observed']}."
        )

    if metrics["processing_span_seconds"] <= 0:
        raise RuntimeError("Processing timestamp span is zero.")


def create_graphs(
    results: list[dict[str, Any]],
    output_dir: Path,
) -> None:
    grouped: dict[int, list[dict[str, Any]]] = {}

    for row in results:
        grouped.setdefault(row["workers"], []).append(row)

    workers = sorted(grouped)

    def average(key: str) -> list[float]:
        return [
            statistics.mean(
                float(row[key]) for row in grouped[count]
            )
            for count in workers
        ]

    charts = [
        ("throughput_events_per_second", "Throughput (events/second)",
         "throughput.png"),
        ("speedup", "Speedup", "speedup.png"),
        ("parallel_efficiency", "Parallel efficiency", "efficiency.png"),
    ]

    for key, ylabel, filename in charts:
        plt.figure(figsize=(8, 5))
        plt.plot(workers, average(key), marker="o")
        plt.xlabel("Worker processes")
        plt.ylabel(ylabel)
        plt.title(ylabel + " vs worker count")
        plt.xticks(workers)
        plt.grid(True)
        plt.tight_layout()
        plt.savefig(output_dir / filename, dpi=150)
        plt.close()


def run_one_benchmark(
    controller: Controller,
    pool: Any,
    args: argparse.Namespace,
    workers: int,
    run_number: int,
) -> dict[str, Any]:
    seed = 10_000 + run_number

    log.info(
        "Starting run %d with %d worker(s).",
        run_number,
        workers,
    )

    scale_workers(controller, workers, args.cpu_work, args.batch_size)
    validate_worker_group(controller, workers)

    settings = load_kafka_settings()

    if args.warmup_events:
        log.info("Running %d warm-up events.", args.warmup_events)
        start_generator(
            controller,
            args.warmup_events,
            args.rate,
            args.invalid_ratio,
            seed + 50_000,
        )
        wait_for_generator(controller, args.warmup_events)
        wait_for_group_drain(
            settings.consumer_group,
            settings.input_topic,
        )
        wait_for_group_drain("aggregator-group", settings.output_topic)

    input_start = get_topic_offsets(settings.input_topic)
    failed_start = get_topic_offsets(settings.failed_topic)

    probe = ResourceProbe()
    stop_event = threading.Event()
    monitor = threading.Thread(
        target=monitor_resources,
        args=(controller, probe, stop_event),
        daemon=True,
    )

    monitor.start()
    wall_start = time.perf_counter()

    try:
        start_generator(
            controller,
            args.events,
            args.rate,
            args.invalid_ratio,
            seed,
        )
        producer = wait_for_generator(controller, args.events)

        wait_for_group_drain(
            settings.consumer_group,
            settings.input_topic,
        )
        input_end = get_topic_offsets(settings.input_topic)
        failed_end = get_topic_offsets(settings.failed_topic)

        wait_for_group_drain("aggregator-group", settings.output_topic)
        wall_elapsed = time.perf_counter() - wall_start
    finally:
        stop_event.set()
        monitor.join(timeout=5)

    database_metrics = get_database_metrics(
        pool,
        input_start,
        input_end,
    )
    failed_count = count_new_failed_events(
        settings.failed_topic,
        failed_start,
        failed_end,
    )

    if database_metrics["processed_events"] + failed_count != producer["delivered"]:
        raise RuntimeError(
            "Event accounting mismatch: "
            f"processed={database_metrics['processed_events']}, "
            f"failed={failed_count}, delivered={producer['delivered']}."
        )

    validate_run_results(
        database_metrics,
        args.events,
        workers,
    )

    metrics = calculate_metrics(
        workers=workers,
        processed_events=database_metrics["processed_events"],
        failed_events=failed_count,
        elapsed_seconds=wall_elapsed,
        avg_processing_time_ms=database_metrics["avg_processing_time_ms"],
        avg_event_latency_ms=database_metrics["avg_event_latency_ms"],
    )

    metrics.update(database_metrics)
    metrics["failed_events"] = failed_count
    metrics["wall_clock_seconds"] = wall_elapsed
    metrics["processing_window_throughput_events_per_second"] = (
        calculate_processing_window_throughput(
            database_metrics["processed_events"],
            database_metrics["processing_span_seconds"],
        )
    )
    metrics["producer"] = producer
    metrics["resources"] = probe.summary()

    configuration = build_run_configuration(
        args,
        workers,
        run_number,
        seed,
    )
    save_experiment(pool, configuration, metrics)

    log.info(
        "Completed %d-worker run %d: processed=%d, failed=%d, throughput=%.2f events/s",
        workers,
        run_number,
        metrics["processed_events"],
        failed_count,
        metrics["throughput_events_per_second"],
    )

    return metrics


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    controller = Controller()
    pool = None
    aggregator_started = False

    try:
        if controller.status(sample_cpu=False):
            raise RuntimeError(
                "Controller-managed processes are already running. "
                "Stop or inspect them before starting the benchmark."
            )

        if controller.live_worker_ids():
            raise RuntimeError("Local workers are already running.")

        pool = create_connection_pool()
        database_health_check(pool)

        settings = load_kafka_settings()
        get_topic_offsets(settings.input_topic)
        get_topic_offsets(settings.failed_topic)
        get_topic_offsets(settings.output_topic)

        result = controller.start_service("aggregator")
        if not result.ok:
            raise RuntimeError(
                f"Could not start aggregator: {result.message}"
            )
        aggregator_started = True

        all_results = []

        schedule = build_schedule(args.workers, args.runs, mode="interleaved")
        print(f"Run schedule: {schedule}")

        for workers, run_number in schedule:
            all_results.append(
                run_one_benchmark(
                    controller,
                    pool,
                    args,
                    workers,
                    run_number,
                )
            )

            controller.stop_workers()

        report_rows = build_report(all_results)
        summary_rows = scaling_table(report_rows)
        summary_path = args.output_dir / "benchmark_summary.csv"
        write_summary_csv(summary_rows, summary_path)

        print("\nAggregated scaling summary:")
        print(format_scaling_table(summary_rows))
        print(f"Summary CSV: {summary_path}")


        args.output_dir.mkdir(parents=True, exist_ok=True)

        csv_path = args.output_dir / "benchmark_results.csv"
        export_csv(report_rows, csv_path)

        create_graphs(report_rows, args.output_dir)
        make_graphs(report_rows, [], args.output_dir)

        json_path = args.output_dir / "benchmark_results.json"
        json_path.write_text(
            json.dumps(report_rows, indent=2, default=str),
            encoding="utf-8",
        )

        print("\nBenchmark completed.")
        print(f"CSV: {csv_path}")
        print(f"JSON: {json_path}")
        print(f"Graphs: {args.output_dir}")

        for row in report_rows:
            print(
                f"{row['workers']} worker(s): "
                f"{row['throughput_events_per_second']:.2f} events/s, "
                f"speedup={row['speedup']:.2f}, "
                f"efficiency={row['parallel_efficiency']:.2f}"
            )

        return 0

    except Exception:
        log.exception("Benchmark failed.")
        return 1

    finally:
        controller.stop_generator()

        controller.stop_workers()

        if aggregator_started:
            controller.stop_service("aggregator")

        if pool is not None:
            pool.close()


if __name__ == "__main__":
    raise SystemExit(main())








