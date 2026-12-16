import pytest

from performance.report import (
    build_report,
    calculate_metrics,
    calculate_processing_window_throughput,
)

def test_calculate_metrics_uses_elapsed_wall_time():
    result = calculate_metrics(
        workers=2,
        processed_events=900,
        failed_events=100,
        elapsed_seconds=10,
    )
    assert result["throughput_events_per_second"] == 90
    assert result["elapsed_seconds"] == 10


def test_build_report_uses_mean_one_worker_baseline():
    rows = [
        {"workers": 1, "throughput_events_per_second": 100},
        {"workers": 1, "throughput_events_per_second": 120},
        {"workers": 2, "throughput_events_per_second": 220},
        {"workers": 2, "throughput_events_per_second": 240},
    ]

    result = build_report(rows)
    two_worker_rows = [row for row in result if row["workers"] == 2]

    # One-worker baseline = (100 + 120) / 2 = 110.
    assert two_worker_rows[0]["speedup"] == 2.0
    assert two_worker_rows[0]["parallel_efficiency"] == 1.0
    assert two_worker_rows[1]["speedup"] == pytest.approx(2.182)


def test_build_report_requires_one_worker_baseline():
    with pytest.raises(ValueError):
        build_report([
            {"workers": 2, "throughput_events_per_second": 100}
        ])


def test_build_report_does_not_mutate_input():
    rows = [
        {"workers": 1, "throughput_events_per_second": 100},
        {"workers": 2, "throughput_events_per_second": 150},
    ]
    original = [dict(row) for row in rows]

    build_report(rows)

    assert rows == original


def test_processing_window_throughput():
    result = calculate_processing_window_throughput(900, 10)
    assert result == 90.0


def test_processing_window_throughput_handles_zero_duration():
    result = calculate_processing_window_throughput(900, 0)
    assert result == 0.0