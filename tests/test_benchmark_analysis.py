from performance.analysis import (
    accounted_for,
    build_schedule,
    parse_final_stats,
    scaling_table,
    summarize,
    summarize_samples,
    thread_speedups,
)


def test_summarize():
    result = summarize([10, 12, 14])
    assert result.mean == 12
    assert result.std == 2


def test_summarize_single_value():
    result = summarize([7])
    assert result.mean == 7
    assert result.std == 0


def test_scaling_table_uses_mean_baseline():
    rows = [
        {"workers": 1, "throughput_eps": 100, "total_time_s": 10, "correct": True},
        {"workers": 1, "throughput_eps": 120, "total_time_s": 8, "correct": True},
        {"workers": 2, "throughput_eps": 220, "total_time_s": 5, "correct": True},
    ]
    result = scaling_table(rows)
    two_workers = next(row for row in result if row.workers == 2)
    assert two_workers.speedup == 2
    assert two_workers.efficiency == 1


def test_scaling_table_ignores_incorrect_runs():
    rows = [
        {"workers": 1, "throughput_eps": 100, "total_time_s": 10, "correct": True},
        {"workers": 2, "throughput_eps": 500, "total_time_s": 2, "correct": False},
    ]
    result = scaling_table(rows)
    assert [row.workers for row in result] == [1]


def test_scaling_table_requires_baseline():
    rows = [
        {"workers": 2, "throughput_eps": 100, "total_time_s": 10, "correct": True}
    ]
    try:
        scaling_table(rows)
    except ValueError:
        pass
    else:
        raise AssertionError("Expected missing baseline to raise ValueError")


def test_build_schedule_interleaved():
    assert build_schedule([1, 2], 2) == [
        (1, 1), (2, 1), (1, 2), (2, 2)
    ]


def test_build_schedule_sequential():
    assert build_schedule([1, 2], 2, "sequential") == [
        (1, 1), (1, 2), (2, 1), (2, 2)
    ]


def test_parse_final_stats_uses_last_json_record():
    output = '{"sent": 10}\nnoise\n{"sent": 20, "failed": 1}'
    assert parse_final_stats(output) == {"sent": 20, "failed": 1}


def test_parse_final_stats_without_json():
    assert parse_final_stats("no statistics available") is None


def test_summarize_samples():
    samples = [
        {
            "system_cpu_percent": 20,
            "worker_rss_mb": 100,
            "system_ram_percent": 60,
            "lag": 4,
        },
        {
            "system_cpu_percent": 40,
            "worker_rss_mb": 120,
            "system_ram_percent": 70,
            "lag": 2,
        },
    ]
    result = summarize_samples(samples)
    assert result["peak_system_cpu"] == 40
    assert result["mean_system_cpu"] == 30
    assert result["peak_workers_rss_mb"] == 120
    assert result["peak_system_ram_percent"] == 70
    assert result["max_lag"] == 4


def test_summarize_samples_empty():
    result = summarize_samples([])
    assert result["max_lag"] is None
    assert result["peak_system_cpu"] is None
    assert result["mean_system_cpu"] is None
    assert result["peak_workers_rss_mb"] is None
    assert result["peak_system_ram_percent"] is None


def test_accounted_for():
    assert accounted_for(100, 95, 5)
    assert not accounted_for(100, 94, 5)


def test_thread_speedups_ignores_incorrect_rows():
    rows = [
        {"mode": "thread", "threads": 1, "throughput_eps": 100, "correct": True},
        {"mode": "thread", "threads": 2, "throughput_eps": 150, "correct": True},
        {"mode": "thread", "threads": 4, "throughput_eps": 500, "correct": False},
    ]
    result = thread_speedups(rows)
    assert result["1"] == 1
    assert result["2"] == 1.5
    assert "4" not in result
