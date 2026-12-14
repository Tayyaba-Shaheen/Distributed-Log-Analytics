import pytest

pytest.importorskip("matplotlib")

from performance.plots import make_graphs


def sample_runs():
    rows = []
    for workers, throughput in [(1, 100), (2, 180), (3, 240), (4, 280)]:
        for run in range(1, 4):
            rows.append({
                "workers": workers,
                "run": run,
                "events": 1000,
                "cpu_work": 10000,
                "correct": True,
                "total_time_s": 1000 / throughput,
                "throughput_eps": throughput,
            })
    return rows


def sample_series():
    return [
        {"workers": 1, "run": 1, "t_s": 0.5, "lag": 20},
        {"workers": 1, "run": 1, "t_s": 1.0, "lag": 10},
        {"workers": 2, "run": 1, "t_s": 0.5, "lag": 12},
        {"workers": 2, "run": 1, "t_s": 1.0, "lag": 3},
    ]


def test_make_graphs_creates_scaling_and_lag_graphs(tmp_path):
    paths = make_graphs(sample_runs(), sample_series(), tmp_path)
    names = {path.name for path in paths}

    expected = [
        "time_vs_workers.png",
        "throughput_vs_workers.png",
        "speedup_vs_workers.png",
        "efficiency_vs_workers.png",
        "lag_over_time.png",
    ]

    for filename in expected:
        assert filename in names
        graph = tmp_path / filename
        assert graph.exists()
        assert graph.stat().st_size > 1000


def test_make_graphs_optional_thread_comparison(tmp_path):
    thread_rows = [
        {"mode": "thread", "threads": 1, "throughput_eps": 100, "correct": True},
        {"mode": "thread", "threads": 2, "throughput_eps": 150, "correct": True},
        {"mode": "process", "threads": 1, "throughput_eps": 100, "correct": True},
        {"mode": "process", "threads": 2, "throughput_eps": 180, "correct": True},
    ]

    paths = make_graphs(sample_runs(), [], tmp_path, thread_rows)
    names = {path.name for path in paths}

    assert "threads_vs_processes.png" in names
    assert "lag_over_time.png" not in names
