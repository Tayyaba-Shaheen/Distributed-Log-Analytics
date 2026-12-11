
"""Tests for pipeline snapshot and comparison utilities."""

import json

import pytest

from scripts.pipeline_counts import (
    PipelineSnapshot,
    compare_snapshots,
    load_snapshot,
    save_snapshot,
)


def make_snapshot(
    timestamp=1.0,
    input_high=100,
    output_high=80,
    failed_high=20,
    database_events=50,
    worker_lag=0,
    aggregator_lag=0,
):
    return PipelineSnapshot(
        timestamp=timestamp,
        input_offsets={"0": {"low": 0, "high": input_high}},
        output_offsets={"0": {"low": 0, "high": output_high}},
        failed_offsets={"0": {"low": 0, "high": failed_high}},
        database_events=database_events,
        worker_lag=worker_lag,
        aggregator_lag=aggregator_lag,
    )


def test_successful_comparison_passes():
    before = make_snapshot()
    after = make_snapshot(
        timestamp=2.0,
        input_high=110,
        output_high=88,
        failed_high=22,
        database_events=58,
    )

    result = compare_snapshots(before, after, sent=10, invalid=2)

    assert result["passed"] is True
    assert all(result["checks"].values())


def test_input_count_mismatch_fails():
    before = make_snapshot()
    after = make_snapshot(input_high=109, output_high=88,
                          failed_high=22, database_events=58)

    result = compare_snapshots(before, after, sent=10, invalid=2)

    assert result["checks"]["input_matches_sent"] is False
    assert result["passed"] is False


def test_database_count_mismatch_fails():
    before = make_snapshot()
    after = make_snapshot(
        input_high=110,
        output_high=88,
        failed_high=22,
        database_events=57,
    )

    result = compare_snapshots(before, after, sent=10, invalid=2)

    assert result["checks"]["database_matches_valid"] is False
    assert result["passed"] is False


def test_insufficient_output_records_fails():
    before = make_snapshot()
    after = make_snapshot(
        input_high=110,
        output_high=87,
        failed_high=22,
        database_events=58,
    )

    result = compare_snapshots(before, after, sent=10, invalid=2)

    assert result["checks"]["output_contains_valid_events"] is False


def test_insufficient_failed_records_fails():
    before = make_snapshot()
    after = make_snapshot(
        input_high=110,
        output_high=88,
        failed_high=21,
        database_events=58,
    )

    result = compare_snapshots(before, after, sent=10, invalid=2)

    assert result["checks"]["failed_contains_invalid_events"] is False


def test_worker_lag_fails():
    before = make_snapshot()
    after = make_snapshot(
        input_high=110,
        output_high=88,
        failed_high=22,
        database_events=58,
        worker_lag=1,
    )

    result = compare_snapshots(before, after, sent=10, invalid=2)

    assert result["checks"]["worker_lag_zero"] is False


def test_aggregator_lag_fails():
    before = make_snapshot()
    after = make_snapshot(
        input_high=110,
        output_high=88,
        failed_high=22,
        database_events=58,
        aggregator_lag=1,
    )

    result = compare_snapshots(before, after, sent=10, invalid=2)

    assert result["checks"]["aggregator_lag_zero"] is False


@pytest.mark.parametrize(
    ("sent", "invalid"),
    [
        (-1, 0),
        (10, -1),
        (10, 11),
    ],
)
def test_invalid_counts_raise_value_error(sent, invalid):
    before = make_snapshot()
    after = make_snapshot()

    with pytest.raises(ValueError):
        compare_snapshots(before, after, sent=sent, invalid=invalid)


def test_snapshot_save_and_load_round_trip(tmp_path):
    original = make_snapshot(timestamp=123.5)

    path = tmp_path / "snapshot.json"
    save_snapshot(original, path)
    loaded = load_snapshot(path)

    assert loaded == original


def test_snapshot_file_contains_valid_json(tmp_path):
    snapshot = make_snapshot()
    path = tmp_path / "snapshot.json"

    save_snapshot(snapshot, path)

    data = json.loads(path.read_text(encoding="utf-8"))

    assert data["database_events"] == 50
    assert data["worker_lag"] == 0
    assert data["aggregator_lag"] == 0
