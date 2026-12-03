
from aggregator.stats import StatsCollector


def make_event(
    event_type="user_login",
    status="success",
    worker="worker-1",
    processing=2.0,
    latency=10.0,
    amount=None,
):
    return {
        "event_type": event_type,
        "status": status,
        "worker_id": worker,
        "processing_time_ms": processing,
        "latency_ms": latency,
        "amount": amount,
    }


def test_counts_by_type_status_and_total():
    stats = StatsCollector()

    for event in [
        make_event(),
        make_event(),
        make_event("payment_failed", "failure"),
    ]:
        stats.add(event)

    assert stats.total == 3
    assert stats.by_type["user_login"] == 2
    assert stats.by_type["payment_failed"] == 1
    assert stats.by_status["success"] == 2
    assert stats.by_status["failure"] == 1


def test_per_worker_average_processing_time():
    stats = StatsCollector()

    stats.add(make_event(worker="worker-1", processing=2.0))
    stats.add(make_event(worker="worker-1", processing=4.0))
    stats.add(make_event(worker="worker-2", processing=10.0))

    assert stats.workers["worker-1"].events == 2
    assert stats.workers["worker-1"].avg_processing_ms == 3.0
    assert stats.workers["worker-2"].avg_processing_ms == 10.0
    assert abs(stats.avg_processing_ms - 16.0 / 3) < 1e-9


def test_latency_average_ignores_missing_values():
    stats = StatsCollector()

    stats.add(make_event(latency=10.0))
    stats.add(make_event(latency=None))
    stats.add(make_event(latency=30.0))

    assert stats.avg_latency_ms == 20.0


def test_payment_total_sums_amounts():
    stats = StatsCollector()

    stats.add(make_event("payment_success", amount=10.5))
    stats.add(make_event("payment_success", amount=4.5))
    stats.add(make_event())

    assert stats.payment_total == 15.0


def test_summary_mentions_workers_and_totals():
    stats = StatsCollector()
    stats.add(make_event(worker="worker-7"))

    summary = stats.format_summary(elapsed=10, rejected=2)

    assert "worker-7" in summary
    assert "events 1" in summary
    assert "rejected 2" in summary
