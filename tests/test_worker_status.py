from common.worker_status import classify_worker


def test_recent_running_worker_is_online():
    assert classify_worker("running", 5) == "online"


def test_recent_stopped_worker_is_stopped():
    assert classify_worker("stopped", 2) == "stopped"


def test_stale_running_worker_is_offline():
    assert classify_worker("running", 20) == "offline"


def test_missing_heartbeat_is_offline():
    assert classify_worker(None, None) == "offline"


def test_worker_at_stale_threshold_is_online():
    assert classify_worker("running", 15) == "online"