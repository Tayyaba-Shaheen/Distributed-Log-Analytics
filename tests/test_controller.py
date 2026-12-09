"""Controller tests. They start real (harmless) processes in a temporary folder."""
import json
import sys
import textwrap
import time
import uuid

import psutil
import pytest

from management.controller import (
    MAX_LOCAL_WORKERS, Controller, generator_args, generator_error, next_free_worker_ids, plan_scaling,
)

SLEEPER = """
    import signal, sys, time
    ignore = len(sys.argv) > 2 and sys.argv[2] == "ignore"
    sig = getattr(signal, "SIGBREAK", signal.SIGTERM)
    signal.signal(sig, (lambda *a: None) if ignore else (lambda *a: sys.exit(0)))
    while True:
        time.sleep(0.2)
"""


def write_script(folder, name, body) -> str:
    path = folder / name
    path.write_text(textwrap.dedent(body), encoding="utf-8")
    return str(path)


def alive(pid: int) -> bool:
    try:
        proc = psutil.Process(pid)
        return proc.is_running() and proc.status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False


def kill_tree(pid: int) -> None:
    try:
        root = psutil.Process(pid)
        for proc in root.children(recursive=True) + [root]:
            try:
                proc.kill()
            except psutil.Error:
                pass
    except psutil.Error:
        pass


@pytest.fixture
def controller(tmp_path):
    c = Controller(registry_file=tmp_path / "processes.json", log_dir=tmp_path / "logs", startup_grace=0.5)
    yield c
    for record in c._load().values():          # never leave test processes behind
        for proc in c._tree(c._live_procs(record)):
            try:
                proc.kill()
            except psutil.Error:
                pass


def marker() -> str:
    return f"marker-{uuid.uuid4().hex[:8]}"


def test_start_status_and_graceful_stop(controller, tmp_path):
    m = marker()
    script = write_script(tmp_path, "sleeper.py", SLEEPER)
    started = controller._launch("test:one", "test", [sys.executable, script, m], m)
    assert started.ok, started.message
    pid = started.details["pid"]
    assert [(i.name, i.state) for i in controller.status(sample_cpu=False)] == [("test:one", "running")]

    stopped = controller.stop_many(["test:one"], timeout=15)["test:one"]
    assert stopped.ok and stopped.details["graceful"] is True, stopped.message
    assert not alive(pid)
    assert controller.status(sample_cpu=False) == []


def test_starting_a_running_process_again_is_refused(controller, tmp_path):
    m = marker()
    script = write_script(tmp_path, "sleeper.py", SLEEPER)
    argv = [sys.executable, script, m]
    assert controller._launch("test:one", "test", argv, m).ok
    second = controller._launch("test:one", "test", argv, m)
    assert not second.ok and "already running" in second.message


def test_a_process_that_dies_at_startup_is_reported_as_failed(controller, tmp_path):
    controller.startup_grace = 3.0
    m = marker()
    script = write_script(tmp_path, "boom.py", "import sys\nprint('boom-message')\nsys.exit(3)\n")
    result = controller._launch("test:boom", "test", [sys.executable, script, m], m)
    assert not result.ok and "boom-message" in result.details["log"]
    assert controller.status(sample_cpu=False) == []


def test_a_process_that_disappears_is_reported_as_exited(controller, tmp_path):
    controller.startup_grace = 0.2
    m = marker()
    script = write_script(tmp_path, "short.py", "import time\ntime.sleep(1)\n")
    assert controller._launch("test:short", "test", [sys.executable, script, m], m).ok
    time.sleep(3)
    assert controller.status(sample_cpu=False)[0].state == "exited"


def test_a_reused_pid_is_not_mistaken_for_our_process(controller, tmp_path):
    m = marker()
    script = write_script(tmp_path, "sleeper.py", SLEEPER)
    started = controller._launch("test:one", "test", [sys.executable, script, m], m)
    pid = started.details["pid"]
    records = json.loads(controller.registry_file.read_text(encoding="utf-8"))
    for entry in records["test:one"]["procs"]:
        entry["create_time"] += 1000                       # pretend the PID was recycled
    controller.registry_file.write_text(json.dumps(records), encoding="utf-8")

    assert controller.status(sample_cpu=False)[0].state == "exited"
    assert controller.stop_many(["test:one"])["test:one"].ok
    assert alive(pid)                                      # the real process was not touched
    kill_tree(pid)


def test_a_process_that_ignores_the_stop_request_is_force_killed(controller, tmp_path):
    m = marker()
    script = write_script(tmp_path, "sleeper.py", SLEEPER)
    started = controller._launch("test:one", "test", [sys.executable, script, m, "ignore"], m)
    stopped = controller.stop_many(["test:one"], timeout=1.5)["test:one"]
    assert stopped.ok and stopped.details["graceful"] is False
    assert not alive(started.details["pid"])


def test_invalid_generator_settings_are_rejected_without_launching(controller):
    for kwargs in ({"rate": -1}, {"rate": 10**9}, {"rate": 0}, {"rate": 10, "count": 0},
                   {"rate": 10, "invalid_ratio": 2}):
        assert not controller.start_generator(**kwargs).ok
    assert controller.status(sample_cpu=False) == []


def test_unsafe_worker_ids_are_rejected(controller):
    for bad in ("worker-1; calc", "../evil", "worker-99", "WORKER-1", ""):
        assert not controller.start_worker(worker_id=bad).ok


def test_too_many_workers_are_rejected(controller):
    assert not controller.start_workers(MAX_LOCAL_WORKERS + 1)[0].ok
    assert not controller.start_workers(0)[0].ok


def test_next_free_worker_ids_skips_running_ones():
    assert next_free_worker_ids({"worker-1", "worker-3"}, 3) == ["worker-2", "worker-4", "worker-5"]


def test_scaling_up_starts_the_lowest_free_ids():
    assert plan_scaling(["worker-1", "worker-2"], 4) == (["worker-3", "worker-4"], [])


def test_scaling_down_stops_the_highest_numbers():
    assert plan_scaling(["worker-1", "worker-2", "worker-3", "worker-4"], 2) == ([], ["worker-3", "worker-4"])


def test_scaling_to_the_same_number_does_nothing():
    assert plan_scaling(["worker-1", "worker-2"], 2) == ([], [])


def test_generator_arguments():
    assert generator_args(200.0, 5000, 0.05, 7) == [
        "--rate", "200", "--count", "5000", "--invalid-ratio", "0.05", "--seed", "7"]
    assert generator_args(10.0, None, 0.0, None) == ["--rate", "10"]


def test_valid_generator_settings_are_accepted():
    assert generator_error(100, 1000, 0.1, 3) is None