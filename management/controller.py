"""Process controller: starts and stops this project's LOCAL processes safely.

Used by the dashboard (Stage 8B) and from the command line:
    python -m management.controller status
    python -m management.controller start-workers 2 --cpu-work 2000
    python -m management.controller scale 4
    python -m management.controller start-generator --rate 200 --count 5000
    python -m management.controller stop-all

Rules:
  * Only fixed commands are ever started. User input is limited to validated numbers.
  * A shell is never used.
  * Status is always asked from the operating system, never assumed.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psutil

PROJECT_ROOT = Path(__file__).resolve().parent.parent

log = logging.getLogger("controller")

RUNTIME_DIR = PROJECT_ROOT / "runtime"
REGISTRY_FILE = RUNTIME_DIR / "processes.json"
LOG_DIR = RUNTIME_DIR / "logs"

MAX_LOCAL_WORKERS = 8
MAX_RATE = 5000.0
MAX_EVENTS = 5_000_000
MAX_CPU_WORK = 100_000
MAX_BATCH = 1000
VALID_WORKER_IDS = tuple(f"worker-{n}" for n in range(1, MAX_LOCAL_WORKERS + 1))

# Fixed commands: (module, extra arguments).
SERVICES = {
    "aggregator": ("aggregator.aggregator", ["--sink", "postgres"]),
    "collector": ("aggregator.heartbeat_collector", []),
}

# Windows: Ctrl+Break to the process group (our workers handle it). Elsewhere: SIGTERM.
STOP_SIGNAL = getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM)
_LOCK = threading.RLock()


# ----------------------------------------------------------------------------- result types
@dataclass
class ActionResult:
    ok: bool
    message: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ProcessInfo:
    name: str
    kind: str
    pid: int
    state: str                      # running | finished | exited
    started_at: str
    uptime_s: float | None
    cpu_percent: float | None       # sum over the process and its children (one core = 100)
    rss_mb: float | None
    args: list[str]


def _fail(message: str, **details: Any) -> ActionResult:
    return ActionResult(False, message, dict(details))


# ----------------------------------------------------------------------------- pure helpers
def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def worker_number(worker_id: str) -> int:
    return int(worker_id.rsplit("-", 1)[1])


def next_free_worker_ids(live: set[str], count: int) -> list[str]:
    """The lowest worker IDs that are not running yet."""
    return [wid for wid in VALID_WORKER_IDS if wid not in live][:count]


def plan_scaling(live: list[str], target: int) -> tuple[list[str], list[str]]:
    """Return (worker IDs to start, worker IDs to stop) to reach `target` workers."""
    ordered = sorted(live, key=worker_number)
    if target > len(ordered):
        return next_free_worker_ids(set(ordered), target - len(ordered)), []
    return [], ordered[target:]       # stop the highest-numbered workers


def generator_error(rate: Any, count: Any, invalid_ratio: Any, seed: Any) -> str | None:
    """Return a message if the settings are not acceptable, otherwise None."""
    if not _is_number(rate) or not 0 <= rate <= MAX_RATE:
        return f"rate must be between 0 and {MAX_RATE:g} events per second"
    if count is not None and (not _is_int(count) or not 1 <= count <= MAX_EVENTS):
        return f"count must be a whole number between 1 and {MAX_EVENTS}"
    if rate == 0 and count is None:
        return "rate 0 (unlimited) needs a count"
    if not _is_number(invalid_ratio) or not 0 <= invalid_ratio <= 1:
        return "invalid ratio must be between 0 and 1"
    if seed is not None and not _is_int(seed):
        return "seed must be a whole number"
    return None


def generator_args(rate: float, count: int | None, invalid_ratio: float, seed: int | None) -> list[str]:
    args = ["--rate", f"{rate:g}"]
    if count is not None:
        args += ["--count", str(int(count))]
    if invalid_ratio:
        args += ["--invalid-ratio", f"{invalid_ratio:g}"]
    if seed is not None:
        args += ["--seed", str(int(seed))]
    return args


def _hms(seconds: float) -> str:
    seconds = int(seconds)
    return f"{seconds // 3600}:{seconds % 3600 // 60:02d}:{seconds % 60:02d}"


# ----------------------------------------------------------------------------- controller
class Controller:
    def __init__(self, registry_file: Path | str = REGISTRY_FILE, log_dir: Path | str = LOG_DIR,
                 python: str | None = None, startup_grace: float = 1.5,
                 project_root: Path | str = PROJECT_ROOT):
        self.registry_file = Path(registry_file)
        self.log_dir = Path(log_dir)
        self.python = python or sys.executable
        self.startup_grace = startup_grace
        self.project_root = Path(project_root)

    # ---- registry: remembers only what we started (pid + start time + command marker)
    def _load(self) -> dict[str, dict]:
        try:
            data = json.loads(self.registry_file.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        except (OSError, ValueError) as exc:
            log.warning("Process registry unreadable (%s); treating it as empty", exc)
            return {}
        return data if isinstance(data, dict) else {}

    def _save(self, records: dict[str, dict]) -> None:
        self.registry_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.registry_file.with_suffix(".tmp")
        temporary.write_text(json.dumps(records, indent=2), encoding="utf-8")
        os.replace(temporary, self.registry_file)       # atomic: never a half-written file

    def _log_path(self, name: str) -> Path:
        return self.log_dir / (re.sub(r"[^A-Za-z0-9_.-]", "_", name) + ".log")

    def tail_log(self, name: str, lines: int = 20) -> str:
        try:
            text = self._log_path(name).read_bytes()[-8192:].decode("utf-8", "replace")
        except OSError:
            return ""
        return "\n".join(text.splitlines()[-lines:])

    # ---- asking the operating system
    @staticmethod
    def _live_procs(record: dict) -> list[psutil.Process]:
        """The processes of a record that really exist (same PID, same start time, same command)."""
        live = []
        for entry in record.get("procs", []):
            try:
                proc = psutil.Process(int(entry["pid"]))
                if abs(proc.create_time() - float(entry["create_time"])) > 1.0:
                    continue                      # the PID now belongs to a different process
                if proc.status() == psutil.STATUS_ZOMBIE:
                    continue
            except (psutil.Error, KeyError, TypeError, ValueError):
                continue
            try:
                if record.get("marker", "") not in " ".join(proc.cmdline()):
                    continue
            except psutil.AccessDenied:
                pass
            except psutil.Error:
                continue
            live.append(proc)
        return live

    @staticmethod
    def _tree(procs: list[psutil.Process]) -> list[psutil.Process]:
        seen: dict[int, psutil.Process] = {}
        for proc in procs:
            seen[proc.pid] = proc
            try:
                for child in proc.children(recursive=True):
                    seen[child.pid] = child
            except psutil.Error:
                pass
        return list(seen.values())

    def _exit_state(self, name: str) -> str:
        tail = self.tail_log(name, lines=30)
        return "finished" if ("Done:" in tail or "Final stats" in tail) else "exited"

    # ---- status
    def status(self, sample_cpu: bool = True) -> list[ProcessInfo]:
        with _LOCK:
            records = self._load()
        entries = []
        for name, record in sorted(records.items()):
            live = self._live_procs(record)
            entries.append((name, record, self._tree(live) if live else None))

        if sample_cpu:
            primed = False
            for _, _, tree in entries:
                for proc in tree or []:
                    try:
                        proc.cpu_percent(None)
                        primed = True
                    except psutil.Error:
                        pass
            if primed:
                time.sleep(0.2)

        infos = []
        for name, record, tree in entries:
            first = (record.get("procs") or [{}])[0]
            pid = int(first.get("pid", 0))
            started = record.get("started_at", "")
            args = list(record.get("args", []))
            if tree is None:
                infos.append(ProcessInfo(name, record.get("kind", "?"), pid, self._exit_state(name),
                                         started, None, None, None, args))
                continue
            cpu = rss = 0.0
            for proc in tree:
                try:
                    cpu += proc.cpu_percent(None) if sample_cpu else 0.0
                    rss += proc.memory_info().rss / 1024 / 1024
                except psutil.Error:
                    pass
            create_time = float(first.get("create_time", time.time()))
            infos.append(ProcessInfo(name, record.get("kind", "?"), pid, "running", started,
                                     max(time.time() - create_time, 0.0),
                                     round(cpu, 1) if sample_cpu else None, round(rss, 1), args))
        return infos

    def live_worker_ids(self) -> list[str]:
        with _LOCK:
            records = self._load()
        ids = [name.split(":", 1)[1] for name, rec in records.items()
               if name.startswith("worker:") and self._live_procs(rec)]
        return sorted(ids, key=worker_number)

    # ---- starting
    def _launch(self, name: str, kind: str, argv: list[str], marker: str) -> ActionResult:
        with _LOCK:
            records = self._load()
            existing = records.get(name)
            if existing is not None:
                live = self._live_procs(existing)
                if live:
                    return _fail(f"{name} is already running (pid {live[0].pid})", pid=live[0].pid)

            self.log_dir.mkdir(parents=True, exist_ok=True)
            flags: dict[str, Any] = ({"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
                                     if sys.platform == "win32" else {"start_new_session": True})
            try:
                with open(self._log_path(name), "wb") as handle:
                    process = subprocess.Popen(
                        argv, cwd=self.project_root, stdin=subprocess.DEVNULL, stdout=handle,
                        stderr=subprocess.STDOUT, env={**os.environ, "PYTHONUNBUFFERED": "1"}, **flags)
            except OSError as exc:
                return _fail(f"could not start {name}: {exc}")

            deadline = time.monotonic() + self.startup_grace
            while time.monotonic() < deadline and process.poll() is None:
                time.sleep(0.1)
            if process.poll() is not None:
                if kind == "generator" and process.returncode == 0:
                    return ActionResult(
                        True,
                        f"{name} completed successfully",
                        {"returncode": 0, "log": self.tail_log(name)},
                    )

                return _fail(
                    f"{name} exited immediately with code {process.returncode}",
                    log=self.tail_log(name),
                )

            try:
                launcher = psutil.Process(process.pid)
                entries = [{"pid": p.pid, "create_time": p.create_time()}
                           for p in [launcher] + launcher.children(recursive=True)]
            except psutil.Error as exc:
                process.kill()          # never leave an untracked process behind
                return _fail(f"{name} started but could not be inspected: {exc}", log=self.tail_log(name))

            records[name] = {
                "kind": kind, "marker": marker, "args": argv[1:], "procs": entries,
                "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            self._save(records)
        return ActionResult(True, f"{name} started (pid {process.pid})", {"pid": process.pid})

    def start_worker(self, worker_id: str | None = None, cpu_work: int = 0, batch_size: int = 100) -> ActionResult:
        if not _is_int(cpu_work) or not 0 <= cpu_work <= MAX_CPU_WORK:
            return _fail(f"cpu_work must be a whole number between 0 and {MAX_CPU_WORK}")
        if not _is_int(batch_size) or not 1 <= batch_size <= MAX_BATCH:
            return _fail(f"batch_size must be a whole number between 1 and {MAX_BATCH}")
        if worker_id is None:
            free = next_free_worker_ids(set(self.live_worker_ids()), 1)
            if not free:
                return _fail(f"all {MAX_LOCAL_WORKERS} local worker slots are in use")
            worker_id = free[0]
        if worker_id not in VALID_WORKER_IDS:
            return _fail(f"worker id must be one of worker-1 ... worker-{MAX_LOCAL_WORKERS}")
        module = "worker.log_worker"
        argv = [self.python, "-m", module, "--worker-id", worker_id,
                "--cpu-work", str(cpu_work), "--batch-size", str(batch_size)]
        return self._launch(f"worker:{worker_id}", "worker", argv, module)

    def start_workers(self, count: int, cpu_work: int = 0, batch_size: int = 100) -> list[ActionResult]:
        live = set(self.live_worker_ids())
        room = MAX_LOCAL_WORKERS - len(live)
        if not _is_int(count) or not 1 <= count <= room:
            return [_fail(f"can start 1 to {room} more local workers "
                          f"(limit {MAX_LOCAL_WORKERS}, {len(live)} running)")]
        return [self.start_worker(wid, cpu_work, batch_size) for wid in next_free_worker_ids(live, count)]

    def scale_workers(self, target: int, cpu_work: int = 0, batch_size: int = 100) -> list[ActionResult]:
        if not _is_int(target) or not 0 <= target <= MAX_LOCAL_WORKERS:
            return [_fail(f"target must be between 0 and {MAX_LOCAL_WORKERS}")]
        to_start, to_stop = plan_scaling(self.live_worker_ids(), target)
        results = [self.start_worker(wid, cpu_work, batch_size) for wid in to_start]
        if to_stop:
            results += list(self.stop_many([f"worker:{wid}" for wid in to_stop]).values())
        return results or [ActionResult(True, f"already running {target} local worker(s)")]

    def start_generator(self, rate: float, count: int | None = None, invalid_ratio: float = 0.0,
                        seed: int | None = None) -> ActionResult:
        error = generator_error(rate, count, invalid_ratio, seed)
        if error:
            return _fail(error)
        module = "producer.log_generator"
        argv = [self.python, "-m", module, *generator_args(rate, count, invalid_ratio, seed)]
        return self._launch("generator", "generator", argv, module)

    def start_service(self, service: str) -> ActionResult:
        if service not in SERVICES:
            return _fail(f"unknown service {service!r}; choose from {', '.join(sorted(SERVICES))}")
        module, extra = SERVICES[service]
        return self._launch(service, service, [self.python, "-m", module, *extra], module)

    # ---- stopping
    @staticmethod
    def _send_stop_signal(record: dict) -> None:
        try:
            leader = int(record["procs"][0]["pid"])
        except (KeyError, IndexError, TypeError, ValueError):
            return
        if leader <= 0 or leader == os.getpid():
            return                      # never signal ourselves or a group that is not ours
        try:
            os.kill(leader, STOP_SIGNAL)
        except (OSError, ValueError) as exc:
            log.debug("Could not send the stop signal to %s: %s", leader, exc)

    def stop_many(self, names: list[str], timeout: float = 20.0) -> dict[str, ActionResult]:
        """Ask processes to stop gracefully, wait, then force-kill any that ignore the request."""
        results: dict[str, ActionResult] = {}
        with _LOCK:
            records = self._load()
            targets: dict[str, tuple[dict, list[psutil.Process]]] = {}
            for name in names:
                record = records.get(name)
                if record is None:
                    results[name] = ActionResult(True, f"{name} is not registered; nothing to stop")
                    continue
                live = self._live_procs(record)
                if not live:
                    records.pop(name, None)
                    results[name] = ActionResult(True, f"{name} was not running; registry cleaned")
                    continue
                targets[name] = (record, self._tree(live))

            for record, _ in targets.values():
                self._send_stop_signal(record)

            everything = [proc for _, tree in targets.values() for proc in tree]
            _, alive = psutil.wait_procs(everything, timeout=timeout) if everything else ([], [])
            alive_pids = {p.pid for p in alive}
            still_pids: set[int] = set()
            if alive:
                for proc in alive:
                    try:
                        proc.kill()
                    except psutil.Error:
                        pass
                _, still = psutil.wait_procs(alive, timeout=5)
                still_pids = {p.pid for p in still}

            for name, (_, tree) in targets.items():
                pids = {p.pid for p in tree}
                if pids & still_pids:
                    results[name] = _fail(f"could not stop {name}: process {sorted(pids & still_pids)} is still running")
                    continue
                graceful = not (pids & alive_pids)
                records.pop(name, None)
                results[name] = ActionResult(
                    True,
                    f"{name} stopped gracefully" if graceful
                    else f"{name} did not stop within {timeout:.0f} s and was force-killed",
                    {"graceful": graceful})
            self._save(records)
        return results

    def stop_worker(self, worker_id: str) -> ActionResult:
        if worker_id not in VALID_WORKER_IDS:
            return _fail(f"worker id must be one of worker-1 ... worker-{MAX_LOCAL_WORKERS}")
        return self.stop_many([f"worker:{worker_id}"])[f"worker:{worker_id}"]

    def stop_workers(self) -> list[ActionResult]:
        names = [f"worker:{wid}" for wid in self.live_worker_ids()]
        return list(self.stop_many(names).values()) if names else [ActionResult(True, "no local workers are running")]

    def stop_generator(self) -> ActionResult:
        return self.stop_many(["generator"])["generator"]

    def stop_service(self, service: str) -> ActionResult:
        if service not in SERVICES:
            return _fail(f"unknown service {service!r}; choose from {', '.join(sorted(SERVICES))}")
        return self.stop_many([service])[service]

    def stop_all(self, timeout: float = 20.0) -> dict[str, ActionResult]:
        """Producers and workers first, then the aggregator and collector."""
        names = list(self._load())
        first = [n for n in names if n == "generator" or n.startswith("worker:")]
        rest = [n for n in names if n not in first]
        results = self.stop_many(first, timeout) if first else {}
        if rest:
            results.update(self.stop_many(rest, timeout))
        return results

    def forget_exited(self) -> int:
        """Remove records of processes that are gone. Returns how many were removed."""
        with _LOCK:
            records = self._load()
            gone = [name for name, rec in records.items() if not self._live_procs(rec)]
            for name in gone:
                del records[name]
            if gone:
                self._save(records)
        return len(gone)


# ----------------------------------------------------------------------------- command line
def format_status(infos: list[ProcessInfo]) -> str:
    if not infos:
        return "No managed processes."
    lines = [f"{'name':<22}{'state':<10}{'pid':>7}  {'uptime':>9}{'cpu %':>8}{'RAM MB':>9}"]
    for info in infos:
        uptime = "-" if info.uptime_s is None else _hms(info.uptime_s)
        cpu = "-" if info.cpu_percent is None else f"{info.cpu_percent:.1f}"
        ram = "-" if info.rss_mb is None else f"{info.rss_mb:.1f}"
        lines.append(f"{info.name:<22}{info.state:<10}{info.pid:>7}  {uptime:>9}{cpu:>8}{ram:>9}")
    return "\n".join(lines)


def _print_results(results: list[ActionResult]) -> int:
    for result in results:
        print(f"[{'OK' if result.ok else 'FAIL'}] {result.message}")
        if not result.ok and result.details.get("log"):
            print("       log tail:\n       " + result.details["log"].replace("\n", "\n       "))
    return 0 if all(r.ok for r in results) else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Start and stop this project's local processes")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status", help="show managed processes")

    p = sub.add_parser("start-workers", help="start N more local workers")
    p.add_argument("count", type=int)
    p.add_argument("--cpu-work", type=int, default=0)
    p.add_argument("--batch-size", type=int, default=100)

    p = sub.add_parser("stop-workers", help="stop all local workers, or one with --id")
    p.add_argument("--id", dest="worker_id")

    p = sub.add_parser("scale", help="start or stop workers to reach a total")
    p.add_argument("target", type=int)
    p.add_argument("--cpu-work", type=int, default=0)
    p.add_argument("--batch-size", type=int, default=100)

    p = sub.add_parser("start-generator")
    p.add_argument("--rate", type=float, default=10.0)
    p.add_argument("--count", type=int)
    p.add_argument("--invalid-ratio", type=float, default=0.0)
    p.add_argument("--seed", type=int)

    sub.add_parser("stop-generator")
    for command in ("start", "stop"):
        p = sub.add_parser(command, help=f"{command} the aggregator or the heartbeat collector")
        p.add_argument("service", choices=sorted(SERVICES))
    sub.add_parser("stop-all")

    p = sub.add_parser("log", help="show the end of a process log, e.g. worker:worker-1")
    p.add_argument("name")
    p.add_argument("--lines", type=int, default=20)

    args = parser.parse_args(argv)
    controller = Controller()

    if args.command == "status":
        print(format_status(controller.status()))
        return 0
    if args.command == "log":
        print(controller.tail_log(args.name, args.lines) or "(no log)")
        return 0
    if args.command == "start-workers":
        return _print_results(controller.start_workers(args.count, args.cpu_work, args.batch_size))
    if args.command == "stop-workers":
        results = [controller.stop_worker(args.worker_id)] if args.worker_id else controller.stop_workers()
        return _print_results(results)
    if args.command == "scale":
        return _print_results(controller.scale_workers(args.target, args.cpu_work, args.batch_size))
    if args.command == "start-generator":
        return _print_results([controller.start_generator(args.rate, args.count, args.invalid_ratio, args.seed)])
    if args.command == "stop-generator":
        return _print_results([controller.stop_generator()])
    if args.command == "start":
        return _print_results([controller.start_service(args.service)])
    if args.command == "stop":
        return _print_results([controller.stop_service(args.service)])
    results = list(controller.stop_all().values())     # stop-all
    return _print_results(results or [ActionResult(True, "nothing was running")])


if __name__ == "__main__":
    sys.exit(main())