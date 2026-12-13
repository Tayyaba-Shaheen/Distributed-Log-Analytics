"""Parser for Apache/Nginx common access-log format."""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LOG = ROOT / "runtime" / "weblogs" / "access.log"

MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun",
          "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

LINE_RE = re.compile(
    r'(?P<ip>\d{1,3}(?:\.\d{1,3}){3}) \S+ \S+ \[(?P<time>[^\]]+)\] '
    r'"(?P<method>[A-Z]+) (?P<path>\S+) (?P<protocol>[^"]+)" '
    r'(?P<status>\d{3}) (?P<size>\d+|-)'
)
TIME_RE = re.compile(
    r"(\d{2})/([A-Za-z]{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2}) "
    r"([+-])(\d{2})(\d{2})"
)


class LogEntry(NamedTuple):
    ip: str
    time: str
    method: str
    path: str
    status: int
    size: int


def parse_line(line: str) -> LogEntry:
    """Parse one access-log line or raise ValueError."""
    match = LINE_RE.fullmatch(line.rstrip("\r\n"))
    if match is None:
        raise ValueError("line does not match the access-log format")

    ip = match["ip"]
    if any(int(part) > 255 for part in ip.split(".")):
        raise ValueError(f"invalid IP address {ip}")

    size = match["size"]
    return LogEntry(
        ip=ip,
        time=match["time"],
        method=match["method"],
        path=match["path"],
        status=int(match["status"]),
        size=0 if size == "-" else int(size),
    )


def format_log_time(moment: datetime) -> str:
    """Format a UTC timestamp without relying on the system locale."""
    return (
        f"{moment.day:02d}/{MONTHS[moment.month - 1]}/"
        f"{moment.year}:{moment:%H:%M:%S} +0000"
    )


def parse_log_time(text: str) -> datetime:
    """Parse a web-server timestamp, including its UTC offset."""
    match = TIME_RE.fullmatch(text)
    if match is None:
        raise ValueError(f"not a log timestamp: {text!r}")

    day, month, year, hour, minute, second, sign, offset_h, offset_m = (
        match.groups()
    )
    if month not in MONTHS:
        raise ValueError(f"unknown month {month!r}")

    offset = timedelta(hours=int(offset_h), minutes=int(offset_m))
    if sign == "-":
        offset = -offset

    return datetime(
        int(year),
        MONTHS.index(month) + 1,
        int(day),
        int(hour),
        int(minute),
        int(second),
        tzinfo=timezone(offset),
    )
