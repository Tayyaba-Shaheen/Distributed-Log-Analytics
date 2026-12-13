"""Counting logic shared by serial and threaded analyzers."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from analyzer.logformat import parse_line


@dataclass
class LogCounts:
    total_lines: int = 0
    valid_lines: int = 0
    invalid_lines: int = 0
    status_counts: Counter = field(default_factory=Counter)
    ip_counts: Counter = field(default_factory=Counter)

    def add_line(self, line: str) -> bool:
        self.total_lines += 1
        if not line.strip():
            self.invalid_lines += 1
            return False

        try:
            entry = parse_line(line)
        except (ValueError, TypeError):
            self.invalid_lines += 1
            return False

        self.valid_lines += 1
        self.status_counts[entry.status] += 1
        self.ip_counts[entry.ip] += 1
        return True

    def merge(self, other: "LogCounts") -> None:
        self.total_lines += other.total_lines
        self.valid_lines += other.valid_lines
        self.invalid_lines += other.invalid_lines
        self.status_counts.update(other.status_counts)
        self.ip_counts.update(other.ip_counts)

    def top_ips(self, limit: int = 10):
        return self.ip_counts.most_common(limit)


def count_file(path: str | Path) -> LogCounts:
    counts = LogCounts()
    with Path(path).open("r", encoding="utf-8", errors="replace") as log_file:
        for line in log_file:
            counts.add_line(line)
    return counts
