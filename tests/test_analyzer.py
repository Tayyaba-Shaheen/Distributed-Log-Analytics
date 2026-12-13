from collections import Counter
from datetime import datetime, timezone

import pytest

from analyzer.counting import LogCounts, count_file
from analyzer.logformat import (
    format_log_time,
    parse_line,
    parse_log_time,
)
from analyzer.pipeline import run_pipeline, split_ranges
from analyzer.serial import analyze


VALID_LINE = (
    '192.168.1.10 - - [13/Dec/2026:12:00:00 +0000] '
    '"GET /index.html HTTP/1.1" 200 1024'
)


def write_logs(tmp_path, lines):
    path = tmp_path / "access.log"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_parse_valid_access_log():
    entry = parse_line(VALID_LINE)
    assert entry.ip == "192.168.1.10"
    assert entry.method == "GET"
    assert entry.path == "/index.html"
    assert entry.status == 200
    assert entry.size == 1024


def test_parse_invalid_access_log():
    with pytest.raises(ValueError):
        parse_line("this is not a valid access log")


def test_parse_rejects_invalid_ip():
    line = VALID_LINE.replace("192.168.1.10", "999.168.1.10")
    with pytest.raises(ValueError):
        parse_line(line)


def test_parse_log_time_with_offset():
    moment = parse_log_time("13/Dec/2026:12:00:00 +0500")
    assert moment.utcoffset().total_seconds() == 18000
    assert moment.hour == 12


def test_format_and_parse_log_time():
    moment = datetime(2026, 12, 13, 12, 30, 15, tzinfo=timezone.utc)
    formatted = format_log_time(moment)
    assert parse_log_time(formatted) == moment


def test_log_counts_valid_and_invalid_lines():
    counts = LogCounts()
    assert counts.add_line(VALID_LINE)
    assert not counts.add_line("invalid log")
    assert not counts.add_line("")

    assert counts.total_lines == 3
    assert counts.valid_lines == 1
    assert counts.invalid_lines == 2
    assert counts.status_counts == Counter({200: 1})
    assert counts.ip_counts == Counter({"192.168.1.10": 1})


def test_log_counts_merge():
    first = LogCounts()
    second = LogCounts()

    first.add_line(VALID_LINE)
    second.add_line(VALID_LINE)

    first.merge(second)

    assert first.total_lines == 2
    assert first.valid_lines == 2
    assert first.status_counts[200] == 2
    assert first.ip_counts["192.168.1.10"] == 2


def test_count_file(tmp_path):
    path = write_logs(tmp_path, [VALID_LINE, "invalid"])
    counts = count_file(path)

    assert counts.total_lines == 2
    assert counts.valid_lines == 1
    assert counts.invalid_lines == 1


def test_serial_analyzer(tmp_path):
    path = write_logs(tmp_path, [VALID_LINE, VALID_LINE])
    counts, elapsed = analyze(path)

    assert counts.total_lines == 2
    assert counts.valid_lines == 2
    assert elapsed >= 0


@pytest.mark.parametrize("mode", ["private", "shared"])
def test_pipeline_matches_serial(tmp_path, mode):
    path = write_logs(
        tmp_path,
        [VALID_LINE, VALID_LINE, "invalid", VALID_LINE],
    )

    serial = count_file(path)
    result = run_pipeline(
        [path],
        producers=2,
        consumers=2,
        mode=mode,
        queue_size=2,
    )

    assert result.counts.total_lines == serial.total_lines
    assert result.counts.valid_lines == serial.valid_lines
    assert result.counts.invalid_lines == serial.invalid_lines
    assert result.counts.status_counts == serial.status_counts
    assert result.counts.ip_counts == serial.ip_counts
    assert sum(result.per_consumer) == 4


def test_pipeline_empty_file(tmp_path):
    path = tmp_path / "empty.log"
    path.write_text("", encoding="utf-8")

    result = run_pipeline([path], producers=2, consumers=2)

    assert result.counts.total_lines == 0
    assert result.counts.valid_lines == 0


def test_split_ranges_rejects_zero_parts(tmp_path):
    path = write_logs(tmp_path, [VALID_LINE])

    with pytest.raises(ValueError):
        split_ranges(path, 0)


def test_pipeline_rejects_invalid_configuration(tmp_path):
    path = write_logs(tmp_path, [VALID_LINE])

    with pytest.raises(ValueError):
        run_pipeline([path], producers=0)

    with pytest.raises(ValueError):
        run_pipeline([path], consumers=0)

    with pytest.raises(ValueError):
        run_pipeline([path], mode="invalid")

    with pytest.raises(ValueError):
        run_pipeline([path], queue_size=0)
