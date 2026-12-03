from common.group_info import GroupSnapshot, MemberInfo, format_snapshot


def test_total_lag_is_sum_of_partitions():
    snapshot = GroupSnapshot("g", "STABLE", [], {0: 5, 1: 0, 2: 10, 3: 1})
    assert snapshot.total_lag == 16


def test_format_shows_members_and_partitions():
    snapshot = GroupSnapshot(
        "g",
        "STABLE",
        [
            MemberInfo("worker-1", "m1", "/h", [0, 1]),
            MemberInfo("worker-2", "m2", "/h", [2, 3]),
        ],
        {0: 0, 1: 0},
    )

    output = format_snapshot(snapshot)

    assert "members 2" in output
    assert "worker-1" in output
    assert "0, 1" in output
    assert "2, 3" in output


def test_format_marks_idle_worker():
    snapshot = GroupSnapshot(
        "g",
        "STABLE",
        [MemberInfo("worker-5", "m5", "/h", [])],
    )

    assert "idle" in format_snapshot(snapshot)