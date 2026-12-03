"""Read-only view of Kafka consumer group members and partition lag."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient


@dataclass(frozen=True)
class MemberInfo:
    client_id: str
    member_id: str
    host: str
    partitions: list[int]


@dataclass(frozen=True)
class GroupSnapshot:
    group_id: str
    state: str
    members: list[MemberInfo]
    lag: dict[int, int] = field(default_factory=dict)

    @property
    def total_lag(self) -> int:
        return sum(self.lag.values())


def get_group_snapshot(
    bootstrap_servers: str,
    group_id: str,
    topic: str,
    timeout: float = 10.0,
) -> GroupSnapshot:
    """Read consumer group membership and lag without changing offsets."""

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})

    description = admin.describe_consumer_groups(
        [group_id],
        request_timeout=timeout,
    )[group_id].result()

    members = []

    for member in description.members:
        assignment = member.assignment.topic_partitions if member.assignment else []

        partitions = sorted(
            tp.partition for tp in assignment if tp.topic == topic
        )

        members.append(
            MemberInfo(
                client_id=member.client_id,
                member_id=member.member_id,
                host=member.host,
                partitions=partitions,
            )
        )

    members.sort(key=lambda item: item.client_id)

    committed = {}

    offsets = admin.list_consumer_group_offsets(
        [ConsumerGroupTopicPartitions(group_id)],
        request_timeout=timeout,
    )[group_id].result()

    for tp in offsets.topic_partitions:
        if tp.topic == topic and tp.offset >= 0:
            committed[tp.partition] = tp.offset

    probe = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"status-probe-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
        }
    )

    lag = {}

    try:
        metadata = probe.list_topics(topic, timeout=timeout)
        partitions_meta = metadata.topics[topic].partitions

        for partition in sorted(partitions_meta):
            low, high = probe.get_watermark_offsets(
                TopicPartition(topic, partition),
                timeout=timeout,
            )

            lag[partition] = max(
                high - committed.get(partition, low),
                0,
            )
    finally:
        probe.close()

    state = getattr(description.state, "name", str(description.state))

    return GroupSnapshot(group_id, state, members, lag)


def format_snapshot(snapshot: GroupSnapshot) -> str:
    lines = [
        f"Group {snapshot.group_id} | state {snapshot.state} | "
        f"members {len(snapshot.members)} | total lag {snapshot.total_lag}"
    ]

    for member in snapshot.members:
        owned = (
            ", ".join(map(str, member.partitions))
            if member.partitions
            else "none (idle standby)"
        )

        lines.append(f"  {member.client_id:<14} partitions: {owned}")

    if snapshot.lag:
        details = "  ".join(
            f"{partition}:{value}"
            for partition, value in sorted(snapshot.lag.items())
        )
        lines.append(f"  lag per partition: {details}")

    return "\n".join(lines)