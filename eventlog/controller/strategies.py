"""Pluggable policies (Strategy pattern): partition-to-consumer assignment and replica placement."""
from __future__ import annotations

from abc import ABC, abstractmethod

from eventlog.common.types import TopicPartition

Assignment = dict[str, list[TopicPartition]]


class AssignmentStrategy(ABC):
    """Maps a group's members to partitions. Must be deterministic for equal inputs."""

    name: str = ""

    @abstractmethod
    def assign(self, subscriptions: dict[str, list[str]],
               partitions_per_topic: dict[str, int]) -> Assignment: ...


class RangeAssignor(AssignmentStrategy):
    """Per topic, give each member a contiguous range; the first ``n % m`` members get one
    extra. With 4 partitions and 3 consumers: [0,1], [2], [3]."""

    name = "range"

    def assign(self, subscriptions, partitions_per_topic) -> Assignment:
        out: Assignment = {m: [] for m in subscriptions}
        for topic in sorted(partitions_per_topic):
            members = sorted(m for m, topics in subscriptions.items() if topic in topics)
            if not members:
                continue
            n = partitions_per_topic[topic]
            per, extra = divmod(n, len(members))
            start = 0
            for i, m in enumerate(members):
                count = per + (1 if i < extra else 0)
                out[m].extend(TopicPartition(topic, p) for p in range(start, start + count))
                start += count
        return out


class RoundRobinAssignor(AssignmentStrategy):
    """Deal every partition of every subscribed topic to members in turn."""

    name = "roundrobin"

    def assign(self, subscriptions, partitions_per_topic) -> Assignment:
        out: Assignment = {m: [] for m in subscriptions}
        members = sorted(subscriptions)
        if not members:
            return out
        i = 0
        for topic in sorted(partitions_per_topic):
            for p in range(partitions_per_topic[topic]):
                for _ in range(len(members)):           # next member that subscribes
                    m = members[i % len(members)]
                    i += 1
                    if topic in subscriptions[m]:
                        out[m].append(TopicPartition(topic, p))
                        break
        return out


ASSIGNORS: dict[str, AssignmentStrategy] = {a.name: a for a in (RangeAssignor(), RoundRobinAssignor())}


class ReplicaPlacer:
    """Round-robin placement: partition p gets brokers [b_p, b_{p+1}, ...]. The first replica is
    the preferred (initial) leader, so leadership is spread evenly across brokers."""

    def place(self, brokers: list[int], partitions: int, replication_factor: int) -> list[list[int]]:
        brokers = sorted(brokers)
        if replication_factor > len(brokers):
            raise ValueError(f"replication factor {replication_factor} > {len(brokers)} live brokers")
        n = len(brokers)
        return [[brokers[(p + r) % n] for r in range(replication_factor)] for p in range(partitions)]


def choose_leader(candidates: dict[int, tuple[int, int]], replicas: list[int]) -> int:
    """Election rule: the replica with the most up-to-date log wins, compared by
    (last_epoch, log_end_offset) like Raft's vote restriction; ties go to the earlier
    (preferred) replica. ``candidates`` maps broker -> (last_epoch, leo)."""
    order = {b: i for i, b in enumerate(replicas)}
    return max(candidates, key=lambda b: (candidates[b][0], candidates[b][1], -order.get(b, 99)))
