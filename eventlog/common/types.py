"""Small immutable value objects used across modules."""
from __future__ import annotations

from dataclasses import dataclass

NO_LEADER = -1
CONSUMER_REPLICA_ID = -1
NO_EPOCH = -1


@dataclass(frozen=True, order=True)
class TopicPartition:
    topic: str
    partition: int

    def __str__(self) -> str:
        return f"{self.topic}-{self.partition}"

    @property
    def dirname(self) -> str:
        return f"{self.topic}-{self.partition}"


@dataclass(frozen=True)
class BrokerAddress:
    id: int
    host: str
    port: int

    @property
    def target(self) -> str:
        return f"{self.host}:{self.port}"


def majority(n: int) -> int:
    """Smallest number of replicas that forms a quorum of ``n`` (2 of 3, 3 of 5, ...)."""
    return n // 2 + 1
