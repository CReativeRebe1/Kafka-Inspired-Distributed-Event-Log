"""Replicated state of the ownership service and the commands that change it.

Everything here is **pure and deterministic**: a ``Command.apply(state)`` must produce the same
result on every Raft replica, so it never reads clocks, randomness or the network. Decisions
that need those (who is alive, which replica is most up to date) are made by the controller
leader *before* submitting, and the outcome is carried inside the command. Each command
re-checks its preconditions (an expected epoch or generation) so a stale or duplicate
submission is a harmless no-op (optimistic concurrency).

Command pattern: each subclass is one replicated operation, serialised to JSON with a
``type`` tag so it can travel through the Raft log.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any, ClassVar, cast

from eventlog.common.errors import ErrorCode

ONLINE, ELECTING, OFFLINE = "ONLINE", "ELECTING", "OFFLINE"


# ============================================================================ state records
@dataclass
class BrokerRecord:
    id: int
    host: str
    port: int
    incarnation: int = 0          # bumped on every (re-)registration


@dataclass
class PartitionRecord:
    topic: str
    partition: int
    replicas: list[int]
    leader: int
    leader_epoch: int
    status: str = ONLINE


@dataclass
class GroupRecord:
    group_id: str
    generation: int = 0
    assignor: str = "range"
    members: dict[str, str] = field(default_factory=dict)                # member_id -> client_id
    subscriptions: dict[str, list[str]] = field(default_factory=dict)    # member_id -> topics
    assignment: dict[str, list[list]] = field(default_factory=dict)      # member_id -> [[t, p]]


@dataclass
class ClusterState:
    brokers: dict[int, BrokerRecord] = field(default_factory=dict)
    topics: dict[str, int] = field(default_factory=dict)                         # name -> #partitions
    partitions: dict[tuple[str, int], PartitionRecord] = field(default_factory=dict)
    groups: dict[str, GroupRecord] = field(default_factory=dict)
    offsets: dict[tuple[str, str, int], int] = field(default_factory=dict)       # (group, t, p)
    metadata_version: int = 0
    applied_commands: int = 0

    def bump(self) -> None:
        self.metadata_version += 1

    def partitions_led_by(self, broker_id: int) -> list[PartitionRecord]:
        return [p for p in self.partitions.values() if p.leader == broker_id]


# ============================================================================ command base
class Command:
    """Base class. Subclasses are dataclasses; ``apply`` mutates state and returns a result."""

    TYPE: ClassVar[str] = ""
    _registry: ClassVar[dict[str, type[Command]]] = {}

    def __init_subclass__(cls, **kw) -> None:
        super().__init_subclass__(**kw)
        cls.TYPE = cls.__name__
        Command._registry[cls.TYPE] = cls

    def apply(self, state: ClusterState) -> Any:  # pragma: no cover - abstract
        raise NotImplementedError

    def to_payload(self) -> str:
        return json.dumps({"type": self.TYPE, "args": asdict(cast(Any, self))}, separators=(",", ":"))

    @staticmethod
    def from_payload(payload: str) -> Command:
        d = json.loads(payload)
        return Command._registry[d["type"]](**d["args"])


def execute(state: ClusterState, payload: str) -> Any:
    """Entry point used by every ConsensusLog implementation."""
    result = Command.from_payload(payload).apply(state)
    state.applied_commands += 1
    return result


# ============================================================================ commands
@dataclass
class Noop(Command):
    """Barrier: once a new leader sees this applied, its state reflects every committed entry."""

    nonce: str = ""

    def apply(self, state: ClusterState) -> Any:
        return self.nonce


@dataclass
class RegisterBroker(Command):
    id: int
    host: str
    port: int

    def apply(self, state: ClusterState) -> int:
        prev = state.brokers.get(self.id)
        inc = prev.incarnation + 1 if prev else 0
        state.brokers[self.id] = BrokerRecord(self.id, self.host, self.port, inc)
        state.bump()
        return inc


@dataclass
class CreateTopic(Command):
    name: str
    assignments: list[list[int]]      # replicas per partition; first replica = initial leader

    def apply(self, state: ClusterState) -> int:
        if self.name in state.topics:
            return ErrorCode.TOPIC_ALREADY_EXISTS
        state.topics[self.name] = len(self.assignments)
        for p, replicas in enumerate(self.assignments):
            state.partitions[(self.name, p)] = PartitionRecord(
                self.name, p, list(replicas), leader=replicas[0], leader_epoch=0, status=ONLINE)
        state.bump()
        return ErrorCode.NONE


@dataclass
class ReserveEpoch(Command):
    """Step 1 of an election: allocate epoch E+1 and mark the partition leaderless.
    From this moment no broker may act as leader with epoch <= E."""

    topic: str
    partition: int
    expected_epoch: int

    def apply(self, state: ClusterState) -> int:
        p = state.partitions.get((self.topic, self.partition))
        if p is None or p.leader_epoch != self.expected_epoch:
            return -1
        p.leader_epoch += 1
        p.leader = -1
        p.status = ELECTING
        state.bump()
        return p.leader_epoch


@dataclass
class SetLeader(Command):
    """Step 3 of an election: install the chosen replica as leader for the reserved epoch."""

    topic: str
    partition: int
    leader: int
    epoch: int

    def apply(self, state: ClusterState) -> bool:
        p = state.partitions.get((self.topic, self.partition))
        if p is None or p.leader_epoch != self.epoch or p.status == ONLINE:
            return False
        if self.leader not in p.replicas:
            return False
        p.leader = self.leader
        p.status = ONLINE
        state.bump()
        return True


@dataclass
class MarkOffline(Command):
    """Election could not reach a majority of replicas: partition stays unavailable (CP)."""

    topic: str
    partition: int
    epoch: int

    def apply(self, state: ClusterState) -> bool:
        p = state.partitions.get((self.topic, self.partition))
        if p is None or p.leader_epoch != self.epoch or p.status == ONLINE:
            return False
        p.status = OFFLINE
        state.bump()
        return True


@dataclass
class CompleteRebalance(Command):
    """Install generation N+1 of a consumer group with its member list and assignment."""

    group_id: str
    generation: int
    assignor: str
    members: dict[str, str]
    subscriptions: dict[str, list[str]]
    assignment: dict[str, list[list]]

    def apply(self, state: ClusterState) -> bool:
        g = state.groups.setdefault(self.group_id, GroupRecord(self.group_id))
        if self.generation != g.generation + 1:
            return False
        g.generation = self.generation
        g.assignor = self.assignor
        g.members = dict(self.members)
        g.subscriptions = {k: list(v) for k, v in self.subscriptions.items()}
        g.assignment = {k: [list(tp) for tp in v] for k, v in self.assignment.items()}
        return True


@dataclass
class CommitOffsets(Command):
    """Durably store consumed positions. Re-validated *inside* the state machine, so a commit
    from a zombie consumer (old generation / no longer owner) is rejected even if it races a
    rebalance that is committed just before it in the Raft log."""

    group_id: str
    member_id: str
    generation: int
    offsets: list[list]               # [[topic, partition, offset], ...]

    def apply(self, state: ClusterState) -> int:
        g = state.groups.get(self.group_id)
        if g is None or self.member_id not in g.members:
            return ErrorCode.UNKNOWN_MEMBER
        if self.generation != g.generation:
            return ErrorCode.ILLEGAL_GENERATION
        owned = {(t, p) for t, p in g.assignment.get(self.member_id, [])}
        if any((t, p) not in owned for t, p, _ in self.offsets):
            return ErrorCode.NOT_PARTITION_OWNER
        for t, p, off in self.offsets:
            state.offsets[(self.group_id, t, p)] = int(off)
        return ErrorCode.NONE
