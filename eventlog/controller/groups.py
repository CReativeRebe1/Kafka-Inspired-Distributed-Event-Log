"""Consumer-group coordinator (eager rebalance, server-side assignment).

What is replicated (Raft) and what is volatile (leader memory)
  replicated : generation, member list, subscriptions, assignment, committed offsets
  volatile   : heartbeat timestamps, pending JoinGroup calls, the PreparingRebalance state

Group state machine::

    EMPTY --join--> PREPARING_REBALANCE --all joined / timeout--> STABLE
    STABLE --join / leave / member expired--> PREPARING_REBALANCE
    PREPARING_REBALANCE --everyone gone--> EMPTY

Fencing: every generation is a new Raft entry. ``CommitOffsets`` carries (member,
generation) and is validated inside the state machine, so a consumer that was kicked out (a
zombie) cannot overwrite offsets of the partition's new owner.
"""
from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum

from eventlog.common.config import TimingConfig
from eventlog.common.errors import ErrorCode, GroupError
from eventlog.common.types import TopicPartition
from eventlog.common.util import SYSTEM_CLOCK, Clock, spawn
from eventlog.controller.consensus import ConsensusLog
from eventlog.controller.state import CommitOffsets, CompleteRebalance
from eventlog.controller.strategies import ASSIGNORS, AssignmentStrategy

log = logging.getLogger("groups")


class GroupState(StrEnum):
    EMPTY = "Empty"
    PREPARING_REBALANCE = "PreparingRebalance"
    STABLE = "Stable"


@dataclass
class MemberState:
    member_id: str
    client_id: str
    topics: list[str]
    session_timeout: float
    last_heartbeat: float
    join_future: asyncio.Future | None = None

    @property
    def joining(self) -> bool:
        return self.join_future is not None and not self.join_future.done()

    def resolve(self, result: JoinResult) -> None:
        if self.join_future is not None and not self.join_future.done():
            self.join_future.set_result(result)

    def fail(self, exc: BaseException) -> None:
        if self.join_future is not None and not self.join_future.done():
            self.join_future.set_exception(exc)


@dataclass
class ConsumerGroup:
    group_id: str
    state: GroupState = GroupState.EMPTY
    generation: int = 0
    members: dict[str, MemberState] = field(default_factory=dict)
    assignment: dict[str, list[TopicPartition]] = field(default_factory=dict)
    min_deadline: float = 0.0
    max_deadline: float = 0.0
    completing: bool = False
    timer: asyncio.Task | None = None


JoinResult = tuple[str, int, list[TopicPartition]]


class GroupCoordinator:
    def __init__(self, consensus: ConsensusLog, timing: TimingConfig, clock: Clock = SYSTEM_CLOCK,
                 assignor: str = "range", on_event: Callable[[str], None] = lambda _m: None) -> None:
        self.consensus = consensus
        self.clock = clock
        self.rebalance_delay = timing.rebalance_delay_ms / 1000
        self.default_session_timeout = timing.group_session_timeout_ms / 1000
        self.strategy: AssignmentStrategy = ASSIGNORS[assignor]
        self.on_event = on_event
        self.groups: dict[str, ConsumerGroup] = {}

    # ------------------------------------------------------------------ leadership changes
    def load_from_state(self) -> None:
        """Rebuild volatile state from the replicated record after becoming leader.
        Known members get a fresh session timeout of grace."""
        self.clear()
        now = self.clock.monotonic()
        for rec in self.consensus.state.groups.values():
            g = ConsumerGroup(rec.group_id, generation=rec.generation)
            for mid, cid in rec.members.items():
                g.members[mid] = MemberState(mid, cid, list(rec.subscriptions.get(mid, [])),
                                             self.default_session_timeout, now)
            g.assignment = {m: [TopicPartition(t, p) for t, p in tps]
                            for m, tps in rec.assignment.items()}
            g.state = GroupState.STABLE if g.members else GroupState.EMPTY
            self.groups[g.group_id] = g

    def clear(self) -> None:
        for g in self.groups.values():
            if g.timer:
                g.timer.cancel()
            for m in g.members.values():
                m.fail(GroupError("coordinator moved", ErrorCode.NOT_CONTROLLER))
        self.groups.clear()

    # ------------------------------------------------------------------ protocol
    async def join(self, group_id: str, member_id: str, client_id: str, topics: list[str],
                   session_timeout_ms: int) -> JoinResult:
        g = self.groups.setdefault(group_id, ConsumerGroup(
            group_id, generation=self._replicated_generation(group_id)))
        now = self.clock.monotonic()
        if not member_id:
            member_id = f"{client_id or 'consumer'}-{uuid.uuid4().hex[:8]}"
        timeout = (session_timeout_ms / 1000) if session_timeout_ms > 0 else self.default_session_timeout
        m = g.members.get(member_id)
        if (m is not None and g.state == GroupState.STABLE and sorted(m.topics) == sorted(topics)
                and member_id in g.assignment):
            m.last_heartbeat = now                       # duplicate join: nothing changed
            return member_id, g.generation, list(g.assignment[member_id])
        if m is None:
            m = g.members[member_id] = MemberState(member_id, client_id, list(topics), timeout, now)
            self.on_event(f"group {group_id}: member {member_id} joined")
        m.topics, m.session_timeout, m.last_heartbeat = list(topics), timeout, now
        if m.join_future is not None and m.joining:
            m.join_future.cancel()
        m.join_future = asyncio.get_running_loop().create_future()
        fut = m.join_future
        self._prepare_rebalance(g)
        return await fut

    def heartbeat(self, group_id: str, member_id: str, generation: int) -> ErrorCode:
        g = self.groups.get(group_id)
        if g is None or member_id not in g.members:
            return ErrorCode.UNKNOWN_MEMBER
        g.members[member_id].last_heartbeat = self.clock.monotonic()
        if g.state == GroupState.PREPARING_REBALANCE:
            return ErrorCode.REBALANCE_IN_PROGRESS
        if generation != g.generation:
            return ErrorCode.ILLEGAL_GENERATION
        return ErrorCode.NONE

    def leave(self, group_id: str, member_id: str) -> ErrorCode:
        g = self.groups.get(group_id)
        if g is None or member_id not in g.members:
            return ErrorCode.UNKNOWN_MEMBER
        self._remove(g, member_id, "left the group")
        self._prepare_rebalance(g)
        return ErrorCode.NONE

    async def commit(self, group_id: str, member_id: str, generation: int,
                     offsets: list[tuple[TopicPartition, int]]) -> ErrorCode:
        g = self.groups.get(group_id)
        if g is not None and member_id in g.members:
            g.members[member_id].last_heartbeat = self.clock.monotonic()
        result = await self.consensus.submit(CommitOffsets(
            group_id, member_id, generation, [[tp.topic, tp.partition, off] for tp, off in offsets]))
        return ErrorCode(result)

    def fetch_offsets(self, group_id: str, partitions: list[TopicPartition]) -> list[tuple[TopicPartition, int]]:
        offs = self.consensus.state.offsets
        if not partitions:
            return [(TopicPartition(t, p), o) for (g, t, p), o in offs.items() if g == group_id]
        return [(tp, offs.get((group_id, tp.topic, tp.partition), -1)) for tp in partitions]

    def describe(self, group_ids: list[str]) -> list[ConsumerGroup]:
        ids = group_ids or sorted(set(self.groups) | set(self.consensus.state.groups))
        out = []
        for gid in ids:
            g = self.groups.get(gid)
            if g is None:
                g = ConsumerGroup(gid, generation=self._replicated_generation(gid))
            out.append(g)
        return out

    def expire_members(self) -> None:
        """Periodic tick: drop members whose heartbeats stopped, then rebalance."""
        now = self.clock.monotonic()
        for g in list(self.groups.values()):
            expired = [m.member_id for m in g.members.values()
                       if not m.joining and now - m.last_heartbeat > m.session_timeout]
            for mid in expired:
                self._remove(g, mid, "session timed out")
            if expired:
                self._prepare_rebalance(g)

    # ------------------------------------------------------------------ rebalance machinery
    def _replicated_generation(self, group_id: str) -> int:
        rec = self.consensus.state.groups.get(group_id)
        return rec.generation if rec else 0

    def _remove(self, g: ConsumerGroup, member_id: str, why: str) -> None:
        m = g.members.pop(member_id, None)
        if m:
            m.fail(GroupError("removed", ErrorCode.UNKNOWN_MEMBER))
        log.info("group %s: member %s %s", g.group_id, member_id, why)
        self.on_event(f"group {g.group_id}: member {member_id} {why}")

    def _prepare_rebalance(self, g: ConsumerGroup) -> None:
        now = self.clock.monotonic()
        if g.state != GroupState.PREPARING_REBALANCE:
            g.state = GroupState.PREPARING_REBALANCE
            g.min_deadline = now + self.rebalance_delay
            longest = max((m.session_timeout for m in g.members.values()),
                          default=self.default_session_timeout)
            g.max_deadline = now + longest
            log.info("group %s: preparing rebalance (generation %d)", g.group_id, g.generation)
        if g.timer is None or g.timer.done():
            g.timer = spawn(self._rebalance_timer(g), f"rebalance-{g.group_id}", log)

    async def _rebalance_timer(self, g: ConsumerGroup) -> None:
        while g.state == GroupState.PREPARING_REBALANCE:
            now = self.clock.monotonic()
            all_joined = all(m.joining for m in g.members.values())
            if not g.completing and ((now >= g.min_deadline and all_joined) or now >= g.max_deadline):
                await self._complete(g)
                continue
            await asyncio.sleep(0.05)

    async def _complete(self, g: ConsumerGroup) -> None:
        g.completing = True
        try:
            for mid in [m.member_id for m in g.members.values() if not m.joining]:
                self._remove(g, mid, "did not rejoin in time")
            subs = {m.member_id: m.topics for m in g.members.values()}
            topics = self.consensus.state.topics
            wanted = {t: topics[t] for ts in subs.values() for t in ts if t in topics}
            assignment = self.strategy.assign(subs, wanted)
            generation = self._replicated_generation(g.group_id) + 1
            ok = await self.consensus.submit(CompleteRebalance(
                g.group_id, generation, self.strategy.name,
                {m.member_id: m.client_id for m in g.members.values()}, subs,
                {m: [[tp.topic, tp.partition] for tp in tps] for m, tps in assignment.items()}))
            if not ok:
                raise GroupError("generation conflict", ErrorCode.ILLEGAL_GENERATION)
            g.generation, g.assignment = generation, assignment
            g.state = GroupState.STABLE if g.members else GroupState.EMPTY
            log.info("group %s: generation %d assignment %s", g.group_id, generation,
                     {m: [str(tp) for tp in tps] for m, tps in assignment.items()})
            self.on_event(f"group {g.group_id}: rebalanced to generation {generation} "
                          f"({len(g.members)} members)")
            late = False
            for m in g.members.values():
                if m.member_id not in subs:          # joined while this generation was committing
                    late = True
                    continue
                m.resolve((m.member_id, generation, list(assignment.get(m.member_id, []))))
                m.last_heartbeat = self.clock.monotonic()
            if late:
                self._prepare_rebalance(g)
        except Exception as e:
            log.warning("group %s: rebalance failed: %s", g.group_id, e)
            for m in g.members.values():
                m.fail(e if isinstance(e, GroupError) else GroupError(str(e), ErrorCode.NOT_CONTROLLER))
            g.state = GroupState.STABLE if g.members else GroupState.EMPTY
        finally:
            g.completing = False
