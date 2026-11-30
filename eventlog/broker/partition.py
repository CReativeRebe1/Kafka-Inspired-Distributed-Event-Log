"""One partition replica on one broker, and its role (State pattern).

    Partition ──has-a──> PartitionLog (disk), HW checkpoint
              ──has-a──> ReplicaRole  ∈ {OfflineRole, LeaderRole, FollowerRole}

All requests are delegated to the current role, so "what may this replica do right now"
lives in exactly one class per role instead of `if role == ...` scattered everywhere.

Commit rule (leader): ``HW = majority-th highest LEO among the replicas``. With RF=3 that is
the 2nd highest of {leader, f1, f2}. The HW may only advance past old-epoch data once a
majority holds this epoch's **start marker** (a control batch appended when the leader takes
over). This is Raft's "commit only entries of the current term by counting" rule; without it
an entry replicated to a majority by an older leader could still be overwritten.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

from eventlog.broker.truncation import LeaderEpochTruncation, TruncationStrategy
from eventlog.common.config import StorageConfig
from eventlog.common.errors import (
    ErrorCode,
    EventLogError,
    FencedEpochError,
    LeaseExpiredError,
    NotLeaderError,
    OffsetOutOfRangeError,
    RequestTimedOutError,
    UnknownLeaderEpochError,
)
from eventlog.common.types import NO_EPOCH, TopicPartition, majority
from eventlog.common.util import cancel_and_wait, spawn
from eventlog.storage.log import Checkpoint, PartitionLog
from eventlog.storage.record import Record

if TYPE_CHECKING:
    from eventlog.broker.fetcher import ReplicaFetcher

log = logging.getLogger("partition")


class ChangeNotifier:
    """Wakes long-polling fetches when the log or the HW changes."""

    def __init__(self) -> None:
        self._event = asyncio.Event()

    def notify(self) -> None:
        self._event.set()
        self._event = asyncio.Event()

    async def wait(self, timeout: float) -> None:
        ev = self._event
        try:
            await asyncio.wait_for(ev.wait(), timeout)
        except TimeoutError:
            pass


# ============================================================================ roles
class ReplicaRole:
    name = "abstract"

    def __init__(self, partition: Partition) -> None:
        self.p = partition

    async def enter(self) -> None: ...
    async def exit(self) -> None: ...

    async def produce(self, records: list[Record], req_epoch: int, timeout: float) -> tuple[int, int]:
        raise NotLeaderError(f"broker {self.p.broker_id} is {self.name} for {self.p.tp}")

    async def fetch(self, offset: int, max_bytes: int, replica_id: int, req_epoch: int,
                    max_wait: float) -> bytes:
        raise NotLeaderError(f"broker {self.p.broker_id} is {self.name} for {self.p.tp}")

    async def offset_for_epoch(self, epoch: int, current_epoch: int) -> tuple[int, int]:
        raise NotLeaderError(f"broker {self.p.broker_id} is {self.name} for {self.p.tp}")

    def describe_followers(self) -> dict[int, int]:
        return {}


class OfflineRole(ReplicaRole):
    """Not leading, not following (just created, or fenced pending an election)."""

    name = "offline"


class LeaderRole(ReplicaRole):
    name = "leader"

    def __init__(self, partition: Partition) -> None:
        super().__init__(partition)
        self.follower_leo: dict[int, int] = {r: 0 for r in partition.replicas if r != partition.broker_id}
        self.epoch_start_offset = -1
        self.waiters: list[tuple[int, asyncio.Future]] = []

    async def enter(self) -> None:
        p = self.p
        # Epoch-start marker: occupies one offset, never delivered to consumers.
        base, _ = p.log.append_as_leader([], p.leader_epoch, is_control=True)
        self.epoch_start_offset = base
        log.info("%s: LEADER epoch %d (LEO %d, HW %d)", p.tp, p.leader_epoch, p.log.log_end_offset, p.hw)
        self._advance_hw()
        p.notifier.notify()

    async def exit(self) -> None:
        for _, fut in self.waiters:
            if not fut.done():
                fut.set_exception(NotLeaderError(f"{self.p.tp}: leadership changed"))
        self.waiters.clear()

    # -------------------------------------------------------------- checks
    def _check(self, req_epoch: int) -> None:
        p = self.p
        if p.fenced_epoch > p.leader_epoch:
            raise NotLeaderError(f"{p.tp}: fenced by epoch {p.fenced_epoch}")
        if not p.lease_valid():
            raise LeaseExpiredError(f"broker {p.broker_id} lost its controller lease")
        if req_epoch != NO_EPOCH:
            if req_epoch < p.leader_epoch:
                raise FencedEpochError(f"{p.tp}: request epoch {req_epoch} < {p.leader_epoch}")
            if req_epoch > p.leader_epoch:
                raise UnknownLeaderEpochError(f"{p.tp}: request epoch {req_epoch} > {p.leader_epoch}")

    # -------------------------------------------------------------- produce (acks=all)
    async def produce(self, records, req_epoch, timeout):
        self._check(req_epoch)
        p = self.p
        base, last = p.log.append_as_leader(records, p.leader_epoch)
        p.metrics["produced"] += len(records)
        p.notifier.notify()
        self._advance_hw()
        if p.hw > last:
            return base, last
        fut = asyncio.get_running_loop().create_future()
        self.waiters.append((last, fut))
        try:
            await asyncio.wait_for(asyncio.shield(fut), timeout)
        except TimeoutError:
            raise RequestTimedOutError(
                f"{p.tp}: offset {last} not committed within {timeout:.1f}s (HW={p.hw})") from None
        return base, last

    # -------------------------------------------------------------- fetch (consumers + followers)
    async def fetch(self, offset, max_bytes, replica_id, req_epoch, max_wait):
        p = self.p
        if replica_id >= 0:                                    # follower fetch
            self._check(req_epoch)
            if replica_id not in self.follower_leo:
                raise EventLogError(f"broker {replica_id} is not a replica of {p.tp}",
                                    ErrorCode.INVALID_REQUEST)
            if offset > p.log.log_end_offset:
                raise OffsetOutOfRangeError(f"follower offset {offset} > leader LEO {p.log.log_end_offset}")
            # The fetch offset proves the follower stored everything below it.
            if offset > self.follower_leo[replica_id]:
                self.follower_leo[replica_id] = offset
                self._advance_hw()
            data = p.log.read(offset, max_bytes)
            if not data and max_wait > 0:
                await p.notifier.wait(max_wait)
                if p.role is not self:
                    raise NotLeaderError(f"{p.tp}: leadership changed")
                data = p.log.read(offset, max_bytes)
            return data
        # consumer fetch: never beyond the high watermark
        self._check(NO_EPOCH)
        if offset > p.hw:
            if offset > p.log.log_end_offset:
                raise OffsetOutOfRangeError(f"offset {offset} > LEO {p.log.log_end_offset}")
            offset = min(offset, p.hw)  # offset in (HW, LEO]: nothing committed to read yet
        data = p.log.read(offset, max_bytes, upper_offset=p.hw)
        if not data and max_wait > 0:
            await p.notifier.wait(max_wait)
            if p.role is not self:
                raise NotLeaderError(f"{p.tp}: leadership changed")
            data = p.log.read(offset, max_bytes, upper_offset=p.hw)
        return data

    # -------------------------------------------------------------- commit point
    def _advance_hw(self) -> None:
        p = self.p
        leos = sorted([p.log.log_end_offset, *self.follower_leo.values()], reverse=True)
        candidate = leos[majority(len(p.replicas)) - 1]
        if candidate <= self.epoch_start_offset:
            return                            # a majority does not yet hold this epoch's marker
        if candidate > p.hw:
            p.set_hw(candidate)
            still_waiting = []
            for last, fut in self.waiters:
                if last < p.hw:
                    if not fut.done():
                        fut.set_result(None)
                else:
                    still_waiting.append((last, fut))
            self.waiters = still_waiting

    async def offset_for_epoch(self, epoch: int, current_epoch: int) -> tuple[int, int]:
        """KIP-101: where does ``epoch`` end on this (the leader's) log?"""
        self._check(current_epoch)
        return self.p.log.epochs.end_offset_for(epoch, self.p.log.log_end_offset)

    def describe_followers(self) -> dict[int, int]:
        return dict(self.follower_leo)


class FollowerRole(ReplicaRole):
    name = "follower"

    def __init__(self, partition: Partition, fetcher_factory: Callable[[Partition], ReplicaFetcher]) -> None:
        super().__init__(partition)
        self._fetcher_factory = fetcher_factory
        self._task: asyncio.Task | None = None

    async def enter(self) -> None:
        p = self.p
        # Truncation of a possibly divergent tail happens at the start of the fetcher task
        # (``Partition.truncation`` decides where). It may need an RPC to the leader, so it
        # must not run here, under the partition lock that fencing also needs.
        log.info("%s: FOLLOWER of broker %d, epoch %d (LEO %d)", p.tp, p.leader_id,
                 p.leader_epoch, p.log.log_end_offset)
        self._task = spawn(self._fetcher_factory(p).run(), f"fetch-{p.tp}", log)

    async def exit(self) -> None:
        await cancel_and_wait(self._task)
        self._task = None


# ============================================================================ partition
class Partition:
    def __init__(self, tp: TopicPartition, broker_id: int, data_dir: Path, storage: StorageConfig,
                 lease_valid: Callable[[], bool], truncation: TruncationStrategy | None = None) -> None:
        self.tp = tp
        self.broker_id = broker_id
        self.dir = Path(data_dir) / tp.dirname
        self.log = PartitionLog(self.dir, storage)
        self._hw_ckpt = Checkpoint(self.dir / "hw-checkpoint")
        saved = self._hw_ckpt.read({"hw": 0})
        self.hw = min(int(saved.get("hw", 0)), self.log.log_end_offset)
        self.leader_epoch = int(saved.get("leader_epoch", -1))
        self.fenced_epoch = int(saved.get("fenced_epoch", -1))
        self.leader_id = -1
        self.replicas: list[int] = []
        self.lease_valid = lease_valid
        self.truncation: TruncationStrategy = truncation or LeaderEpochTruncation()
        self.notifier = ChangeNotifier()
        self.role: ReplicaRole = OfflineRole(self)
        self.metrics = {"produced": 0}
        self._hw_dirty = False
        self._lock = asyncio.Lock()

    # -------------------------------------------------------------- HW
    def set_hw(self, hw: int) -> None:
        if hw != self.hw:
            self.hw = hw
            self._hw_dirty = True
            self.notifier.notify()

    def checkpoint(self, force: bool = False) -> None:
        if self._hw_dirty or force:
            self._hw_ckpt.write({"hw": self.hw, "leader_epoch": self.leader_epoch,
                                 "fenced_epoch": self.fenced_epoch})
            self._hw_dirty = False

    def truncate_divergent(self, offset: int, reason: str) -> int:
        """Drop the tail at/after ``offset`` before following a new leader. Returns #offsets."""
        dropped = max(0, self.log.log_end_offset - offset)
        if dropped:
            log.info("%s: truncating %d offsets (LEO %d -> %d) [%s]", self.tp, dropped,
                     self.log.log_end_offset, offset, reason)
            self.log.truncate_to(offset)
        self.set_hw(min(self.hw, self.log.log_end_offset))
        return dropped

    # -------------------------------------------------------------- role transitions
    async def _transition(self, new_role: ReplicaRole) -> None:
        await self.role.exit()
        self.role = new_role
        await new_role.enter()

    async def become_leader(self, epoch: int, replicas: list[int]) -> None:
        async with self._lock:
            self.leader_epoch, self.leader_id, self.replicas = epoch, self.broker_id, list(replicas)
            self.fenced_epoch = max(self.fenced_epoch, epoch)
            self.checkpoint(force=True)
            await self._transition(LeaderRole(self))

    async def become_follower(self, epoch: int, leader: int, replicas: list[int],
                              fetcher_factory) -> None:
        async with self._lock:
            self.leader_epoch, self.leader_id, self.replicas = epoch, leader, list(replicas)
            self.fenced_epoch = max(self.fenced_epoch, epoch)
            self.checkpoint(force=True)
            await self._transition(FollowerRole(self, fetcher_factory))

    async def fence(self, new_epoch: int) -> None:
        """Election step 2: stop leading/following at any epoch < ``new_epoch``."""
        async with self._lock:
            if new_epoch > self.fenced_epoch:
                self.fenced_epoch = new_epoch
                self.checkpoint(force=True)
            if self.leader_epoch < new_epoch and not isinstance(self.role, OfflineRole):
                log.info("%s: fenced by epoch %d (was %s at epoch %d)", self.tp, new_epoch,
                         self.role.name, self.leader_epoch)
                await self._transition(OfflineRole(self))

    async def go_offline(self) -> None:
        async with self._lock:
            if not isinstance(self.role, OfflineRole):
                await self._transition(OfflineRole(self))

    async def close(self) -> None:
        await self.role.exit()
        self.checkpoint(force=True)
        self.log.close()

    # -------------------------------------------------------------- delegation
    async def produce(self, records: list[Record], req_epoch: int, timeout: float):
        return await self.role.produce(records, req_epoch, timeout)

    async def fetch(self, offset: int, max_bytes: int, replica_id: int, req_epoch: int, max_wait: float):
        return await self.role.fetch(offset, max_bytes, replica_id, req_epoch, max_wait)

    async def offset_for_epoch(self, epoch: int, current_epoch: int) -> tuple[int, int]:
        return await self.role.offset_for_epoch(epoch, current_epoch)

    def describe(self) -> dict:
        return {"topic": self.tp.topic, "partition": self.tp.partition, "role": self.role.name,
                "leader_epoch": self.leader_epoch, "leader": self.leader_id,
                "log_end_offset": self.log.log_end_offset, "high_watermark": self.hw,
                "last_epoch": self.log.last_epoch, "followers": self.role.describe_followers()}
