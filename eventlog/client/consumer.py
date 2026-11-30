"""Consumer with optional group membership.

    poll() ─> ConsumerCoordinator.ensure_active()   (join / rejoin after a rebalance)
          ─> Fetcher: Fetch(position) from each owned partition's leader (reads < HW only)
          ─> positions advance; commit() stores them in the ownership service

At-least-once: the application processes the records returned by ``poll`` and *then*
calls ``commit``. If the consumer crashes in between, the new owner of the partition resumes
from the last committed offset and sees those records again (duplicates, never gaps).
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from eventlog.client.cluster import ControllerClient, MetadataCache
from eventlog.common.errors import CommitFailedError, ErrorCode, EventLogError, GroupError
from eventlog.common.rpc import TRANSPORT_ERRORS, ChannelPool
from eventlog.common.types import TopicPartition
from eventlog.common.util import cancel_and_wait, spawn
from eventlog.proto import eventlog_pb2 as pb
from eventlog.storage.record import ConsumerRecord, iter_batches, to_consumer_records

log = logging.getLogger("consumer")

RebalanceListener = Callable[[list[TopicPartition]], Awaitable[None]]


@dataclass(frozen=True)
class ConsumerConfig:
    group_id: str | None = None
    client_id: str = "consumer"
    session_timeout_ms: int = 6000
    heartbeat_interval_ms: int = 1000
    max_poll_records: int = 500
    fetch_max_bytes: int = 1 << 20
    fetch_max_wait_ms: int = 200
    auto_offset_reset: str = "earliest"     # earliest | latest
    enable_auto_commit: bool = False
    auto_commit_interval_ms: int = 1000


class ConsumerCoordinator:
    """Client half of the group protocol: JoinGroup, heartbeats, offset commit/fetch."""

    def __init__(self, consumer: Consumer) -> None:
        self.c = consumer
        self.cfg = consumer.config
        self.member_id = ""
        self.generation = -1
        self.needs_rejoin = True
        self._hb_task: asyncio.Task | None = None
        self.rebalances = 0

    async def ensure_active(self) -> None:
        if not self.needs_rejoin:
            return
        if self.generation >= 0 and self.c.assignment:
            await self.c._on_revoke(list(self.c.assignment))
        await self._join()

    async def _join(self) -> None:
        await cancel_and_wait(self._hb_task)
        while True:
            try:
                resp = await self.c.controller.call("JoinGroup", pb.JoinGroupRequest(
                    group_id=self.cfg.group_id, member_id=self.member_id, client_id=self.cfg.client_id,
                    topics=self.c.topics, session_timeout_ms=self.cfg.session_timeout_ms),
                    timeout=self.cfg.session_timeout_ms / 1000 + 10, deadline=60)
            except EventLogError:
                await asyncio.sleep(0.2)
                continue
            if resp.error == ErrorCode.NONE:
                break
            if resp.error == ErrorCode.UNKNOWN_MEMBER:
                self.member_id = ""
            await asyncio.sleep(0.2)
        self.member_id, self.generation = resp.member_id, resp.generation
        assignment = [TopicPartition(t.topic, t.partition) for t in resp.assignment]
        self.needs_rejoin = False
        self.rebalances += 1
        log.info("%s joined %s generation %d: %s", self.member_id, self.cfg.group_id,
                 self.generation, [str(tp) for tp in assignment])
        committed = await self.fetch_committed(assignment)
        await self.c._on_assign(assignment, committed)
        self._hb_task = spawn(self._heartbeat_loop(), f"hb-{self.member_id}", log)

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.cfg.heartbeat_interval_ms / 1000)
            try:
                resp = await self.c.controller.call("GroupHeartbeat", pb.GroupHeartbeatRequest(
                    group_id=self.cfg.group_id, member_id=self.member_id, generation=self.generation),
                    timeout=2, deadline=self.cfg.session_timeout_ms / 1000)
            except EventLogError:
                continue
            if resp.error in (ErrorCode.REBALANCE_IN_PROGRESS, ErrorCode.ILLEGAL_GENERATION,
                              ErrorCode.UNKNOWN_MEMBER):
                log.info("%s: heartbeat says %s -> rejoin", self.member_id, ErrorCode(resp.error).name)
                if resp.error == ErrorCode.UNKNOWN_MEMBER:
                    self.generation = -1
                self.needs_rejoin = True
                return

    async def fetch_committed(self, tps: list[TopicPartition]) -> dict[TopicPartition, int]:
        resp = await self.c.controller.call("FetchOffsets", pb.FetchOffsetsRequest(
            group_id=self.cfg.group_id,
            partitions=[pb.TopicPartition(topic=tp.topic, partition=tp.partition) for tp in tps]))
        return {TopicPartition(o.tp.topic, o.tp.partition): o.offset for o in resp.offsets}

    async def commit(self, offsets: dict[TopicPartition, int]) -> None:
        if not offsets:
            return
        resp = await self.c.controller.call("CommitOffsets", pb.CommitOffsetsRequest(
            group_id=self.cfg.group_id, member_id=self.member_id, generation=self.generation,
            offsets=[pb.OffsetEntry(tp=pb.TopicPartition(topic=tp.topic, partition=tp.partition), offset=o)
                     for tp, o in offsets.items()]))
        if resp.error != ErrorCode.NONE:
            self.needs_rejoin = True
            raise CommitFailedError(f"commit rejected: {ErrorCode(resp.error).name}", ErrorCode(resp.error))

    async def leave(self) -> None:
        await cancel_and_wait(self._hb_task)
        if self.member_id:
            try:
                await self.c.controller.call("LeaveGroup", pb.LeaveGroupRequest(
                    group_id=self.cfg.group_id, member_id=self.member_id), deadline=3)
            except EventLogError:
                pass

    async def abandon(self) -> None:
        """Simulate a crash: stop heartbeating without leaving (the coordinator times us out)."""
        await cancel_and_wait(self._hb_task)


class Consumer:
    def __init__(self, bootstrap: list[str], topics: list[str] | None = None,
                 config: ConsumerConfig = ConsumerConfig(), pool: ChannelPool | None = None,
                 on_revoke: RebalanceListener | None = None,
                 on_assign: RebalanceListener | None = None) -> None:
        self.config = config
        self.topics = list(topics or [])
        self.pool = pool or ChannelPool()
        self._own_pool = pool is None
        self.controller = ControllerClient(bootstrap, self.pool)
        self.metadata = MetadataCache(self.controller)
        self.coordinator = ConsumerCoordinator(self) if config.group_id else None
        self.assignment: list[TopicPartition] = []
        self.positions: dict[TopicPartition, int] = {}
        self.committed: dict[TopicPartition, int] = {}
        self._user_on_revoke = on_revoke
        self._user_on_assign = on_assign
        self._last_auto_commit = time.monotonic()
        self._rr = 0

    async def start(self) -> Consumer:
        await self.metadata.refresh(min_interval=0)
        if self.coordinator:
            await self.coordinator.ensure_active()
        return self

    async def __aenter__(self) -> Consumer:
        return await self.start()

    async def __aexit__(self, *exc) -> None:
        await self.close()

    # ------------------------------------------------------------------ manual assignment
    def assign(self, tps: list[TopicPartition], from_offset: int = 0) -> None:
        """Group-less mode (verifier, CLI tail): read the given partitions directly."""
        self.assignment = list(tps)
        self.positions = {tp: from_offset for tp in tps}

    def seek(self, tp: TopicPartition, offset: int) -> None:
        self.positions[tp] = offset

    # ------------------------------------------------------------------ rebalance callbacks
    async def _on_revoke(self, tps: list[TopicPartition]) -> None:
        if self._user_on_revoke:
            await self._user_on_revoke(tps)
        elif self.config.enable_auto_commit:
            try:
                await self.commit()
            except (CommitFailedError, EventLogError) as e:
                log.info("commit on revoke failed (%s); records may be redelivered", e)
        self.assignment = []

    async def _on_assign(self, tps: list[TopicPartition], committed: dict[TopicPartition, int]) -> None:
        self.assignment = tps
        self.positions = {}
        for tp in tps:
            off = committed.get(tp, -1)
            if off < 0:
                off = 0 if self.config.auto_offset_reset == "earliest" else await self._latest(tp)
            self.positions[tp] = off
            self.committed[tp] = committed.get(tp, -1)
        if self._user_on_assign:
            await self._user_on_assign(tps)

    async def _latest(self, tp: TopicPartition) -> int:
        resp = await self._fetch_raw(tp, 0, max_wait_ms=0)
        return resp.high_watermark if resp is not None else 0

    # ------------------------------------------------------------------ poll
    async def poll(self, timeout: float = 1.0) -> list[ConsumerRecord]:
        if self.coordinator:
            await self.coordinator.ensure_active()
        if not self.assignment:
            await asyncio.sleep(min(timeout, 0.2))
            return []
        await self._maybe_auto_commit()
        tps = self.assignment[self._rr % len(self.assignment):] + self.assignment[:self._rr % len(self.assignment)]
        self._rr += 1
        wait = int(min(timeout * 1000, self.config.fetch_max_wait_ms))
        results = await asyncio.gather(*(self._fetch_partition(tp, wait) for tp in tps))
        out: list[ConsumerRecord] = []
        limit = self.config.max_poll_records
        for tp, recs in zip(tps, results, strict=True):
            room = limit - len(out)
            if len(recs) > room:
                # Do not skip what we cannot return: rewind to the first record not handed out.
                if room > 0:
                    out.extend(recs[:room])
                self.positions[tp] = recs[max(room, 0)].offset
            else:
                out.extend(recs)
        return out

    async def _fetch_partition(self, tp: TopicPartition, wait_ms: int) -> list[ConsumerRecord]:
        pos = self.positions.get(tp, 0)
        resp = await self._fetch_raw(tp, pos, wait_ms)
        if resp is None:
            return []
        if resp.error == ErrorCode.OFFSET_OUT_OF_RANGE:
            log.warning("%s: offset %d out of range, resetting to 0", tp, pos)
            self.positions[tp] = 0
            return []
        if resp.error != ErrorCode.NONE:
            await self._refresh_quietly()
            return []
        if tp not in self.positions or self.positions[tp] != pos:
            return []                       # rebalanced while fetching
        recs = to_consumer_records(tp.topic, tp.partition, resp.records, pos)
        if resp.records:
            # Advance past control batches too (they occupy offsets but carry no user data).
            last_next = pos
            for batch, _s, _e in iter_batches(resp.records, verify=False):
                last_next = max(last_next, batch.next_offset)
            self.positions[tp] = last_next
        return recs

    async def _fetch_raw(self, tp: TopicPartition, offset: int, max_wait_ms: int):
        leader = self.metadata.leader(tp)
        if leader is None:
            await self._refresh_quietly()
            leader = self.metadata.leader(tp)
            if leader is None:
                await asyncio.sleep(0.1)
                return None
        target, _epoch = leader
        try:
            return await self.pool.broker(target).Fetch(pb.FetchRequest(
                topic=tp.topic, partition=tp.partition, offset=offset, max_bytes=self.config.fetch_max_bytes,
                replica_id=-1, leader_epoch=-1, max_wait_ms=max_wait_ms), timeout=max_wait_ms / 1000 + 3)
        except TRANSPORT_ERRORS:
            await self._refresh_quietly()
            await asyncio.sleep(0.1)
            return None

    async def _refresh_quietly(self) -> None:
        try:
            await self.metadata.refresh(min_interval=0.2)
        except EventLogError:
            pass

    # ------------------------------------------------------------------ commit
    async def commit(self, offsets: dict[TopicPartition, int] | None = None) -> None:
        """Commit ``offsets`` (default: current positions = next offset to read)."""
        if not self.coordinator:
            raise GroupError("commit requires a group_id", ErrorCode.INVALID_REQUEST)
        offsets = dict(offsets if offsets is not None else
                       {tp: self.positions[tp] for tp in self.assignment if tp in self.positions})
        await self.coordinator.commit(offsets)
        self.committed.update(offsets)

    async def _maybe_auto_commit(self) -> None:
        if not (self.coordinator and self.config.enable_auto_commit):
            return
        if time.monotonic() - self._last_auto_commit >= self.config.auto_commit_interval_ms / 1000:
            self._last_auto_commit = time.monotonic()
            try:
                await self.commit()
            except EventLogError as e:
                log.info("auto-commit failed: %s", e)

    # ------------------------------------------------------------------ shutdown
    async def close(self, leave: bool = True) -> None:
        if self.coordinator:
            if leave:
                await self.coordinator.leave()
            else:
                await self.coordinator.abandon()
        if self._own_pool:
            await self.pool.close()

    @property
    def member_id(self) -> str:
        return self.coordinator.member_id if self.coordinator else ""

    @property
    def generation(self) -> int:
        return self.coordinator.generation if self.coordinator else -1
