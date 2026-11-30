"""Broker failure detection and fenced partition-leader election.

Safety argument (no two active leaders, no committed record lost)
-----------------------------------------------------------------
1. ``ReserveEpoch`` commits epoch E+1 in Raft *before* contacting any broker. Epochs are
   therefore unique and monotonic even across controller failovers.
2. ``FenceReplica(E+1)`` makes every reachable replica stop following/leading at <= E and
   report ``(last_epoch, LEO)``. A fenced follower rejects data from epoch E, so the
   old leader (if it is still alive somewhere) can never gather a majority again and its
   high watermark freezes. It also loses its lease (lease < session timeout) and self-fences.
3. We require replies from a **majority** of the replica set. Every committed record is on a
   majority, and two majorities intersect, so at least one responder holds every committed
   record. The responder with the max ``(last_epoch, LEO)`` is chosen (Raft's
   up-to-date rule).
4. ``SetLeader`` commits the choice; only then is the new leader told to lead. A replica
   that is not chosen truncates to its HW and re-fetches from the new leader.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable

import grpc

from eventlog.common.config import TimingConfig
from eventlog.common.errors import ErrorCode
from eventlog.common.rpc import TRANSPORT_ERRORS, ChannelPool
from eventlog.common.types import majority
from eventlog.common.util import SYSTEM_CLOCK, Clock, spawn
from eventlog.controller.consensus import ConsensusLog
from eventlog.controller.state import ONLINE, MarkOffline, PartitionRecord, ReserveEpoch, SetLeader
from eventlog.controller.strategies import choose_leader
from eventlog.proto import eventlog_pb2 as pb

log = logging.getLogger("election")


class FailureDetector:
    """Heartbeat-based liveness, kept **only in memory on the controller leader**.
    After a controller failover every registered broker gets a full session timeout of grace."""

    def __init__(self, timing: TimingConfig, clock: Clock = SYSTEM_CLOCK) -> None:
        self.session_timeout = timing.broker_session_timeout_ms / 1000
        self.clock = clock
        self.last_seen: dict[int, float] = {}
        self.alive: set[int] = set()

    def reset(self, broker_ids) -> None:
        now = self.clock.monotonic()
        self.last_seen = {b: now for b in broker_ids}
        self.alive = set(broker_ids)

    def heartbeat(self, broker_id: int) -> bool:
        """Record a heartbeat; returns True if the broker was considered dead before."""
        self.last_seen[broker_id] = self.clock.monotonic()
        revived = broker_id not in self.alive
        self.alive.add(broker_id)
        return revived

    def is_alive(self, broker_id: int) -> bool:
        return broker_id in self.alive

    def expire(self) -> list[int]:
        now = self.clock.monotonic()
        dead = [b for b in self.alive if now - self.last_seen.get(b, 0) > self.session_timeout]
        for b in dead:
            self.alive.discard(b)
        return dead


def partition_state_pb(p: PartitionRecord) -> pb.PartitionState:
    return pb.PartitionState(topic=p.topic, partition=p.partition, leader=p.leader,
                             leader_epoch=p.leader_epoch, replicas=p.replicas, status=p.status)


class LeaderElector:
    def __init__(self, consensus: ConsensusLog, pool: ChannelPool, detector: FailureDetector,
                 broker_target: Callable[[int], str], timing: TimingConfig,
                 on_event: Callable[[str], None] = lambda _m: None) -> None:
        self.consensus = consensus
        self.pool = pool
        self.detector = detector
        self.broker_target = broker_target
        self.rpc_timeout = timing.election_rpc_timeout_ms / 1000
        self.on_event = on_event
        self.in_progress: set[tuple[str, int]] = set()
        self.last_election_ms: dict[tuple[str, int], float] = {}

    async def begin(self, tp: tuple[str, int], reason: str) -> int | None:
        """Reserve a new epoch synchronously (so callers know the old epoch is dead), then
        finish the election in the background. Returns the reserved epoch, or None."""
        if tp in self.in_progress:
            return None
        p = self.consensus.state.partitions.get(tp)
        if p is None:
            return None
        self.in_progress.add(tp)
        try:
            started = time.monotonic()
            epoch = await self.consensus.submit(ReserveEpoch(tp[0], tp[1], p.leader_epoch))
            if epoch < 0:
                self.in_progress.discard(tp)
                return None
            log.info("election %s-%s: reserved epoch %d (%s)", tp[0], tp[1], epoch, reason)
            self.on_event(f"election started for {tp[0]}-{tp[1]} epoch {epoch}: {reason}")
        except Exception:
            self.in_progress.discard(tp)
            raise
        spawn(self._finish(tp, epoch, started), f"elect-{tp}", log)
        return epoch

    async def _finish(self, tp: tuple[str, int], epoch: int, started: float) -> None:
        try:
            p = self.consensus.state.partitions[tp]
            live = [b for b in p.replicas if self.detector.is_alive(b)]
            replies = await asyncio.gather(*(self._fence(b, tp, epoch) for b in live))
            candidates = {b: r for b, r in zip(live, replies, strict=True) if r is not None}
            if len(candidates) < majority(len(p.replicas)):
                log.warning("election %s-%s epoch %d: only %d/%d replicas reachable -> OFFLINE",
                            tp[0], tp[1], epoch, len(candidates), len(p.replicas))
                await self.consensus.submit(MarkOffline(tp[0], tp[1], epoch))
                self.on_event(f"{tp[0]}-{tp[1]} OFFLINE: no majority of replicas reachable")
                return
            leader = choose_leader(candidates, p.replicas)
            ok = await self.consensus.submit(SetLeader(tp[0], tp[1], leader, epoch))
            took = (time.monotonic() - started) * 1000
            self.last_election_ms[tp] = took
            if ok:
                log.info("election %s-%s: broker %d leads epoch %d (candidates %s) in %.1f ms",
                         tp[0], tp[1], leader, epoch, candidates, took)
                self.on_event(f"broker {leader} elected leader of {tp[0]}-{tp[1]} "
                              f"epoch {epoch} in {took:.0f} ms")
                await self.push([self.consensus.state.partitions[tp]])
        except Exception as e:  # leave ELECTING; the reconcile loop will retry with a new epoch
            log.warning("election %s-%s epoch %d failed: %s", tp[0], tp[1], epoch, e)
        finally:
            self.in_progress.discard(tp)

    async def _fence(self, broker_id: int, tp: tuple[str, int], epoch: int) -> tuple[int, int] | None:
        try:
            resp = await self.pool.broker(self.broker_target(broker_id)).FenceReplica(
                pb.FenceReplicaRequest(topic=tp[0], partition=tp[1], new_epoch=epoch),
                timeout=self.rpc_timeout)
        except TRANSPORT_ERRORS as e:
            reason = e.code() if isinstance(e, grpc.aio.AioRpcError) else e
            log.info("fence %s-%s on broker %d failed: %s", tp[0], tp[1], broker_id, reason)
            return None
        if resp.error != ErrorCode.NONE:
            return None
        return resp.last_epoch, resp.log_end_offset

    async def push(self, partitions: list[PartitionRecord], brokers: set[int] | None = None) -> None:
        """Best-effort push of leadership to the replicas (heartbeat pull is the fallback)."""
        if not partitions:
            return
        version = self.consensus.state.metadata_version
        targets: dict[int, list[PartitionRecord]] = {}
        for p in partitions:
            for b in p.replicas:
                if (brokers is None or b in brokers) and self.detector.is_alive(b):
                    targets.setdefault(b, []).append(p)

        async def _send(b: int, parts: list[PartitionRecord]) -> None:
            try:
                await self.pool.broker(self.broker_target(b)).UpdateLeadership(
                    pb.UpdateLeadershipRequest(partitions=[partition_state_pb(p) for p in parts],
                                               metadata_version=version),
                    timeout=self.rpc_timeout)
            except TRANSPORT_ERRORS:
                pass

        await asyncio.gather(*(_send(b, ps) for b, ps in targets.items()))

    def needs_election(self, p: PartitionRecord) -> bool:
        if (p.topic, p.partition) in self.in_progress:
            return False
        return p.status != ONLINE or not self.detector.is_alive(p.leader)
