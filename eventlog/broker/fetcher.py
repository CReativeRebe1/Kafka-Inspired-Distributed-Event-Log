"""Follower-side replication: pull batches from the partition leader (long-poll)."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

from eventlog.common.errors import ErrorCode, error_for
from eventlog.common.rpc import TRANSPORT_ERRORS, ChannelPool
from eventlog.proto import eventlog_pb2 as pb

if TYPE_CHECKING:
    from eventlog.broker.partition import Partition

log = logging.getLogger("fetcher")


class ReplicaFetcher:
    """Loop: Fetch(offset = my LEO, epoch = my epoch) -> append -> HW = min(leader HW, my LEO).

    The fetch offset doubles as the follower's acknowledgement: by asking for offset N the
    follower tells the leader it durably stored everything below N (pull-based replication,
    as in Kafka)."""

    MAX_BYTES = 1 << 20
    BACKOFF = 0.1

    def __init__(self, partition: Partition, pool: ChannelPool, leader_target: Callable[[int], str],
                 wait_ms: int) -> None:
        self.p = partition
        self.pool = pool
        self.leader_target = leader_target
        self.wait_ms = wait_ms

    async def run(self) -> None:
        await self.reconcile()
        await self.replicate()

    async def reconcile(self) -> None:
        """Before fetching: cut any divergent tail, where ``Partition.truncation`` decides.
        Retries until the leader answers (or this task is cancelled by a role change)."""
        p = self.p
        while True:
            try:
                offset = await p.truncation.truncation_offset(p, self._ask_leader)
            except (*TRANSPORT_ERRORS, RuntimeError) as e:
                log.debug("%s: epoch reconciliation with broker %d failed: %s", p.tp, p.leader_id, e)
                await asyncio.sleep(self.BACKOFF)
                continue
            p.truncate_divergent(offset, p.truncation.name)
            return

    async def _ask_leader(self, epoch: int) -> tuple[int, int]:
        p = self.p
        resp = await self.pool.broker(self.leader_target(p.leader_id)).OffsetForLeaderEpoch(
            pb.OffsetForLeaderEpochRequest(topic=p.tp.topic, partition=p.tp.partition, leader_epoch=epoch,
                                           current_leader_epoch=p.leader_epoch, replica_id=p.broker_id),
            timeout=2)
        if resp.error != ErrorCode.NONE:
            raise RuntimeError(error_for(resp.error))
        return resp.leader_epoch, resp.end_offset

    async def replicate(self) -> None:
        p = self.p
        while True:
            try:
                stub = self.pool.broker(self.leader_target(p.leader_id))
                resp = await stub.Fetch(pb.FetchRequest(
                    topic=p.tp.topic, partition=p.tp.partition, offset=p.log.log_end_offset,
                    max_bytes=self.MAX_BYTES, replica_id=p.broker_id, leader_epoch=p.leader_epoch,
                    max_wait_ms=self.wait_ms), timeout=self.wait_ms / 1000 + 2)
            except TRANSPORT_ERRORS:
                await asyncio.sleep(self.BACKOFF)
                continue
            if resp.error == ErrorCode.OFFSET_OUT_OF_RANGE:
                # We hold offsets the leader does not have: drop them (they were never committed).
                log.warning("%s: LEO %d beyond leader LEO %d, truncating", p.tp,
                            p.log.log_end_offset, resp.log_end_offset)
                p.log.truncate_to(resp.log_end_offset)
                p.set_hw(min(p.hw, p.log.log_end_offset))
                continue
            if resp.error != ErrorCode.NONE:
                # FENCED / UNKNOWN_LEADER_EPOCH / NOT_LEADER / LEASE_EXPIRED: metadata is
                # changing; the controller will push the new leadership. Back off.
                await asyncio.sleep(self.BACKOFF)
                continue
            if resp.records:
                p.log.append_replicated(resp.records)
            p.set_hw(min(resp.high_watermark, p.log.log_end_offset))
