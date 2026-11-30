"""Client-side view of the cluster: controller discovery and a metadata cache."""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass

from eventlog.common.errors import ErrorCode, EventLogError, UnknownTopicOrPartitionError, error_for
from eventlog.common.rpc import TRANSPORT_ERRORS, ChannelPool
from eventlog.common.types import TopicPartition
from eventlog.proto import eventlog_pb2 as pb

log = logging.getLogger("client")


class ControllerClient:
    """Calls the ownership service, following NOT_CONTROLLER leader hints and rotating through
    the bootstrap list on transport errors, until ``deadline`` seconds have passed."""

    def __init__(self, targets: list[str], pool: ChannelPool) -> None:
        self.targets = list(targets)
        self.pool = pool
        self.leader: str | None = None
        self._idx = 0

    async def call(self, method: str, request, timeout: float = 5.0, deadline: float = 20.0):
        end = time.monotonic() + deadline
        last_error: Exception | None = None
        while time.monotonic() < end:
            target = self.leader or self.targets[self._idx % len(self.targets)]
            try:
                resp = await getattr(self.pool.controller(target), method)(request, timeout=timeout)
            except TRANSPORT_ERRORS as e:
                last_error = e
                self.leader = None
                self._idx += 1
                await asyncio.sleep(0.1)
                continue
            if resp.error == ErrorCode.NOT_CONTROLLER:
                hint = resp.leader_hint
                self.leader = hint if hint and hint != target else None
                if self.leader is None:
                    self._idx += 1
                await asyncio.sleep(0.1 if self.leader is None else 0)
                continue
            self.leader = target
            return resp
        raise EventLogError(f"ownership service unavailable for {method}: {last_error}",
                            ErrorCode.NOT_CONTROLLER)


@dataclass
class PartitionInfo:
    tp: TopicPartition
    leader: int
    leader_epoch: int
    replicas: list[int]
    status: str


class MetadataCache:
    """Topic -> partitions -> leader, refreshed on demand (and on any routing error)."""

    def __init__(self, controller: ControllerClient) -> None:
        self.controller = controller
        self.brokers: dict[int, str] = {}
        self.alive: dict[int, bool] = {}
        self.topics: dict[str, int] = {}
        self.partitions: dict[TopicPartition, PartitionInfo] = {}
        self.version = -1
        self._lock = asyncio.Lock()
        self._last_refresh = 0.0

    async def refresh(self, min_interval: float = 0.05) -> None:
        async with self._lock:
            if time.monotonic() - self._last_refresh < min_interval:
                return                                  # coalesce bursts of refresh requests
            resp = await self.controller.call("GetMetadata", pb.GetMetadataRequest())
            self.brokers = {b.id: f"{b.host}:{b.port}" for b in resp.brokers}
            self.alive = {b.id: b.alive for b in resp.brokers}
            self.topics = {t.name: len(t.partitions) for t in resp.topics}
            self.partitions = {
                TopicPartition(ps.topic, ps.partition): PartitionInfo(
                    TopicPartition(ps.topic, ps.partition), ps.leader, ps.leader_epoch,
                    list(ps.replicas), ps.status)
                for t in resp.topics for ps in t.partitions}
            self.version = resp.metadata_version
            self._last_refresh = time.monotonic()

    async def num_partitions(self, topic: str) -> int:
        if topic not in self.topics:
            await self.refresh(min_interval=0)
        if topic not in self.topics:
            raise UnknownTopicOrPartitionError(f"unknown topic {topic}")
        return self.topics[topic]

    def leader(self, tp: TopicPartition) -> tuple[str, int] | None:
        """(broker target, leader epoch) or None if the partition has no leader right now."""
        info = self.partitions.get(tp)
        if info is None or info.leader < 0 or info.status != "ONLINE":
            return None
        target = self.brokers.get(info.leader)
        return (target, info.leader_epoch) if target else None


def raise_for(code: int, message: str = "") -> None:
    if code != ErrorCode.NONE:
        raise error_for(code, message)
