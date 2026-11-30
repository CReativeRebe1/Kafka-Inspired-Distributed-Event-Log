"""Broker <-> ownership-service session: registration, heartbeats, lease, metadata pull.

Lease rule (prevents two active leaders in time): a heartbeat *sent* at time t that succeeds
extends the lease to ``t + lease_ms``. The controller declares a broker dead only after
``session_timeout_ms`` > ``lease_ms`` without heartbeats, measured from *receipt*
(>= t). So by the time a new leader can be elected, the old leader's lease has already
expired, and it has stopped serving reads and writes on its own, even if it is still
running and simply cut off from the controller.
"""
from __future__ import annotations

import asyncio
import logging
import time

from eventlog.broker.replica_manager import ReplicaManager
from eventlog.common.config import BrokerNodeConfig, ClusterConfig
from eventlog.common.errors import ErrorCode
from eventlog.common.rpc import TRANSPORT_ERRORS, ChannelPool
from eventlog.proto import eventlog_pb2 as pb

log = logging.getLogger("session")


class ControllerSession:
    def __init__(self, node: BrokerNodeConfig, cluster: ClusterConfig, pool: ChannelPool,
                 replicas: ReplicaManager) -> None:
        self.node = node
        self.cluster = cluster
        self.pool = pool
        self.replicas = replicas
        self.timing = cluster.timing
        self.targets = cluster.controller_targets
        self._target_idx = 0
        self._leader_target: str | None = None
        self.lease_until = 0.0
        self.registered = False
        self.known_version = -1

    # ------------------------------------------------------------------ lease
    def lease_valid(self) -> bool:
        return time.monotonic() < self.lease_until

    def _renew(self, sent_at: float, lease_ms: int) -> None:
        self.lease_until = max(self.lease_until, sent_at + (lease_ms or self.timing.broker_lease_ms) / 1000)

    # ------------------------------------------------------------------ controller discovery
    def _stub(self):
        target = self._leader_target or self.targets[self._target_idx % len(self.targets)]
        return target, self.pool.controller(target)

    def _redirect(self, hint: str, failed_target: str) -> None:
        if hint and hint != failed_target:
            self._leader_target = hint
        else:
            self._leader_target = None
            self._target_idx += 1

    # ------------------------------------------------------------------ main loop
    async def run(self) -> None:
        interval = self.timing.broker_heartbeat_ms / 1000
        while True:
            try:
                if not self.registered:
                    await self._register()
                else:
                    await self._heartbeat()
            except TRANSPORT_ERRORS:
                self._redirect("", self._leader_target or "")
            await asyncio.sleep(interval)

    async def _register(self) -> None:
        target, stub = self._stub()
        sent = time.monotonic()
        resp = await stub.RegisterBroker(pb.RegisterBrokerRequest(broker=pb.BrokerInfo(
            id=self.node.id, host=self.node.host, port=self.node.port)), timeout=5)
        if resp.error == ErrorCode.NOT_CONTROLLER:
            self._redirect(resp.leader_hint, target)
            return
        if resp.error == ErrorCode.NONE:
            self.registered = True
            self._leader_target = target
            self._renew(sent, resp.lease_ms)
            log.info("registered with controller %s (metadata v%d)", target, resp.metadata_version)
            await self.sync_metadata()

    async def _heartbeat(self) -> None:
        target, stub = self._stub()
        sent = time.monotonic()
        resp = await stub.BrokerHeartbeat(pb.BrokerHeartbeatRequest(
            broker_id=self.node.id, metadata_version=self.known_version),
            timeout=self.timing.broker_heartbeat_ms / 1000 * 2)
        if resp.error == ErrorCode.NOT_CONTROLLER:
            self._redirect(resp.leader_hint, target)
            return
        if resp.error == ErrorCode.INVALID_REQUEST:      # controller does not know us
            self.registered = False
            return
        if resp.error == ErrorCode.NONE:
            self._leader_target = target
            self._renew(sent, resp.lease_ms)
            if resp.metadata_version != self.known_version:
                await self.sync_metadata()

    async def sync_metadata(self) -> None:
        """Pull fallback for leadership changes (the controller also pushes them)."""
        target, stub = self._stub()
        resp = await stub.GetMetadata(pb.GetMetadataRequest(), timeout=5)
        if resp.error != ErrorCode.NONE:
            return
        self.replicas.update_brokers(resp.brokers)
        for t in resp.topics:
            for ps in t.partitions:
                await self.replicas.apply_partition_state(ps.topic, ps.partition, ps.leader,
                                                          ps.leader_epoch, list(ps.replicas), ps.status)
        self.known_version = resp.metadata_version
