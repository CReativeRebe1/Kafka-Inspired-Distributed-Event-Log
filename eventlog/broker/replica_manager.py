"""ReplicaManager: owns every partition replica hosted by a broker and applies leadership."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from pathlib import Path

from eventlog.broker.fetcher import ReplicaFetcher
from eventlog.broker.partition import Partition
from eventlog.broker.truncation import TRUNCATION_STRATEGIES
from eventlog.common.config import ClusterConfig
from eventlog.common.errors import UnknownTopicOrPartitionError
from eventlog.common.rpc import ChannelPool
from eventlog.common.types import TopicPartition
from eventlog.common.util import cancel_and_wait, spawn

log = logging.getLogger("replica_manager")


class ReplicaManager:
    CHECKPOINT_INTERVAL = 0.5

    def __init__(self, broker_id: int, cluster: ClusterConfig, data_dir: Path, pool: ChannelPool,
                 lease_valid: Callable[[], bool]) -> None:
        self.broker_id = broker_id
        self.cluster = cluster
        self.data_dir = Path(data_dir)
        self.pool = pool
        self.lease_valid = lease_valid
        self.partitions: dict[TopicPartition, Partition] = {}
        self.broker_targets: dict[int, str] = {b.id: b.target for b in cluster.brokers}
        self.metadata_version = -1
        self._ckpt_task: asyncio.Task | None = None

    async def start(self) -> None:
        self._ckpt_task = spawn(self._checkpoint_loop(), "hw-checkpoint", log)

    async def stop(self) -> None:
        await cancel_and_wait(self._ckpt_task)
        for p in self.partitions.values():
            await p.close()

    # ------------------------------------------------------------------ partitions
    def get(self, tp: TopicPartition) -> Partition:
        p = self.partitions.get(tp)
        if p is None:
            raise UnknownTopicOrPartitionError(f"{tp} not hosted on broker {self.broker_id}")
        return p

    def get_or_load(self, tp: TopicPartition) -> Partition:
        """Open the local replica (recovering it from disk if it exists)."""
        p = self.partitions.get(tp)
        if p is None:
            p = Partition(tp, self.broker_id, self.data_dir, self.cluster.storage, self.lease_valid,
                          TRUNCATION_STRATEGIES[self.cluster.replication.truncation]())
            self.partitions[tp] = p
            log.info("%s: opened replica (LEO %d, HW %d, last epoch %d)", tp,
                     p.log.log_end_offset, p.hw, p.log.last_epoch)
        return p

    def _fetcher(self, p: Partition) -> ReplicaFetcher:
        return ReplicaFetcher(p, self.pool, lambda b: self.broker_targets[b],
                              self.cluster.timing.replica_fetch_wait_ms)

    # ------------------------------------------------------------------ leadership
    async def apply_partition_state(self, topic: str, partition: int, leader: int, epoch: int,
                                    replicas: list[int], status: str) -> None:
        """Idempotently move a replica to the role the controller decided. Stale updates
        (epoch older than what we know) are ignored."""
        if self.broker_id not in replicas:
            return
        tp = TopicPartition(topic, partition)
        p = self.get_or_load(tp)
        if epoch < p.leader_epoch or epoch < p.fenced_epoch:
            return
        if status != "ONLINE" or leader < 0:
            if epoch > p.leader_epoch:
                await p.fence(epoch)
            return
        if epoch == p.leader_epoch and p.role.name != "offline" and p.leader_id == leader:
            return                                        # already in the right role
        if leader == self.broker_id:
            await p.become_leader(epoch, replicas)
        else:
            await p.become_follower(epoch, leader, replicas, self._fetcher)

    def update_brokers(self, brokers) -> None:
        for b in brokers:
            self.broker_targets[b.id] = f"{b.host}:{b.port}"

    # ------------------------------------------------------------------ background
    async def _checkpoint_loop(self) -> None:
        while True:
            await asyncio.sleep(self.CHECKPOINT_INTERVAL)
            for p in list(self.partitions.values()):
                try:
                    p.checkpoint()
                except OSError as e:
                    log.warning("%s: HW checkpoint failed: %s", p.tp, e)
