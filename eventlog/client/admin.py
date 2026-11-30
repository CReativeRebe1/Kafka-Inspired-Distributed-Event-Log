"""AdminClient: topic management and read-only cluster inspection (used by CLI and gateway)."""
from __future__ import annotations

import asyncio

from eventlog.client.cluster import ControllerClient, MetadataCache, raise_for
from eventlog.common.errors import ErrorCode
from eventlog.common.rpc import TRANSPORT_ERRORS, ChannelPool
from eventlog.proto import eventlog_pb2 as pb


class AdminClient:
    def __init__(self, bootstrap: list[str], pool: ChannelPool | None = None) -> None:
        self.bootstrap = list(bootstrap)
        self.pool = pool or ChannelPool()
        self._own_pool = pool is None
        self.controller = ControllerClient(bootstrap, self.pool)
        self.metadata = MetadataCache(self.controller)

    async def close(self) -> None:
        if self._own_pool:
            await self.pool.close()

    async def create_topic(self, name: str, partitions: int = 4, replication_factor: int = 3,
                           exist_ok: bool = False) -> None:
        resp = await self.controller.call("CreateTopic", pb.CreateTopicRequest(
            name=name, partitions=partitions, replication_factor=replication_factor))
        if exist_ok and resp.error == ErrorCode.TOPIC_ALREADY_EXISTS:
            return
        raise_for(resp.error, resp.message)

    async def describe_cluster(self) -> dict:
        resp = await self.controller.call("GetMetadata", pb.GetMetadataRequest())
        return {
            "metadata_version": resp.metadata_version,
            "brokers": [{"id": b.id, "host": b.host, "port": b.port, "alive": b.alive} for b in resp.brokers],
            "topics": {t.name: [{"partition": p.partition, "leader": p.leader, "leader_epoch": p.leader_epoch,
                                 "replicas": list(p.replicas), "status": p.status} for p in t.partitions]
                       for t in resp.topics},
        }

    async def controller_status(self, timeout: float = 1.0) -> list[dict]:
        """Ask every ownership-service node directly (works even without a leader)."""
        async def one(target: str) -> dict:
            try:
                s = await self.pool.controller(target).ControllerStatus(pb.ControllerStatusRequest(),
                                                                        timeout=timeout)
                return {"target": target, "up": True, "node_id": s.node_id, "is_leader": s.is_leader,
                        "raft_state": s.raft_state, "term": s.term, "commit_index": s.commit_index,
                        "leader": s.leader, "metadata_version": s.metadata_version}
            except TRANSPORT_ERRORS:
                return {"target": target, "up": False}
        return list(await asyncio.gather(*(one(t) for t in self.bootstrap)))

    async def describe_replicas(self, broker_targets: dict[int, str], timeout: float = 1.0) -> dict[int, dict]:
        """Per-broker replica state (role, LEO, HW, follower progress)."""
        async def one(bid: int, target: str):
            try:
                r = await self.pool.broker(target).DescribePartitions(pb.DescribePartitionsRequest(),
                                                                      timeout=timeout)
                return bid, {"up": True, "lease_valid": r.lease_valid, "partitions": [
                    {"topic": p.topic, "partition": p.partition, "role": p.role, "leader_epoch": p.leader_epoch,
                     "leader": p.leader, "log_end_offset": p.log_end_offset, "high_watermark": p.high_watermark,
                     "last_epoch": p.last_epoch,
                     "followers": {f.broker_id: f.log_end_offset for f in p.followers}}
                    for p in r.partitions]}
            except TRANSPORT_ERRORS:
                return bid, {"up": False, "partitions": []}
        return dict(await asyncio.gather(*(one(b, t) for b, t in broker_targets.items())))

    async def describe_groups(self, group_ids: list[str] | None = None) -> list[dict]:
        resp = await self.controller.call("DescribeGroups", pb.DescribeGroupsRequest(group_ids=group_ids or []))
        return [{"group_id": g.group_id, "state": g.state, "generation": g.generation, "assignor": g.assignor,
                 "members": [{"member_id": m.member_id, "client_id": m.client_id,
                              "assignment": [f"{t.topic}-{t.partition}" for t in m.assignment]} for m in g.members],
                 "offsets": {f"{o.tp.topic}-{o.tp.partition}": o.offset for o in g.offsets}}
                for g in resp.groups]
