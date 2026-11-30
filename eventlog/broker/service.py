"""gRPC adapter for a broker (protobuf <-> ReplicaManager / Partition)."""
from __future__ import annotations

import logging

from eventlog.broker.replica_manager import ReplicaManager
from eventlog.common.errors import ErrorCode, EventLogError
from eventlog.common.rpc import wire
from eventlog.common.types import TopicPartition
from eventlog.proto import eventlog_pb2 as pb
from eventlog.proto import eventlog_pb2_grpc as pbg
from eventlog.storage.record import Record

log = logging.getLogger("broker.rpc")

DEFAULT_PRODUCE_TIMEOUT = 5.0


class BrokerServicer(pbg.BrokerServiceServicer):
    def __init__(self, broker_id: int, replicas: ReplicaManager, lease_valid) -> None:
        self.broker_id = broker_id
        self.replicas = replicas
        self.lease_valid = lease_valid

    async def Produce(self, request, context):
        try:
            p = self.replicas.get(TopicPartition(request.topic, request.partition))
            records = [Record(r.value, r.key if r.has_key else None, r.timestamp_ms)
                       for r in request.records]
            timeout = request.timeout_ms / 1000 if request.timeout_ms > 0 else DEFAULT_PRODUCE_TIMEOUT
            base, _last = await p.produce(records, request.leader_epoch, timeout)
            return pb.ProduceResponse(base_offset=base, high_watermark=p.hw, leader_epoch=p.leader_epoch)
        except EventLogError as e:
            return pb.ProduceResponse(error=wire(e.code), message=str(e))

    async def Fetch(self, request, context):
        try:
            p = self.replicas.get(TopicPartition(request.topic, request.partition))
            data = await p.fetch(request.offset, request.max_bytes or (1 << 20), request.replica_id,
                                 request.leader_epoch, request.max_wait_ms / 1000)
            return pb.FetchResponse(high_watermark=p.hw, log_end_offset=p.log.log_end_offset,
                                    records=data, leader_epoch=p.leader_epoch)
        except EventLogError as e:
            known = self.replicas.partitions.get(TopicPartition(request.topic, request.partition))
            return pb.FetchResponse(error=wire(e.code),
                                    log_end_offset=known.log.log_end_offset if known else 0,
                                    high_watermark=known.hw if known else 0)

    async def FenceReplica(self, request, context):
        p = self.replicas.get_or_load(TopicPartition(request.topic, request.partition))
        await p.fence(request.new_epoch)
        return pb.FenceReplicaResponse(last_epoch=p.log.last_epoch, log_end_offset=p.log.log_end_offset,
                                       high_watermark=p.hw)

    async def OffsetForLeaderEpoch(self, request, context):
        try:
            p = self.replicas.get(TopicPartition(request.topic, request.partition))
            epoch, end = await p.offset_for_epoch(request.leader_epoch, request.current_leader_epoch)
            return pb.OffsetForLeaderEpochResponse(leader_epoch=epoch, end_offset=end)
        except EventLogError as e:
            return pb.OffsetForLeaderEpochResponse(error=wire(e.code), leader_epoch=-1, end_offset=-1)

    async def UpdateLeadership(self, request, context):
        for ps in request.partitions:
            await self.replicas.apply_partition_state(ps.topic, ps.partition, ps.leader, ps.leader_epoch,
                                                      list(ps.replicas), ps.status)
        return pb.UpdateLeadershipResponse(error=wire(ErrorCode.NONE))

    async def DescribePartitions(self, request, context):
        out = []
        for tp in sorted(self.replicas.partitions):
            d = self.replicas.partitions[tp].describe()
            out.append(pb.ReplicaStatus(
                topic=d["topic"], partition=d["partition"], role=d["role"], leader_epoch=d["leader_epoch"],
                leader=d["leader"], log_end_offset=d["log_end_offset"], high_watermark=d["high_watermark"],
                last_epoch=d["last_epoch"],
                followers=[pb.FollowerProgress(broker_id=b, log_end_offset=o) for b, o in d["followers"].items()]))
        return pb.DescribePartitionsResponse(broker_id=self.broker_id, lease_valid=self.lease_valid(),
                                             partitions=out)
