"""gRPC adapter for the ownership service (Adapter pattern: protobuf <-> domain calls)."""
from __future__ import annotations

import functools
import logging

from eventlog.common.errors import ErrorCode, EventLogError
from eventlog.common.rpc import wire
from eventlog.common.types import TopicPartition
from eventlog.controller.controller import Controller
from eventlog.controller.election import partition_state_pb
from eventlog.proto import eventlog_pb2 as pb
from eventlog.proto import eventlog_pb2_grpc as pbg

log = logging.getLogger("controller.rpc")


def _tp(m) -> TopicPartition:
    return TopicPartition(m.topic, m.partition)


def leader_only(response_cls):
    """Reject the call with NOT_CONTROLLER (+ leader hint) unless this node is the active leader;
    map domain/transport exceptions onto error codes."""

    def deco(fn):
        @functools.wraps(fn)
        async def wrapper(self: ControllerServicer, request, context):
            c = self.controller
            if not c.active:
                return response_cls(error=wire(ErrorCode.NOT_CONTROLLER), leader_hint=c.leader_hint())
            try:
                return await fn(self, request, context)
            except EventLogError as e:
                return response_cls(error=wire(e.code), leader_hint=c.leader_hint())
            except (ConnectionError, TimeoutError) as e:   # raft commit failed: probably deposed
                log.warning("%s failed: %s", fn.__name__, e)
                return response_cls(error=wire(ErrorCode.NOT_CONTROLLER), leader_hint=c.leader_hint())
        return wrapper
    return deco


class ControllerServicer(pbg.ControllerServiceServicer):
    def __init__(self, controller: Controller) -> None:
        self.controller = controller

    # ------------------------------------------------------------------ brokers
    @leader_only(pb.RegisterBrokerResponse)
    async def RegisterBroker(self, request, context):
        b = request.broker
        await self.controller.register_broker(b.id, b.host, b.port)
        return pb.RegisterBrokerResponse(
            metadata_version=self.controller.state.metadata_version,
            lease_ms=self.controller.timing.broker_lease_ms)

    @leader_only(pb.BrokerHeartbeatResponse)
    async def BrokerHeartbeat(self, request, context):
        code = self.controller.broker_heartbeat(request.broker_id)
        return pb.BrokerHeartbeatResponse(
            error=wire(code), metadata_version=self.controller.state.metadata_version,
            lease_ms=self.controller.timing.broker_lease_ms)

    @leader_only(pb.GetMetadataResponse)
    async def GetMetadata(self, request, context):
        c = self.controller
        st = c.state
        brokers = [pb.BrokerInfo(id=b.id, host=b.host, port=b.port, alive=c.detector.is_alive(b.id))
                   for b in sorted(st.brokers.values(), key=lambda b: b.id)]
        names = list(request.topics) or sorted(st.topics)
        topics = []
        for name in names:
            if name not in st.topics:
                continue
            parts = [partition_state_pb(st.partitions[(name, p)]) for p in range(st.topics[name])]
            topics.append(pb.TopicMetadata(name=name, partitions=parts))
        return pb.GetMetadataResponse(metadata_version=st.metadata_version, brokers=brokers, topics=topics)

    @leader_only(pb.CreateTopicResponse)
    async def CreateTopic(self, request, context):
        code, msg = await self.controller.create_topic(request.name, request.partitions,
                                                       request.replication_factor)
        return pb.CreateTopicResponse(error=wire(code), message=msg)

    async def ControllerStatus(self, request, context):
        c = self.controller
        s = c.consensus.status()
        return pb.ControllerStatusResponse(
            node_id=c.node.id, is_leader=c.active, leader=c.leader_hint(),
            term=int(s.get("term", 0) or 0), commit_index=int(s.get("commit_index", 0) or 0),
            metadata_version=c.state.metadata_version, raft_state=str(s.get("state", "")))

    # ------------------------------------------------------------------ consumer groups
    @leader_only(pb.JoinGroupResponse)
    async def JoinGroup(self, request, context):
        member_id, generation, assignment = await self.controller.groups.join(
            request.group_id, request.member_id, request.client_id, list(request.topics),
            request.session_timeout_ms)
        return pb.JoinGroupResponse(
            member_id=member_id, generation=generation,
            assignment=[pb.TopicPartition(topic=tp.topic, partition=tp.partition) for tp in assignment])

    @leader_only(pb.GroupHeartbeatResponse)
    async def GroupHeartbeat(self, request, context):
        code = self.controller.groups.heartbeat(request.group_id, request.member_id, request.generation)
        return pb.GroupHeartbeatResponse(error=wire(code))

    @leader_only(pb.LeaveGroupResponse)
    async def LeaveGroup(self, request, context):
        code = self.controller.groups.leave(request.group_id, request.member_id)
        return pb.LeaveGroupResponse(error=wire(code))

    @leader_only(pb.CommitOffsetsResponse)
    async def CommitOffsets(self, request, context):
        code = await self.controller.groups.commit(
            request.group_id, request.member_id, request.generation,
            [(_tp(o.tp), o.offset) for o in request.offsets])
        return pb.CommitOffsetsResponse(error=wire(code))

    @leader_only(pb.FetchOffsetsResponse)
    async def FetchOffsets(self, request, context):
        res = self.controller.groups.fetch_offsets(request.group_id, [_tp(t) for t in request.partitions])
        return pb.FetchOffsetsResponse(offsets=[
            pb.OffsetEntry(tp=pb.TopicPartition(topic=tp.topic, partition=tp.partition), offset=o)
            for tp, o in res])

    @leader_only(pb.DescribeGroupsResponse)
    async def DescribeGroups(self, request, context):
        groups = []
        for g in self.controller.groups.describe(list(request.group_ids)):
            members = [pb.GroupMember(member_id=m.member_id, client_id=m.client_id,
                                      assignment=[pb.TopicPartition(topic=tp.topic, partition=tp.partition)
                                                  for tp in g.assignment.get(m.member_id, [])])
                       for m in g.members.values()]
            offsets = [pb.OffsetEntry(tp=pb.TopicPartition(topic=tp.topic, partition=tp.partition), offset=o)
                       for tp, o in sorted(self.controller.groups.fetch_offsets(g.group_id, []))]
            groups.append(pb.GroupDescription(group_id=g.group_id, state=g.state.value,
                                              generation=g.generation, members=members,
                                              offsets=offsets, assignor=self.controller.groups.strategy.name))
        return pb.DescribeGroupsResponse(groups=groups)
