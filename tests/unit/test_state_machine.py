from eventlog.common.errors import ErrorCode
from eventlog.controller.state import (
    ELECTING,
    OFFLINE,
    ONLINE,
    ClusterState,
    Command,
    CommitOffsets,
    CompleteRebalance,
    CreateTopic,
    MarkOffline,
    RegisterBroker,
    ReserveEpoch,
    SetLeader,
    execute,
)


def run(state, cmd):
    # always go through serialisation, exactly as the Raft log does
    return execute(state, Command.from_payload(cmd.to_payload()).to_payload())


def make():
    s = ClusterState()
    for b in (1, 2, 3):
        run(s, RegisterBroker(b, "h", 9000 + b))
    assert run(s, CreateTopic("t", [[1, 2, 3], [2, 3, 1]])) == ErrorCode.NONE
    return s


def test_create_topic_and_duplicate():
    s = make()
    p = s.partitions[("t", 0)]
    assert (p.leader, p.leader_epoch, p.status) == (1, 0, ONLINE)
    assert run(s, CreateTopic("t", [[1]])) == ErrorCode.TOPIC_ALREADY_EXISTS


def test_election_commands_are_epoch_guarded():
    s = make()
    v = s.metadata_version
    assert run(s, ReserveEpoch("t", 0, expected_epoch=0)) == 1
    p = s.partitions[("t", 0)]
    assert (p.leader, p.leader_epoch, p.status) == (-1, 1, ELECTING) and s.metadata_version > v
    assert run(s, ReserveEpoch("t", 0, expected_epoch=0)) == -1          # stale reservation
    assert run(s, SetLeader("t", 0, leader=9, epoch=1)) is False         # not a replica
    assert run(s, SetLeader("t", 0, leader=2, epoch=0)) is False         # wrong epoch
    assert run(s, SetLeader("t", 0, leader=2, epoch=1)) is True
    assert run(s, SetLeader("t", 0, leader=3, epoch=1)) is False         # already ONLINE
    assert (p.leader, p.status) == (2, ONLINE)


def test_mark_offline():
    s = make()
    e = run(s, ReserveEpoch("t", 1, 0))
    assert run(s, MarkOffline("t", 1, e)) is True
    assert s.partitions[("t", 1)].status == OFFLINE
    e2 = run(s, ReserveEpoch("t", 1, e))
    assert e2 == e + 1 and run(s, SetLeader("t", 1, 3, e2)) is True


def test_offset_commit_fencing_by_generation_and_ownership():
    s = make()
    assert run(s, CompleteRebalance("g", 1, "range", {"m1": "c"}, {"m1": ["t"]},
                                    {"m1": [["t", 0], ["t", 1]]})) is True
    assert run(s, CommitOffsets("g", "m1", 1, [["t", 0, 5]])) == ErrorCode.NONE
    assert s.offsets[("g", "t", 0)] == 5
    # rebalance: m2 now owns partition 1, generation 2
    assert run(s, CompleteRebalance("g", 3, "range", {}, {}, {})) is False   # must be gen+1
    assert run(s, CompleteRebalance("g", 2, "range", {"m1": "c", "m2": "c"}, {"m1": ["t"], "m2": ["t"]},
                                    {"m1": [["t", 0]], "m2": [["t", 1]]})) is True
    assert run(s, CommitOffsets("g", "m1", 1, [["t", 0, 9]])) == ErrorCode.ILLEGAL_GENERATION   # zombie
    assert run(s, CommitOffsets("g", "m1", 2, [["t", 1, 9]])) == ErrorCode.NOT_PARTITION_OWNER
    assert run(s, CommitOffsets("g", "zz", 2, [["t", 1, 9]])) == ErrorCode.UNKNOWN_MEMBER
    assert run(s, CommitOffsets("g", "m2", 2, [["t", 1, 9]])) == ErrorCode.NONE
    assert s.offsets[("g", "t", 0)] == 5 and s.offsets[("g", "t", 1)] == 9
