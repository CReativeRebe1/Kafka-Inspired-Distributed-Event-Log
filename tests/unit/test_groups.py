import asyncio

from eventlog.common.config import TimingConfig
from eventlog.common.errors import ErrorCode
from eventlog.common.types import TopicPartition
from eventlog.controller.consensus import InMemoryConsensusLog
from eventlog.controller.groups import GroupCoordinator, GroupState
from eventlog.controller.state import CreateTopic

FAST = TimingConfig(rebalance_delay_ms=50, group_session_timeout_ms=400)


async def setup():
    log = InMemoryConsensusLog()
    await log.submit(CreateTopic("t", [[1], [1], [1], [1]]))
    return log, GroupCoordinator(log, FAST)


async def test_join_rebalance_assign_and_fence():
    log, gc = await setup()
    m1, gen1, a1 = await gc.join("g", "", "c1", ["t"], 400)
    assert gen1 == 1 and len(a1) == 4
    # second member joins -> both must rejoin; first one learns via heartbeat
    j2 = asyncio.create_task(gc.join("g", "", "c2", ["t"], 400))
    await asyncio.sleep(0.01)
    assert gc.heartbeat("g", m1, gen1) == ErrorCode.REBALANCE_IN_PROGRESS
    # the old owner may still commit with the current generation before rejoining
    assert await gc.commit("g", m1, gen1, [(TopicPartition("t", 3), 7)]) == ErrorCode.NONE
    _, gen2, a1b = await gc.join("g", m1, "c1", ["t"], 400)
    m2, gen2b, a2 = await j2
    assert gen2 == gen2b == 2
    assert sorted(a1b + a2) == [TopicPartition("t", p) for p in range(4)] and len(a1b) == 2
    assert gc.heartbeat("g", m1, gen2) == ErrorCode.NONE
    # zombie commit with the old generation is rejected
    assert await gc.commit("g", m1, gen1, [(a1b[0], 1)]) == ErrorCode.ILLEGAL_GENERATION
    # committing a partition now owned by m2 is rejected
    assert await gc.commit("g", m1, gen2, [(a2[0], 1)]) == ErrorCode.NOT_PARTITION_OWNER
    assert gc.fetch_offsets("g", [TopicPartition("t", 3)]) == [(TopicPartition("t", 3), 7)]


async def test_dead_member_is_expired_and_partitions_reassigned():
    log, gc = await setup()
    m1, _, _ = await gc.join("g", "", "c1", ["t"], 400)
    j2 = asyncio.create_task(gc.join("g", "", "c2", ["t"], 400))
    await asyncio.sleep(0.01)
    await gc.join("g", m1, "c1", ["t"], 400)
    m2, gen, _ = await j2
    # m1 stops heartbeating (crash); m2 keeps going
    for _ in range(12):
        await asyncio.sleep(0.05)
        gc.heartbeat("g", m2, gen)
        gc.expire_members()
    assert m1 not in gc.groups["g"].members
    assert gc.heartbeat("g", m2, gen) == ErrorCode.REBALANCE_IN_PROGRESS
    _, gen3, a = await gc.join("g", m2, "c2", ["t"], 400)
    assert gen3 == gen + 1 and len(a) == 4


async def test_leave_and_failover_rebuild():
    log, gc = await setup()
    m1, gen, a = await gc.join("g", "", "c1", ["t"], 400)
    gc2 = GroupCoordinator(log, FAST)        # a new controller leader
    gc2.load_from_state()
    g = gc2.groups["g"]
    assert g.state == GroupState.STABLE and g.generation == gen and g.assignment[m1] == a
    assert gc2.heartbeat("g", m1, gen) == ErrorCode.NONE
    assert gc2.leave("g", m1) == ErrorCode.NONE
    for _ in range(20):
        await asyncio.sleep(0.05)
        if gc2.groups["g"].state == GroupState.EMPTY:
            break
    assert gc2.groups["g"].state == GroupState.EMPTY
    assert log.state.groups["g"].generation == gen + 1     # empty generation fences zombies
