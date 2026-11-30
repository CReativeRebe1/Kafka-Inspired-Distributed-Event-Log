"""Leader-side commit rules, tested without any network: followers are simulated by calling
``fetch(replica_id=...)`` directly, which is exactly what their FetchRequests do."""
import asyncio

import pytest

from eventlog.broker.partition import LeaderRole, OfflineRole, Partition
from eventlog.common.config import StorageConfig
from eventlog.common.errors import (
    FencedEpochError,
    LeaseExpiredError,
    NotLeaderError,
    RequestTimedOutError,
    UnknownLeaderEpochError,
)
from eventlog.common.types import TopicPartition
from eventlog.storage.record import Record, to_consumer_records

CFG = StorageConfig(fsync="never")


def make(tmp_path, lease=lambda: True, broker=1):
    return Partition(TopicPartition("t", 0), broker, tmp_path / f"b{broker}", CFG, lease)


async def test_hw_needs_majority_and_epoch_marker(tmp_path):
    p = make(tmp_path)
    await p.become_leader(epoch=1, replicas=[1, 2, 3])
    assert isinstance(p.role, LeaderRole) and p.log.log_end_offset == 1   # marker at offset 0
    assert p.hw == 0
    task = asyncio.create_task(p.produce([Record(b"a"), Record(b"b")], 1, timeout=2))
    await asyncio.sleep(0.01)
    assert p.hw == 0 and not task.done()            # only the leader has it
    await p.fetch(3, 1 << 20, replica_id=2, req_epoch=1, max_wait=0)   # follower 2 has offsets < 3
    assert p.hw == 3                                 # leader + follower 2 = majority
    assert await task == (1, 2)
    # consumers never see beyond HW, and never see the control marker
    p.log.append_as_leader([Record(b"uncommitted")], 1)
    data = await p.fetch(0, 1 << 20, replica_id=-1, req_epoch=-1, max_wait=0)
    assert [r.value for r in to_consumer_records("t", 0, data, 0)] == [b"a", b"b"]


async def test_old_epoch_data_not_committed_until_marker_replicated(tmp_path):
    p = make(tmp_path)
    p.log.append_as_leader([Record(b"old")], 1)      # inherited from an earlier epoch
    await p.become_leader(epoch=2, replicas=[1, 2, 3])
    # follower 2 has the old record but not the new epoch's marker (offset 1)
    await p.fetch(1, 1 << 20, replica_id=2, req_epoch=2, max_wait=0)
    assert p.hw == 0
    await p.fetch(2, 1 << 20, replica_id=2, req_epoch=2, max_wait=0)
    assert p.hw == 2


async def test_acks_timeout_when_no_majority(tmp_path):
    p = make(tmp_path)
    await p.become_leader(1, [1, 2, 3])
    with pytest.raises(RequestTimedOutError):
        await p.produce([Record(b"x")], 1, timeout=0.05)


async def test_epoch_and_lease_fencing(tmp_path):
    lease = {"ok": True}
    p = make(tmp_path, lease=lambda: lease["ok"])
    await p.become_leader(5, [1])
    assert (await p.produce([Record(b"x")], 5, 1))[0] == 1            # RF=1 commits at once
    with pytest.raises(FencedEpochError):
        await p.produce([Record(b"x")], 4, 1)
    with pytest.raises(UnknownLeaderEpochError):
        await p.produce([Record(b"x")], 6, 1)
    lease["ok"] = False
    with pytest.raises(LeaseExpiredError):
        await p.produce([Record(b"x")], 5, 1)
    lease["ok"] = True
    await p.fence(6)
    assert isinstance(p.role, OfflineRole)
    with pytest.raises(NotLeaderError):
        await p.produce([Record(b"x")], 5, 1)


async def test_waiters_fail_on_leadership_loss(tmp_path):
    p = make(tmp_path)
    await p.become_leader(1, [1, 2, 3])
    task = asyncio.create_task(p.produce([Record(b"x")], 1, timeout=5))
    await asyncio.sleep(0.01)
    await p.fence(2)
    with pytest.raises(NotLeaderError):
        await task


async def test_hw_and_epochs_survive_restart(tmp_path):
    p = make(tmp_path)
    await p.become_leader(3, [1])
    await p.produce([Record(b"x")], 3, 1)
    await p.close()
    p2 = make(tmp_path)
    assert (p2.hw, p2.leader_epoch, p2.log.last_epoch) == (2, 3, 3)
