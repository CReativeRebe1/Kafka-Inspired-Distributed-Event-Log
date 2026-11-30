"""Leader-epoch truncation (Phase 2, KIP-101) vs the write-up's truncate-to-high-watermark rule.

Replicas are real ``Partition`` objects on disk; the network is replaced by direct calls:
a follower "fetch" is ``leader.fetch(offset=follower LEO, replica_id=...)`` followed by
``append_replicated``, exactly what ``ReplicaFetcher`` does over gRPC.
"""
import asyncio

import pytest

from eventlog.broker.partition import Partition
from eventlog.broker.truncation import HighWatermarkTruncation, LeaderEpochTruncation
from eventlog.common.config import StorageConfig
from eventlog.common.types import TopicPartition
from eventlog.controller.strategies import choose_leader
from eventlog.storage.epoch_cache import LeaderEpochCache
from eventlog.storage.log import PartitionLog
from eventlog.storage.record import Record, to_consumer_records

CFG = StorageConfig(fsync="never")
TP = TopicPartition("t", 0)


def replica(tmp_path, broker: int, strategy=None) -> Partition:
    return Partition(TP, broker, tmp_path / f"b{broker}", CFG, lambda: True, strategy)


def values(p: Partition) -> list[bytes]:
    return [r.value for r in to_consumer_records("t", 0, p.log.read(0, 1 << 30), 0)]


async def pull(follower: Partition, leader: Partition, epoch: int) -> None:
    """One follower fetch round trip (the fetch offset also acknowledges what it has)."""
    data = await leader.fetch(follower.log.log_end_offset, 1 << 20, follower.broker_id, epoch, 0)
    follower.log.append_replicated(data)
    follower.set_hw(min(leader.hw, follower.log.log_end_offset))


async def rejoin(follower: Partition, leader: Partition, leader_epoch: int) -> None:
    """What ReplicaFetcher.reconcile() does before fetching from a (new) leader."""
    off = await follower.truncation.truncation_offset(
        follower, lambda e: leader.offset_for_epoch(e, leader_epoch))
    follower.truncate_divergent(off, follower.truncation.name)


# ============================================================================ epoch cache
def test_epoch_cache_lookup_truncate_persist(tmp_path):
    c = LeaderEpochCache(tmp_path)
    for e, o in ((0, 0), (2, 10), (5, 30)):
        c.assign(e, o)
    c.assign(2, 99)                                       # older/equal epoch: ignored
    assert c.entries == [(0, 0), (2, 10), (5, 30)]
    assert c.end_offset_for(0, 50) == (0, 10)
    assert c.end_offset_for(3, 50) == (2, 30)              # largest epoch <= 3 is 2, ends where 5 starts
    assert c.end_offset_for(5, 50) == (5, 50)              # latest epoch ends at the LEO
    assert LeaderEpochCache(tmp_path).entries == c.entries  # persisted
    c.truncate_from(30)
    assert c.entries == [(0, 0), (2, 10)]
    empty = LeaderEpochCache(tmp_path / "x")
    assert empty.end_offset_for(4, 7) == (-1, 7)
    (tmp_path / "y").mkdir()
    late = LeaderEpochCache(tmp_path / "y")
    late.assign(6, 12)
    assert late.end_offset_for(3, 20) == (-1, 12)          # leader only has newer epochs


def test_partition_log_maintains_and_rebuilds_cache(tmp_path):
    log = PartitionLog(tmp_path, CFG)
    log.append_as_leader([], 1, is_control=True)           # epoch 1 marker at 0
    log.append_as_leader([Record(b"a"), Record(b"b")], 1)
    log.append_as_leader([], 3, is_control=True)           # epoch 3 marker at 3
    log.append_as_leader([Record(b"c")], 3)
    assert log.epochs.entries == [(1, 0), (3, 3)]
    log.truncate_to(3)
    assert log.epochs.entries == [(1, 0)]
    log.append_as_leader([], 4, is_control=True)
    log.close()
    (tmp_path / LeaderEpochCache.FILE).unlink()             # lost checkpoint -> rebuilt from headers
    log2 = PartitionLog(tmp_path, CFG)
    assert log2.epochs.entries == [(1, 0), (4, 3)]


# ============================================================================ divergence
async def test_old_leader_drops_only_its_uncommitted_tail(tmp_path):
    a, b = replica(tmp_path, 1), replica(tmp_path, 2)
    await a.become_leader(1, [1, 2])
    task = asyncio.create_task(a.produce([Record(b"c1")], 1, 2))
    await asyncio.sleep(0)
    await pull(b, a, 1)
    await pull(b, a, 1)
    await task                                             # c1 committed on a and b
    a.log.append_as_leader([Record(b"lost-1"), Record(b"lost-2")], 1)   # never replicated
    # b becomes leader in epoch 2 and writes new data at the same offsets
    await b.become_leader(2, [1, 2])
    b.log.append_as_leader([Record(b"new")], 2)
    await a.fence(2)
    await rejoin(a, b, 2)
    assert values(a) == [b"c1"]                            # divergent tail removed, c1 kept
    await pull(a, b, 2)
    assert values(a) == values(b) == [b"c1", b"new"]
    assert a.log.read(0, 1 << 30) == b.log.read(0, 1 << 30)   # byte-identical again


async def test_follower_with_epoch_unknown_to_leader(tmp_path):
    """a led epoch 2 briefly (uncommitted), c won epoch 3 without ever seeing epoch 2."""
    a, c = replica(tmp_path, 1), replica(tmp_path, 3)
    await a.become_leader(1, [1, 3])
    task = asyncio.create_task(a.produce([Record(b"c1")], 1, 2))
    await asyncio.sleep(0)
    await pull(c, a, 1)
    await pull(c, a, 1)
    await task
    a.log.append_as_leader([], 2, is_control=True)         # a's epoch-2 marker + data, never replicated
    a.log.append_as_leader([Record(b"epoch2-junk")], 2)
    await c.become_leader(3, [1, 3])
    await a.fence(3)
    await rejoin(a, c, 3)
    assert values(a) == [b"c1"] and a.log.log_end_offset == 2 and a.log.epochs.latest_epoch == 1


# ============================================================================ KIP-101 scenario
async def double_failure(tmp_path, strategy) -> tuple[bool, list[bytes]]:
    """Returns (was m2 acknowledged to the producer, log of the leader elected afterwards)."""
    a = replica(tmp_path, 1, strategy())
    b = replica(tmp_path, 2, strategy())
    c = replica(tmp_path, 3, strategy())
    await a.become_leader(1, [1, 2, 3])
    # m1: on all three replicas, committed
    t = asyncio.create_task(a.produce([Record(b"m1")], 1, 2))
    await asyncio.sleep(0)
    for f in (b, c, b, c):
        await pull(f, a, 1)
    await t
    # m2: b stores it and acknowledges it -> HW passes m2 -> the producer gets its ack.
    t = asyncio.create_task(a.produce([Record(b"m2")], 1, 2))
    await asyncio.sleep(0)
    await pull(b, a, 1)                                   # b now holds m2, still believes HW = 2
    stale_hw = b.hw
    await a.fetch(b.log.log_end_offset, 1 << 20, 2, 1, 0)  # b's next fetch acknowledges m2
    await t
    acked = a.hw > 2
    # ...but b crashes before learning the new HW (its checkpoint still says the old one),
    # while c is lagging and never received m2.
    b.checkpoint(force=True)
    await b.close()
    b = replica(tmp_path, 2, strategy())
    assert b.hw == stale_hw < a.hw
    # b restarts and rejoins as a follower of a ...
    await rejoin(b, a, 1)
    # ... and then the leader a crashes. The controller fences b and c (a majority) and elects
    # the most up-to-date one: max (last_epoch, LEO).
    winner_id = choose_leader({2: (b.log.last_epoch, b.log.log_end_offset),
                               3: (c.log.last_epoch, c.log.log_end_offset)}, [1, 2, 3])
    winner = b if winner_id == 2 else c
    return acked, values(winner)


async def test_kip101_double_failure_loses_committed_record_with_hw_truncation(tmp_path):
    acked, log = await double_failure(tmp_path, HighWatermarkTruncation)
    assert acked                                          # the producer was told m2 is safe ...
    assert b"m2" not in log                               # ... and it is gone: the Phase 1 limitation


async def test_kip101_double_failure_keeps_committed_record_with_leader_epoch(tmp_path):
    acked, log = await double_failure(tmp_path, LeaderEpochTruncation)
    assert acked
    assert log == [b"m1", b"m2"]                          # leader-epoch truncation keeps it


@pytest.mark.parametrize("strategy", [HighWatermarkTruncation, LeaderEpochTruncation])
async def test_both_strategies_agree_without_double_failure(tmp_path, strategy):
    a, b = replica(tmp_path, 1, strategy()), replica(tmp_path, 2, strategy())
    await a.become_leader(1, [1, 2])
    t = asyncio.create_task(a.produce([Record(b"x")], 1, 2))
    await asyncio.sleep(0)
    await pull(b, a, 1)
    await pull(b, a, 1)
    await t
    await rejoin(b, a, 1)
    assert values(b) == [b"x"]
