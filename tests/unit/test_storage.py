import pytest

from eventlog.common.config import StorageConfig
from eventlog.common.errors import CorruptRecordError, OffsetOutOfRangeError
from eventlog.storage.log import Checkpoint, PartitionLog
from eventlog.storage.record import Record, RecordBatch, decode_batch, iter_batches, to_consumer_records

SMALL = StorageConfig(segment_bytes=2048, index_interval_bytes=256, fsync="never")


def recs(n, prefix="v"):
    return [Record(f"{prefix}{i}".encode(), f"k{i}".encode() if i % 2 else None, i) for i in range(n)]


def test_batch_roundtrip_and_crc():
    b = RecordBatch(10, 3, recs(5), timestamp_ms=99)
    raw = b.encode()
    d = decode_batch(raw)
    assert (d.base_offset, d.leader_epoch, d.last_offset, d.is_control) == (10, 3, 14, False)
    assert [r.value for r in d.records] == [r.value for r in b.records]
    assert d.records[0].key is None and d.records[1].key == b"k1"
    corrupted = bytearray(raw)
    corrupted[-1] ^= 0xFF
    with pytest.raises(CorruptRecordError):
        decode_batch(bytes(corrupted))


def test_control_batch_occupies_one_offset():
    raw = RecordBatch.control(7, 2).encode()
    d = decode_batch(raw)
    assert d.is_control and d.base_offset == 7 and d.next_offset == 8
    assert to_consumer_records("t", 0, raw, 0) == []


def test_append_read_offsets_dense(tmp_path):
    log = PartitionLog(tmp_path, SMALL)
    assert log.append_as_leader(recs(3), 0) == (0, 2)
    assert log.append_as_leader(recs(2), 0) == (3, 4)
    assert log.log_end_offset == 5
    out = to_consumer_records("t", 0, log.read(0), 0)
    assert [r.offset for r in out] == [0, 1, 2, 3, 4]
    # starting in the middle of a batch filters earlier records
    assert [r.offset for r in to_consumer_records("t", 0, log.read(1), 1)] == [1, 2, 3, 4]
    # upper bound (= high watermark) excludes batches that are not fully below it
    assert [r.offset for r in to_consumer_records("t", 0, log.read(0, upper_offset=3), 0)] == [0, 1, 2]
    assert log.read(5) == b""
    with pytest.raises(OffsetOutOfRangeError):
        log.read(6)


def test_segment_roll_and_reopen(tmp_path):
    log = PartitionLog(tmp_path, SMALL)
    for i in range(60):
        log.append_as_leader(recs(2, f"b{i}-"), i // 20)
    assert len(log.segments) > 1
    leo, epoch = log.log_end_offset, log.last_epoch
    log.close()
    log2 = PartitionLog(tmp_path, SMALL)
    assert (log2.log_end_offset, log2.last_epoch) == (leo, epoch) == (120, 2)
    got = to_consumer_records("t", 0, log2.read(0, max_bytes=1 << 30), 0)
    assert [r.offset for r in got] == list(range(120))
    # read from an offset in a later segment via the sparse index
    got = to_consumer_records("t", 0, log2.read(101, max_bytes=1 << 30), 101)
    assert got[0].offset == 101 and got[0].value == b"b50-1"


def test_torn_write_is_truncated_on_recovery(tmp_path):
    log = PartitionLog(tmp_path, SMALL)
    log.append_as_leader(recs(3), 0)
    log.append_as_leader(recs(3), 1)
    seg = log.active.log_path
    log.close()
    data = seg.read_bytes()
    seg.write_bytes(data[:-5])                       # crash in the middle of the 2nd batch
    log2 = PartitionLog(tmp_path, SMALL)
    assert log2.log_end_offset == 3 and log2.last_epoch == 0
    assert log2.append_as_leader(recs(1), 2) == (3, 3)


def test_truncate_to(tmp_path):
    log = PartitionLog(tmp_path, SMALL)
    for i in range(40):
        log.append_as_leader(recs(1), i // 10)
    log.truncate_to(25)
    assert log.log_end_offset == 25 and log.last_epoch == 2
    assert log.append_as_leader(recs(1), 9) == (25, 25)
    log.truncate_to(3)
    assert log.log_end_offset == 3
    log.close()
    assert PartitionLog(tmp_path, SMALL).log_end_offset == 3


def test_append_replicated_is_byte_identical_and_idempotent(tmp_path):
    leader = PartitionLog(tmp_path / "l", SMALL)
    follower = PartitionLog(tmp_path / "f", SMALL)
    for _ in range(5):
        leader.append_as_leader(recs(3), 1)
    raw = leader.read(0, max_bytes=1 << 20)
    assert follower.append_replicated(raw) == 5
    assert follower.append_replicated(raw) == 0          # already present: skipped
    assert follower.read(0, 1 << 20) == raw
    assert follower.log_end_offset == leader.log_end_offset == 15
    assert [b.base_offset for b, _, _ in iter_batches(raw)] == [0, 3, 6, 9, 12]


def test_checkpoint_atomic(tmp_path):
    c = Checkpoint(tmp_path / "hw")
    assert c.read({"hw": 0}) == {"hw": 0}
    c.write({"hw": 42})
    assert c.read() == {"hw": 42}
