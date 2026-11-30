"""Binary record-batch format (on disk == on the wire).

A *batch* is the unit of append, replication and CRC. Layout (big-endian)::

    base_offset   int64   offset of the first record in the batch
    length        int32   number of bytes that follow this field
    leader_epoch  int32   epoch of the leader that appended the batch (fencing / election)
    crc           uint32  CRC32 of every byte after this field
    attributes    int16   bit 0 = control batch (epoch-start marker, not user data)
    record_count  int32
    timestamp_ms  int64   append time of the batch
    records...    record_count x [ts int64 | key_len int32 | key | value_len int32 | value]
                  key_len == -1 encodes a null key

Followers copy batches byte-for-byte, so every replica stores identical bytes and the
leader's batch boundaries; consumers decode the same bytes the broker stores
(no re-encoding on the read path).
"""
from __future__ import annotations

import struct
import zlib
from collections.abc import Iterator
from dataclasses import dataclass, field

from eventlog.common.errors import CorruptRecordError

HEADER = struct.Struct(">qiiIhiq")
HEADER_SIZE = HEADER.size                       # 34 bytes
_LEN_PREFIX = 12                                # base_offset + length
_CRC_START = 20                                 # CRC covers bytes [20:]
_REC_HEAD = struct.Struct(">qi")
_INT32 = struct.Struct(">i")

ATTR_CONTROL = 0x1


@dataclass(frozen=True)
class Record:
    value: bytes
    key: bytes | None = None
    timestamp_ms: int = 0


@dataclass(frozen=True)
class ConsumerRecord:
    """A decoded record together with its position in the log."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    timestamp_ms: int
    leader_epoch: int


@dataclass
class RecordBatch:
    base_offset: int
    leader_epoch: int
    records: list[Record] = field(default_factory=list)
    is_control: bool = False
    timestamp_ms: int = 0

    @property
    def last_offset(self) -> int:
        return self.base_offset + max(len(self.records), 1) - 1

    @property
    def next_offset(self) -> int:
        return self.last_offset + 1

    # ------------------------------------------------------------------ codec
    def encode(self) -> bytes:
        body = bytearray()
        for r in self.records:
            key_len = -1 if r.key is None else len(r.key)
            body += _REC_HEAD.pack(r.timestamp_ms, key_len)
            if r.key is not None:
                body += r.key
            body += _INT32.pack(len(r.value))
            body += r.value
        count = len(self.records) if self.records else 1  # control batch occupies 1 offset
        attrs = ATTR_CONTROL if self.is_control else 0
        tail = struct.pack(">hiq", attrs, count, self.timestamp_ms) + bytes(body)
        crc = zlib.crc32(tail) & 0xFFFFFFFF
        length = 4 + 4 + len(tail)                       # leader_epoch + crc + tail
        return struct.pack(">qiiI", self.base_offset, length, self.leader_epoch, crc) + tail

    @staticmethod
    def control(base_offset: int, leader_epoch: int, timestamp_ms: int = 0) -> RecordBatch:
        return RecordBatch(base_offset, leader_epoch, [], is_control=True, timestamp_ms=timestamp_ms)


def batch_size_at(buf: bytes | memoryview, pos: int) -> int | None:
    """Total size of the batch starting at ``pos`` or ``None`` if the header is incomplete."""
    if len(buf) - pos < _LEN_PREFIX:
        return None
    (length,) = _INT32.unpack_from(buf, pos + 8)
    return _LEN_PREFIX + length


def peek_header(buf: bytes | memoryview, pos: int = 0) -> tuple[int, int, int, int]:
    """Return ``(base_offset, total_size, leader_epoch, record_count)`` without validating CRC."""
    base, length, epoch, _crc, _attrs, count, _ts = HEADER.unpack_from(buf, pos)
    return base, _LEN_PREFIX + length, epoch, count


def decode_batch(buf: bytes | memoryview, pos: int = 0, verify: bool = True) -> RecordBatch:
    base, length, epoch, crc, attrs, count, ts = HEADER.unpack_from(buf, pos)
    end = pos + _LEN_PREFIX + length
    if end > len(buf) or length < HEADER_SIZE - _LEN_PREFIX:
        raise CorruptRecordError(f"truncated batch at position {pos}")
    if verify and (zlib.crc32(bytes(buf[pos + _CRC_START:end])) & 0xFFFFFFFF) != crc:
        raise CorruptRecordError(f"CRC mismatch for batch at offset {base}")
    is_control = bool(attrs & ATTR_CONTROL)
    records: list[Record] = []
    p = pos + HEADER_SIZE
    if not is_control:
        for _ in range(count):
            rts, key_len = _REC_HEAD.unpack_from(buf, p)
            p += _REC_HEAD.size
            key = None
            if key_len >= 0:
                key = bytes(buf[p:p + key_len])
                p += key_len
            (vlen,) = _INT32.unpack_from(buf, p)
            p += 4
            records.append(Record(bytes(buf[p:p + vlen]), key, rts))
            p += vlen
    return RecordBatch(base, epoch, records, is_control, ts)


def iter_batches(buf: bytes | memoryview, verify: bool = True) -> Iterator[tuple[RecordBatch, int, int]]:
    """Yield ``(batch, start, end)`` for every complete batch in ``buf``."""
    pos = 0
    while True:
        size = batch_size_at(buf, pos)
        if size is None or pos + size > len(buf):
            return
        yield decode_batch(buf, pos, verify), pos, pos + size
        pos += size


def to_consumer_records(topic: str, partition: int, buf: bytes, from_offset: int,
                        verify: bool = True) -> list[ConsumerRecord]:
    """Decode fetched bytes into user records at or after ``from_offset`` (skips control batches)."""
    out: list[ConsumerRecord] = []
    for batch, _s, _e in iter_batches(buf, verify):
        if batch.is_control:
            continue
        for i, r in enumerate(batch.records):
            off = batch.base_offset + i
            if off >= from_offset:
                out.append(ConsumerRecord(topic, partition, off, r.key, r.value,
                                          r.timestamp_ms, batch.leader_epoch))
    return out
