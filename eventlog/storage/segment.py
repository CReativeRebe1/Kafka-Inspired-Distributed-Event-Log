"""Log segments and their sparse offset index.

A partition log is a sequence of segments, each a pair of files::

    00000000000000000000.log     concatenated record batches
    00000000000000000000.index   sparse index: (relative_offset uint32, position uint32)

The file name is the segment's base offset. The index gets an entry every
``index_interval_bytes`` of log, so finding an offset is a binary search in memory
followed by a short forward scan of batch headers (never a full file scan).

Crash recovery (``LogSegment.recover``) trusts index entries that point inside the file,
then re-validates every batch after the last trusted entry with its CRC, and truncates a
torn tail, which is what a crash in the middle of a write leaves behind.
"""
from __future__ import annotations

import bisect
import os
import struct
from pathlib import Path

from eventlog.common.errors import CorruptRecordError
from eventlog.storage.record import HEADER, HEADER_SIZE, decode_batch, peek_header

_ENTRY = struct.Struct(">II")


def _fsync(f) -> None:
    f.flush()
    os.fsync(f.fileno())


class OffsetIndex:
    """Sparse, append-only ``offset -> file position`` map backed by a file."""

    def __init__(self, path: Path, base_offset: int) -> None:
        self.path = path
        self.base_offset = base_offset
        self._offsets: list[int] = []
        self._positions: list[int] = []
        self._load()
        self._file = open(self.path, "ab")

    def _load(self) -> None:
        if not self.path.exists():
            return
        data = self.path.read_bytes()
        usable = len(data) - len(data) % _ENTRY.size
        for i in range(0, usable, _ENTRY.size):
            rel, pos = _ENTRY.unpack_from(data, i)
            self._offsets.append(self.base_offset + rel)
            self._positions.append(pos)

    def __len__(self) -> int:
        return len(self._offsets)

    def append(self, offset: int, position: int) -> None:
        if self._offsets and offset <= self._offsets[-1]:
            return
        self._offsets.append(offset)
        self._positions.append(position)
        self._file.write(_ENTRY.pack(offset - self.base_offset, position))

    def lookup(self, offset: int) -> int:
        """Position of the last indexed batch whose base offset is <= ``offset`` (0 if none)."""
        i = bisect.bisect_right(self._offsets, offset) - 1
        return self._positions[i] if i >= 0 else 0

    def last_entry(self) -> tuple[int, int] | None:
        return (self._offsets[-1], self._positions[-1]) if self._offsets else None

    def truncate_entries(self, keep) -> None:
        """Keep only entries for which ``keep(offset, position)`` is true; rewrite the file."""
        pairs = [(o, p) for o, p in zip(self._offsets, self._positions, strict=True) if keep(o, p)]
        self._offsets = [o for o, _ in pairs]
        self._positions = [p for _, p in pairs]
        self._file.close()
        with open(self.path, "wb") as f:
            for o, p in pairs:
                f.write(_ENTRY.pack(o - self.base_offset, p))
        self._file = open(self.path, "ab")

    def flush(self, fsync: bool) -> None:
        if fsync:
            _fsync(self._file)
        else:
            self._file.flush()

    def close(self) -> None:
        self._file.close()


class LogSegment:
    def __init__(self, directory: Path, base_offset: int, index_interval_bytes: int) -> None:
        self.base_offset = base_offset
        self.log_path = directory / f"{base_offset:020d}.log"
        self.index = OffsetIndex(directory / f"{base_offset:020d}.index", base_offset)
        self.index_interval_bytes = index_interval_bytes
        self._file = open(self.log_path, "a+b")
        self.size = 0
        self.next_offset = base_offset
        self.last_epoch = -1
        self._bytes_since_index = 0
        self.recover()

    # ------------------------------------------------------------------ recovery
    def recover(self) -> int:
        """Validate the tail of the segment, truncate torn writes. Returns bytes truncated."""
        self._file.seek(0, os.SEEK_END)
        file_size = self._file.tell()
        # Index entries pointing beyond the file are stale (index flushed, log not).
        self.index.truncate_entries(lambda _o, p: p < file_size)
        while True:
            entry = self.index.last_entry()
            start = entry[1] if entry else 0
            good_end, last_epoch, next_off, found = self._scan(start, file_size)
            if found or entry is None:
                break
            # The indexed batch itself is corrupt: drop the entry, rescan from the previous one.
            self.index.truncate_entries(lambda _o, p, s=start: p < s)
        truncated = file_size - good_end
        if truncated:
            self._file.truncate(good_end)
            _fsync(self._file)
        self.size = good_end
        self.next_offset = next_off if found else self.base_offset
        self.last_epoch = last_epoch
        self._bytes_since_index = 0
        return truncated

    def _scan(self, start: int, file_size: int) -> tuple[int, int, int, bool]:
        """Scan batches from ``start``; return (valid_end, last_epoch, next_offset, any_found)."""
        self._file.seek(start)
        data = self._file.read(file_size - start)
        pos, last_epoch, next_off, found = 0, -1, self.base_offset, False
        while pos + HEADER_SIZE <= len(data):
            base, size, epoch, count = peek_header(data, pos)
            if size < HEADER_SIZE or pos + size > len(data):
                break
            try:
                decode_batch(data, pos, verify=True)
            except CorruptRecordError:
                break
            found = True
            last_epoch, next_off = epoch, base + max(count, 1)
            pos += size
        return start + pos, last_epoch, next_off, found

    # ------------------------------------------------------------------ write path
    def append(self, raw: bytes, base_offset: int, next_offset: int, epoch: int, fsync: bool) -> None:
        position = self.size
        if self._bytes_since_index >= self.index_interval_bytes or position == 0:
            self.index.append(base_offset, position)
            self._bytes_since_index = 0
        self._file.write(raw)
        if fsync:
            _fsync(self._file)
        else:
            self._file.flush()
        self.index.flush(fsync=False)
        self.size += len(raw)
        self._bytes_since_index += len(raw)
        self.next_offset = next_offset
        self.last_epoch = epoch

    # ------------------------------------------------------------------ read path
    def read(self, offset: int, max_bytes: int, upper_offset: int) -> bytes:
        """Return whole batches that contain offsets >= ``offset`` and end at or before
        ``upper_offset`` (exclusive bound, e.g. the high watermark). At least one batch is
        returned if available, even when it exceeds ``max_bytes``."""
        pos = self.index.lookup(offset)
        out = bytearray()
        f = self._file
        while pos + HEADER_SIZE <= self.size:
            f.seek(pos)
            header = f.read(HEADER_SIZE)
            base, size, _epoch, count = peek_header(header, 0)
            batch_next = base + max(count, 1)
            if batch_next <= offset:           # batch entirely before the requested offset
                pos += size
                continue
            if batch_next > upper_offset:      # not (fully) committed / beyond bound
                break
            if out and len(out) + size > max_bytes:
                break
            f.seek(pos)
            out += f.read(size)
            pos += size
        f.seek(0, os.SEEK_END)
        return bytes(out)

    def iter_headers(self):
        """Yield ``(base_offset, leader_epoch, next_offset)`` for every batch, reading only
        headers (used to rebuild the leader-epoch cache without loading records)."""
        f = self._file
        pos = 0
        while pos + HEADER_SIZE <= self.size:
            f.seek(pos)
            base, size, epoch, count = peek_header(f.read(HEADER_SIZE), 0)
            yield base, epoch, base + max(count, 1)
            pos += size
        f.seek(0, os.SEEK_END)

    def truncate_to(self, offset: int) -> None:
        """Remove every batch whose base offset is >= ``offset``. A batch that straddles
        ``offset`` is removed too (truncation is batch-granular)."""
        pos = self.index.lookup(offset)
        f = self._file
        cut = self.size
        while pos + HEADER_SIZE <= self.size:
            f.seek(pos)
            base, size, _e, count = peek_header(f.read(HEADER_SIZE), 0)
            if base + max(count, 1) > offset:
                cut = pos
                break
            pos += size
        f.truncate(cut)
        _fsync(f)
        self.index.truncate_entries(lambda _o, p: p < cut)
        self.recover()

    def flush(self) -> None:
        _fsync(self._file)
        self.index.flush(fsync=True)

    def close(self) -> None:
        self._file.close()
        self.index.close()

    def delete(self) -> None:
        self.close()
        for p in (self.log_path, self.index.path):
            try:
                p.unlink()
            except FileNotFoundError:
                pass


__all__ = ["LogSegment", "OffsetIndex", "HEADER"]
