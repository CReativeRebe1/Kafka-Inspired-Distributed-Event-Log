"""PartitionLog: the append-only, segmented, offset-addressed log of one partition replica."""
from __future__ import annotations

from pathlib import Path

from eventlog.common.config import StorageConfig
from eventlog.common.errors import CorruptRecordError, InvalidRequestError, OffsetOutOfRangeError
from eventlog.common.util import SYSTEM_CLOCK, Clock
from eventlog.storage.checkpoint import Checkpoint
from eventlog.storage.epoch_cache import LeaderEpochCache
from eventlog.storage.record import Record, RecordBatch, iter_batches
from eventlog.storage.segment import LogSegment

__all__ = ["Checkpoint", "LeaderEpochCache", "PartitionLog"]


class PartitionLog:
    """Owns the segment files of one partition replica.

    Invariants
      * offsets are dense and strictly increasing: the next batch's base == ``log_end_offset``
      * only the last (active) segment is written; older segments are immutable
      * ``truncate_to`` may only remove a suffix (used when a replica drops uncommitted data)
    """

    def __init__(self, directory: Path, config: StorageConfig = StorageConfig(),
                 clock: Clock = SYSTEM_CLOCK) -> None:
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.config = config
        self.clock = clock
        self._fsync = config.fsync == "always"
        self.segments: list[LogSegment] = []
        self._open_segments()
        self.epochs = LeaderEpochCache(self.directory)
        if not self.epochs.matches(self.last_epoch, self.log_end_offset):
            # Missing / stale checkpoint (crash between append and checkpoint, or old data
            # directory): rebuild from batch headers, which are the source of truth.
            self.epochs.rebuild(h for seg in self.segments for h in seg.iter_headers())

    # ------------------------------------------------------------------ lifecycle
    def _open_segments(self) -> None:
        bases = sorted(int(p.stem) for p in self.directory.glob("*.log"))
        for base in bases:
            self.segments.append(LogSegment(self.directory, base, self.config.index_interval_bytes))
        # Drop empty trailing segments left by a crash right after a roll.
        while len(self.segments) > 1 and self.segments[-1].size == 0:
            self.segments.pop().delete()
        if not self.segments:
            self.segments.append(LogSegment(self.directory, 0, self.config.index_interval_bytes))

    def close(self) -> None:
        for s in self.segments:
            s.close()

    # ------------------------------------------------------------------ properties
    @property
    def active(self) -> LogSegment:
        return self.segments[-1]

    @property
    def log_start_offset(self) -> int:
        return self.segments[0].base_offset

    @property
    def log_end_offset(self) -> int:
        """LEO: offset that the next appended record will get."""
        return self.active.next_offset

    @property
    def last_epoch(self) -> int:
        """Leader epoch of the newest batch (-1 for an empty log). Used by leader election."""
        for seg in reversed(self.segments):
            if seg.size:
                return seg.last_epoch
        return -1

    @property
    def size_bytes(self) -> int:
        return sum(s.size for s in self.segments)

    # ------------------------------------------------------------------ write path
    def _maybe_roll(self) -> None:
        if self.active.size >= self.config.segment_bytes:
            self.active.flush()
            self.segments.append(LogSegment(self.directory, self.log_end_offset,
                                            self.config.index_interval_bytes))

    def append_as_leader(self, records: list[Record], leader_epoch: int,
                         is_control: bool = False) -> tuple[int, int]:
        """Assign offsets to ``records`` and append them as one batch.
        Returns ``(base_offset, last_offset)``."""
        if not records and not is_control:
            raise InvalidRequestError("empty produce request")
        self._maybe_roll()
        base = self.log_end_offset
        batch = RecordBatch(base, leader_epoch, records, is_control, self.clock.now_ms())
        self.active.append(batch.encode(), base, batch.next_offset, leader_epoch, self._fsync)
        self.epochs.assign(leader_epoch, base)
        return base, batch.last_offset

    def append_replicated(self, raw: bytes) -> int:
        """Follower path: append batches copied from the leader, byte for byte.
        Batches already present (base < LEO) are skipped; a gap is an error.
        Returns the number of batches appended."""
        appended = 0
        for batch, start, end in iter_batches(raw, verify=True):
            if batch.next_offset <= self.log_end_offset:
                continue
            if batch.base_offset != self.log_end_offset:
                raise CorruptRecordError(
                    f"replication gap: batch base {batch.base_offset} != LEO {self.log_end_offset}")
            self._maybe_roll()
            self.active.append(raw[start:end], batch.base_offset, batch.next_offset,
                               batch.leader_epoch, self._fsync)
            self.epochs.assign(batch.leader_epoch, batch.base_offset)
            appended += 1
        return appended

    # ------------------------------------------------------------------ read path
    def read(self, offset: int, max_bytes: int = 1 << 20, upper_offset: int | None = None) -> bytes:
        """Read whole batches from ``offset`` up to (exclusive) ``upper_offset``.
        Consumers pass the high watermark; followers pass the LEO."""
        upper = self.log_end_offset if upper_offset is None else min(upper_offset, self.log_end_offset)
        if offset < self.log_start_offset or offset > self.log_end_offset:
            raise OffsetOutOfRangeError(
                f"offset {offset} outside [{self.log_start_offset}, {self.log_end_offset}]")
        if offset >= upper:
            return b""
        out = bytearray()
        for seg in self.segments:
            if seg.next_offset <= offset:
                continue
            chunk = seg.read(offset, max_bytes - len(out), upper)
            out += chunk
            if len(out) >= max_bytes:
                break
            if seg.next_offset > upper:
                break
        return bytes(out)

    # ------------------------------------------------------------------ truncation
    def truncate_to(self, offset: int) -> None:
        """Drop every record with offset >= ``offset`` (batch-granular)."""
        if offset >= self.log_end_offset:
            return
        while len(self.segments) > 1 and self.segments[-1].base_offset >= offset:
            self.segments.pop().delete()
        self.active.truncate_to(offset)
        self.epochs.truncate_from(self.log_end_offset)

    def flush(self) -> None:
        self.active.flush()
