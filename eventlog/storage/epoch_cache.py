"""Leader-epoch cache: which offset each leader epoch started at (Kafka KIP-101 / KIP-279).

    leader-epoch-checkpoint   {"entries": [[epoch, start_offset], ...]}   epochs strictly increasing

Every leader appends an epoch-start marker as the first batch of its epoch, and followers
copy batches byte for byte, so every replica that holds data from epoch E also knows where
E started. Two replicas that agree on (epoch, start offset) agree on everything written in
that epoch up to the point where one of them stops (only one leader ever writes an epoch).

``end_offset_for(epoch)`` answers the question a rejoining follower asks the leader:
"where does my latest epoch end on *your* log?" The follower truncates to that point and
loses only records that really diverge, never committed ones. (The write-up rule, truncating
to the follower's own possibly stale high watermark, can drop committed records.)
"""
from __future__ import annotations

import bisect
from collections.abc import Iterable
from pathlib import Path

from eventlog.storage.checkpoint import Checkpoint

NO_EPOCH = -1


class LeaderEpochCache:
    FILE = "leader-epoch-checkpoint"

    def __init__(self, directory: Path) -> None:
        self._ckpt = Checkpoint(Path(directory) / self.FILE)
        raw = self._ckpt.read({"entries": []}).get("entries", [])
        self.entries: list[tuple[int, int]] = [(int(e), int(o)) for e, o in raw]

    # ------------------------------------------------------------------ queries
    @property
    def latest_epoch(self) -> int:
        return self.entries[-1][0] if self.entries else NO_EPOCH

    def end_offset_for(self, epoch: int, log_end_offset: int) -> tuple[int, int]:
        """Return ``(found_epoch, end_offset)``: the largest known epoch <= ``epoch`` and the
        offset where it ends (start of the following epoch, or the LEO for the latest one).
        If every known epoch is newer than ``epoch``: ``(-1, start of the first epoch)``."""
        if not self.entries:
            return NO_EPOCH, log_end_offset
        epochs = [e for e, _ in self.entries]
        i = bisect.bisect_right(epochs, epoch) - 1
        if i < 0:
            return NO_EPOCH, self.entries[0][1]
        end = self.entries[i + 1][1] if i + 1 < len(self.entries) else log_end_offset
        return self.entries[i][0], end

    # ------------------------------------------------------------------ updates
    def assign(self, epoch: int, start_offset: int) -> None:
        """Record that ``epoch`` starts at ``start_offset`` (no-op if already known)."""
        if epoch < 0 or (self.entries and epoch <= self.entries[-1][0]):
            return
        self.entries.append((epoch, start_offset))
        self._flush()

    def truncate_from(self, offset: int) -> None:
        """The log lost every offset >= ``offset``: forget epochs that started there or later."""
        kept = [(e, o) for e, o in self.entries if o < offset]
        if kept != self.entries:
            self.entries = kept
            self._flush()

    def rebuild(self, headers: Iterable[tuple[int, int, int]]) -> None:
        """Recompute from ``(base_offset, epoch, next_offset)`` batch headers, in log order."""
        self.entries = []
        for base, epoch, _next in headers:
            if epoch >= 0 and (not self.entries or epoch > self.entries[-1][0]):
                self.entries.append((epoch, base))
        self._flush()

    def matches(self, last_epoch: int, log_end_offset: int) -> bool:
        """Cheap consistency check against the log after a restart."""
        if last_epoch < 0:
            return not self.entries
        return (bool(self.entries) and self.entries[-1][0] == last_epoch
                and all(o < log_end_offset for _, o in self.entries))

    def _flush(self) -> None:
        self._ckpt.write({"entries": [list(x) for x in self.entries]})
