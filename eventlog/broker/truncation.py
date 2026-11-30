"""Where a rejoining follower cuts its log (Strategy pattern).

A replica that becomes a follower may hold a tail the new leader does not have: records an
old leader wrote but never committed. That tail must be removed before fetching, or the logs
diverge. The question is *where* to cut.

* ``HighWatermarkTruncation``: the approved write-up rule (Phase 1). Cut to the replica's
  own high watermark. **Unsafe under a double failure:** the local HW lags the leader's (it
  is learned one fetch later, and checkpointed periodically), so committed records above it
  are dropped. If the leader then dies before the follower re-fetches them, and the third
  replica also lacks them, committed records are lost. This is the scenario Kafka fixed in KIP-101.

* ``LeaderEpochTruncation``: Phase 2, the default. Ask the leader where the follower's latest
  epoch ends on the leader's log (``OffsetForLeaderEpoch``) and cut only there. Records
  that the leader also holds (same epoch, same offsets, written by the same leader) are kept.
  Committed records are therefore never truncated.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from eventlog.broker.partition import Partition

# ask_leader(epoch) -> (largest epoch <= epoch known to the leader, where it ends on the leader)
AskLeader = Callable[[int], Awaitable[tuple[int, int]]]


class TruncationStrategy(ABC):
    name = ""
    needs_leader = True

    @abstractmethod
    async def truncation_offset(self, p: Partition, ask_leader: AskLeader) -> int:
        """Offset to truncate the follower's log to (records >= offset are removed)."""


class HighWatermarkTruncation(TruncationStrategy):
    name = "high-watermark"
    needs_leader = False

    async def truncation_offset(self, p: Partition, ask_leader: AskLeader) -> int:
        return p.hw


class LeaderEpochTruncation(TruncationStrategy):
    name = "leader-epoch"

    async def truncation_offset(self, p: Partition, ask_leader: AskLeader) -> int:
        leo = p.log.log_end_offset
        my_epoch = p.log.epochs.latest_epoch
        if my_epoch < 0:                      # empty log: nothing can diverge
            return leo
        found, leader_end = await ask_leader(my_epoch)
        if found == my_epoch:
            # The leader knows our latest epoch: everything up to where that epoch ends on
            # the leader is identical (one leader per epoch); anything beyond diverged.
            return min(leader_end, leo)
        # The leader never had our latest epoch (it was an uncommitted tail of a leader that
        # lost its leadership). Keep only what we wrote in the newest epoch both of us know.
        if found < 0:
            return min(leader_end, leo)
        _, my_end = p.log.epochs.end_offset_for(found, leo)
        return min(leader_end, my_end, leo)


TRUNCATION_STRATEGIES: dict[str, Callable[[], TruncationStrategy]] = {
    "high-watermark": HighWatermarkTruncation,
    "leader-epoch": LeaderEpochTruncation,
}
