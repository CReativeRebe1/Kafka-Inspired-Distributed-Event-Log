"""Consensus abstraction (Dependency Inversion).

The controller depends only on ``ConsensusLog``. Two implementations exist:

* ``PySyncObjConsensusLog`` - a real 3-node Raft group (pysyncobj) with an on-disk journal
  and snapshot. pysyncobj runs its own thread, so results are bridged back into asyncio
  with ``loop.call_soon_threadsafe``.
* ``InMemoryConsensusLog`` - single-node, applies immediately. Used by unit tests so that
  controller logic can be tested deterministically without Raft or sockets.

A hand-written Raft can later be dropped in behind the same interface (Phase 2).
"""
from __future__ import annotations

import asyncio
import logging
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable
from pathlib import Path
from typing import Any

from eventlog.controller.state import ClusterState, Command, Noop, execute

log = logging.getLogger("consensus")

LeadershipListener = Callable[[bool], None]


class ConsensusLog(ABC):
    def __init__(self) -> None:
        self._listeners: list[LeadershipListener] = []

    @property
    @abstractmethod
    def state(self) -> ClusterState:
        """Locally applied state. Authoritative only on the leader after ``barrier()``."""

    @abstractmethod
    async def submit(self, command: Command, timeout: float = 5.0) -> Any:
        """Replicate ``command`` through Raft; return its ``apply`` result once committed."""

    @abstractmethod
    def is_leader(self) -> bool: ...

    @abstractmethod
    def leader_address(self) -> str:
        """Raft address of the current leader ('' if unknown)."""

    @abstractmethod
    def status(self) -> dict: ...

    async def start(self) -> None:
        """Begin participating in consensus."""

    async def stop(self) -> None:
        """Stop participating."""

    async def barrier(self) -> None:
        """Commit a no-op so that every earlier committed entry is applied locally."""
        await self.submit(Noop(uuid.uuid4().hex))

    def add_leadership_listener(self, cb: LeadershipListener) -> None:
        self._listeners.append(cb)

    def _notify(self, is_leader: bool) -> None:
        for cb in self._listeners:
            cb(is_leader)


# ============================================================================ in-memory
class InMemoryConsensusLog(ConsensusLog):
    def __init__(self, leader: bool = True) -> None:
        super().__init__()
        self._state = ClusterState()
        self._leader = leader

    @property
    def state(self) -> ClusterState:
        return self._state

    async def submit(self, command: Command, timeout: float = 5.0) -> Any:
        if not self._leader:
            raise ConnectionError("not leader")
        return execute(self._state, command.to_payload())

    def is_leader(self) -> bool:
        return self._leader

    def leader_address(self) -> str:
        return "memory" if self._leader else ""

    def status(self) -> dict:
        return {"state": "leader" if self._leader else "follower", "term": 1,
                "commit_index": self._state.applied_commands, "leader": self.leader_address()}

    async def start(self) -> None:
        self._notify(self._leader)

    def set_leader(self, leader: bool) -> None:
        self._leader = leader
        self._notify(leader)


# ============================================================================ pysyncobj
class PySyncObjConsensusLog(ConsensusLog):
    """Raft via pysyncobj. All controller state lives in one ``SyncObjConsumer`` whose single
    replicated method applies a serialised ``Command``."""

    POLL_INTERVAL = 0.05

    def __init__(self, self_address: str, peer_addresses: list[str], data_dir: Path) -> None:
        super().__init__()
        from pysyncobj import SyncObj, SyncObjConf, SyncObjConsumer, replicated

        class _StateConsumer(SyncObjConsumer):
            def __init__(self) -> None:
                super().__init__()
                self.state = ClusterState()      # created after super(): included in snapshots

            @replicated
            def apply_command(self, payload: str) -> Any:
                return execute(self.state, payload)

        data_dir = Path(data_dir)
        data_dir.mkdir(parents=True, exist_ok=True)
        self._consumer = _StateConsumer()
        conf = SyncObjConf(
            journalFile=str(data_dir / "raft.journal"),
            fullDumpFile=str(data_dir / "raft.snapshot"),
            dynamicMembershipChange=False,
            raftMinTimeout=0.4, raftMaxTimeout=1.0,
            appendEntriesPeriod=0.05, connectionRetryTime=1.0,
            commandsWaitLeader=False,
            logCompactionMinEntries=5000, logCompactionMinTime=60,
        )
        self._self_address = self_address
        self._peers = peer_addresses
        self._conf = conf
        self._SyncObj = SyncObj
        self._sync = None
        self._was_leader = False
        self._watch_task: asyncio.Task | None = None

    @property
    def state(self) -> ClusterState:
        return self._consumer.state

    async def start(self) -> None:
        self._sync = self._SyncObj(self._self_address, self._peers, conf=self._conf,
                                   consumers=[self._consumer])
        self._watch_task = asyncio.get_running_loop().create_task(self._watch_leadership())

    async def stop(self) -> None:
        if self._watch_task:
            self._watch_task.cancel()
        if self._sync is not None:
            self._sync.destroy()

    async def _watch_leadership(self) -> None:
        while True:
            now_leader = self.is_leader()
            if now_leader != self._was_leader:
                self._was_leader = now_leader
                log.info("raft leadership %s (term %s)", "GAINED" if now_leader else "LOST",
                         self.status().get("term"))
                self._notify(now_leader)
            await asyncio.sleep(self.POLL_INTERVAL)

    async def submit(self, command: Command, timeout: float = 5.0) -> Any:
        from pysyncobj import FAIL_REASON

        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()

        def _callback(result, error) -> None:          # runs on the pysyncobj thread
            def _resolve() -> None:
                if fut.done():
                    return
                if error == FAIL_REASON.SUCCESS:
                    fut.set_result(result)
                else:
                    fut.set_exception(ConnectionError(f"raft commit failed: {error}"))
            loop.call_soon_threadsafe(_resolve)

        self._consumer.apply_command(command.to_payload(), callback=_callback)
        return await asyncio.wait_for(fut, timeout)

    def is_leader(self) -> bool:
        return bool(self._sync is not None and self._sync._isLeader())

    def leader_address(self) -> str:
        if self._sync is None:
            return ""
        leader = self._sync._getLeader()
        if leader is None:
            return ""
        return getattr(leader, "address", None) or str(leader)

    def status(self) -> dict:
        if self._sync is None:
            return {"state": "stopped"}
        s = self._sync.getStatus()
        state_names = {0: "follower", 1: "candidate", 2: "leader"}
        return {
            "state": state_names.get(s.get("state"), str(s.get("state"))),
            "term": s.get("raft_term", 0),
            "commit_index": s.get("commit_idx", 0),
            "last_applied": s.get("last_applied", 0),
            "leader": self.leader_address(),
        }
