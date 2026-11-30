"""The ownership service node: wires Raft, failure detection, elections and groups together.

Every node runs a ``Controller``; only the node that is the **Raft leader** (and has passed a
barrier, so its state is current) is *active*. Inactive nodes answer NOT_CONTROLLER with a
leader hint. Active duties:

* accept broker registrations and heartbeats (liveness + lease renewal)
* detect broker failures and run fenced elections for the partitions they led
* reconcile: retry elections for partitions that are ELECTING / OFFLINE / leaderless
* coordinate consumer groups and store committed offsets
"""
from __future__ import annotations

import asyncio
import collections
import logging
import time

from eventlog.common.config import ClusterConfig, ControllerNodeConfig
from eventlog.common.errors import ErrorCode
from eventlog.common.rpc import ChannelPool
from eventlog.common.util import SYSTEM_CLOCK, Clock, cancel_and_wait, spawn
from eventlog.controller.consensus import ConsensusLog
from eventlog.controller.election import FailureDetector, LeaderElector
from eventlog.controller.groups import GroupCoordinator
from eventlog.controller.state import CreateTopic, RegisterBroker
from eventlog.controller.strategies import ReplicaPlacer

log = logging.getLogger("controller")


class Controller:
    RECONCILE_INTERVAL = 0.25

    def __init__(self, node: ControllerNodeConfig, cluster: ClusterConfig, consensus: ConsensusLog,
                 pool: ChannelPool | None = None, clock: Clock = SYSTEM_CLOCK) -> None:
        self.node = node
        self.cluster = cluster
        self.consensus = consensus
        self.pool = pool or ChannelPool()
        self.clock = clock
        self.timing = cluster.timing
        self.events: collections.deque[tuple[float, str]] = collections.deque(maxlen=200)
        self.detector = FailureDetector(self.timing, clock)
        self.elector = LeaderElector(consensus, self.pool, self.detector, self._broker_target,
                                     self.timing, self._event)
        self.groups = GroupCoordinator(consensus, self.timing, clock, on_event=self._event)
        self.placer = ReplicaPlacer()
        self.active = False
        self._tasks: list[asyncio.Task] = []
        self._transition: asyncio.Task | None = None
        consensus.add_leadership_listener(self._on_leadership)

    # ------------------------------------------------------------------ helpers
    def _event(self, msg: str) -> None:
        self.events.append((time.time(), msg))

    def _broker_target(self, broker_id: int) -> str:
        b = self.consensus.state.brokers.get(broker_id)
        if b is not None:
            return f"{b.host}:{b.port}"
        return self.cluster.broker(broker_id).target

    @property
    def state(self):
        return self.consensus.state

    def leader_hint(self) -> str:
        if self.consensus.is_leader():
            return self.node.grpc_target
        return self.cluster.grpc_target_for_raft(self.consensus.leader_address())

    # ------------------------------------------------------------------ leadership
    def _on_leadership(self, is_leader: bool) -> None:
        if self._transition and not self._transition.done():
            self._transition.cancel()
        coro = self._activate() if is_leader else self._deactivate()
        self._transition = spawn(coro, "leadership-transition", log)

    async def _activate(self) -> None:
        # Barrier: make sure every entry committed by previous leaders is applied here.
        for _ in range(50):
            try:
                await self.consensus.barrier()
                break
            except Exception:
                if not self.consensus.is_leader():
                    return
                await asyncio.sleep(0.1)
        else:
            return
        self.detector.reset(self.state.brokers.keys())
        self.groups.load_from_state()
        self.active = True
        log.info("controller %d ACTIVE (raft leader); grace period %.1fs for %d brokers",
                 self.node.id, self.detector.session_timeout, len(self.state.brokers))
        self._event(f"controller {self.node.id} became active leader")
        self._tasks = [spawn(self._failure_loop(), "failure-loop", log),
                       spawn(self._group_loop(), "group-loop", log)]
        await self.elector.push(list(self.state.partitions.values()))

    async def _deactivate(self) -> None:
        if self.active:
            log.info("controller %d inactive (lost raft leadership)", self.node.id)
        self.active = False
        await cancel_and_wait(*self._tasks)
        self._tasks = []
        self.groups.clear()

    async def stop(self) -> None:
        await self._deactivate()
        await self.consensus.stop()
        await self.pool.close()

    # ------------------------------------------------------------------ background loops
    async def _failure_loop(self) -> None:
        while True:
            for b in self.detector.expire():
                log.warning("broker %d missed heartbeats for %.1fs -> DEAD", b, self.detector.session_timeout)
                self._event(f"broker {b} declared dead (no heartbeat for {self.detector.session_timeout:.0f}s)")
            # Elections of different partitions are independent: run them concurrently so
            # recovery time does not grow with the number of partitions the dead broker led.
            todo = [p for p in self.state.partitions.values() if self.elector.needs_election(p)]
            results = await asyncio.gather(*(
                self.elector.begin((p.topic, p.partition),
                                   "leader dead" if p.status == "ONLINE" else f"partition {p.status}")
                for p in todo), return_exceptions=True)
            for p, r in zip(todo, results, strict=True):
                if isinstance(r, Exception):
                    log.warning("could not start election for %s-%s: %s", p.topic, p.partition, r)
            await asyncio.sleep(self.RECONCILE_INTERVAL)

    async def _group_loop(self) -> None:
        while True:
            self.groups.expire_members()
            await asyncio.sleep(0.25)

    # ------------------------------------------------------------------ broker-facing operations
    async def register_broker(self, broker_id: int, host: str, port: int) -> None:
        await self.consensus.submit(RegisterBroker(broker_id, host, port))
        was_alive = self.detector.is_alive(broker_id)
        self.detector.heartbeat(broker_id)
        self._event(f"broker {broker_id} registered ({host}:{port})")
        # A (re)starting broker has lost its in-memory leader state; treat it like a failure
        # of the partitions it led: reserve new epochs *before* it can see the old ones.
        for p in self.state.partitions_led_by(broker_id):
            if was_alive or p.status == "ONLINE":
                await self.elector.begin((p.topic, p.partition), f"broker {broker_id} restarted")

    def broker_heartbeat(self, broker_id: int) -> ErrorCode:
        if broker_id not in self.state.brokers:
            return ErrorCode.INVALID_REQUEST           # unknown -> broker must register
        if self.detector.heartbeat(broker_id):
            self._event(f"broker {broker_id} is alive again")
        return ErrorCode.NONE

    async def create_topic(self, name: str, partitions: int, rf: int) -> tuple[ErrorCode, str]:
        if partitions <= 0 or rf <= 0 or not name:
            return ErrorCode.INVALID_REQUEST, "partitions and replication factor must be > 0"
        if name in self.state.topics:
            return ErrorCode.TOPIC_ALREADY_EXISTS, f"topic {name} exists"
        live = [b for b in self.state.brokers if self.detector.is_alive(b)]
        try:
            assignments = self.placer.place(live, partitions, rf)
        except ValueError as e:
            return ErrorCode.NOT_ENOUGH_REPLICAS, str(e)
        code = ErrorCode(await self.consensus.submit(CreateTopic(name, assignments)))
        if code == ErrorCode.NONE:
            self._event(f"topic {name} created: {partitions} partitions, RF={rf}")
            await self.elector.push([self.state.partitions[(name, p)] for p in range(partitions)])
        return code, ""
