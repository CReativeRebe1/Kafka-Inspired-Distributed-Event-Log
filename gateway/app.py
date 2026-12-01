"""Web gateway: REST + WebSocket facade over the event-log cluster, for the React dashboard.

    uvicorn gateway.app:app --port 8000            (local process cluster)
    EVENTLOG_CHAOS=docker uvicorn gateway.app:app  (inside docker compose)

It is a *client* of the cluster: it uses the same Producer/Consumer/AdminClient as the CLI,
so whatever the UI shows is what a real client sees. It adds:
  * a 1 s snapshot of the whole cluster (Raft roles, brokers, per-replica LEO/HW, groups)
  * an event timeline derived by diffing consecutive snapshots
  * gateway-hosted consumers (start / crash / stop) and a load generator
  * chaos actions and one-click scenarios (demos 1-3) with verifier reports
"""
from __future__ import annotations

import asyncio
import collections
import itertools
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from eventlog import scenarios
from eventlog.client.admin import AdminClient
from eventlog.client.consumer import Consumer, ConsumerConfig
from eventlog.client.producer import Producer, RecordMetadata
from eventlog.common.config import ClusterConfig
from eventlog.common.errors import EventLogError
from eventlog.common.util import setup_logging
from eventlog.devcluster import ChaosController, LocalProcessChaos

log = logging.getLogger("gateway")
ROOT = Path(__file__).resolve().parents[1]
WEB_DIST = ROOT / "web" / "dist"


# ============================================================================ managed objects
class ManagedConsumer:
    """A consumer living inside the gateway: polls, records what it saw, commits after each
    poll (process-then-commit = at-least-once)."""

    _ids = itertools.count(1)

    def __init__(self, hub: Hub, group: str, topic: str, name: str | None = None) -> None:
        self.id = next(self._ids)
        self.name = name or f"consumer-{self.id}"
        self.group, self.topic = group, topic
        self.hub = hub
        self.consumer = Consumer(hub.bootstrap, [topic], ConsumerConfig(
            group_id=group, client_id=self.name, session_timeout_ms=6000), pool=hub.pool)
        self.recent: collections.deque = collections.deque(maxlen=30)
        self.consumed = 0
        self.state = "starting"
        self.task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        try:
            await self.consumer.start()
            self.state = "running"
            while True:
                recs = await self.consumer.poll(0.5)
                for r in recs:
                    self.recent.appendleft({"p": r.partition, "o": r.offset,
                                            "k": (r.key or b"").decode(errors="replace"),
                                            "v": r.value.decode(errors="replace")[:80]})
                self.consumed += len(recs)
                self.hub.consumed_counter += len(recs)
                if recs:
                    try:
                        await self.consumer.commit()
                    except EventLogError as e:
                        self.hub.event(f"{self.name}: commit rejected ({e}); will rejoin")
        except asyncio.CancelledError:
            raise
        except Exception as e:  # pragma: no cover - surfaced in UI
            self.state = f"error: {e}"
            log.exception("consumer %s failed", self.name)

    async def stop(self, crash: bool = False) -> None:
        self.task.cancel()
        try:
            await self.task
        except (asyncio.CancelledError, Exception):
            pass
        await self.consumer.close(leave=not crash)
        self.state = "crashed" if crash else "stopped"

    def describe(self) -> dict:
        c = self.consumer
        return {"id": self.id, "name": self.name, "group": self.group, "topic": self.topic,
                "state": self.state, "member_id": c.member_id, "generation": c.generation,
                "assignment": [str(tp) for tp in c.assignment],
                "positions": {str(tp): o for tp, o in c.positions.items()},
                "committed": {str(tp): o for tp, o in c.committed.items()},
                "consumed": self.consumed, "recent": list(self.recent)[:15]}


class LoadGenerator:
    def __init__(self, hub: Hub, topic: str, rate: float, keys: int) -> None:
        self.hub, self.topic, self.rate, self.keys = hub, topic, rate, keys
        self.sent = self.acked = self.failed = 0
        self.task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        p = self.hub.producer
        await p.metadata.num_partitions(self.topic)
        i = 0
        tick = 0.05
        while True:
            for _ in range(max(1, int(self.rate * tick))):
                key = f"key-{i % self.keys}"
                fut = p.send_nowait(self.topic, scenarios.encode_value(key, i), key.encode())
                fut.add_done_callback(self._done)
                i += 1
                self.sent += 1
            await asyncio.sleep(tick)

    def _done(self, fut) -> None:
        if fut.cancelled() or fut.exception() is not None:
            self.failed += 1
        else:
            self.acked += 1
            self.hub.acked_counter += 1

    def describe(self) -> dict:
        return {"topic": self.topic, "rate": self.rate, "keys": self.keys, "sent": self.sent,
                "acked": self.acked, "failed": self.failed}


# ============================================================================ hub
class Hub:
    """Application state (one per gateway process)."""

    def __init__(self) -> None:
        self.config_path = os.environ.get("EVENTLOG_CLUSTER")
        self.cluster = ClusterConfig.load(self.config_path)
        self.bootstrap = self.cluster.controller_targets
        self.brokers = {b.id: b.target for b in self.cluster.brokers}
        self.chaos: ChaosController = self._make_chaos()
        self.admin = AdminClient(self.bootstrap)
        self.pool = self.admin.pool
        self.producer = Producer(self.bootstrap, pool=self.pool)
        self.consumers: dict[int, ManagedConsumer] = {}
        self.load: LoadGenerator | None = None
        self.runs: list[dict] = []
        self.events: collections.deque = collections.deque(maxlen=300)
        self.metrics: collections.deque = collections.deque(maxlen=120)
        self.snapshot: dict = {}
        self.acked_counter = 0
        self.consumed_counter = 0
        self.sockets: set[WebSocket] = set()
        self._tasks: list[asyncio.Task] = []
        self._background: set[asyncio.Task] = set()

    def _make_chaos(self) -> ChaosController:
        if os.environ.get("EVENTLOG_CHAOS") == "docker":
            from gateway.chaos import DockerChaos
            names = [f"controller-{c.id}" for c in self.cluster.controllers] + \
                    [f"broker-{b.id}" for b in self.cluster.brokers]
            return DockerChaos(names, os.environ.get("COMPOSE_PROJECT", "eventlog"))
        return LocalProcessChaos(self.config_path)

    def keep(self, task: asyncio.Task) -> asyncio.Task:
        """Hold a strong reference: the event loop keeps only weak references to tasks."""
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return task

    def event(self, msg: str, kind: str = "info") -> None:
        e = {"t": time.time(), "msg": msg, "kind": kind}
        self.events.appendleft(e)
        self._broadcast({"type": "event", "event": e})

    def _broadcast(self, payload: dict) -> None:
        data = json.dumps(payload, default=str)
        for ws in list(self.sockets):
            self.keep(asyncio.create_task(self._send(ws, data)))

    async def _send(self, ws: WebSocket, data: str) -> None:
        try:
            await ws.send_text(data)
        except Exception:
            self.sockets.discard(ws)

    async def start(self) -> None:
        try:
            await self.producer.start()
        except EventLogError:
            pass
        self._tasks = [asyncio.create_task(self._snapshot_loop())]

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        for c in list(self.consumers.values()):
            await c.stop()
        if self.load:
            self.load.task.cancel()
        await self.producer.close()
        await self.admin.close()

    # ------------------------------------------------------------------ snapshots
    async def build_snapshot(self) -> dict:
        controllers = await self.admin.controller_status(timeout=0.4)
        snap: dict[str, Any] = {"t": time.time(), "controllers": controllers, "brokers": [], "topics": {},
                "groups": [], "processes": {}, "error": None}
        try:
            snap["processes"] = await asyncio.to_thread(self.chaos.status)
        except Exception as e:
            snap["processes"] = {}
            log.debug("chaos status failed: %s", e)
        if not any(c.get("is_leader") for c in controllers):
            snap["error"] = "no ownership-service leader (Raft election in progress or quorum lost)"
            return snap
        try:
            info = await asyncio.wait_for(self.admin.describe_cluster(), 2)
            replicas = await self.admin.describe_replicas(self.brokers, timeout=0.5)
            snap["brokers"] = [{**b, "lease_valid": replicas.get(b["id"], {}).get("lease_valid", False),
                                "up": replicas.get(b["id"], {}).get("up", False)} for b in info["brokers"]]
            for name, parts in info["topics"].items():
                rows = []
                for p in parts:
                    reps = []
                    for r in p["replicas"]:
                        st = next((x for x in replicas.get(r, {}).get("partitions", [])
                                   if x["topic"] == name and x["partition"] == p["partition"]), None)
                        reps.append({"broker": r, "up": st is not None, **(st or {})})
                    rows.append({**p, "replica_states": reps})
                snap["topics"][name] = rows
            snap["groups"] = await asyncio.wait_for(self.admin.describe_groups(), 2)
        except (TimeoutError, EventLogError) as e:
            snap["error"] = str(e)
        return snap

    def _diff(self, old: dict, new: dict) -> None:
        if not old:
            return
        oldc = {c["target"]: c for c in old.get("controllers", [])}
        for c in new.get("controllers", []):
            o = oldc.get(c["target"], {})
            if o.get("up") and not c.get("up"):
                self.event(f"controller {c['target']} is DOWN", "bad")
            if c.get("is_leader") and not o.get("is_leader"):
                self.event(f"controller node {c.get('node_id')} became Raft leader (term {c.get('term')})", "good")
        oldb = {b["id"]: b for b in old.get("brokers", [])}
        for b in new.get("brokers", []):
            o = oldb.get(b["id"])
            if o and o["alive"] and not b["alive"]:
                self.event(f"broker {b['id']} declared DEAD by the controller", "bad")
            if o and not o["alive"] and b["alive"]:
                self.event(f"broker {b['id']} is alive again", "good")
        for name, parts in new.get("topics", {}).items():
            oldp = {p["partition"]: p for p in old.get("topics", {}).get(name, [])}
            for p in parts:
                o = oldp.get(p["partition"])
                if o and o["leader_epoch"] != p["leader_epoch"]:
                    if p["status"] == "ONLINE":
                        self.event(f"{name}-{p['partition']}: broker {p['leader']} is leader, "
                                   f"epoch {o['leader_epoch']} -> {p['leader_epoch']}", "warn")
                    else:
                        self.event(f"{name}-{p['partition']}: {p['status']} (epoch {p['leader_epoch']})", "warn")
        oldg = {g["group_id"]: g for g in old.get("groups", [])}
        for g in new.get("groups", []):
            o = oldg.get(g["group_id"])
            if o and o["generation"] != g["generation"]:
                self.event(f"group {g['group_id']}: generation {g['generation']} "
                           f"({len(g['members'])} members)", "warn")

    async def _snapshot_loop(self) -> None:
        last_acked = last_consumed = 0
        last_t = time.monotonic()
        while True:
            try:
                snap = await self.build_snapshot()
                self._diff(self.snapshot, snap)
                self.snapshot = snap
                now = time.monotonic()
                dt = max(now - last_t, 1e-6)
                point = {"t": time.time(), "produce_rate": (self.acked_counter - last_acked) / dt,
                         "consume_rate": (self.consumed_counter - last_consumed) / dt}
                last_acked, last_consumed, last_t = self.acked_counter, self.consumed_counter, now
                self.metrics.append(point)
                self._broadcast({"type": "snapshot", "snapshot": snap, "metrics": point,
                                 "consumers": [c.describe() for c in self.consumers.values()],
                                 "load": self.load.describe() if self.load else None})
            except Exception:
                log.exception("snapshot failed")
            await asyncio.sleep(1.0)


hub: Hub | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global hub
    setup_logging("gateway")
    loop = asyncio.get_running_loop()
    default_handler = loop.get_exception_handler()

    def quiet_resets(lp, ctx):  # Windows proactor logs every browser tab close as an ERROR
        if isinstance(ctx.get("exception"), ConnectionResetError):
            return
        if default_handler is None:
            lp.default_exception_handler(ctx)
        else:
            default_handler(lp, ctx)
    loop.set_exception_handler(quiet_resets)
    hub = Hub()
    await hub.start()
    yield
    await hub.stop()


app = FastAPI(title="Event Log Gateway", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def H() -> Hub:
    assert hub is not None
    return hub


async def _guard(coro):
    try:
        return await coro
    except EventLogError as e:
        raise HTTPException(400, f"{e.code.name}: {e}") from e


# ============================================================================ models
class TopicIn(BaseModel):
    name: str
    partitions: int = 4
    replication_factor: int = 3


class ProduceIn(BaseModel):
    topic: str
    value: str = ""
    key: str | None = None
    count: int = 1


class LoadIn(BaseModel):
    topic: str
    rate: float = 200
    keys: int = 8


class ConsumerIn(BaseModel):
    group: str
    topic: str
    name: str | None = None


class NodeIn(BaseModel):
    node: str


class LeaderIn(BaseModel):
    topic: str
    partition: int = 0


# ============================================================================ routes
@app.get("/api/snapshot")
async def get_snapshot():
    h = H()
    return {"snapshot": h.snapshot or await h.build_snapshot(), "events": list(h.events)[:100],
            "metrics": list(h.metrics), "consumers": [c.describe() for c in h.consumers.values()],
            "load": h.load.describe() if h.load else None, "runs": h.runs[-10:]}


@app.post("/api/topics")
async def create_topic(body: TopicIn):
    await _guard(H().admin.create_topic(body.name, body.partitions, body.replication_factor))
    H().event(f"topic {body.name} created ({body.partitions} partitions, RF={body.replication_factor})", "good")
    return {"ok": True}


@app.post("/api/produce")
async def produce(body: ProduceIn):
    h = H()
    await _guard(h.producer.metadata.num_partitions(body.topic))
    t0 = time.perf_counter()
    futs = [h.producer.send_nowait(body.topic, (body.value or f"msg-{i}").encode() if body.count == 1
                                   else f"{body.value or 'msg'}-{i}".encode(),
                                   body.key.encode() if body.key else None) for i in range(body.count)]
    res = await asyncio.gather(*futs, return_exceptions=True)
    ok = [r for r in res if isinstance(r, RecordMetadata)]
    h.acked_counter += len(ok)
    return {"committed": len(ok), "failed": len(res) - len(ok), "ms": (time.perf_counter() - t0) * 1000,
            "results": [{"partition": r.partition, "offset": r.offset, "attempts": r.attempts} for r in ok[:20]],
            "errors": [str(r) for r in res if isinstance(r, Exception)][:5]}


@app.post("/api/load")
async def start_load(body: LoadIn):
    h = H()
    if h.load:
        h.load.task.cancel()
    h.load = LoadGenerator(h, body.topic, body.rate, body.keys)
    h.event(f"load generator started: {body.rate:.0f} rec/s into {body.topic}")
    return h.load.describe()


@app.delete("/api/load")
async def stop_load():
    h = H()
    if h.load:
        h.load.task.cancel()
        h.event(f"load generator stopped ({h.load.acked} acked, {h.load.failed} failed)")
        h.load = None
    return {"ok": True}


@app.post("/api/consumers")
async def add_consumer(body: ConsumerIn):
    h = H()
    c = ManagedConsumer(h, body.group, body.topic, body.name)
    h.consumers[c.id] = c
    h.event(f"{c.name} started in group {body.group}")
    return c.describe()


@app.post("/api/consumers/{cid}/crash")
async def crash_consumer(cid: int):
    h = H()
    c = h.consumers.pop(cid, None)
    if not c:
        raise HTTPException(404)
    await c.stop(crash=True)
    h.event(f"{c.name} CRASHED (no leave; coordinator will time it out)", "bad")
    return {"ok": True}


@app.delete("/api/consumers/{cid}")
async def stop_consumer(cid: int):
    h = H()
    c = h.consumers.pop(cid, None)
    if not c:
        raise HTTPException(404)
    await c.stop()
    h.event(f"{c.name} left the group gracefully")
    return {"ok": True}


@app.post("/api/chaos/kill")
async def chaos_kill(body: NodeIn):
    await asyncio.to_thread(H().chaos.kill, body.node)
    H().event(f"CHAOS: killed {body.node}", "bad")
    return {"ok": True}


@app.post("/api/chaos/start")
async def chaos_start(body: NodeIn):
    await asyncio.to_thread(H().chaos.start, body.node)
    H().event(f"CHAOS: started {body.node}", "good")
    return {"ok": True}


@app.post("/api/chaos/kill-leader")
async def chaos_kill_leader(body: LeaderIn):
    h = H()
    info = await _guard(h.admin.describe_cluster())
    try:
        leader = info["topics"][body.topic][body.partition]["leader"]
    except (KeyError, IndexError):
        raise HTTPException(404, "unknown partition") from None
    if leader < 0:
        raise HTTPException(409, "partition has no leader right now")
    await asyncio.to_thread(h.chaos.kill, f"broker-{leader}")
    h.event(f"CHAOS: killed broker-{leader}, leader of {body.topic}-{body.partition}", "bad")
    return {"killed": f"broker-{leader}"}


@app.post("/api/chaos/kill-controller-leader")
async def chaos_kill_controller_leader():
    h = H()
    st = await h.admin.controller_status()
    leader = next((s for s in st if s.get("is_leader")), None)
    if not leader:
        raise HTTPException(409, "no controller leader")
    await asyncio.to_thread(h.chaos.kill, f"controller-{leader['node_id']}")
    h.event(f"CHAOS: killed controller-{leader['node_id']} (Raft leader)", "bad")
    return {"killed": f"controller-{leader['node_id']}"}


SCENARIOS = {
    "leader-failure": lambda h: scenarios.leader_failure(h.bootstrap, h.brokers, h.chaos, records=4000, rate=1000),
    "consumer-restart": lambda h: scenarios.consumer_restart(h.bootstrap, records=2000),
    "rebalance": lambda h: scenarios.rebalance(h.bootstrap, phase_seconds=2.5),
    "double-failure": lambda h: scenarios.double_failure(h.bootstrap, h.brokers, h.chaos, records=1_000_000, rate=1000),
}


@app.post("/api/scenarios/{name}")
async def run_scenario(name: str):
    h = H()
    if name not in SCENARIOS:
        raise HTTPException(404)
    if any(r["status"] == "running" for r in h.runs):
        raise HTTPException(409, "a scenario is already running")
    run: dict[str, Any] = {"id": len(h.runs) + 1, "name": name, "status": "running", "report": None,
                           "started": time.time()}
    h.runs.append(run)
    h.event(f"scenario {name} started")

    async def go():
        try:
            rep = await SCENARIOS[name](h)
            run["report"] = rep.to_dict()
            run["status"] = "passed" if rep.passed else "failed"
        except Exception as e:
            run["status"], run["report"] = "error", {"steps": [str(e)], "checks": [], "metrics": {}}
        h.event(f"scenario {name}: {run['status'].upper()}", "good" if run["status"] == "passed" else "bad")
    h.keep(asyncio.create_task(go()))
    return run


@app.get("/api/scenarios")
async def list_runs():
    return H().runs[-10:]


@app.websocket("/ws")
async def ws(socket: WebSocket):
    await socket.accept()
    H().sockets.add(socket)
    try:
        while True:
            await socket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        H().sockets.discard(socket)


if WEB_DIST.exists():
    app.mount("/assets", StaticFiles(directory=WEB_DIST / "assets"), name="assets")

    @app.get("/{path:path}")
    async def spa(path: str):
        return FileResponse(WEB_DIST / "index.html")
