"""Gateway REST API against the real test cluster (the same calls the React console makes)."""
import os
import time

import pytest
from fastapi.testclient import TestClient

from tests.integration.conftest import CONFIG

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def api(cluster):
    os.environ["EVENTLOG_CLUSTER"] = str(CONFIG)
    from gateway.app import app
    with TestClient(app) as client:
        yield client
    os.environ.pop("EVENTLOG_CLUSTER", None)


def wait(cond, timeout=30.0, interval=0.5):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        v = cond()
        if v:
            return v
        time.sleep(interval)
    raise AssertionError("condition not met in time")


def test_snapshot_shows_raft_and_brokers(api):
    # Earlier tests kill nodes: wait until leases are renewed everywhere, then assert.
    def healthy():
        s = api.get("/api/snapshot").json()["snapshot"]
        ok = s["brokers"] and all(b["alive"] and b["lease_valid"] for b in s["brokers"])
        return s if ok else None
    snap = wait(healthy)
    assert sum(c.get("is_leader", False) for c in snap["controllers"]) == 1
    assert len(snap["brokers"]) == 3
    assert set(snap["processes"]) >= {"broker-1", "controller-1"}


def test_topic_produce_and_errors(api):
    assert api.post("/api/topics", json={"name": "gw-topic", "partitions": 2}).json() == {"ok": True}
    dup = api.post("/api/topics", json={"name": "gw-topic"})
    assert dup.status_code == 400 and dup.json()["detail"].startswith("TOPIC_ALREADY_EXISTS")
    r = api.post("/api/produce", json={"topic": "gw-topic", "key": "alice", "value": "hi", "count": 10}).json()
    assert r["committed"] == 10 and r["failed"] == 0
    assert len({x["partition"] for x in r["results"]}) == 1            # same key -> same partition
    offsets = [x["offset"] for x in r["results"]]
    assert offsets == sorted(offsets)
    bad = api.post("/api/produce", json={"topic": "nope", "value": "x"})
    assert bad.status_code == 400 and "UNKNOWN_TOPIC" in bad.json()["detail"]


def test_managed_consumers_share_partitions(api):
    api.post("/api/topics", json={"name": "gw-group", "partitions": 4})
    api.post("/api/produce", json={"topic": "gw-group", "value": "m", "count": 200})
    a = api.post("/api/consumers", json={"group": "gw-g", "topic": "gw-group"}).json()
    b = api.post("/api/consumers", json={"group": "gw-g", "topic": "gw-group"}).json()

    def settled():
        cs = [c for c in api.get("/api/snapshot").json()["consumers"] if c["group"] == "gw-g"]
        owned = sorted(p for c in cs for p in c["assignment"])
        gens = {c["generation"] for c in cs}
        return cs if owned == [f"gw-group-{p}" for p in range(4)] and len(gens) == 1 else None
    cs = wait(settled)
    assert all(len(c["assignment"]) == 2 for c in cs)
    wait(lambda: sum(c["consumed"] for c in api.get("/api/snapshot").json()["consumers"]
                     if c["group"] == "gw-g") >= 200)
    assert api.post(f"/api/consumers/{a['id']}/crash").json() == {"ok": True}
    assert api.delete(f"/api/consumers/{b['id']}").json() == {"ok": True}


def test_scenario_endpoint_runs_consumer_restart(api):
    run = api.post("/api/scenarios/consumer-restart").json()
    assert run["status"] == "running"
    assert api.post("/api/scenarios/rebalance").status_code == 409     # one at a time
    done = wait(lambda: next((r for r in api.get("/api/scenarios").json()
                              if r["id"] == run["id"] and r["status"] != "running"), None), timeout=90)
    assert done["status"] == "passed", done["report"]["steps"]


def test_chaos_kill_leader_and_recover(api, cluster):
    api.post("/api/topics", json={"name": "gw-chaos", "partitions": 1})
    api.post("/api/produce", json={"topic": "gw-chaos", "value": "before", "count": 5})
    killed = api.post("/api/chaos/kill-leader", json={"topic": "gw-chaos", "partition": 0}).json()["killed"]
    r = api.post("/api/produce", json={"topic": "gw-chaos", "value": "after", "count": 5}).json()
    assert r["committed"] == 5                                          # producer retried through the election
    assert api.post("/api/chaos/start", json={"node": killed}).json() == {"ok": True}
    wait(lambda: all(b["alive"] for b in api.get("/api/snapshot").json()["snapshot"]["brokers"]))
