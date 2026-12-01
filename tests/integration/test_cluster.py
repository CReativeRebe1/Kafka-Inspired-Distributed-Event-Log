"""End-to-end tests against a real 3-controller + 3-broker multi-process cluster.

Uses ``deploy/cluster.test.json`` (separate ports and ``data-test/``) so it never touches a
running development cluster. Run with:  ``pytest tests/integration -m integration``
"""
import asyncio

import pytest

from eventlog import scenarios
from eventlog.client.admin import AdminClient
from eventlog.client.consumer import Consumer
from eventlog.client.producer import Producer
from eventlog.common.types import TopicPartition

pytestmark = pytest.mark.integration

def brokers(sup):
    return {b.id: b.target for b in sup.cluster.brokers}


def test_produce_consume_roundtrip(cluster):
    async def go():
        boot = cluster.cluster.controller_targets
        admin = AdminClient(boot)
        await admin.create_topic("roundtrip", 4, 3)
        async with Producer(boot) as p:
            mds = await asyncio.gather(*(p.send("roundtrip", f"v{i}".encode(), f"k{i % 5}".encode())
                                         for i in range(200)))
        # same key -> same partition
        by_key = {}
        for i, md in enumerate(mds):
            by_key.setdefault(i % 5, set()).add(md.partition)
        assert all(len(v) == 1 for v in by_key.values())
        c = Consumer(boot, ["roundtrip"])
        await c.start()
        c.assign([TopicPartition("roundtrip", p) for p in range(4)])
        got = []
        for _ in range(20):
            got.extend(await c.poll(0.5))
            if len(got) >= 200:
                break
        await c.close()
        await admin.close()
        assert sorted(r.value for r in got) == sorted(f"v{i}".encode() for i in range(200))
    asyncio.run(go())


def test_demo1_leader_failure(cluster):
    rep = asyncio.run(scenarios.leader_failure(cluster.cluster.controller_targets, brokers(cluster),
                                               cluster, records=3000, rate=1000, kill_after=1.0))
    assert rep.passed, "\n".join(rep.steps)
    assert rep.metrics["recovery_time_ms"] < 10_000


def test_demo2_consumer_restart(cluster):
    rep = asyncio.run(scenarios.consumer_restart(cluster.cluster.controller_targets, records=1000))
    assert rep.passed, "\n".join(rep.steps)


def test_demo3_rebalance(cluster):
    rep = asyncio.run(scenarios.rebalance(cluster.cluster.controller_targets, phase_seconds=1.5))
    assert rep.passed, "\n".join(rep.steps)


def test_controller_failover_keeps_cluster_writable(cluster):
    async def go():
        boot = cluster.cluster.controller_targets
        admin = AdminClient(boot)
        await admin.create_topic("ctrl-failover", 2, 3, exist_ok=True)
        st = await admin.controller_status()
        leader = next(s for s in st if s.get("is_leader"))
        cluster.kill(f"controller-{leader['node_id']}")
        async with Producer(boot) as p:
            mds = await asyncio.gather(*(p.send("ctrl-failover", b"x", f"k{i}".encode()) for i in range(50)))
        assert len(mds) == 50
        st2 = await admin.controller_status()
        new_leader = next(s for s in st2 if s.get("is_leader"))
        assert new_leader["node_id"] != leader["node_id"] and new_leader["term"] > leader["term"]
        cluster.start(f"controller-{leader['node_id']}")
        await admin.close()
    asyncio.run(go())


def test_double_failure_follower_restart_then_leader_kill(cluster):
    rep = asyncio.run(scenarios.double_failure(cluster.cluster.controller_targets, brokers(cluster),
                                               cluster, records=1_000_000, rate=1000))
    assert rep.passed, "\n".join(rep.steps)
