"""``eventlog`` command-line interface (the terminal way to run and test the system).

    python -m eventlog.cli.main dev up --clean        start 3 controllers + 3 brokers locally
    python -m eventlog.cli.main cluster status
    python -m eventlog.cli.main topic create orders --partitions 4 --rf 3
    python -m eventlog.cli.main produce orders --count 1000 --key-space 10
    python -m eventlog.cli.main consume orders --group billing --commit
    python -m eventlog.cli.main group describe billing
    python -m eventlog.cli.main chaos kill-leader orders 0
"""
from __future__ import annotations

import asyncio
import json
import time

import typer

from eventlog.common.config import ClusterConfig
from eventlog.common.util import setup_logging

app = typer.Typer(add_completion=False, pretty_exceptions_enable=False, help="Kafka-inspired distributed event log")
dev = typer.Typer(help="Local multi-process cluster")
cluster_cmd = typer.Typer(help="Inspect the cluster")
topic = typer.Typer(help="Manage topics")
group = typer.Typer(help="Inspect consumer groups")
chaos = typer.Typer(help="Inject failures (local cluster)")
for sub, name in ((dev, "dev"), (cluster_cmd, "cluster"), (topic, "topic"), (group, "group"), (chaos, "chaos")):
    app.add_typer(sub, name=name)

ConfigOpt = typer.Option(None, "--config", "-c", help="cluster JSON (default deploy/cluster.local.json)")


def _cluster(config: str | None) -> ClusterConfig:
    return ClusterConfig.load(config)


def _run(coro):
    return asyncio.run(coro)


def _print(obj) -> None:
    typer.echo(json.dumps(obj, indent=2, default=str))


# ============================================================================ servers
@app.command()
def controller(id: int = typer.Option(..., "--id"), config: str | None = ConfigOpt,
               bind: str = typer.Option("0.0.0.0", help="bind host for gRPC")):
    """Run one ownership-service (Raft) node."""
    from eventlog.controller.server import run_controller
    setup_logging(f"controller-{id}")
    _run(run_controller(id, _cluster(config), bind))


@app.command()
def broker(id: int = typer.Option(..., "--id"), config: str | None = ConfigOpt,
           bind: str = typer.Option("0.0.0.0", help="bind host for gRPC")):
    """Run one broker."""
    from eventlog.broker.server import run_broker
    setup_logging(f"broker-{id}")
    _run(run_broker(id, _cluster(config), bind))


# ============================================================================ dev cluster
@dev.command("up")
def dev_up(clean: bool = typer.Option(False, help="wipe data first"), config: str | None = ConfigOpt,
           wait: bool = typer.Option(True, help="wait until a controller leader is elected"),
           nodes: str | None = typer.Option(None, help="comma-separated subset, e.g. controller-1,broker-1 "
                                                       "(multi-laptop: start only this machine's nodes)")):
    """Start nodes as detached background processes (all of them by default)."""
    from eventlog.devcluster import LocalProcessChaos
    sup = LocalProcessChaos(config)
    started = sup.up(clean=clean, only=[n.strip() for n in nodes.split(",")] if nodes else None)
    typer.echo(f"started {', '.join(started)}; logs in {sup.log_dir}")
    if wait and not nodes:
        _run(_wait_ready(sup.cluster))


async def _wait_ready(cluster: ClusterConfig, timeout: float = 30) -> None:
    from eventlog.client.admin import AdminClient
    admin = AdminClient(cluster.controller_targets)
    end = time.monotonic() + timeout
    try:
        while time.monotonic() < end:
            st = await admin.controller_status(timeout=0.5)
            if any(s.get("is_leader") for s in st):
                info = await admin.describe_cluster()
                alive = [b["id"] for b in info["brokers"] if b["alive"]]
                if len(alive) == len(cluster.brokers):
                    typer.echo(f"cluster ready: controller leader "
                               f"{next(s['node_id'] for s in st if s.get('is_leader'))}, brokers {alive}")
                    return
            await asyncio.sleep(0.3)
        typer.echo("timed out waiting for the cluster to become ready", err=True)
    finally:
        await admin.close()


@dev.command("down")
def dev_down(config: str | None = ConfigOpt):
    """Kill every local node."""
    from eventlog.devcluster import LocalProcessChaos
    LocalProcessChaos(config).down()
    typer.echo("all nodes stopped")


@dev.command("status")
def dev_status(config: str | None = ConfigOpt):
    from eventlog.devcluster import LocalProcessChaos
    _print(LocalProcessChaos(config).status())


@dev.command("logs")
def dev_logs(node: str, lines: int = 40, config: str | None = ConfigOpt):
    from eventlog.devcluster import LocalProcessChaos
    typer.echo(LocalProcessChaos(config).log_tail(node, lines))


# ============================================================================ inspection
@cluster_cmd.command("status")
def cluster_status(config: str | None = ConfigOpt):
    """Controllers (Raft roles), brokers, partitions with per-replica LEO/HW."""
    async def go():
        from eventlog.client.admin import AdminClient
        cl = _cluster(config)
        admin = AdminClient(cl.controller_targets)
        try:
            ctrl = await admin.controller_status()
            typer.echo("== ownership service ==")
            for s in ctrl:
                typer.echo(f"  {s['target']:<18} " + (
                    f"node {s['node_id']} {s['raft_state']:<9} term {s['term']} commit {s['commit_index']}"
                    + ("  <- LEADER" if s["is_leader"] else "") if s["up"] else "DOWN"))
            info = await admin.describe_cluster()
            typer.echo("== brokers ==")
            for b in info["brokers"]:
                typer.echo(f"  broker {b['id']} {b['host']}:{b['port']} {'alive' if b['alive'] else 'DEAD'}")
            replicas = await admin.describe_replicas({b.id: b.target for b in cl.brokers})
            for t, parts in info["topics"].items():
                typer.echo(f"== topic {t} ==")
                for p in parts:
                    rep = []
                    for r in p["replicas"]:
                        st = next((x for x in replicas.get(r, {}).get("partitions", [])
                                   if x["topic"] == t and x["partition"] == p["partition"]), None)
                        rep.append(f"b{r}:{st['role'][0].upper()} LEO={st['log_end_offset']} HW={st['high_watermark']}"
                                   if st else f"b{r}:down")
                    typer.echo(f"  p{p['partition']} leader={p['leader']} epoch={p['leader_epoch']} "
                               f"{p['status']:<8} | " + " | ".join(rep))
        finally:
            await admin.close()
    _run(go())


@topic.command("create")
def topic_create(name: str, partitions: int = 4, rf: int = typer.Option(3, "--rf"),
                 config: str | None = ConfigOpt):
    async def go():
        from eventlog.client.admin import AdminClient
        admin = AdminClient(_cluster(config).controller_targets)
        try:
            await admin.create_topic(name, partitions, rf)
            typer.echo(f"created topic {name} ({partitions} partitions, RF={rf})")
        finally:
            await admin.close()
    _run(go())


@topic.command("list")
def topic_list(config: str | None = ConfigOpt):
    async def go():
        from eventlog.client.admin import AdminClient
        admin = AdminClient(_cluster(config).controller_targets)
        try:
            _print((await admin.describe_cluster())["topics"])
        finally:
            await admin.close()
    _run(go())


@group.command("describe")
def group_describe(group_id: str | None = typer.Argument(None), config: str | None = ConfigOpt):
    async def go():
        from eventlog.client.admin import AdminClient
        admin = AdminClient(_cluster(config).controller_targets)
        try:
            _print(await admin.describe_groups([group_id] if group_id else []))
        finally:
            await admin.close()
    _run(go())


# ============================================================================ data plane
@app.command()
def produce(topic_name: str = typer.Argument(..., metavar="TOPIC"),
            value: str | None = typer.Option(None, help="single record value"),
            key: str | None = typer.Option(None, help="single record key"),
            count: int = typer.Option(0, help="generate this many records"),
            key_space: int = typer.Option(10, help="number of distinct keys when generating"),
            config: str | None = ConfigOpt):
    """Produce one record (--value/--key) or a generated stream (--count)."""
    async def go():
        from eventlog.client.producer import Producer
        async with Producer(_cluster(config).controller_targets) as p:
            if count <= 0:
                md = await p.send(topic_name, (value or "").encode(), key.encode() if key else None)
                typer.echo(f"committed {topic_name}-{md.partition}@{md.offset}")
                return
            await p.metadata.num_partitions(topic_name)
            start = time.perf_counter()
            futs = [p.send_nowait(topic_name, f"value-{i}".encode(), f"key-{i % key_space}".encode())
                    for i in range(count)]
            res = await asyncio.gather(*futs, return_exceptions=True)
            dt = time.perf_counter() - start
            ok = [r for r in res if not isinstance(r, Exception)]
            typer.echo(f"{len(ok)}/{count} committed in {dt:.2f}s ({len(ok) / dt:,.0f} rec/s); "
                       f"retries={p.stats['retries']}")
    _run(go())


@app.command()
def consume(topic_name: str = typer.Argument(..., metavar="TOPIC"),
            group_id: str | None = typer.Option(None, "--group", help="consumer group"),
            commit: bool = typer.Option(False, help="commit after each poll"),
            max_records: int = typer.Option(0, help="stop after this many records (0 = forever)"),
            idle_exit: float = typer.Option(0, help="exit after this many idle seconds (0 = never)"),
            config: str | None = ConfigOpt):
    """Consume and print records; with --group, partitions are shared within the group."""
    async def go():
        from eventlog.client.consumer import Consumer, ConsumerConfig
        from eventlog.common.types import TopicPartition
        cl = _cluster(config)
        c = Consumer(cl.controller_targets, [topic_name], ConsumerConfig(group_id=group_id, client_id="cli"))
        await c.start()
        if not group_id:
            n = await c.metadata.num_partitions(topic_name)
            c.assign([TopicPartition(topic_name, p) for p in range(n)])
        seen, idle_since = 0, time.monotonic()
        try:
            while True:
                recs = await c.poll(1.0)
                for r in recs:
                    typer.echo(f"{r.topic}-{r.partition}@{r.offset} key={r.key!r} value={r.value!r}")
                if recs:
                    idle_since = time.monotonic()
                    seen += len(recs)
                    if commit and group_id:
                        await c.commit()
                if max_records and seen >= max_records:
                    break
                if idle_exit and time.monotonic() - idle_since > idle_exit:
                    break
        finally:
            await c.close()
        typer.echo(f"consumed {seen} records")
    _run(go())


# ============================================================================ chaos
@chaos.command("kill")
def chaos_kill(node: str, config: str | None = ConfigOpt):
    """Hard-kill a node, e.g. broker-2 or controller-1."""
    from eventlog.devcluster import LocalProcessChaos
    LocalProcessChaos(config).kill(node)
    typer.echo(f"killed {node}")


@chaos.command("start")
def chaos_start(node: str, config: str | None = ConfigOpt):
    from eventlog.devcluster import LocalProcessChaos
    LocalProcessChaos(config).start(node)
    typer.echo(f"started {node}")


@chaos.command("kill-leader")
def chaos_kill_leader(topic_name: str = typer.Argument(..., metavar="TOPIC"), partition: int = 0,
                      config: str | None = ConfigOpt):
    """Kill the broker that currently leads TOPIC-PARTITION."""
    async def go():
        from eventlog.client.admin import AdminClient
        from eventlog.devcluster import LocalProcessChaos
        admin = AdminClient(_cluster(config).controller_targets)
        try:
            info = await admin.describe_cluster()
            leader = info["topics"][topic_name][partition]["leader"]
            LocalProcessChaos(config).kill(f"broker-{leader}")
            typer.echo(f"killed broker-{leader} (leader of {topic_name}-{partition})")
        finally:
            await admin.close()
    _run(go())


@chaos.command("kill-controller-leader")
def chaos_kill_controller_leader(config: str | None = ConfigOpt):
    async def go():
        from eventlog.client.admin import AdminClient
        from eventlog.devcluster import LocalProcessChaos
        admin = AdminClient(_cluster(config).controller_targets)
        try:
            st = await admin.controller_status()
            leader = next((s for s in st if s.get("is_leader")), None)
            if leader is None:
                typer.echo("no controller leader right now")
                return
            LocalProcessChaos(config).kill(f"controller-{leader['node_id']}")
            typer.echo(f"killed controller-{leader['node_id']}")
        finally:
            await admin.close()
    _run(go())


# ============================================================================ demos
demo = typer.Typer(help="Run the three required demonstrations with verification")
app.add_typer(demo, name="demo")


def _report(rep) -> None:
    typer.echo(chr(10).join(rep.steps))
    typer.echo("metrics: " + json.dumps(rep.metrics))
    typer.echo("RESULT: " + ("PASS" if rep.passed else "FAIL"))
    if not rep.passed:
        raise typer.Exit(1)


@demo.command("leader-failure")
def demo_leader_failure(records: int = 6000, rate: float = 1500, partition: int = 0,
                        config: str | None = ConfigOpt):
    """Demo 1: kill a partition leader during writes; no committed record may be lost."""
    from eventlog import scenarios
    from eventlog.devcluster import LocalProcessChaos
    setup_logging("demo", "WARNING")
    cl = _cluster(config)
    _report(_run(scenarios.leader_failure(cl.controller_targets, {b.id: b.target for b in cl.brokers},
                                          LocalProcessChaos(config), partition=partition,
                                          records=records, rate=rate)))


@demo.command("double-failure")
def demo_double_failure(records: int = 1_000_000, rate: float = 1500, config: str | None = ConfigOpt):
    """Phase 2: restart a follower, then kill the leader right after it rejoins (KIP-101 case)."""
    from eventlog import scenarios
    from eventlog.devcluster import LocalProcessChaos
    setup_logging("demo", "WARNING")
    cl = _cluster(config)
    _report(_run(scenarios.double_failure(cl.controller_targets, {b.id: b.target for b in cl.brokers},
                                          LocalProcessChaos(config), records=records, rate=rate)))


@demo.command("consumer-restart")
def demo_consumer_restart(records: int = 2000, config: str | None = ConfigOpt):
    """Demo 2: a consumer crashes; its replacement resumes from the committed offset."""
    from eventlog import scenarios
    setup_logging("demo", "WARNING")
    _report(_run(scenarios.consumer_restart(_cluster(config).controller_targets, records=records)))


@demo.command("rebalance")
def demo_rebalance(phase_seconds: float = 3.0, config: str | None = ConfigOpt):
    """Demo 3: add/remove consumers; partitions are reassigned, zombies are fenced."""
    from eventlog import scenarios
    setup_logging("demo", "WARNING")
    _report(_run(scenarios.rebalance(_cluster(config).controller_targets, phase_seconds=phase_seconds)))


if __name__ == "__main__":
    app()
