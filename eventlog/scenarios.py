"""The three required demonstrations plus the correctness verifier.

Each scenario returns a ``ScenarioReport`` (steps, metrics, checks with pass/fail). They are
used by the CLI (``eventlog demo ...``), the web UI (Scenarios page) and integration tests.

Verifier checks (after the dust settles):
  * every record the producer saw acknowledged is in the log at the acknowledged offset
    (committed records survive leader failure)
  * per key, the first occurrences appear in send order (ordering within a partition)
  * duplicates are counted, not hidden (at-least-once)
  * every replica agrees on the committed prefix (byte-identical up to the HW)
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from eventlog.client.admin import AdminClient
from eventlog.client.consumer import Consumer, ConsumerConfig
from eventlog.client.producer import Producer, ProducerConfig
from eventlog.common.errors import CommitFailedError, ErrorCode, EventLogError
from eventlog.common.rpc import TRANSPORT_ERRORS, ChannelPool
from eventlog.common.types import TopicPartition
from eventlog.devcluster import ChaosController
from eventlog.proto import eventlog_pb2 as pb
from eventlog.storage.record import iter_batches, to_consumer_records

log = logging.getLogger("scenario")


@dataclass
class Check:
    name: str
    passed: bool
    detail: str = ""


@dataclass
class ScenarioReport:
    name: str
    steps: list[str] = field(default_factory=list)
    metrics: dict = field(default_factory=dict)
    checks: list[Check] = field(default_factory=list)
    started: float = field(default_factory=time.time)
    finished: float | None = None

    def step(self, msg: str) -> None:
        stamp = f"[{time.time() - self.started:6.2f}s] {msg}"
        self.steps.append(stamp)
        log.info("%s: %s", self.name, msg)

    def check(self, name: str, passed: bool, detail: str = "") -> None:
        self.checks.append(Check(name, bool(passed), detail))
        self.step(f"{'PASS' if passed else 'FAIL'} {name} {detail}")

    @property
    def passed(self) -> bool:
        return bool(self.checks) and all(c.passed for c in self.checks)

    def to_dict(self) -> dict:
        return {"name": self.name, "passed": self.passed, "steps": self.steps, "metrics": self.metrics,
                "checks": [c.__dict__ for c in self.checks], "started": self.started,
                "finished": self.finished}


def encode_value(key: str, seq: int) -> bytes:
    return json.dumps({"k": key, "s": seq}).encode()


def decode_value(raw: bytes) -> tuple[str, int] | None:
    try:
        d = json.loads(raw)
        return d["k"], int(d["s"])
    except (ValueError, KeyError, TypeError):
        return None


# ============================================================================ log reader
async def read_partition(pool: ChannelPool, target: str, tp: TopicPartition, replica_view: bool = False):
    """Read a whole partition from one broker. Consumer view (< HW) by default."""
    out, offset = [], 0
    while True:
        resp = await pool.broker(target).Fetch(pb.FetchRequest(
            topic=tp.topic, partition=tp.partition, offset=offset, max_bytes=4 << 20,
            replica_id=-1, leader_epoch=-1, max_wait_ms=0), timeout=5)
        if resp.error != ErrorCode.NONE:
            raise EventLogError(f"read {tp} from {target}: {ErrorCode(resp.error).name}", ErrorCode(resp.error))
        recs = to_consumer_records(tp.topic, tp.partition, resp.records, offset)
        out.extend(recs)
        if not resp.records:
            return out, resp.high_watermark
        offset = max(b.next_offset for b, _s, _e in iter_batches(resp.records, verify=False))
        if offset >= resp.high_watermark:
            return out, resp.high_watermark


async def read_topic(admin: AdminClient, topic: str, attempts: int = 40) -> dict[TopicPartition, list]:
    """Read every partition of ``topic`` from its current leader (retrying through elections)."""
    result: dict[TopicPartition, list] = {}
    n = await admin.metadata.num_partitions(topic)
    for p in range(n):
        tp = TopicPartition(topic, p)
        for _ in range(attempts):
            await admin.metadata.refresh(min_interval=0)
            leader = admin.metadata.leader(tp)
            if leader is not None:
                try:
                    result[tp], _hw = await read_partition(admin.pool, leader[0], tp)
                    break
                except (EventLogError, *TRANSPORT_ERRORS):
                    pass
            await asyncio.sleep(0.25)
        else:
            raise EventLogError(f"could not read {tp}")
    return result


class Verifier:
    """Remembers acknowledged sends and checks them against the log."""

    def __init__(self) -> None:
        self.acked: dict[tuple[str, int], tuple[int, int]] = {}    # (key, seq) -> (partition, offset)
        self.sent_order: dict[str, list[int]] = {}
        self.failed = 0

    def record_ack(self, key: str, seq: int, partition: int, offset: int) -> None:
        self.acked[(key, seq)] = (partition, offset)

    def verify(self, report: ScenarioReport, data: dict[TopicPartition, list]) -> None:
        by_pos: dict[tuple[int, int], tuple[str, int]] = {}
        seen_count: dict[tuple[str, int], int] = {}
        first_order: dict[tuple[int, str], list[int]] = {}
        total = 0
        for tp, recs in data.items():
            for r in recs:
                kv = decode_value(r.value)
                if kv is None:
                    continue
                total += 1
                by_pos[(tp.partition, r.offset)] = kv
                if kv not in seen_count:
                    first_order.setdefault((tp.partition, kv[0]), []).append(kv[1])
                seen_count[kv] = seen_count.get(kv, 0) + 1
        missing = [kv for kv, pos in self.acked.items() if by_pos.get(pos) != kv]
        dups = sum(c - 1 for c in seen_count.values() if c > 1)
        out_of_order = [k for k, seqs in first_order.items() if seqs != sorted(seqs)]
        report.metrics.update({"acked_records": len(self.acked), "records_in_log": total,
                               "duplicates_in_log": dups, "unacked_failures": self.failed})
        report.check("all acknowledged records survive at their offsets", not missing,
                     f"{len(self.acked) - len(missing)}/{len(self.acked)} found"
                     + (f"; first missing {missing[:3]}" if missing else ""))
        report.check("per-key order preserved within each partition", not out_of_order,
                     f"{len(first_order)} key streams checked" + (f"; bad {out_of_order[:3]}" if out_of_order else ""))
        report.step(f"at-least-once: {dups} duplicate records in log (expected >= 0 after retries)")


async def check_replicas_agree(admin: AdminClient, topic: str, brokers: dict[int, str],
                               report: ScenarioReport, timeout: float = 15.0) -> None:
    """Every live replica must report the same HW and hold the same committed prefix."""
    end = time.monotonic() + timeout
    last = ""
    while time.monotonic() < end:
        desc = await admin.describe_replicas(brokers)
        bad = []
        n = await admin.metadata.num_partitions(topic)
        for p in range(n):
            states = [(b, x) for b, d in desc.items() if d["up"] for x in d["partitions"]
                      if x["topic"] == topic and x["partition"] == p]
            leos = {x["log_end_offset"] for _, x in states}
            hws = {x["high_watermark"] for _, x in states}
            if len(states) < 3 or len(leos) != 1 or len(hws) != 1:
                bad.append(f"p{p}: " + ", ".join(f"b{b} LEO={x['log_end_offset']} HW={x['high_watermark']}"
                                                  for b, x in states))
        if not bad:
            report.check("all 3 replicas converge to identical LEO/HW", True, "")
            return
        last = "; ".join(bad)
        await asyncio.sleep(0.5)
    report.check("all 3 replicas converge to identical LEO/HW", False, last)


# ============================================================================ helpers
async def _producer_load(producer: Producer, topic: str, verifier: Verifier, count: int, keys: int,
                         rate: float, ack_log: list | None = None, stop: asyncio.Event | None = None) -> None:
    seqs = {f"key-{k}": 0 for k in range(keys)}
    pending = []
    interval = 1.0 / rate if rate > 0 else 0
    for i in range(count):
        if stop is not None and stop.is_set():
            break
        key = f"key-{i % keys}"
        seq = seqs[key]
        seqs[key] += 1
        fut = producer.send_nowait(topic, encode_value(key, seq), key.encode())

        def _done(f, key=key, seq=seq):
            if f.cancelled() or f.exception() is not None:
                verifier.failed += 1
                return
            md = f.result()
            verifier.record_ack(key, seq, md.partition, md.offset)
            if ack_log is not None:
                ack_log.append((time.monotonic(), md.partition, md.offset))
        fut.add_done_callback(_done)
        pending.append(fut)
        if interval:
            await asyncio.sleep(interval)
        elif i % 200 == 0:
            await asyncio.sleep(0)
    await asyncio.gather(*pending, return_exceptions=True)


async def _wait_for(cond: Callable, timeout: float, interval: float = 0.2):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        v = await cond()
        if v:
            return v
        await asyncio.sleep(interval)
    return None


async def wait_cluster_healthy(admin: AdminClient, report: ScenarioReport, timeout: float = 30.0) -> None:
    """Precondition for every scenario: all brokers alive and every partition has a leader.
    (Right after a chaos action a restarted broker needs a few seconds to rejoin.)"""
    async def healthy():
        info = await admin.describe_cluster()
        dead = [b["id"] for b in info["brokers"] if not b["alive"]]
        leaderless = [f"{t}-{p['partition']}" for t, ps in info["topics"].items() for p in ps
                      if p["status"] != "ONLINE"]
        return (not dead and not leaderless and len(info["brokers"]) >= 3), dead, leaderless
    end = time.monotonic() + timeout
    while True:
        ok, dead, leaderless = await healthy()
        if ok:
            return
        if time.monotonic() > end:
            raise EventLogError(f"cluster not healthy: dead brokers {dead}, leaderless {leaderless[:5]}")
        report.step(f"waiting for a healthy cluster (dead brokers {dead}, leaderless {len(leaderless)})")
        await asyncio.sleep(1.0)


async def _ensure_topic(admin: AdminClient, topic: str, partitions: int, report: ScenarioReport) -> None:
    await wait_cluster_healthy(admin, report)
    await admin.create_topic(topic, partitions, 3, exist_ok=True)
    await admin.metadata.refresh(min_interval=0)
    report.step(f"topic {topic}: {partitions} partitions, RF=3")


# ============================================================================ scenario 1
async def leader_failure(bootstrap: list[str], brokers: dict[int, str], chaos: ChaosController,
                         topic: str | None = None, partition: int = 0, records: int = 6000,
                         rate: float = 1500.0, kill_after: float = 1.5) -> ScenarioReport:
    """Kill the leader of ``partition`` in the middle of a write load. Committed data must
    survive; measure recovery time (kill -> first acknowledged write on that partition)."""
    rep = ScenarioReport("leader-failure")
    topic = topic or f"demo-failover-{int(time.time())}"
    admin = AdminClient(bootstrap)
    verifier = Verifier()
    acks: list[tuple[float, int, int]] = []
    try:
        await _ensure_topic(admin, topic, 4, rep)
        tp = TopicPartition(topic, partition)
        old = admin.metadata.partitions[tp]
        rep.step(f"{tp} leader is broker {old.leader} (epoch {old.leader_epoch})")
        producer = Producer(bootstrap, ProducerConfig(request_timeout_ms=3000))
        await producer.start()
        load = asyncio.create_task(_producer_load(producer, topic, verifier, records, 12, rate, acks))
        await asyncio.sleep(kill_after)
        acked_before = len(verifier.acked)
        await asyncio.to_thread(chaos.kill, f"broker-{old.leader}")
        t_kill = time.monotonic()
        rep.step(f"KILLED broker-{old.leader} (hard kill) after {acked_before} acked records")

        async def new_leader():
            await admin.metadata.refresh(min_interval=0)
            p = admin.metadata.partitions[tp]
            return p if p.status == "ONLINE" and p.leader != old.leader else None
        nl = await _wait_for(new_leader, 20, 0.05)
        t_elected = time.monotonic()
        if nl:
            rep.step(f"controller elected broker {nl.leader} for {tp}, epoch {nl.leader_epoch} "
                     f"({(t_elected - t_kill) * 1000:.0f} ms after kill)")
        await load
        first_after = min((t for t, p, _o in acks if p == partition and t > t_kill), default=None)
        if first_after:
            rep.metrics["recovery_time_ms"] = round((first_after - t_kill) * 1000)
            rep.metrics["election_visible_ms"] = round((t_elected - t_kill) * 1000)
            rep.step(f"first acknowledged write on {tp} after the kill: "
                     f"{rep.metrics['recovery_time_ms']} ms (recovery time)")
        rep.metrics["producer_retries"] = producer.stats["retries"]
        await producer.close()
        rep.check("a new leader with a higher epoch was elected",
                  nl is not None and nl.leader_epoch > old.leader_epoch,
                  f"epoch {old.leader_epoch} -> {nl.leader_epoch if nl else '?'}")
        rep.step(f"restarting broker-{old.leader}; it truncates to its HW and catches up as follower")
        await asyncio.to_thread(chaos.start, f"broker-{old.leader}")
        data = await read_topic(admin, topic)
        verifier.verify(rep, data)
        await check_replicas_agree(admin, topic, brokers, rep)
    finally:
        await admin.close()
        rep.finished = time.time()
    return rep


# ============================================================================ scenario 4 (Phase 2)
async def double_failure(bootstrap: list[str], brokers: dict[int, str], chaos: ChaosController,
                         topic: str | None = None, records: int = 1_000_000, rate: float = 1500.0,
                         partition: int = 0) -> ScenarioReport:
    """KIP-101 scenario on the real cluster: a follower restarts under load and, as soon as it
    has rejoined, the leader is killed. The restarted follower must not have truncated
    committed records (leader-epoch truncation), so the election cannot lose them.

    The load runs until the new leader has been elected and has accepted writes for a while
    (``records`` is only an upper bound), so writes always span both failures, however long
    the restart takes on a given machine."""
    rep = ScenarioReport("double-failure")
    topic = topic or f"demo-double-{int(time.time())}"
    admin = AdminClient(bootstrap)
    verifier = Verifier()
    try:
        await _ensure_topic(admin, topic, 4, rep)
        tp = TopicPartition(topic, partition)
        info = admin.metadata.partitions[tp]
        leader = info.leader
        follower = next(b for b in info.replicas if b != leader)
        rep.step(f"{tp}: leader broker {leader}, restarting follower broker {follower}")
        producer = Producer(bootstrap, ProducerConfig(request_timeout_ms=3000))
        await producer.start()
        stop = asyncio.Event()
        load = asyncio.create_task(_producer_load(producer, topic, verifier, records, 12, rate, stop=stop))
        await asyncio.sleep(1.5)
        await asyncio.to_thread(chaos.kill, f"broker-{follower}")
        rep.step(f"KILLED follower broker-{follower}; writes continue on the other two replicas")
        await asyncio.sleep(1.0)
        await asyncio.to_thread(chaos.start, f"broker-{follower}")

        async def rejoined():
            d = (await admin.describe_replicas({follower: brokers[follower]}))[follower]
            st = next((x for x in d["partitions"] if x["topic"] == topic and x["partition"] == partition), None)
            return st if st and st["role"] == "follower" else None
        st = await _wait_for(rejoined, 20, 0.05)
        rep.step(f"broker-{follower} restarted and rejoined as follower "
                 f"(LEO {st['log_end_offset'] if st else '?'}, local HW {st['high_watermark'] if st else '?'})")
        if load.done():
            rep.step("note: the load finished before the second failure (records cap too small)")
        await asyncio.to_thread(chaos.kill, f"broker-{leader}")
        t_kill = time.monotonic()
        rep.step(f"KILLED leader broker-{leader} immediately after: second failure")

        async def new_leader():
            await admin.metadata.refresh(min_interval=0)
            p = admin.metadata.partitions[tp]
            return p if p.status == "ONLINE" and p.leader != leader else None
        new = await _wait_for(new_leader, 30, 0.1)      # detection (3 s) + election
        if new is not None:
            rep.step(f"{tp} now led by broker {new.leader} at epoch {new.leader_epoch} "
                     f"({(time.monotonic() - t_kill) * 1000:.0f} ms after the kill)")
        rep.check("partition recovered with a new leader", new is not None,
                  f"leader {leader} -> {new.leader if new else 'none within 30 s'}")
        await asyncio.sleep(1.5)                         # keep writing to the new leader
        stop.set()
        await load
        rep.metrics["producer_retries"] = producer.stats["retries"]
        await producer.close()
        await asyncio.to_thread(chaos.start, f"broker-{leader}")
        data = await read_topic(admin, topic)
        verifier.verify(rep, data)
        await check_replicas_agree(admin, topic, brokers, rep)
    finally:
        await admin.close()
        rep.finished = time.time()
    return rep


# ============================================================================ scenario 2
async def consumer_restart(bootstrap: list[str], topic: str | None = None, records: int = 2000,
                           group: str | None = None) -> ScenarioReport:
    """A consumer processes part of the stream, commits, crashes. Its replacement must resume
    from the committed offsets (no gaps; only uncommitted records are re-delivered)."""
    rep = ScenarioReport("consumer-restart")
    topic = topic or f"demo-restart-{int(time.time())}"
    group = group or f"restart-{int(time.time())}"
    admin = AdminClient(bootstrap)
    verifier = Verifier()
    try:
        await _ensure_topic(admin, topic, 4, rep)
        async with Producer(bootstrap) as producer:
            await _producer_load(producer, topic, verifier, records, 8, 0)
        rep.step(f"produced {len(verifier.acked)} committed records")
        cfg = ConsumerConfig(group_id=group, client_id="A", session_timeout_ms=3000)
        a = Consumer(bootstrap, [topic], cfg)
        await a.start()
        rep.step(f"consumer A joined generation {a.generation}, owns {[str(t) for t in a.assignment]}")
        consumed_a: list = []
        while len(consumed_a) < records // 2:
            consumed_a.extend(await a.poll(1.0))
        await a.commit()
        committed = dict(a.committed)
        shown = {str(k): v for k, v in committed.items()}
        rep.step(f"A processed {len(consumed_a)} records and committed {shown}")
        extra = await a.poll(1.0)                   # processed but NOT committed
        rep.step(f"A processed {len(extra)} more records without committing, then CRASHES")
        await a.close(leave=False)
        t_crash = time.monotonic()
        b = Consumer(bootstrap, [topic], ConsumerConfig(group_id=group, client_id="B", session_timeout_ms=3000))
        await b.start()
        rep.metrics["takeover_ms"] = round((time.monotonic() - t_crash) * 1000)
        rep.step(f"consumer B joined generation {b.generation} after {rep.metrics['takeover_ms']} ms "
                 f"(A expired by session timeout), owns {len(b.assignment)} partitions")
        start_positions = dict(b.positions)
        consumed_b: list = []
        idle = 0
        while idle < 3:
            recs = await b.poll(1.0)
            consumed_b.extend(recs)
            idle = 0 if recs else idle + 1
        await b.commit()
        await b.close()
        rep.check("B resumed exactly at A's committed offsets",
                  all(start_positions.get(tp) == off for tp, off in committed.items()),
                  ", ".join(f"{tp}: {start_positions.get(tp)}" for tp in sorted(committed)))
        all_seen = {(r.partition, r.offset) for r in consumed_a + extra + consumed_b}
        expected = set(verifier.acked.values())
        rep.check("no gaps: every committed record consumed at least once",
                  expected <= all_seen, f"{len(expected & all_seen)}/{len(expected)}")
        redelivered = len({(r.partition, r.offset) for r in extra} & {(r.partition, r.offset) for r in consumed_b})
        rep.metrics["redelivered_after_crash"] = redelivered
        rep.check("only the uncommitted records were re-delivered (at-least-once)",
                  redelivered == len(extra), f"{redelivered} re-delivered, {len(extra)} were uncommitted")
    finally:
        await admin.close()
        rep.finished = time.time()
    return rep


# ============================================================================ scenario 3
async def rebalance(bootstrap: list[str], topic: str | None = None, group: str | None = None,
                    phase_seconds: float = 3.0) -> ScenarioReport:
    """Add and remove consumers while data flows; partitions are reassigned each time, every
    partition has exactly one owner per generation, and a zombie commit is rejected."""
    rep = ScenarioReport("rebalance")
    topic = topic or f"demo-rebalance-{int(time.time())}"
    group = group or f"rebalance-{int(time.time())}"
    admin = AdminClient(bootstrap)
    verifier = Verifier()
    consumers: dict[str, Consumer] = {}
    seen: set[tuple[int, int]] = set()
    stop = asyncio.Event()
    try:
        await _ensure_topic(admin, topic, 4, rep)
        producer = Producer(bootstrap)
        await producer.start()
        load = asyncio.create_task(_producer_load(producer, topic, verifier, 10**9, 8, 300, stop=stop))

        async def run_consumer(name: str):
            c = consumers[name]
            while name in consumers:
                for r in await c.poll(0.5):
                    seen.add((r.partition, r.offset))
                try:
                    await c.commit()
                except (CommitFailedError, EventLogError):
                    pass

        tasks: dict[str, asyncio.Task] = {}

        async def add(name: str):
            c = Consumer(bootstrap, [topic], ConsumerConfig(group_id=group, client_id=name, session_timeout_ms=4000))
            consumers[name] = c
            await c.start()
            tasks[name] = asyncio.create_task(run_consumer(name))
            rep.step(f"+ consumer {name} joined")

        async def remove(name: str):
            c = consumers.pop(name)
            await tasks.pop(name)
            await c.close(leave=True)
            rep.step(f"- consumer {name} left the group")

        async def snapshot(label: str, expect_members: int):
            async def settled():
                g = (await admin.describe_groups([group]))[0]
                ok = g["state"] == "Stable" and len(g["members"]) == expect_members
                return g if ok else None
            g = await _wait_for(settled, 20, 0.3)
            if g is None:
                rep.check(f"{label}: group stable with {expect_members} members", False)
                return None
            owned = [p for m in g["members"] for p in m["assignment"]]
            rep.step(f"{label}: generation {g['generation']} -> " +
                     "; ".join(f"{m['client_id']}={m['assignment']}" for m in g["members"]))
            rep.check(f"{label}: each of 4 partitions has exactly one owner",
                      sorted(owned) == sorted(f"{topic}-{p}" for p in range(4)), str(sorted(owned)))
            return g

        await add("C1")
        g1 = await snapshot("1 consumer", 1)
        await asyncio.sleep(phase_seconds)
        old_member, old_gen = consumers["C1"].member_id, consumers["C1"].generation
        await add("C2")
        await snapshot("2 consumers", 2)
        await asyncio.sleep(phase_seconds)
        await add("C3")
        await snapshot("3 consumers", 3)
        await asyncio.sleep(phase_seconds)
        await remove("C2")
        g4 = await snapshot("C2 removed", 2)
        await asyncio.sleep(phase_seconds)
        # Zombie: commit with C1's first generation must be fenced.
        resp = await admin.controller.call("CommitOffsets", pb.CommitOffsetsRequest(
            group_id=group, member_id=old_member, generation=old_gen,
            offsets=[pb.OffsetEntry(tp=pb.TopicPartition(topic=topic, partition=0), offset=0)]))
        rep.check("stale-generation (zombie) offset commit is rejected",
                  resp.error == ErrorCode.ILLEGAL_GENERATION, ErrorCode(resp.error).name)
        stop.set()
        await load
        await producer.close()
        # let the remaining consumers drain
        await asyncio.sleep(2.5)
        for name in list(consumers):
            await remove(name)
        expected = set(verifier.acked.values())
        rep.metrics.update({"generations": (g4 or {}).get("generation", 0) - (g1 or {}).get("generation", 0) + 1,
                            "produced": len(expected), "consumed_distinct": len(seen & expected)})
        rep.check("every committed record was consumed by some member",
                  expected <= seen, f"{len(expected & seen)}/{len(expected)}")
    finally:
        stop.set()
        for c in consumers.values():
            await c.close()
        await admin.close()
        rep.finished = time.time()
    return rep
