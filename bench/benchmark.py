"""Evaluation harness: throughput vs partitions and recovery time after leader failure.

    python bench/benchmark.py throughput --records 20000 --trials 3
    python bench/benchmark.py recovery --trials 5
    python bench/benchmark.py plot

Results are written as JSON to bench/results/ and figures to docs/report/figures/.
Requires a running cluster (``eventlog dev up``).
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from eventlog import scenarios  # noqa: E402
from eventlog.client.admin import AdminClient  # noqa: E402
from eventlog.client.producer import Producer, ProducerConfig  # noqa: E402
from eventlog.common.config import ClusterConfig  # noqa: E402
from eventlog.devcluster import LocalProcessChaos  # noqa: E402

RESULTS = ROOT / "bench" / "results"
FIGURES = ROOT / "docs" / "report" / "figures"


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


async def throughput_trial(boot: list[str], partitions: int, records: int, value_size: int,
                           batch_size: int) -> dict:
    admin = AdminClient(boot)
    topic = f"bench-p{partitions}-{int(time.time() * 1000)}"
    await admin.create_topic(topic, partitions, 3)
    await admin.close()
    await asyncio.sleep(0.5)                       # let leaders install their epoch
    producer = Producer(boot, ProducerConfig(batch_size=batch_size))
    await producer.start()
    await producer.metadata.num_partitions(topic)
    payload = os.urandom(value_size)
    latencies: list[float] = []
    start = time.perf_counter()
    futs = []
    for i in range(records):
        t0 = time.perf_counter()
        f = producer.send_nowait(topic, payload, f"key-{i}".encode())
        def _record(_fut: asyncio.Future, t0: float = t0) -> None:
            latencies.append(time.perf_counter() - t0)
        f.add_done_callback(_record)
        futs.append(f)
        if i % 1000 == 0:
            await asyncio.sleep(0)
    res = await asyncio.gather(*futs, return_exceptions=True)
    elapsed = time.perf_counter() - start
    await producer.close()
    ok = sum(1 for r in res if not isinstance(r, Exception))
    return {"partitions": partitions, "records": records, "acked": ok, "seconds": elapsed,
            "records_per_sec": ok / elapsed, "mb_per_sec": ok * value_size / elapsed / 1e6,
            "latency_p50_ms": pct(latencies, 50) * 1000, "latency_p99_ms": pct(latencies, 99) * 1000}


async def run_throughput(args) -> None:
    cl = ClusterConfig.load(args.config)
    rows = []
    for n in (1, 2, 4):
        for t in range(args.trials):
            r = await throughput_trial(cl.controller_targets, n, args.records, args.value_size, args.batch_size)
            r["trial"] = t
            rows.append(r)
            print(f"partitions={n} trial={t}: {r['records_per_sec']:,.0f} rec/s  "
                  f"p50={r['latency_p50_ms']:.1f}ms p99={r['latency_p99_ms']:.1f}ms")
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / "throughput.json").write_text(json.dumps(
        {"config": vars(args) | {"fsync": cl.storage.fsync}, "rows": rows}, indent=2, default=str))


async def run_recovery(args) -> None:
    cl = ClusterConfig.load(args.config)
    chaos = LocalProcessChaos(args.config)
    brokers = {b.id: b.target for b in cl.brokers}
    rows = []
    for t in range(args.trials):
        rep = await scenarios.leader_failure(cl.controller_targets, brokers, chaos, partition=t % 4,
                                             records=args.records, rate=args.rate, kill_after=1.0)
        row = {"trial": t, "passed": rep.passed, **rep.metrics}
        rows.append(row)
        print(f"trial {t}: recovery={row.get('recovery_time_ms')} ms election_visible="
              f"{row.get('election_visible_ms')} ms passed={rep.passed} dups={row.get('duplicates_in_log')}")
        await asyncio.sleep(3)                     # let the restarted broker catch up
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / "recovery.json").write_text(json.dumps(
        {"config": vars(args) | {"timing": cl.timing.__dict__}, "rows": rows}, indent=2, default=str))


def plot(_args) -> None:
    try:
        import matplotlib
    except ImportError:
        print("matplotlib not installed: results are saved in bench/results/*.json; "
              "install it (pip install matplotlib) and run `python bench/benchmark.py plot`")
        return
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    FIGURES.mkdir(parents=True, exist_ok=True)
    tp_file, rc_file = RESULTS / "throughput.json", RESULTS / "recovery.json"
    if tp_file.exists():
        rows = json.loads(tp_file.read_text())["rows"]
        parts = sorted({r["partitions"] for r in rows})
        mean = [statistics.mean(r["records_per_sec"] for r in rows if r["partitions"] == n) for n in parts]
        sd = [statistics.pstdev([r["records_per_sec"] for r in rows if r["partitions"] == n]) for n in parts]
        p99 = [statistics.mean(r["latency_p99_ms"] for r in rows if r["partitions"] == n) for n in parts]
        fig, ax = plt.subplots(1, 2, figsize=(10, 4))
        ax[0].bar([str(p) for p in parts], mean, yerr=sd, color="#4C78A8", capsize=4)
        ax[0].set(title="Producer throughput (acks = majority, RF=3)", xlabel="partitions", ylabel="records / s")
        ax[1].plot([str(p) for p in parts], p99, marker="o", color="#F58518")
        ax[1].set(title="p99 commit latency", xlabel="partitions", ylabel="ms")
        fig.tight_layout()
        fig.savefig(FIGURES / "throughput_vs_partitions.png", dpi=150)
        print("wrote", FIGURES / "throughput_vs_partitions.png")
    if rc_file.exists():
        rows = json.loads(rc_file.read_text())["rows"]
        rec = [r.get("recovery_time_ms", 0) for r in rows]
        ele = [r.get("election_visible_ms", 0) for r in rows]
        fig, ax = plt.subplots(figsize=(7, 4))
        x = range(len(rows))
        ax.bar([i - 0.2 for i in x], ele, width=0.4, label="new leader visible in metadata", color="#54A24B")
        ax.bar([i + 0.2 for i in x], rec, width=0.4, label="first committed write after kill", color="#E45756")
        ax.axhline(3000, ls="--", color="gray", lw=1, label="broker session timeout (3 s)")
        ax.set(title="Recovery after leader failure", xlabel="trial", ylabel="ms since hard kill")
        ax.legend(fontsize=8)
        fig.tight_layout()
        fig.savefig(FIGURES / "recovery_time.png", dpi=150)
        print("wrote", FIGURES / "recovery_time.png")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=None)
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("throughput")
    t.add_argument("--records", type=int, default=20000)
    t.add_argument("--trials", type=int, default=3)
    t.add_argument("--value-size", type=int, default=100)
    t.add_argument("--batch-size", type=int, default=1000)
    r = sub.add_parser("recovery")
    r.add_argument("--trials", type=int, default=5)
    r.add_argument("--records", type=int, default=3000)
    r.add_argument("--rate", type=float, default=1000)
    sub.add_parser("plot")
    args = ap.parse_args()
    if args.cmd == "throughput":
        asyncio.run(run_throughput(args))
    elif args.cmd == "recovery":
        asyncio.run(run_recovery(args))
    plot(args)


if __name__ == "__main__":
    main()
