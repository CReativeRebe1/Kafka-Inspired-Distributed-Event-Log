# Kafka-Inspired Distributed Event Log

> **Topic 28: Kafka-Inspired Distributed Event Log.**
> Implement brokers storing partitioned, append-only topic logs with offsets. Producers route by
> key; each partition has a leader and replicated followers, with a commit watermark restricting what
> consumers can read. Support consumer groups, partition assignment, and durable committed
> offsets. Use a small consensus-backed ownership service so a failed leader is replaced without
> two active owners. Demonstrate leader failure, consumer restart, and rebalancing; verify that
> committed records survive. Report throughput and recovery time, and state at-least-once delivery
> and ordering within a partition. Concepts: partitioning, replication, leader election, commit
> points, consumer coordination, delivery semantics.

Team 6: Yogendra Patel · Rinkesh Verma

A small Kafka written from scratch in Python (asyncio + gRPC):

- **3 brokers** store **partitioned, append-only, segmented logs** on disk, with CRC-checked record batches and a sparse offset index.
- **Replication factor 3** with a **majority commit point** (high watermark); consumers never see uncommitted data.
- A **3-node Raft ownership service** that detects broker failure and runs **fenced, epoch-numbered leader elections**: there are never two active leaders, and no committed record is lost.
- **Consumer groups** with rebalancing and **durable, generation-fenced offsets**.
- **Leader-epoch truncation (KIP-101, Phase 2)**: a rejoining replica cuts only its truly divergent tail, so committed data survives even a follower restart followed by a leader failure.
- A **verifier** that checks after every failure test that *every acknowledged record survived at its offset*.
- A **web console** (FastAPI + React) for driving and watching the cluster: live replica HW/LEO bars, chaos buttons, one-click demos.

**Delivery semantics:** at-least-once, with ordering within a partition. Duplicates are possible after retries or a consumer crash, and are counted.

---

## Documentation

| Doc | Contents |
|---|---|
| [docs/HLD.md](docs/HLD.md) | Goals, context / container / deployment diagrams, guarantees, failure model, evaluation summary |
| [docs/LLD.md](docs/LLD.md) | Package and class diagrams, 6 sequence diagrams, 4 state machines, on-disk format, API and error codes, concurrency model, design patterns |
| [docs/flow.md](docs/flow.md) | Every flow end to end with its inputs, outputs, errors and side effects |
| [docs/decision.md](docs/decision.md) | 37 design decisions: requirement, options, trade-offs, choice, consequences; Phase 2 backlog |
| [docs/report/REPORT.md](docs/report/REPORT.md) · [REPORT.docx](docs/report/REPORT.docx) | **Final report**: design, correctness evidence, evaluation, limitations (Word version generated with `node scripts/report-docx/build.js`) |
| [docs/DEMO.md](docs/DEMO.md) | Live-demo runbook with talking points and Q&A |
| [docs/diagrams/](docs/diagrams/) | All 18 diagrams exported as PNG/SVG (`python scripts/export_diagrams.py`) |
| [docs/PLAN.md](docs/PLAN.md) | The approved implementation plan |

---

## Quick start (local processes; no Docker needed)

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    Linux/macOS: source .venv/bin/activate
pip install -e ".[gateway,dev]"               # installs the `eventlog` command
sh scripts/gen_proto.sh                        # (re)generate gRPC stubs

eventlog dev up --clean                        # 3 controllers + 3 brokers as background processes
eventlog topic create orders --partitions 4 --rf 3
eventlog produce orders --count 2000
eventlog cluster status                        # Raft roles + per-replica LEO/HW
eventlog consume orders --group billing --commit --idle-exit 3
eventlog dev down
```

Example `cluster status` output:

```
== ownership service ==
  127.0.0.1:7001     node 1 follower  term 1 commit 7
  127.0.0.1:7002     node 2 leader    term 1 commit 7  <- LEADER
  127.0.0.1:7003     node 3 follower  term 1 commit 7
== topic orders ==
  p0 leader=1 epoch=0 ONLINE   | b1:L LEO=601 HW=601 | b2:F LEO=601 HW=601 | b3:F LEO=601 HW=601
```

### The three demonstrations (each prints a step log and PASS/FAIL checks)

```bash
eventlog demo leader-failure       # kill a leader mid-write; all acked records survive
eventlog demo consumer-restart     # crash a consumer; replacement resumes at committed offsets
eventlog demo rebalance            # add/remove consumers; one owner per partition; zombie commit rejected
eventlog demo double-failure       # Phase 2: follower restarts, then the leader dies; leader-epoch truncation (KIP-101)

powershell -ExecutionPolicy Bypass -File scripts\demo.ps1     # the whole narrated live demo (docs/DEMO.md)
```

### Chaos from the terminal

```bash
eventlog chaos kill-leader orders 0
eventlog chaos kill-controller-leader
eventlog chaos start broker-1
```

### Web console

```bash
cd web && npm ci && npm run build && cd ..   # once (Node 18+); output in web/dist
uvicorn gateway.app:app --port 8000          # needs the cluster running → open http://localhost:8000
# UI development with hot reload: cd web && npm run dev  → http://localhost:5173 (proxies to :8000)
```

<p>
<img src="docs/report/screenshots/failover-recovered.png" width="49%">
<img src="docs/report/screenshots/scenarios.png" width="49%">
</p>

Tabs: **Cluster** (Raft nodes, broker leases, per-replica committed/uncommitted bars, live throughput, event timeline) · **Produce** (create topics, send keyed records, load generator) · **Consumers** (add / crash / leave group members, assignments, positions vs committed offsets) · **Chaos** (kill or start any node, kill a partition leader or the Raft leader) · **Scenarios** (run demos 1–3 and see the verifier's checks).

### Docker Compose (alternative)

```bash
docker compose -f deploy/docker-compose.yml up --build    # UI on http://localhost:8000
```

---

## Tests and benchmarks

```bash
pytest tests/unit                          # 35 tests, ~2 s (storage, routing, state machine, HW rules, groups, KIP-101)
pytest tests/integration -m integration    # 11 tests, ~65 s: real 6-process cluster on separate ports + gateway API
ruff check . && mypy eventlog gateway bench   # both clean; CI runs all of this on every push (.github/workflows/ci.yml)
python bench/benchmark.py throughput --records 30000 --trials 3
python bench/benchmark.py recovery --trials 5
```

### Results (one Windows laptop, all processes local, fsync on every append)

| | |
|---|---|
| Throughput, acks = majority | ~20.5k / 21.0k / 21.3k rec/s for 1 / 2 / 4 partitions (100 B records) |
| Recovery after a hard leader kill | **3.0–3.7 s** (mean 3.36 s) ≈ 3 s failure detection + 0.2–0.5 s election |
| Committed records lost in failure tests | **0** |

<p>
<img src="docs/report/figures/throughput_vs_partitions.png" width="49%">
<img src="docs/report/figures/recovery_time.png" width="49%">
</p>

### Two laptops (to show partition scaling)

Copy `deploy/cluster.twolaptops.example.json` to both laptops, put in their LAN IPs, and open TCP 7001-7003, 7101-7103 and 9001-9003 in the firewall. Then:

```bash
# laptop A
eventlog dev up --clean --config deploy/cluster.twolaptops.json --nodes controller-1,controller-2,broker-1,broker-2
# laptop B
eventlog dev up --clean --config deploy/cluster.twolaptops.json --nodes controller-3,broker-3
# either laptop
python bench/benchmark.py --config deploy/cluster.twolaptops.json throughput --records 30000 --trials 3
```

Why throughput stays flat with more partitions on one machine, and why recovery time is dominated by the session timeout, is analysed in [docs/decision.md](docs/decision.md#evaluation-notes-inputs-to-the-report).

---

## Repository layout

```
eventlog/
  storage/      record batch codec, segments + sparse index, PartitionLog, checkpoints
  broker/       BrokerServer, ReplicaManager, Partition + Leader/Follower/Offline roles, ReplicaFetcher, ControllerSession
  controller/   Raft state machine + commands, ConsensusLog (pysyncobj / in-memory), FailureDetector,
                LeaderElector, GroupCoordinator, assignors, gRPC service
  client/       Producer, Consumer (+ group coordinator), AdminClient, metadata cache, murmur2 partitioner
  cli/          `eventlog` command line
  proto/        eventlog.proto (+ generated stubs)
  devcluster.py local multi-process supervisor + ChaosController interface
  scenarios.py  demos 1-3 + verifier
gateway/        FastAPI REST/WebSocket gateway, Docker chaos
web/            React + TypeScript + Tailwind + Recharts console
tests/          unit/ and integration/
bench/          throughput & recovery benchmarks + plotting
deploy/         cluster JSON configs, Dockerfile, docker-compose.yml
docs/           HLD, LLD, flow, decisions, report (+ figures, screenshots), diagrams, demo runbook
scripts/        gen_proto, demo.ps1, export_diagrams.py, screenshot.sh
.github/        CI workflow
```

## Work split (from the write-up)

- **Yogendra:** brokers, log storage, replication.
- **Rinkesh:** ownership service, consumer groups, offset storage.
- **Together:** failure tests, benchmarks, web console.
