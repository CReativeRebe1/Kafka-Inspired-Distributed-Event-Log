# decision.md: design decisions and trade-offs

> **Living document.** Every decision gets an entry: **Requirement → Options → Trade-offs → Decision → Consequences**.
> New decisions are appended with the next number; superseded ones are marked, not deleted.
> Status legend: ✅ accepted · 🔁 revised · ⏳ deferred to Phase 2

---

## Index

| # | Decision | Status |
|---|---|---|
| D1 | Implementation language: Python 3 + asyncio | ✅ |
| D2 | Consensus: pysyncobj behind a `ConsensusLog` interface | ✅ |
| D3 | RPC: gRPC + protobuf, errors in the response body | ✅ |
| D4 | Replication: follower pull | ✅ |
| D5 | Commit rule: majority quorum (not Kafka ISR) | ✅ |
| D6 | Election: reserve epoch → fence → pick most up-to-date → commit | ✅ |
| D7 | Epoch-start marker before advancing the HW (Raft current-term rule) | ✅ |
| D8 | Leader leases (2 s) shorter than the session timeout (3 s) | ✅ |
| D9 | Broker liveness and group heartbeats volatile; everything else in Raft | ✅ |
| D10 | Broker restart = new epoch for partitions it led | ✅ |
| D11 | Rejoin truncation to the local HW (write-up rule) | 🔁 superseded by D36 |
| D12 | Consumer groups: eager rebalance, server-side assignment | ✅ |
| D13 | Offset-commit fencing inside the Raft state machine | ✅ |
| D14 | Storage: segmented log + sparse index + per-batch CRC; fsync every append | ✅ |
| D15 | HW checkpointed periodically (0.5 s), epochs immediately | ✅ |
| D16 | Partitioner: Kafka-compatible murmur2 | ✅ |
| D17 | Producer: one batch in flight per partition; natural batching (linger 0) | 🔁 (was linger 2 ms) |
| D18 | Replica long-poll wait 500 ms | 🔁 (was 100 ms) |
| D19 | Concurrent elections across partitions | 🔁 (was sequential) |
| D20 | Consumer `poll` must not advance past records it did not return | 🔁 (bug fix) |
| D21 | Disk I/O synchronous on the event loop | ✅ ⏳ group commit |
| D22 | Local multi-process cluster as the primary runtime; Docker Compose secondary | ✅ |
| D23 | Web console: FastAPI gateway + React/TypeScript | ✅ |
| D24 | Diagrams in Mermaid inside Markdown | ✅ |
| D25 | Testing strategy: pure unit tests + real-cluster integration + verifier | ✅ |
| D26 | Topology in one JSON file shared by every process | ✅ |
| D27 | Portable Node toolchain in `.tools/` (no system install) | ✅ |
| D28 | Console tabs in the URL hash; chart library in its own chunk | ✅ |
| D29 | Scenarios wait for a healthy cluster before starting | 🔁 (bug fix) |
| D30 | Gateway keeps strong references to background tasks | 🔁 (bug fix) |
| D31 | Lint/type policy: ruff + mypy clean; explicit `wire()` at the protobuf boundary | ✅ |
| D32 | CI: lint/types/unit → real-cluster integration on Linux → web build | ✅ |
| D33 | Diagram and screenshot export with the installed browser (no Chromium download, no web service) | ✅ |
| D34 | Multi-host runs: `dev up --nodes` starts one machine's share | ✅ |
| D35 | Producer `flush()` waits on per-partition idle events, not polling | 🔁 |
| D36 | **Phase 2:** leader-epoch truncation (KIP-101) replaces truncate-to-HW | ✅ |
| D37 | Word report generated from REPORT.md (one source of truth) | ✅ |
| D38 | Fixes from an independent Linux test run: zombie processes, double-failure test race | 🔁 (bug fixes) |

---

## D1: Implementation language: Python 3 + asyncio
**Requirement:** a 2-person team, a fixed academic timeline; brokers, controllers and clients in one codebase; a credible distributed-systems implementation.
**Options:** (a) Python + asyncio · (b) Go · (c) Java/Kotlin (closest to Kafka).

| | Python | Go | Java |
|---|---|---|---|
| Development speed | ★★★ | ★★ | ★★ |
| Raw throughput | ★ | ★★★ | ★★★ |
| Raft library | pysyncobj | hashicorp/raft, etcd-raft | Ratis |
| Matches approved write-up | ✔ | ✗ | ✗ |

**Decision:** Python 3 (3.12 used) + asyncio. **Consequences:** throughput is CPU-bound around 20k rec/s on a laptop (see D21, §Evaluation). It is acceptable because the research question is about *safety and recovery*, not peak speed. The report states the ceiling explicitly.

## D2: Consensus: pysyncobj behind a `ConsensusLog` interface
**Requirement:** a 3-node ownership service that never has two owners and survives the loss of 1 node; durable state.
**Options:** (a) pysyncobj directly · (b) pysyncobj behind our own interface · (c) hand-written Raft · (d) etcd.
**Trade-offs:** a hand-written Raft is an impressive resume item but costs 2–3 weeks and is the riskiest part. etcd is robust but an external dependency that hides the mechanism. pysyncobj is pure Python with a journal and snapshots.
**Decision:** (b). `PySyncObjConsensusLog` and `InMemoryConsensusLog` both implement `ConsensusLog`. A single replicated method applies JSON-serialised `Command` objects.
**Consequences:** controller logic is unit-testable without sockets. pysyncobj runs a thread, so results are bridged to asyncio with `call_soon_threadsafe`. A new leader must run a **barrier** (commit a Noop) before acting, so that its applied state includes everything committed before. A hand-written Raft can replace it later (⏳ Phase 2).

## D3: RPC: gRPC + protobuf, errors in the response body
**Options:** gRPC status codes vs an `ErrorCode` enum in every response.
**Decision:** a Kafka-style `ErrorCode` in the body; gRPC status only for transport failures.
**Why:** many errors are *normal control flow* (`NOT_LEADER`, `FENCED_EPOCH`, `REBALANCE_IN_PROGRESS`) that need structured extras (`leader_hint`, the leader's LEO). One enum gives one `retriable` table shared by every client.

## D4: Replication: follower pull
**Options:** (a) the leader pushes to followers · (b) followers pull (Kafka).
**Trade-offs:** push gives lower latency, but the leader must track per-follower flow control and retries. With pull, the **fetch offset doubles as the acknowledgement**, a slow follower only slows itself, and catch-up after a restart uses the same code path.
**Decision:** pull with a long-poll; the leader answers immediately when data arrives.
**Consequences:** commit latency ≈ 2 follower round trips (data, then the next fetch acknowledges it).

## D5: Commit rule: majority quorum (not Kafka's ISR)
**Requirement (write-up):** "committed once a majority of the replicas (2 of 3) have stored it".
**Options:** (a) fixed majority · (b) Kafka ISR (all in-sync replicas, shrinkable, `min.insync.replicas`).
**Trade-offs:** ISR tolerates more failures and can use smaller quorums, but its correctness depends on ISR membership changes being replicated through the controller (more moving parts). A majority quorum is Raft-like and simple to reason about: any two majorities intersect.
**Decision:** majority. `HW = majority-th highest LEO`.
**Consequences:** with 2 of 3 replicas down, writes stop (CP). The slowest replica never limits latency.

## D6: Election: reserve epoch → fence → pick most up-to-date → commit
**Requirement:** a new leader must hold every committed record; never two active leaders; survive a controller crash mid-election.
**Options:** (a) the controller picks any live replica (unsafe) · (b) pick from the last *reported* LEOs (stale) · (c) Raft-style vote: fence a majority, then pick the max `(last_epoch, LEO)`.
**Decision:** (c), in four steps:
1. `ReserveEpoch` (Raft).
2. `FenceReplica` to the live replicas.
3. Require a majority of replies.
4. `choose_leader`, then `SetLeader` (Raft), then push.
Every attempt reserves a **fresh** epoch.

**Why it's safe:** the committed records are on a majority, and the respondents are a majority, so they intersect. Fenced replicas reject the old epoch, so the old leader can't commit any more. The epoch is reserved before any broker is contacted, so epochs are never reused across controller failovers. Commands re-check their expected epoch, so a stale or deposed controller's commands become no-ops.
**Consequences:** an election costs 2 Raft commits + 1 fence round trip (~200–330 ms measured). With 2 replicas down the partition goes `OFFLINE` and is retried every 250 ms.

## D7: Epoch-start marker (Raft current-term rule)
**Problem:** a leader that inherits records from an older epoch must not count them as committed just because a majority holds them. This is Raft paper figure 8: a later leader that lacks them can still overwrite them.
**Options:** (a) ignore it (unsafe) · (b) Kafka's approach (leader epoch cache + ISR) · (c) Raft's: commit by counting only entries of the current term, using a no-op.
**Decision:** (c). `LeaderRole.enter` appends a **control batch** at `epoch_start_offset`; the HW may only advance to a value > that offset. Consumers skip control batches, but they occupy an offset.
**Consequences:** offsets have small holes for consumers; one extra batch per election.

## D8: Leader leases shorter than the session timeout
**Requirement:** "no two active owners", which also covers *reads* from a leader that was cut off from the controller.
**Options:** (a) rely only on epoch fencing (the old leader could still serve stale reads, and accept writes that then time out) · (b) a lease from the controller.
**Decision:** a lease. A heartbeat sent at t that succeeds extends the lease to t + 2 s, and a broker without a valid lease refuses produce and fetch. The controller declares death only after 3 s without heartbeats, measured from *receipt* (≥ t). The 1 s margin covers clock-rate drift and scheduling.
**Trade-offs:** if the controller is unavailable for over 2 s, all leaders pause (availability cost); in practice a Raft failover (<1 s) fits inside the lease. Checked by `TimingConfig.__post_init__`: lease < session timeout.

## D9: Liveness volatile, metadata replicated
**Options:** replicate every heartbeat through Raft vs keep the liveness table in leader memory.
**Decision:** volatile. On becoming leader, the controller gives every registered broker (and group member) a full timeout of grace.
**Why:** replicating heartbeats would mean 6 Raft writes/s just for liveness. **Cost:** a failure that coincides with a controller failover takes up to one extra session timeout to detect.

## D10: Broker restart = new epoch
**Problem:** a broker that restarts within the session timeout would see metadata saying "you lead at epoch E" with none of its in-memory state (follower progress, pending waiters), and with an unflushed tail.
**Decision:** `RegisterBroker` from a broker that still leads partitions triggers `ReserveEpoch` *before* replying, so the broker only ever sees ELECTING, then a fresh epoch.
**Consequences:** each restart triggers elections, a cost of ~0.3 s per affected partition. Restarts never resurrect stale leadership.

## D11: Rejoin truncation to the local HW (write-up rule): superseded by D36
**Requirement (write-up):** "a follower or old leader with uncommitted entries cuts its log back to the high watermark before rejoining".
**Issue:** the local HW lags the leader's HW (it is learned on the next fetch, and checkpointed every 0.5 s). If a follower truncates committed records and the leader then dies before the follower catches up, those records can be lost: the Kafka KIP-101 scenario.
**Options:** (a) implement as written and document it · (b) leader-epoch-based truncation (ask the new leader for the end offset of the follower's last epoch, and truncate only divergent records).
**Decision:** Phase 1 = (a), as agreed (Phase 1 follows the write-up). Phase 2 item 1 = (b), **now implemented: see D36**. (a) remains selectable for comparison.
**Consequences:** safe for single failures (all demos and benchmarks); the report states the double-failure window.

## D12: Consumer groups: eager rebalance, server-side assignment
**Options:** (a) Kafka classic: a client-side "group leader" computes the assignment (JoinGroup + SyncGroup) · (b) server-side assignment in the coordinator · (c) cooperative incremental rebalance.
**Trade-offs:** (a) lets clients plug in assignors but needs two round trips and leader election among consumers. (c) avoids stop-the-world pauses but is much more complex. (b) is one RPC, and the assignment is computed in one place (the Raft leader) and replicated.
**Decision:** (b) with eager revocation; `RangeAssignor` by default, `RoundRobinAssignor` available (Strategy).
**Consequences:** all members pause briefly during a rebalance (≥ 1 s delay). Sticky / cooperative assignment ⏳ Phase 2.

## D13: Offset-commit fencing inside the state machine
**Requirement (write-up):** "offset commits from a consumer that no longer owns the partition are rejected".
**Options:** validate on the controller before submitting (racy: a rebalance can be committed between the check and the write) vs validate inside `CommitOffsets.apply`.
**Decision:** inside `apply`, so the check and the write are atomic in Raft-log order. Returns `UNKNOWN_MEMBER`, `ILLEGAL_GENERATION` or `NOT_PARTITION_OWNER`.
**Note:** commits with the *current* generation are accepted during `PreparingRebalance`, so a member can commit before revoking (eager protocol).

## D14: Storage: segments, sparse index, batch CRC, fsync every append
**Options for durability:** fsync each append · fsync every N ms (group commit) · never (rely on replication).
**Trade-offs:** Kafka relies on replication and does not fsync by default. We are asked to show that "committed records survive", including a whole-machine power loss in a single-laptop setup, so fsync is the honest default.
**Decision:** `fsync: "always"` (configurable to `"never"`). Index every 4 KB, segment 16 MB, a CRC32 per batch, and recovery that re-validates the tail after the last trusted index entry.
**Measured:** on this machine fsync was *not* the throughput bottleneck (≈ same throughput with `never`; see D18).

## D15: HW checkpointed periodically; epochs immediately
**Decision:** the HW is written every 0.5 s if dirty (atomic temp file + fsync + rename); `leader_epoch` and `fenced_epoch` are written immediately on every role change or fence.
**Why:** the HW changes on every batch, and writing it synchronously would double the fsyncs. A stale HW only makes truncation *more* conservative (see D11), whereas a lost `fenced_epoch` could let a restarted broker accept an old epoch, so that one must be immediate.

## D16: Partitioner: Kafka-compatible murmur2
**Requirement:** same key → same partition, across processes and restarts.
**Options:** Python `hash()` (salted per process: wrong) · CRC32 · murmur2.
**Decision:** murmur2, bit-compatible with Kafka (`toPositive(murmur2(key)) % n`), verified against Kafka's own test vectors. Records without a key go round-robin.

## D17 🔁: Producer batching: one in flight per partition, natural batching
**Requirement:** ordering within a partition, despite retries.
**Decision:** exactly one batch in flight per partition, and a failed batch is retried before any later batch. *Revised during benchmarking:* `linger_ms` changed from 2 to **0**, because on Windows asyncio timers have ~15.6 ms resolution (we measured `sleep(0.002)` at 17 ms), so every batch was waiting 16 ms. Now records that queue up while a request is in flight form the next batch, with no timer.
**Consequences:** batching adapts to load automatically. Duplicates from retries are adjacent and in order.

## D18 🔁: Replica long-poll wait 500 ms
**Finding (profiling a broker under load):** time went to gRPC and event-loop overhead from **idle follower fetches**. Every follower replica long-polled with 100 ms, so each idle partition generated 10 RPCs/s per follower.
**Decision:** a 500 ms wait. The leader replies immediately on new data or an HW change, so commit latency is unchanged.
**Result:** throughput roughly doubled (≈11k → ≈21k rec/s).
**Better fix ⏳:** one multiplexed fetch per (follower broker, leader broker) pair covering all partitions, as Kafka's ReplicaFetcherThread does.

## D19 🔁: Concurrent elections
**Finding:** recovery time grew with the number of partitions the dead broker led (3.4 → 5.5 s across trials), because the reconcile loop reserved epochs one partition at a time (one Raft commit each).
**Decision:** start every needed election concurrently (`asyncio.gather`).
**Result:** recovery 3.0–3.7 s regardless of partition count (≈ detection timeout + one election).

## D20 🔁: Consumer `poll` must not skip records (bug fix)
**Finding:** the consumer-restart demo hung. `poll` fetched from all partitions, advanced every position, then truncated the result to `max_poll_records`, so the dropped records were never delivered (a gap, which violates at-least-once).
**Fix:** when the result is cut, rewind the partition's position to the first record not returned. This is now part of the verified behaviour (demo 2: "no gaps").

## D21: Disk I/O synchronous on the event loop
**Options:** synchronous writes in the loop · a thread pool per write · a group-commit thread (batch fsyncs, count only durable offsets in the HW).
**Decision:** synchronous for Phase 1 (simple, strictly ordered appends).
**Cost:** a slow disk stalls the whole broker. **Phase 2:** a group-commit writer.

## D22: Runtime: local processes first, Docker Compose second
**Context:** the development machine is Windows without Docker; the write-up assumed Linux + Docker.
**Decision:** `LocalProcessChaos` starts each node as a detached OS process (PID files, per-node logs) and hard-kills it with TerminateProcess/SIGKILL, which is the same failure semantics as `docker kill`. Docker Compose files are provided as well (`DockerChaos` uses the Docker socket).
**Detail:** on Windows, the nodes are created with `CREATE_BREAKAWAY_FROM_JOB`. Without it, IDE terminals kill the whole job when the launching command ends; we observed all six nodes dying silently.

## D23: Web console: FastAPI gateway + React/TypeScript
**Options:** Streamlit · FastAPI + HTMX · FastAPI + React/TS (Vite, Tailwind, Recharts).
**Decision:** FastAPI + React. The gateway is just another *client* (the same library), so the UI never shows anything a real client couldn't see. Live updates come over a WebSocket; a timeline is built from snapshot diffs.
**Cost:** a Node toolchain is needed to build the UI (`npm install && npm run build`); the Docker image builds it in a separate stage.

## D24: Diagrams in Mermaid
**Options:** draw.io / Lucidchart images · PlantUML · Mermaid.
**Decision:** Mermaid. It renders on GitHub, lives next to the code, can be diffed in review, and exports to PNG with `mermaid-cli` for the report.

## D25: Testing strategy
* **Unit (35 tests, ~2 s):** codec/CRC, segment roll, recovery of torn writes, truncation, replication idempotence, murmur2 vectors, assignors, placement, election choice, every state-machine command including fencing, leader HW rules (majority, epoch marker, timeouts, lease, waiter failure), group protocol on `InMemoryConsensusLog`.
* **Integration (11 tests, ~65 s):** one real 6-process cluster per session on separate ports (`cluster.test.json`): round trip, the 3 demos, the double failure (D36), controller failover, and the gateway REST API (snapshot, produce and errors, a consumer group, a scenario run, chaos with recovery).
* **Verifier:** checks every acknowledged record at its acknowledged offset, per-key order, replica convergence, and counts duplicates. It caught one real bug (D20) and one demo-ordering problem (D29).

## D26: Topology in one JSON file
Every process (and the CLI, gateway and tests) loads the same `ClusterConfig` (addresses, timeouts, storage), so the processes cannot disagree about ports or timeouts. `EVENTLOG_CLUSTER` selects the file (local / docker / test).

## D27: Portable Node toolchain in `.tools/`
**Requirement:** build and verify the React console; the machine had no Node.js and installing system software needs admin rights.
**Options:** install Node manually · `winget install` (system-wide) · the official portable zip in a project-local, git-ignored folder.
**Decision:** the portable Node 22 LTS zip, **verified against nodejs.org's SHA-256 list**, unpacked to `.tools/node`. Deleting the folder undoes it. mermaid-cli lives in `.tools/mmdc` the same way.
**Consequences:** contributors with their own Node simply run `npm ci` in `web/`; CI uses `actions/setup-node`.

## D28: Console tabs in the URL hash; chart library in its own chunk
Tabs are addressable (`/#chaos`), so the runbook and report can link to views and headless screenshots can open a given tab. `recharts` (~540 kB minified, 154 kB gzip) gets its own chunk with the warning limit raised to 600 kB: this is an internal console, and lazy-loading charts that appear on the first screen would bring no benefit.

## D29 🔁: Scenarios wait for a healthy cluster
**Finding:** running demo 1 from the console a few seconds after restarting a broker failed with `NOT_ENOUGH_REPLICAS`. That is correct behaviour (RF 3 needs 3 live brokers), but it makes a confusing demo.
**Decision:** every scenario first waits (up to 30 s, logging what it is waiting for) until all brokers are alive and every partition is ONLINE.
**Consequence:** back-to-back demos work, and the step log says "waiting for a healthy cluster (dead brokers [1])" rather than failing.

## D30 🔁: Gateway keeps strong references to background tasks
asyncio keeps only weak references to tasks, so a `create_task(...)` whose result is discarded can be garbage-collected mid-run. The scenario runner and WebSocket pushes did exactly that. `Hub.keep(task)` now holds tasks in a set until they finish.

## D31: Lint and type policy
`ruff` (pycodestyle, pyflakes, isort, bugbear, pyupgrade, async rules) and `mypy --check-untyped-defs` are clean over `eventlog/`, `gateway/` and `bench/`. Deliberate exceptions, with reasons recorded in `pyproject.toml`:
- ASYNC109: `timeout=` parameters mirror Kafka client APIs.
- B027: empty lifecycle hooks on base classes are intentional.

Our `ErrorCode` (IntEnum) is converted to the protobuf enum type explicitly with `wire()` at the adapter boundary, rather than being cast throughout the code.
**Real issues the tools surfaced:** an Optional future used without narrowing (now `MemberState.resolve/fail`), the un-referenced tasks (D30), and `zip` calls without `strict=True` where lengths must match.

## D32: CI pipeline
GitHub Actions has three jobs:
1. `python`: ruff, mypy, unit tests (~2 s of tests).
2. `integration`: the real 6-process cluster on Linux, which also exercises the POSIX code paths (SIGKILL, sessions) that the Windows development machine never runs. On failure the node logs are uploaded as an artifact.
3. `web`: `npm ci && npm run build` (type-check + bundle).

## D33: Exporting diagrams and screenshots
**Requirement:** PNG diagrams for the report and console screenshots, reproducibly.
**Options:** online renderers (mermaid.ink, kroki) · mermaid-cli with puppeteer's own Chromium (~150 MB download) · mermaid-cli pointed at the installed Edge/Chrome.
**Decision:** the last option. Project content is never sent to a third-party service, and nothing large is downloaded. `scripts/export_diagrams.py` extracts every ` ```mermaid ` block from HLD/LLD, names it after its section heading, and renders SVG and PNG. `scripts/screenshot.sh` captures console tabs with headless Edge.
**Finding:** the first export showed the container diagram tangled into nine duplicate edges (`A & B & C --> X` fans out). It was redrawn with group-to-group edges.

## D34: Multi-host runs: `dev up --nodes`
The same supervisor starts only the listed nodes (`--nodes controller-3,broker-3`), so a cluster can span laptops with one shared JSON file (`deploy/cluster.twolaptops.example.json`). Brokers already bind `0.0.0.0`. Raft binds the advertised address, so each node's `host` must be that laptop's LAN IP. This is the setup for showing partition scaling (§Evaluation notes).

## D35 🔁: Producer `flush()` waits on idle events
`flush()` used to poll every 10 ms (16 ms on Windows) until every queue was empty. Each `PartitionSender` now owns an `idle` event, cleared on enqueue and set when the queue drains with nothing in flight. `flush()` awaits them all, so there is no polling delay and no busy loop (ruff ASYNC110).

## D36: Phase 2: leader-epoch truncation (KIP-101) replaces truncate-to-HW
**Requirement:** a committed (acknowledged) record must survive *any* single failure, including one that happens while another replica is still recovering. D11's rule breaks that in the double-failure case.

**Options:**
(a) keep truncate-to-local-HW and make the HW checkpoint synchronous (narrows the window but cannot close it, because the HW is learned one round trip late);
(b) do not truncate at all and let the leader overwrite (unsafe: divergent records would remain);
(c) Raft-style consistency check on every fetch (`prevLogEpoch/prevLogOffset`, like Kafka's KIP-320 *diverging epoch*): the most general, but it changes the hot fetch path;
(d) KIP-101: a leader-epoch cache plus a one-off `OffsetForLeaderEpoch` round trip when a replica starts following.

**Decision:** (d).
* Every replica keeps `LeaderEpochCache` (`epoch → start offset`), maintained on append and truncate, checkpointed, and rebuilt from batch headers if missing.
* Our epoch-start control marker (D7) guarantees that every epoch that wrote data has an entry.
* A new follower asks `OffsetForLeaderEpoch(my latest epoch, current_leader_epoch=E)`. Same epoch known → cut at `min(leader end, LEO)`. Unknown → cut at the end of the newest common epoch on both logs (KIP-279 refinement).
* Implemented as a `TruncationStrategy` (Strategy pattern). `HighWatermarkTruncation` stays selectable (`"replication": {"truncation": "high-watermark"}`).

**Placement:** reconciliation runs at the start of the fetcher task, **not** in `FollowerRole.enter`. `enter` holds the partition lock that `FenceReplica` also needs, so an RPC to a slow or dead leader there would stall elections.

**Why it is safe:** an epoch has exactly one leader, and followers only append that leader's batches contiguously. So two replicas that both hold epoch E agree on every offset of E up to where the shorter one ends (Raft's log-matching property). Cutting at the leader's end of E removes only offsets the leader never had, and a record the leader never had cannot be committed in the leader's epoch.

**Evidence:**
* `tests/unit/test_truncation.py` replays KIP-101 deterministically: the leader acknowledges m2 after follower B stores it; B crashes with a stale HW; C lags; B rejoins; the leader dies; the controller elects the most up-to-date of B and C. **Old rule: m2 is lost. New rule: m2 survives.** Further tests cover both divergence cases (an old leader's uncommitted tail; a follower whose epoch the new leader never saw) and the cache's persistence and rebuild.
* Real cluster (`eventlog demo double-failure`): a follower is restarted under load and the leader is killed the moment it rejoins. PASS, 6000/6000 acknowledged records. Its local HW was 184 with an LEO of 223. Leader-epoch truncation removed nothing on that partition, and only a genuinely divergent 3-offset tail on a partition the broker had led. A comparison run with `deploy/cluster.hwrule.json` (old rule) **discarded 62 offsets** on the same kind of partition; that run survived only because the third replica happened to hold everything.

**Cost:** one extra round trip per follower per leadership change, and one small checkpoint write per new epoch.

## D37: Word report generated from `REPORT.md`
**Requirement:** a .docx for submission, like the original write-up, without two copies of the report drifting apart.
**Options:** hand-maintain a Word file · pandoc (not installed) · a small generator over the Markdown with the `docx` npm library.
**Decision:** `scripts/report-docx/build.js` converts exactly the Markdown constructs the report uses: headings, lists, tables, figures with numbered captions, block quotes, code and links. It adds a cover page, a table of contents, and a header and page-number footer, on A4 with 1-inch margins. Edit the Markdown, then rebuild.
**Verification:** the docx skill's XML schema validator passes. A python-docx read-back matches the Markdown (28 headings, 5 tables, 6 figures, 80 list items, no leftover Markdown), and a mammoth → HTML preview was checked visually.
**Limitation:** Word automation on this machine hangs even for a blank document (Word presumably waits on an interactive first-run or sign-in dialog), so Word's own pagination was not inspected here. The TOC is filled when the file is opened: Word asks once to update fields.

## D38 🔁: Fixes from an independent Linux test run
A second team member ran the full suite on Linux: 45/46 passed after one local fix. Both findings were real:

1. **Zombie processes (Linux only).** On POSIX, `os.kill(pid, 0)` succeeds for a *zombie* (dead but not yet reaped by its parent). When the process that started the nodes also kills them (pytest, the gateway's Chaos tab), killed nodes stayed zombies. `LocalProcessChaos` then believed they were alive and never restarted them, so 10 of 11 integration tests failed on Linux. Windows has no zombies, which is why development there never showed it. Fix: `_pid_alive` reaps its own exited children (`waitpid(WNOHANG)`) and treats `/proc/<pid>/stat` state `Z` as dead.
2. **Double-failure test race.** The test produced a fixed 3000 records at 1000/s (~3 s), but the leader is killed only after the follower restarts and rejoins (~5–7 s). The load had therefore ended *before* the second failure, so writes did not span it. The check for a new leader also ran right after the kill, before the 3 s detection timeout, and passed or failed depending on timing. Fix: the load runs until a new leader is elected (waited for explicitly, up to 30 s) and has accepted writes for 1.5 s more. `records` is now only an upper bound. No data was lost in the failing run (3000/3000); only the test was wrong.

Also: plotting in `bench/benchmark.py` is skipped with a message when matplotlib is missing, instead of crashing after the measurements were already saved.
**Verified:** 11/11 integration tests and 3/3 double-failure reruns on Windows. Linux confirmation is still pending.

---

## Evaluation notes (inputs to the report)

* **Throughput vs partitions is flat on one machine** (20.5k / 21.0k / 21.3k rec/s for 1 / 2 / 4 partitions). With RF = 3 on exactly 3 brokers, every broker stores every record whatever the partition count, and all 7 processes share one CPU. More partitions add pipelining (one in-flight batch each), but the CPU-bound brokers are already saturated. Expected scaling needs brokers > RF or separate machines (two laptops, as the write-up suggests).
* **Recovery time ≈ detection timeout.** 3 s of the ~3.4 s is the session timeout, a deliberate trade-off between false failovers (GC pauses, slow heartbeats) and unavailability. Halving it roughly halves recovery time.
* **Cost of safety:** acks = majority means ≥ 2 replica round trips per batch, an fsync on each replica, and an extra marker batch per epoch.

---

## Phase 2 backlog

1. ✅ **Leader-epoch truncation** (KIP-101) to close the D11 window: **done, see D36.**
2. ⏳ Idempotent producer (producer ID + per-partition sequence numbers → no duplicates from retries).
3. ⏳ Network-partition chaos (`docker network disconnect` / toxiproxy) to demonstrate lease and epoch fencing of a *live* stale leader.
4. ⏳ Prometheus metrics + Grafana dashboard.
5. ⏳ `acks=0/1` modes and fsync-policy comparison graphs (durability vs throughput).
6. ⏳ Multiplexed replica fetch per broker pair (D18) and a group-commit disk writer (D21).
7. ⏳ Sticky / cooperative incremental rebalancing.
8. ⏳ Hand-written Raft behind `ConsensusLog`.
9. ⏳ Batch compression, log retention, multi-laptop deployment.
