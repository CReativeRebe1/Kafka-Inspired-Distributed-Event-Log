# flow.md: end-to-end flows, inputs and outputs

> **Living document.** Update it whenever a flow, message, file or timeout changes.
> For each flow: **trigger → inputs → steps → outputs → errors → side effects**.
> Architecture overview: [HLD.md](HLD.md). Diagrams per flow: [LLD.md §3](LLD.md#3-sequence-diagrams). Rationale: [decision.md](decision.md).

---

## 0. Architecture at a glance

```
            CLI (typer)            Web console (React) ──HTTP/WS──> Gateway (FastAPI)
                 │                                                        │
                 └────────────── eventlog.client (Producer / Consumer / AdminClient) ───────┐
                                         │ gRPC                                               │
             ┌───────────────────────────┴────────────────────────────┐                      │
             ▼                                                        ▼                      │
  Ownership service (3 controllers, Raft)                    Brokers ×3 (partition replicas)  │
  metadata · elections · groups · offsets  ◄──heartbeats──   leader/follower per partition   │
             │                         ──Fence/UpdateLeadership──►     ▲  follower pull      │
             └── data/controller-N/raft.*                               └── data/broker-N/<topic>-<p>/
  Chaos: LocalProcessChaos (PID files) / DockerChaos (docker socket) ◄── CLI, gateway, tests ┘
```

Processes and ports (local mode, `deploy/cluster.local.json`):

| Process | Inputs | Outputs | Ports | Persistent state |
|---|---|---|---|---|
| controller-N | Raft peer messages, gRPC ControllerService calls | gRPC responses; FenceReplica / UpdateLeadership calls to brokers; logs | gRPC 7001-7003, Raft 7101-7103 | `data/controller-N/raft.journal`, `raft.snapshot` |
| broker-N | gRPC BrokerService calls; controller responses | gRPC responses; Fetch calls to leaders; heartbeats | 9001-9003 | `data/broker-N/<topic>-<p>/*.log, *.index, hw-checkpoint` |
| gateway | HTTP / WebSocket from the browser | JSON, WS pushes (snapshot each 1 s, events) | 8000 | none (in memory) |
| web dev server | browser | static UI, proxies `/api`, `/ws` to :8000 | 5173 | none |

---

## 1. Cluster startup

**Trigger:** `eventlog dev up [--clean] [--nodes controller-1,broker-1] [--config file]` (or `docker compose up`)
**Inputs:** the cluster JSON (controllers, brokers, timing, storage); with `--clean`, the selected nodes are killed and the data dirs wiped; with `--nodes`, only that subset starts (one laptop's share of a multi-host cluster, `deploy/cluster.twolaptops.example.json`). An unknown node name → `ValueError` listing the known nodes.

| Step | Actor | Action | Output |
|---|---|---|---|
| 1 | supervisor | spawn 6 detached processes, write `data/pids/<node>.pid`, redirect output to `data/logs/<node>.log` | PIDs |
| 2 | controller-N | start gRPC server, start pysyncobj with its journal; replay the journal and snapshot into `ClusterState` | Raft follower |
| 3 | controllers | Raft election (0.4–1.0 s timeout) | one leader, term T |
| 4 | leader | leadership listener → `barrier()` (commit a Noop) → `FailureDetector.reset`, `GroupCoordinator.load_from_state`, start loops, push leadership to brokers | `active = True` |
| 5 | broker-N | open/recover the partition dirs found on disk lazily; `ControllerSession` tries controllers in order, follows `leader_hint` | — |
| 6 | broker-N → controller | `RegisterBroker{id, host, port}` → Raft `RegisterBroker` (incarnation++); if it led partitions → `ReserveEpoch` for each | `{metadata_version, lease_ms=2000}`; lease = send_time + 2 s |
| 7 | broker-N | `GetMetadata` → `apply_partition_state` for each partition it replicates | roles assigned |
| 8 | CLI | polls `ControllerStatus` and `GetMetadata` until a leader exists and all brokers are alive | "cluster ready: controller leader X, brokers [1,2,3]" |

**Errors:** a controller without a Raft majority never becomes active, and brokers keep retrying. Port in use → the process exits; see its log.

---

## 2. Create topic

**Trigger:** `eventlog topic create orders --partitions 4 --rf 3` · UI Produce tab · `AdminClient.create_topic`
**Input:** `CreateTopicRequest{name, partitions, replication_factor}`

1. Controller (active) validates the request. Name taken → `TOPIC_ALREADY_EXISTS`. `rf` > live brokers → `NOT_ENOUGH_REPLICAS`.
2. `ReplicaPlacer.place(live, n, rf)` gives partition p the replicas `[b_p, b_p+1, b_p+2]`, so leaders are spread.
3. Raft `CreateTopic{name, assignments}` sets each partition to leader = first replica, epoch 0, `ONLINE`; `metadata_version++`.
4. Push `UpdateLeadership` to the replicas. Each broker creates `<topic>-<p>/`. The leader appends the epoch-0 marker (offset 0); followers start fetching.

**Output:** `CreateTopicResponse{error=NONE}`.
**Side effects:** new dirs on 3 brokers; Raft log entry; metadata version bump, which brokers also see through heartbeats.

---

## 3. Produce (acks = majority)

**Trigger:** `Producer.send(topic, value, key)` · `eventlog produce` · UI Send / load generator
**Input:** topic, value bytes, optional key bytes (and optional explicit partition)

| Step | Where | Detail |
|---|---|---|
| 1 | Producer | topic metadata (cached; on a miss → `GetMetadata`) |
| 2 | HashPartitioner | key → `(murmur2(key) & 0x7fffffff) % n`; no key → round-robin |
| 3 | PartitionSender | append to the partition queue; the sender loop takes up to `batch_size` (1000) records that queued while the previous batch was in flight (natural batching, linger 0) |
| 4 | Producer → leader | `ProduceRequest{topic, partition, leader_epoch=E (from metadata), records[], timeout_ms=5000}` |
| 5 | Leader `LeaderRole._check` | `fenced_epoch > E` → NOT_LEADER · lease expired → LEASE_EXPIRED · request epoch < E → FENCED_EPOCH · > E → UNKNOWN_LEADER_EPOCH |
| 6 | Leader | `PartitionLog.append_as_leader` assigns offsets `[base, last]`, writes the batch, fsyncs, notifies long-polls |
| 7 | Leader | waits (future) until `HW > last` or the timeout |
| 8 | Followers | their pending Fetch returns the batch → append → next Fetch(offset = new LEO) → leader recomputes HW |
| 9 | Leader → Producer | `ProduceResponse{base_offset, high_watermark, leader_epoch}` |
| 10 | Producer | resolves each record's future with `RecordMetadata{topic, partition, offset = base + i, attempts}` |

**Output:** `RecordMetadata`. **Guarantee:** returned only when the record is on ≥ 2 replicas.
**Errors and retries:** a retriable code or transport error → sleep 100 ms, refresh metadata, re-send the *same* batch, until `delivery_timeout_ms` (30 s). Non-retriable (e.g. INVALID_REQUEST) → the futures fail. `REQUEST_TIMED_OUT` can mean "committed but the ack was lost" → the retry can write a **duplicate**. This is the at-least-once behaviour.
**Side effects:** bytes in `<topic>-<p>/<segment>.log` (+ index entry every 4 KB) on all replicas; HW checkpoint rewritten within 0.5 s.

---

## 4. Replication (follower pull) and the HW

**Trigger:** a `FollowerRole` is entered (`UpdateLeadership` or metadata pull)
**Loop input:** `FetchRequest{topic, partition, offset = my LEO, replica_id = me, leader_epoch = my epoch, max_wait_ms = 500, max_bytes = 1 MiB}`

Leader side:
1. `_check(epoch)`: same checks as produce (fenced, lease, epoch equality).
2. `offset > leader LEO` → `OFFSET_OUT_OF_RANGE` (with the leader's LEO).
3. `follower_leo[replica] = offset` → `_advance_hw()`:
   `candidate = sorted(LEOs, desc)[majority-1]`. If `candidate > epoch_start_offset` and `candidate > HW`, then `HW = candidate`, the waiting produces are completed, and long-polls are woken.
4. Read whole batches from `offset` up to the LEO. If there are none, wait ≤ 500 ms for an append or HW change.

**Output:** `FetchResponse{records (raw batches), high_watermark, log_end_offset, leader_epoch}`.
Follower: `append_replicated(records)` (CRC-checked, gap → error), then `hw = min(leader HW, own LEO)`.
**Errors:** FENCED / UNKNOWN_LEADER_EPOCH / NOT_LEADER / LEASE_EXPIRED / transport → back off 100 ms, wait for new leadership. OUT_OF_RANGE → truncate to the leader's LEO.

---

## 5. Consume (with or without a group)

**Trigger:** `Consumer.poll(timeout)` · `eventlog consume orders [--group g --commit]` · UI consumers
**Input:** positions per assigned partition (from committed offsets, or `auto_offset_reset=earliest` → 0)

1. If in a group: `ensure_active()` rejoins if a heartbeat asked for it (flow 7).
2. For each assigned partition, in parallel: `FetchRequest{offset = position, replica_id = -1, leader_epoch = -1, max_wait_ms ≤ 200}` to the leader.
3. Leader: lease check; reads only batches ending ≤ HW (an offset in (HW, LEO] waits); long-poll.
4. Client: decode batches → `ConsumerRecord{topic, partition, offset, key, value, timestamp_ms, leader_epoch}`, skipping control batches and records < position.
5. Positions advance to the next offset. If more than `max_poll_records` (500) arrived, the position of the partition that was cut is **rewound to the first record not returned**. This was a bug found by the consumer-restart demo: earlier, those records were silently skipped.

**Output:** a list of `ConsumerRecord`.
**Errors:** routing errors → metadata refresh and an empty result this round; OUT_OF_RANGE → reset to 0.

---

## 6. Commit / fetch offsets

**Commit input:** `CommitOffsetsRequest{group_id, member_id, generation, offsets[{tp, offset = next to read}]}`

1. Controller (active) → `GroupCoordinator.commit` → Raft `CommitOffsets`.
2. **Inside the state machine:** unknown member → `UNKNOWN_MEMBER`; generation ≠ current → `ILLEGAL_GENERATION`; any partition not in the member's assignment → `NOT_PARTITION_OWNER`; otherwise `offsets[(group, topic, p)] = offset`.

**Output:** `CommitOffsetsResponse{error}`. On error the client raises `CommitFailedError` and rejoins.
**Fetch input:** `FetchOffsetsRequest{group_id, partitions[]}` → `{tp, offset or -1}` from the replicated state.
**Side effects:** a Raft log entry. Offsets survive controller crashes and restarts (journal + snapshot).

---

## 7. Group membership and rebalance

| Input | Coordinator action | Output |
|---|---|---|
| `JoinGroup{group, member_id ("" first time), client_id, topics, session_timeout_ms}` | known Stable member with the same topics → current assignment immediately; otherwise register and enter `PreparingRebalance` (wait ≥ 1 s rebalance delay, then until every known member re-joins or the rebalance timeout = max session timeout) | blocks until completion → `{member_id, generation, assignment[]}` |
| completion | drop members that did not rejoin; `RangeAssignor.assign(subscriptions, partitions)`; Raft `CompleteRebalance{gen+1, members, subscriptions, assignment}`; members that joined *during* the commit trigger another round | all pending joins resolved |
| `GroupHeartbeat{group, member, generation}` (every 1 s) | unknown → UNKNOWN_MEMBER; Preparing → REBALANCE_IN_PROGRESS; gen mismatch → ILLEGAL_GENERATION; else NONE | client rejoins on any of the three errors |
| no heartbeat for `session_timeout` | member removed → rebalance | remaining members are told via heartbeat |
| `LeaveGroup{group, member}` | remove immediately → rebalance | NONE |

Client side (`ConsumerCoordinator`): on rejoin → `on_revoke` (auto-commit or the user callback) → `JoinGroup` → `FetchOffsets(assignment)` → positions → restart the heartbeat loop.

---

## 8. Broker failure → leader election

**Trigger:** no heartbeat from broker X for 3 s (failure loop, every 250 ms) · or X re-registers while it still led partitions
**Inputs:** `ClusterState.partitions`, `FailureDetector.alive`

1. For every partition needing an election (status ≠ ONLINE, or leader not alive), **concurrently**:
   1. Raft `ReserveEpoch{tp, expected_epoch=E}` → E+1, leader −1, `ELECTING` (a stale expected epoch → −1 → skip).
   2. `FenceReplica{tp, new_epoch=E+1}` to every *alive* replica (1 s timeout). Broker: `fenced_epoch = E+1` (checkpointed), leader/follower → Offline → reply `{last_epoch, log_end_offset, high_watermark}`.
   3. Fewer than majority(3) = 2 replies → Raft `MarkOffline` (retried later with a new epoch).
   4. `choose_leader`: max `(last_epoch, LEO)`, ties → preferred (earliest) replica.
   5. Raft `SetLeader{tp, leader, E+1}` (only if still ELECTING at E+1).
   6. `UpdateLeadership` push to the live replicas → new leader: marker at its LEO; others: reconcile epochs (flow 9), fetch.
2. Clients see errors → refresh metadata → retry against the new leader.

**Outputs:** new `(leader, epoch)` in metadata; controller log line `election t-p: broker L leads epoch E+1 (candidates {...}) in N ms`; a gateway timeline event.
**Measured:** detection 3 s + election ~0.2–0.5 s → first committed write **3.0–3.7 s** after a hard kill.

---

## 9. Broker restart / rejoin

1. Process start → partitions are opened lazily on the first metadata/fence. Each `PartitionLog` recovers segments (CRC scan of the tail, truncating torn writes) and loads `hw-checkpoint {hw, leader_epoch, fenced_epoch}`.
2. `RegisterBroker` → controller re-elects any partition still recorded as led by this broker (a restart = new epoch).
3. Metadata says follower → `become_follower` → the fetcher task starts and **reconciles** before fetching:
   * **Input:** `OffsetForLeaderEpochRequest{topic, partition, leader_epoch = my latest epoch, current_leader_epoch = E (fencing), replica_id}` to the leader.
   * **Leader:** `_check(E)` (lease, epoch), then `LeaderEpochCache.end_offset_for(epoch, LEO)`.
   * **Output:** `OffsetForLeaderEpochResponse{leader_epoch = largest epoch ≤ requested it knows (-1: none), end_offset}`.
   * **Follower:** same epoch → cut at `min(end_offset, LEO)`. Leader lacks my epoch → cut at `min(end_offset, where that older epoch ends on my log, LEO)`. Empty log → nothing to cut.
   * **Errors:** transport / FENCED / NOT_LEADER / LEASE_EXPIRED → retry every 100 ms (cancelled if the role changes).
   * **Side effects:** `truncate_divergent` → segments truncated, `leader-epoch-checkpoint` updated, HW clamped to the LEO; log line `truncating N offsets (LEO a -> b) [leader-epoch]`.
   * Then fetch from the leader until caught up.

**Output:** the replica rejoins the commit quorum.
**Phase 2:** this replaces the write-up rule "truncate to the local HW", which can lose committed data in a double failure (KIP-101). The old rule is still selectable with `"replication": {"truncation": "high-watermark"}` (e.g. `deploy/cluster.hwrule.json`) for comparison runs.

---

## 10. Controller (Raft leader) failover

1. Raft leader dies → the followers elect a new one (≤ ~1 s).
2. The new leader: `barrier()`, then reset liveness (every broker gets 3 s of grace), rebuild groups from the replicated state (members get a session of grace), push leadership.
3. Brokers: heartbeats fail → rotate controllers / follow hints → renew the lease. Leases (2 s) usually survive a sub-second Raft failover. If not, leaders briefly refuse requests (`LEASE_EXPIRED`) and clients retry.

**Measured:** producing 1000 records across a killed Raft leader → all committed, 28 retries, about 0.9 s.

---

## 11. Chaos (failure injection)

| Input | Implementation | Output |
|---|---|---|
| `eventlog chaos kill broker-2` / UI Kill | `LocalProcessChaos.kill`: read the PID file → TerminateProcess (Windows) / SIGKILL; wait until dead | process gone, no flush, no goodbye |
| `chaos start broker-2` | spawn a detached process again | process restarts → flow 9 |
| `chaos kill-leader TOPIC P` | `GetMetadata` → leader id → kill `broker-<id>` | → flow 8 |
| `chaos kill-controller-leader` | `ControllerStatus` on all → kill the leader | → flow 10 |
| Docker mode | `DockerChaos`: `docker kill` / `start` via the socket | same |

---

## 12. Demonstrations and verifier (`eventlog demo …`, UI Scenarios, pytest)

**Precondition (every demo):** wait up to 30 s until all brokers are alive and every partition is ONLINE; each wait is logged as a step ("waiting for a healthy cluster (dead brokers [1])"). After 30 s the scenario errors.

| Demo | Inputs | Steps | Outputs (checks) |
|---|---|---|---|
| leader-failure | records=6000, rate=1500/s, partition=0 | new topic (4×RF3) → keyed load (JSON `{k, s}` values, 12 keys) → kill the p0 leader after 1.5 s → wait for the new leader → finish the load → restart the killed broker → read every partition | ✔ new leader with a higher epoch · ✔ every acked record at its acked offset · ✔ per-key order of first occurrences · ✔ all replicas converge (same LEO/HW) · metrics: recovery_time_ms, election_visible_ms, retries, duplicates |
| consumer-restart | records=2000 | produce → A (group) consumes ≥ half, commits, polls more without committing, crashes (no leave) → B joins (after A's 3 s session) | ✔ B starts at A's committed offsets · ✔ no gaps · ✔ re-delivered == uncommitted; metrics: takeover_ms |
| double-failure (Phase 2) | rate=1500/s (`records` = upper bound) | p0: kill a follower under load → restart it → as soon as it reports `follower`, kill the leader → wait (≤ 30 s) until a new leader is ONLINE → keep writing 1.5 s → stop the load → restart → read all | ✔ new leader · ✔ every acked record at its offset · ✔ order · ✔ convergence |
| rebalance | phase=3 s | load at 300/s → add C1, C2, C3, remove C2 → zombie commit with C1's gen-1 id → drain | ✔ one owner per partition per generation (×4) · ✔ zombie → ILLEGAL_GENERATION · ✔ every acked record consumed |

Result objects: `ScenarioReport{steps[], checks[{name, passed, detail}], metrics{}}`. Printed by the CLI (exit code 1 on failure), rendered by the UI, asserted by `tests/integration`.

---

## 13. Gateway and web console

| Endpoint | Input | Output |
|---|---|---|
| `GET /api/snapshot` | — | `{snapshot, events[], metrics[], consumers[], load, runs[]}` |
| `WS /ws` | — | pushed every 1 s: `{type: "snapshot", snapshot, metrics, consumers, load}`; on change: `{type: "event", event}` |
| `POST /api/topics` | `{name, partitions, replication_factor}` | `{ok}` / 400 `CODE: message` |
| `POST /api/produce` | `{topic, value, key?, count}` | `{committed, failed, ms, results[{partition, offset, attempts}], errors[]}` |
| `POST /api/load` · `DELETE /api/load` | `{topic, rate, keys}` | load generator status |
| `POST /api/consumers` | `{group, topic, name?}` | managed consumer description |
| `POST /api/consumers/{id}/crash` · `DELETE /api/consumers/{id}` | — | crash (no leave) / graceful leave |
| `POST /api/chaos/kill` · `/start` | `{node}` | `{ok}` |
| `POST /api/chaos/kill-leader` | `{topic, partition}` | `{killed}` |
| `POST /api/chaos/kill-controller-leader` | — | `{killed}` |
| `POST /api/scenarios/{leader-failure, consumer-restart, rebalance}` · `GET /api/scenarios` | — | run `{id, status, report}` |

Static UI: when `web/dist` exists, the gateway serves it at `/` (any unknown path → `index.html`). Tabs are URL hashes: `/#cluster`, `/#produce`, `/#consumers`, `/#chaos`, `/#scenarios`. Development: `npm run dev` on :5173 proxies `/api` and `/ws` to :8000.

Snapshot = `ControllerStatus` ×3 + `GetMetadata` + `DescribePartitions` ×3 + `DescribeGroups` + the process table. Timeline events come from diffing consecutive snapshots: Raft leader changes, broker dead/alive, epoch bumps, group generations, plus explicit actions.

---

## 14. Benchmarks (`bench/benchmark.py`)

| Command | Inputs | Outputs |
|---|---|---|
| `throughput --records 30000 --trials 3` | partitions ∈ {1, 2, 4}, 100 B values, batch 1000 | `bench/results/throughput.json` (rec/s, MB/s, p50/p99 latency) + `docs/report/figures/throughput_vs_partitions.png` |
| `recovery --trials 5` | leader-failure scenario per trial | `bench/results/recovery.json` + `docs/report/figures/recovery_time.png` |
| `plot` | the JSON files | regenerates the figures |

---

## 15. Tooling flows

| Flow | Command | Inputs | Outputs |
|---|---|---|---|
| Live demo | `powershell -File scripts\demo.ps1 [-NoPause]` | a clean machine state | 9 narrated steps (start, topic, produce, status, demos 1–3, controller kill, cleanup); stops on the first failing command |
| Diagram export | `python scripts/export_diagrams.py` | every ` ```mermaid ` block in `docs/HLD.md`, `docs/LLD.md`; mermaid-cli (`PATH` or `.tools/mmdc`); the installed Edge/Chrome | `docs/diagrams/<doc>-<nn>-<section>.{mmd,svg,png}` (18 diagrams) |
| Console screenshots | `sh scripts/screenshot.sh <tab> <out.png> [height]` | the gateway serving the UI on :8000; Edge/Chrome | a PNG of the tab (`docs/report/screenshots/`) |
| Word report | `cd scripts/report-docx && npm install && node build.js` | `docs/report/REPORT.md` + the figures and screenshots it references | `docs/report/REPORT.docx` (cover, TOC, numbered figures, tables) |
| Web build | `cd web && npm ci && npm run build` | `package-lock.json` | `web/dist/` (index + `react`, `charts`, `index` chunks) |
| Lint / types | `ruff check .` · `mypy eventlog gateway bench` | `pyproject.toml` policy | clean (0 findings) |
| Tests | `pytest tests/unit` · `pytest tests/integration -m integration` | integration: `deploy/cluster.test.json` (ports 17001+/19001+, `data-test/`) | 35 + 11 tests |
| CI | push / PR → `.github/workflows/ci.yml` | — | jobs `python` → `integration` (Linux, node logs as an artifact on failure); `web` in parallel |
