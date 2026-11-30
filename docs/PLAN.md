# Plan: Kafka-Inspired Distributed Event Log (Topic 28, Team 6)

## Context
Academic major project (Distributed Systems, Topic 28) that will also go on our resumes. The repo has only `README.md` (the topic statement) and `Team-6_Kafka_Event_Log.docx` (the approved write-up). We build a small Kafka from scratch. The research question: **how replication and leader election keep committed data safe when a broker crashes, and what that costs in throughput and recovery time.**

Decisions:
- **Python 3.11 + asyncio + gRPC**, as in the write-up.
- **pysyncobj behind our own `ConsensusLog` interface**, so a hand-written Raft can be swapped in later.
- **Web UI: React + TypeScript (Vite, Tailwind) + FastAPI gateway.**
- **Phase 1 = the write-up's scope only**, plus three additions we want: highly detailed HLD/LLD diagrams with explanations, the web interface, and a clean OOP/system design. Everything else goes in **Phase 2 (later)**.

Working rules:
- Keep `docs/flow.md` current: the full flow and architecture, with every input and output.
- Keep `docs/decision.md` current: every decision, with the requirement, the options, the trade-offs and why we chose what we chose.

---

## 1. Phase 1 scope (from the write-up)
| Goal | What we build |
|---|---|
| Partitioned log | Append-only, segmented on-disk log per partition, one offset per record, CRC per batch |
| Key-based routing | Producer hashes the key and takes it mod the number of partitions; records with no key go round-robin |
| Replication + commit point | 3 brokers, 4 partitions, RF=3. Followers **pull** from the leader. HW = the highest offset stored on a majority (2 of 3). Consumers read only below the HW |
| Leader election | A 3-node Raft ownership service (controller) detects failure through heartbeats and picks a new leader with a **new epoch**. Requests carrying old epochs are rejected. A rejoining replica truncates to its HW |
| Consumer groups | Partitions shared within a group, rebalance on join or leave, offsets committed durably in the controller, commits from a non-owner (stale generation) rejected |
| Guarantees | At-least-once delivery and ordering within each partition |
| Evaluation | Demos: (1) kill the leader during writes, (2) restart a consumer, (3) add or remove a consumer. Graphs: throughput vs partitions (1, 2, 4) and recovery time |

---

## 2. High-level architecture (expanded in `docs/HLD.md`)
```
              ┌──────────── Web UI (React/TS) ────────────┐
              │  topology · partitions · produce · groups │
              │  chaos buttons · live metrics · timeline  │
              └──────────────┬──────── REST + WebSocket ──┘
                     FastAPI Gateway ── ChaosController (Docker SDK / local procs)
                             │ (uses the same Python client lib as the CLI)
   CLI (typer) ──────────────┤
   Producer / Consumer libs ─┤ gRPC
        ┌────────────────────┴─────────────────────┐
        ▼                                          ▼
 Ownership Service (3 nodes, Raft/pysyncobj)   Brokers ×3 (gRPC)
  - cluster metadata (brokers, topics,          - ReplicaManager → Partition (leader/follower)
    partition → leader, epoch, replicas)        - PartitionLog → segments + sparse index on disk
  - failure detector + leader election          - ReplicaFetcher (follower pull, long-poll)
  - group coordinator + durable offsets         - lease-based self-fencing
```
Deployment: Docker Compose with 3 controller containers, 3 broker containers and a gateway, each with a named volume. A local multi-process runner is also provided, since we develop on Windows.

### Key mechanisms (correctness core; full reasoning in decision.md)
1. **Commit and HW.** The leader tracks each follower's LEO from its fetch offset. `HW = 2nd-highest LEO of {leader, f1, f2}`. Followers learn the HW from fetch responses and store `min(leaderHW, ownLEO)`. The HW is checkpointed to disk.
2. **Epoch fencing.** Every batch header carries the leader epoch. Produce, Fetch and UpdateLeadership requests carry an epoch, and a stale one is rejected with `FENCED_EPOCH`.
3. **Election with fencing (no two active owners):**
   1. The controller leader reserves `epoch E+1` in Raft (partition state becomes `ELECTING`).
   2. It sends `FenceReplica(p, E+1)` to the live replicas. Each one stops fetching from the old leader, rejects epoch ≤ E, and returns `(lastEpoch, LEO)`.
   3. It needs replies from a **majority of the replica set**, otherwise the partition stays unavailable (CP choice).
   4. It picks the replica with the max `(lastEpoch, LEO)`. This replica holds every committed record.
   5. It commits `SetLeader(p, X, E+1)` in Raft, then pushes `UpdateLeadership` to the brokers. Heartbeat responses carry the metadata version as a pull fallback.
   6. If the controller crashes mid-election, the next controller sees `ELECTING` and retries with E+2.
4. **Raft "current-term" rule.** The new leader appends a **control marker record** at the start of its epoch. The HW may only advance once a majority holds that marker. This prevents the Raft Figure-8 overwrite of entries from an older epoch. Consumers skip control records.
5. **Old leader fencing.** A broker leads only while its controller lease is valid (lease 2 s < session timeout 3 s). Once the lease runs out it stops accepting writes and reads. Followers are fenced at E+1, so the old leader can never advance its HW.
6. **Rejoin.** A rejoining replica truncates to its checkpointed HW (as in the write-up), then fetches from the new leader.
   - Known edge case: if a follower restarts and the leader then also dies, data can be lost. This is the Kafka KIP-101 double failure. We document it, and fix it first in Phase 2.
7. **Controller failover.** Broker liveness and group heartbeats are volatile. Everything else is replicated. A new controller leader gives every broker and member a full session-timeout grace period before declaring it dead.
8. **Consumer groups (eager, server-side assignment).**
   - `JoinGroup`: the coordinator waits for the rebalance delay, runs the `AssignmentStrategy` (Range by default, RoundRobin as an option) and commits `generation+1` plus the assignment in Raft.
   - `Heartbeat` returns `REBALANCE_IN_PROGRESS` to trigger a rejoin.
   - `CommitOffsets(group, member, generation, offsets)` is validated against the generation and the owned partitions, then written to Raft.
9. **Delivery semantics.** The producer retries on `NOT_LEADER`, `FENCED` or timeout with `max_in_flight=1` per partition, which keeps order. The consumer commits after processing. Together this gives at-least-once with order kept within a partition. Duplicates are possible and are counted by the verifier.

### Default config
| Setting | Value |
|---|---|
| Broker heartbeat | 500 ms |
| Broker session timeout | 3 s |
| Broker lease | 2 s |
| Replica fetch long-poll | 100 ms |
| Group heartbeat | 1 s |
| Group session timeout | 6 s |
| Rebalance delay | 1 s |
| Segment size | 16 MB |
| Index interval | 4 KB |
| fsync | Every append (honest durability) |

---

## 3. Low-level design: OOP and patterns (expanded in `docs/LLD.md`)
| Module | Main classes | Patterns |
|---|---|---|
| `storage` | `Record`, `RecordBatch` (binary codec, CRC32), `LogSegment`, `OffsetIndex` (sparse), `PartitionLog` (append, read, truncate_to, recover), `Checkpoint` (atomic write-rename) | Encapsulation, Template Method (recovery), Strategy (`FsyncPolicy`) |
| `broker` | `BrokerServer`, `BrokerService` (gRPC adapter), `ReplicaManager`, `Partition` + `ReplicaRole` (`LeaderRole` / `FollowerRole` / `OfflineRole`), `ReplicaFetcher`, `HighWatermarkTracker`, `DelayedProduce` (acks=all futures), `ControllerSession` (heartbeat + lease) | **State** (replica role), Observer (metadata listeners), Adapter (gRPC ↔ domain) |
| `controller` | `ConsensusLog` (interface) → `PySyncObjConsensusLog`, `ControllerStateMachine`, `Command` subclasses (`RegisterBroker`, `ReserveEpoch`, `SetLeader`, `CreateTopic`, `CompleteRebalance`, `CommitOffset`…), `MetadataStore`, `FailureDetector`, `LeaderElector`, `ReplicaPlacer`, `GroupCoordinator`, `ConsumerGroup` + `GroupState`, `OffsetStore` | **Command** (Raft ops), **Strategy** (`AssignmentStrategy`: Range / RoundRobin), State (group: Empty → PreparingRebalance → Stable), Repository (`OffsetStore`), Dependency Inversion (`ConsensusLog`) |
| `client` | `Producer`, `Partitioner` (interface) → `HashPartitioner` / `RoundRobinPartitioner`, `RecordAccumulator`, `Sender`, `Consumer`, `Fetcher`, `ConsumerCoordinator`, `MetadataCache`, `RetryPolicy`, `AdminClient` | Strategy, Builder (`ProducerConfig`), Facade (`Producer` / `Consumer`) |
| `common` | `Config` (pydantic), `ErrorCode` enum + `EventLogError` hierarchy, `Clock` (injectable for tests), structured logging, `Metrics` registry | DI, value objects (`TopicPartition`, `BrokerId`, `Epoch`) |
| `gateway` | `ClusterService`, `ChaosController` (interface) → `DockerChaos` / `LocalProcessChaos`, `ScenarioRunner` (demos 1–3), `EventBus` → WebSocket | Strategy, Facade, Observer |

Bridging pysyncobj (which runs its own thread) to asyncio: `PySyncObjConsensusLog.submit(cmd) -> Awaitable` uses pysyncobj callbacks plus `loop.call_soon_threadsafe`. A single `@replicated apply(cmd_bytes)` dispatches the commands. The journal and full dump are stored on disk. Non-leader controller nodes answer `NOT_CONTROLLER` with a leader hint.

**On-disk layout:** `data/broker-N/<topic>-<p>/{000…0.log, 000…0.index, hw-checkpoint, leader-epoch}`.

**Batch header:** `base_offset u64 | length u32 | leader_epoch u32 | crc u32 | attrs u16 (control flag) | count u32 | ts u64`, followed by `[key_len i32, key, val_len i32, val]*`.

**gRPC (`proto/eventlog.proto`):**
- `ControllerService`: RegisterBroker, BrokerHeartbeat, GetMetadata, CreateTopic, DescribeCluster, JoinGroup, GroupHeartbeat, LeaveGroup, CommitOffsets, FetchOffsets, DescribeGroups
- `BrokerService`: Produce, Fetch (consumer and replica), FenceReplica, UpdateLeadership, DescribePartitions

---

## 4. Repository layout
```
eventlog/            common/ storage/ broker/ controller/ client/ cli/ proto/(+generated)
gateway/             FastAPI app, chaos, scenarios, websocket
web/                 React + Vite + TS + Tailwind + Recharts
tests/               unit/ integration/ (in-process 3+3 cluster harness) chaos/ verifier.py
bench/               throughput.py recovery.py plot.py
deploy/              docker-compose.yml, Dockerfile.broker/.controller/.gateway
scripts/             gen_proto, run_local_cluster.py, demo_*.sh/.ps1
docs/                HLD.md LLD.md flow.md decision.md diagrams/(mermaid src + PNG export) report/
pyproject.toml       deps: grpcio(-tools), pysyncobj, pydantic, typer, fastapi, uvicorn, docker, pytest(-asyncio), matplotlib, ruff, mypy
```

## 5. Web interface (complements the terminal CLI)
| Page | What it shows or does |
|---|---|
| **Cluster** | Controllers (Raft leader, term) and brokers (alive or dead). Partition table: leader, epoch, replicas, with **per-replica LEO and HW bars** so the commit point is visible |
| **Topics / Produce** | Create a topic. Send single messages (see the partition and offset chosen). Start a load generator at a chosen rate |
| **Consumers** | Spawn or stop or restart gateway-hosted consumers in a group. See the assignment, generation, committed offsets, lag and consumed records |
| **Chaos** | Kill or restart a broker or controller. "Kill leader of partition X" |
| **Scenarios** | One-click demos 1–3 that run the steps and show the verifier result (e.g. "all 10 000 acked records present ✓, 37 duplicates, order preserved ✓") |
| **Metrics + Timeline** | Live throughput and latency, and a recovery-time stopwatch. Event stream: elections, epoch bumps, rebalances |

CLI equivalents: `eventlog cluster status | topic create | produce | consume | group describe | chaos kill-leader`.

## 6. Documentation deliverables
**`docs/HLD.md`** covers:
- Goals and non-goals, the failure model, and the CAP stance (CP per partition)
- Diagrams: system context, containers, deployment
- Data flow, guarantees, and scalability limits

**`docs/LLD.md`** covers:
- Package diagram and class diagrams per module
- Sequence diagrams:
  - produce with acks=all
  - replication fetch and HW advance
  - leader failure → fence → elect → propagate
  - old leader rejoin and truncation
  - consumer join and rebalance
  - offset commit fencing
  - consumer restart and resume
  - controller failover
- State diagrams: replica role, group state, broker lifecycle, partition election
- On-disk format, API spec, error codes, config table

All diagrams are **Mermaid** (renders on GitHub, diff-able), exported to PNG for the report, and each one has a written explanation.

**`docs/flow.md`** walks through every flow end to end with its inputs, outputs, errors and side effects. **`docs/decision.md`** holds ADR entries in the format requirement → options → trade-offs → decision → consequences. It starts with: Python vs Go, pysyncobj vs own Raft, pull vs push replication, majority quorum vs ISR, election design, control-marker rule, lease fencing, server-side vs client-side assignment, eager rebalance, fsync policy, Mermaid, React+FastAPI, and the KIP-101 limitation.

## 7. Milestones (owners follow the write-up's split: **Y** = Yogendra, **R** = Rinkesh)
| # | Milestone | Y | R |
|---|---|---|---|
| M0 | Skeleton: pyproject, proto + codegen, config, logging, errors, compose skeleton, doc skeletons (HLD/LLD/flow/decision) | both | both |
| M1 | Storage engine + unit tests (append, read, index, CRC recovery, truncate) | ✔ | |
| M1 | `ConsensusLog` + pysyncobj, `ControllerStateMachine`, commands + deterministic tests | | ✔ |
| M2 | Broker Produce/Fetch (single replica), basic Producer/Consumer libs | ✔ | |
| M2 | Broker register/heartbeat, CreateTopic + placement, metadata propagation | | ✔ |
| M3 | Replication: ReplicaFetcher, HW tracker, acks=all DelayedProduce, epoch checks | ✔ | |
| M3 | FailureDetector, LeaderElector (fence → pick → commit → push), controller failover | | ✔ |
| M4 | Control marker, lease self-fencing, rejoin truncation, client retry/metadata refresh | ✔ | |
| M4 | GroupCoordinator, Range/RoundRobin assignors, offsets + generation fencing, Consumer coordinator | | ✔ |
| M5 | CLI; FastAPI gateway + chaos; React UI (Y: cluster/produce/chaos, R: consumers/groups) | ✔ | ✔ |
| M6 | Docker chaos tests, verifier, demos 1–3, benchmarks + matplotlib graphs | both | both |
| M7 | Finish HLD/LLD diagrams and explanations, report, README | both | both |

flow.md and decision.md are updated **at every milestone**, not only at the end.

## 8. Phase 2 backlog (later)
1. **Leader-epoch based truncation (KIP-101 style).** Fixes the double-failure edge case. Do this first.
2. Idempotent producer (producer ID + sequence numbers), giving exactly-once writes into the log
3. Network-partition chaos (`docker network disconnect` / toxiproxy) to demonstrate stale-leader fencing
4. Prometheus metrics + Grafana dashboard
5. `acks=0/1` and fsync policy comparison graphs (durability vs throughput)
6. Sticky / cooperative incremental rebalancing
7. A hand-written Raft swapped in behind `ConsensusLog`
8. Batch compression, log retention, multi-laptop deployment

## 9. Verification
- **Unit tests** (`pytest`):
  - storage codec, recovery and truncation
  - HW computation
  - partitioner stability
  - assignors
  - group state machine
  - controller commands (pure, without Raft)
  - election picker
- **Integration tests:** an in-process harness starts 3 controllers and 3 brokers on localhost ports. It checks produce/consume round trips, replication and HW, failover, rebalance and offset fencing.
- **Chaos and end-to-end tests** (Docker Compose):
  1. Kill the leader container at random points under load. The verifier confirms that **every acked record is readable**, that per-key order is preserved, that no record above the HW was ever served, and reports the duplicate count.
  2. Restart a consumer and confirm it resumes from its committed offset.
  3. Add or remove a consumer and confirm the reassignment and the new generation, and that a stale commit is rejected.
- **Benchmarks:** throughput (events/sec, p50/p99 latency) for partitions 1, 2, 4. Recovery time = from the kill to the first successful acked write, broken down into detection, election and propagation. Graphs go in `docs/report/figures`.
- **UI:** run the stack and click through scenarios 1–3. The results must match the CLI and verifier output.
