# High-Level Design: Kafka-Inspired Distributed Event Log

> Team 6 · Topic 28 · Distributed Systems major project
> Companion documents: [LLD.md](LLD.md) (classes, sequences, formats) · [flow.md](flow.md) (every flow with inputs and outputs) · [decision.md](decision.md) (every design decision and its trade-offs)
> Every diagram is also exported as PNG/SVG in [`docs/diagrams/`](diagrams/) (regenerate with `python scripts/export_diagrams.py`).

---

## 1. Problem statement

Applications publish **events**, and other applications read them later at their own pace. The system must:

1. store events durably in **order**,
2. scale writes by splitting each topic into **partitions**,
3. survive the **crash of any single server** without losing an event it already confirmed, and
4. let a **group of consumers** share the work and resume after restarts.

The research question for the project is how **replication and leader election keep committed data safe when a broker crashes**, and **what that costs** in throughput and recovery time.

### 1.1 Goals (Phase 1, from the approved write-up)

| # | Goal | How it is met (section) |
|---|------|------------------------|
| G1 | Partitioned, append-only log with offsets on disk | Storage engine §5.1 |
| G2 | Key-based routing; same key → same partition | Producer partitioner §5.4 |
| G3 | Leader + 2 followers per partition; majority commit point (HW); consumers read only below the HW | Replication §5.2 |
| G4 | Ownership service (3-node Raft) replaces failed leaders without two active owners; epochs fence stale requests; rejoining replicas truncate a divergent tail (write-up: to the HW; Phase 2: leader-epoch truncation, KIP-101) | Controller §5.3, §8 |
| G5 | Consumer groups, partition assignment, rebalancing, durable offsets, fencing of stale commits | Group coordinator §5.5 |
| G6 | At-least-once delivery, per-partition ordering | Guarantees §6 |
| G7 | Demos (leader failure, consumer restart, rebalance) and measurements (throughput, recovery time) | Evaluation §9 |
| + | Web console to drive and observe everything | Gateway + UI §5.6 |

### 1.2 Non-goals (Phase 1)

Exactly-once semantics, transactions, log compaction and retention, security, dynamic broker membership, multi-datacenter operation, and any throughput comparable to the JVM Kafka. The Phase 2 items are listed in [decision.md](decision.md#phase-2-backlog).

---

## 2. System context

```mermaid
flowchart LR
    subgraph Users
        dev["Student / operator<br/>(terminal)"]
        viewer["Evaluator<br/>(browser)"]
    end
    app["Producer & consumer<br/>applications<br/>(Python client library)"]
    subgraph System["Event Log Cluster"]
        cluster[("3 brokers<br/>+ 3-node ownership service")]
    end
    gw["Gateway<br/>(FastAPI + React console)"]

    dev -- "eventlog CLI<br/>(topic, produce, consume,<br/>demo, chaos)" --> cluster
    app -- "gRPC: Produce / Fetch,<br/>JoinGroup / CommitOffsets" --> cluster
    viewer -- "HTTP + WebSocket" --> gw
    gw -- "same client library<br/>(gRPC)" --> cluster
    gw -. "kill / start nodes<br/>(processes or containers)" .-> cluster
```

**Explanation.** All access to the cluster goes through one Python client library (`eventlog.client`). The CLI, the gateway and the test harness are all *clients*, so the web console shows exactly what any real client experiences. Failure injection (chaos) is separate from the data path: it kills OS processes or Docker containers outright.

---

## 3. Container (component) view

```mermaid
flowchart LR
    subgraph Clients["Clients (eventlog.client)"]
        direction TB
        P["Producer<br/>murmur2 partitioner<br/>1 batch in flight / partition<br/>retry + metadata refresh"]
        C["Consumer<br/>group membership<br/>positions · commit"]
        A["AdminClient<br/>CLI · Gateway"]
    end

    subgraph Brokers["Brokers (data plane)"]
        direction TB
        B1["broker-1<br/>p0 Leader · p3 Leader<br/>p1, p2 follower"]
        B2["broker-2<br/>p1 Leader<br/>p0, p2, p3 follower"]
        B3["broker-3<br/>p2 Leader<br/>p0, p1, p3 follower"]
        B2 -. "Fetch(replica, epoch)<br/>follower pull" .-> B1
        B3 -. "follower pull" .-> B1
    end

    subgraph OS["Ownership service (control plane)"]
        direction TB
        R2["controller-2 ★ Raft leader<br/>FailureDetector · LeaderElector<br/>GroupCoordinator"]
        R1["controller-1<br/>(follower)"]
        R3["controller-3<br/>(follower)"]
        R2 <== "Raft log replication" ==> R1
        R2 <== "Raft" ==> R3
    end

    Clients -- "Produce(epoch) · Fetch(offset < HW)<br/>to partition leaders" --> Brokers
    Clients -- "GetMetadata · CreateTopic<br/>JoinGroup · Heartbeat · CommitOffsets" --> OS
    Brokers -- "RegisterBroker · Heartbeat<br/>(lease renewal, every 500 ms)" --> OS
    OS -- "FenceReplica(E+1)<br/>UpdateLeadership" --> Brokers
```

**Explanation.**

* **Brokers** store partition replicas. For each partition one broker is the **leader**, which takes writes and serves consumers, and the other two are **followers**, which *pull* the leader's log. Leadership is spread round-robin, so every broker leads some partitions.
* The **ownership service** is three controller processes that replicate one state machine through **Raft**. The state holds the broker registry, topics, partition → (leader, epoch, replicas), consumer-group generations and assignments, and committed offsets. Only the Raft leader is *active*: it detects failures, runs elections and coordinates groups. The other two answer `NOT_CONTROLLER` with a hint.
* **Clients** discover partition leaders from the controller's metadata, then talk to brokers directly. Any routing error (`NOT_LEADER`, `FENCED_EPOCH`, …) makes the client refresh its metadata and retry.

---

## 4. Deployment view

```mermaid
flowchart LR
    subgraph Host["Developer laptop (Windows / Linux)"]
        direction TB
        subgraph Local["Mode A: local processes (eventlog dev up)"]
            c1p["controller-1<br/>:7001 gRPC · :7101 Raft"]
            c2p["controller-2<br/>:7002 · :7102"]
            c3p["controller-3<br/>:7003 · :7103"]
            b1p["broker-1 :9001"]
            b2p["broker-2 :9002"]
            b3p["broker-3 :9003"]
            gwp["gateway :8000<br/>+ Vite dev :5173"]
            disk[("data/<br/>broker-N/topic-p/*.log, *.index,<br/>hw-checkpoint<br/>controller-N/raft.journal, raft.snapshot<br/>pids/, logs/")]
        end
        subgraph Docker["Mode B: docker compose"]
            ctr["7 containers on one bridge network<br/>controller-1..3, broker-1..3, gateway<br/>1 named volume per node"]
        end
    end
```

| Mode | Command | Failure injection |
|---|---|---|
| Local processes (default, works without Docker) | `python -m eventlog.cli.main dev up --clean` | `LocalProcessChaos`: TerminateProcess / SIGKILL via PID files |
| Docker Compose | `docker compose -f deploy/docker-compose.yml up --build` | `DockerChaos`: `docker kill` through the Docker socket |

The cluster topology (addresses, timeouts, storage settings) lives in one JSON file: `deploy/cluster.local.json`, `cluster.docker.json` or `cluster.test.json`. Every process loads the same file.

---

## 5. Subsystems

### 5.1 Storage engine
* Each partition replica is a directory of **segments** (`<base>.log` + sparse `<base>.index`), rolled at 16 MB.
* The unit of append, replication and CRC is a **record batch**. Followers copy batches byte for byte, so all replicas hold identical bytes.
* Every batch header carries the **leader epoch** that wrote it. This is used for elections (`last_epoch`).
* **Recovery** re-validates CRCs after the last trusted index entry and truncates a torn tail.
* **Durability:** `fsync` on every append by default. The HW and epochs are checkpointed atomically (write a temp file, fsync, rename).

### 5.2 Replication and the commit point (high watermark)
* Followers send `Fetch(offset = my LEO, epoch)` to the leader, as a long-poll. The fetch offset is the follower's acknowledgement.
* The leader computes `HW = majority-th highest LEO` (the 2nd of 3). Consumers can only read offsets below the HW, so they never see data that could still be lost.
* The producer's request is acknowledged only once `HW > last offset of the batch`, i.e. once the batch is **committed**.
* **Current-epoch rule:** a new leader first appends a *control marker*. The HW may not move past older-epoch data until a majority holds that marker. This is Raft's "commit only entries of your own term" rule.

### 5.3 Ownership service: failure detection and leader election
* Brokers heartbeat every 500 ms. A broker missing heartbeats for **3 s** is declared dead.
* Each successful heartbeat gives the broker a **2 s lease**. A leader whose lease has expired refuses reads and writes. Because lease < session timeout, the old leader has already stopped by the time a successor can be chosen.
* An election has four steps:
  1. **Reserve** epoch E+1 in Raft.
  2. **Fence** the live replicas at E+1 and collect each one's `(last_epoch, LEO)`.
  3. With a **majority** responding, pick the most up-to-date replica.
  4. **Commit** `SetLeader` in Raft, then push the change to the brokers.
* Elections for different partitions run concurrently. A controller failover gives every broker a full session timeout of grace before declaring it dead.

### 5.4 Clients
* **Producer:** murmur2 partitioner (bit-compatible with Kafka), one batch in flight per partition, and natural batching (records that queue during an in-flight request form the next batch). Retriable errors cause a metadata refresh and a retry of the *same* batch.
* **Consumer:** joins a group (or uses manual assignment), fetches from leaders, and keeps a position per partition. The application commits after processing.

### 5.5 Consumer groups
* Eager rebalance with **server-side assignment** (Range by default, RoundRobin optional).
* Each generation is a Raft entry. Heartbeats report `REBALANCE_IN_PROGRESS`, members that stop heartbeating are expired after 6 s, and an offset commit is validated against **(generation, ownership) inside the state machine**.

### 5.6 Gateway and web console
FastAPI exposes REST + WebSocket. A 1 s cluster snapshot (Raft roles, brokers and leases, per-replica LEO/HW, groups) is diffed into an **event timeline**. The gateway also hosts consumers and a load generator, offers chaos buttons, and runs the three scenarios with their verifier reports. The front end is React + TypeScript + Tailwind + Recharts.

---

## 6. Guarantees

| Property | Statement | Mechanism |
|---|---|---|
| **Durability of committed records** | A record acknowledged to a producer survives the crash of any single broker | Stored on ≥ 2 of 3 replicas before the ack; elections pick a replica holding every committed record (majority intersection + up-to-date rule) |
| **No two active leaders** | At most one broker can commit writes for a partition at any epoch | Epochs are unique (Raft); followers fenced at E+1 reject E; lease < session timeout makes the old leader stop serving before a new one exists |
| **Consumers never read uncommitted data** | Fetches return only offsets < HW | Leader read bound |
| **Ordering** | Within a partition, records keep their send order; across partitions there is no order | One batch in flight per partition, retries of the same batch before later ones; same key → same partition |
| **Delivery** | **At-least-once** | Producer retries (a lost ack can cause a duplicate); consumers commit after processing (a crash re-delivers uncommitted records) |
| **Offset fencing** | A consumer that lost its partitions cannot overwrite the new owner's offsets | Commit validated against generation and assignment inside the Raft state machine |
| **Availability (CAP)** | **CP** per partition: writes need a majority of replicas (2/3); with 2 replicas down the partition is unavailable rather than inconsistent | Elections require a majority of the replica set to respond |

**Failure model.** Crash-stop or crash-recover processes with intact disks. Message loss, delay and reordering are allowed (gRPC over TCP). No Byzantine behaviour. One broker failure at a time is tolerated without data loss. See the known limitation in §8.

---

## 7. Key numbers (defaults)

| Parameter | Value | Why |
|---|---|---|
| Brokers / controllers | 3 / 3 | Smallest cluster that tolerates 1 failure with majority quorums |
| Partitions per topic / RF | 4 / 3 | Write-up target |
| Broker heartbeat / session timeout / lease | 500 ms / 3 s / 2 s | Detection must be slower than several heartbeats; lease must be shorter than detection |
| Replica long-poll wait | 500 ms | Leader answers immediately when data arrives; the long wait only reduces idle RPC churn |
| Group heartbeat / session timeout / rebalance delay | 1 s / 6 s / 1 s | Kafka-like defaults scaled down for demos |
| Segment / index interval | 16 MB / 4 KB | Small enough to exercise rolling in tests |

---

## 8. Rejoin truncation: the Phase 1 limitation and its Phase 2 fix

The write-up's rule, "a rejoining replica cuts its log back to its high watermark", uses the replica's **local** HW, which can lag the leader's. In a double failure:

1. Follower F restarts and truncates committed records that sat above its stale HW.
2. The leader crashes before F has re-fetched them.

F and the third replica may now both lack those records, so they are lost. Kafka had the same bug.

**Phase 2 (implemented, default): leader-epoch truncation (KIP-101).**
* Each replica keeps a *leader-epoch cache*, `epoch → start offset`.
* A rejoining follower asks the leader `OffsetForLeaderEpoch(my latest epoch)` and cuts only where its log diverges from the leader's.
* Committed records are never truncated.

**Evidence:**
* A unit test replays the double failure deterministically: the old rule loses an acknowledged record, and the new rule keeps it.
* On the real cluster, a restarted follower had a local HW of 184 and an LEO of 223. The old rule would have dropped 39 offsets; in the comparison run it really did drop 62. Leader-epoch truncation dropped only a genuinely divergent 3-offset tail, on a partition the broker had led.

The old rule remains selectable (`"replication": {"truncation": "high-watermark"}`) for comparison.

## 9. Evaluation summary

Measured on one Windows laptop, with all 7 processes (3 controllers, 3 brokers, 1 client) local, `fsync` on every append, and 100-byte values. Full data is in `bench/results/*.json`; figures are in `docs/report/figures/`.

| Metric | Result |
|---|---|
| Producer throughput, acks = majority (mean of 3 runs) | 1 partition **20.5k rec/s** · 2 partitions **21.0k** · 4 partitions **21.3k** (max 27k) |
| p99 commit latency under a 30k-record burst | 0.8–1.0 s (queueing; single-record commit p50 ≈ 14 ms) |
| Recovery time after a hard kill of a leader (5 trials) | **3.0–3.7 s**, mean 3.36 s; ≈ 3 s detection + 0.2–0.5 s fence/elect/propagate |
| Committed records lost across all failure tests | **0** |
| Duplicates (at-least-once) across 5 kills | 9 records total |

**Why throughput barely scales with partitions here:** with RF = 3 on exactly 3 brokers, *every* broker stores *every* record, whatever the partition count. All processes also share one CPU. More partitions add pipelining, but no extra hardware. Scaling needs more brokers than the replication factor, or separate machines; see the discussion in [decision.md](decision.md).

![throughput](report/figures/throughput_vs_partitions.png)
![recovery](report/figures/recovery_time.png)
