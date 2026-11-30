# Kafka-Inspired Distributed Event Log: Final Report

**Distributed Systems, Major Project, Topic 28 · Team 6**
Yogendra Patel (2025201098) · Rinkesh Verma (2025201070)

---

## Abstract

We built a small Kafka-like event log from scratch in Python. Three brokers store partitioned, append-only, segmented logs. Each partition is replicated to three brokers and an event counts as **committed** once a majority (2 of 3) has stored it. Consumers can read only committed events (below the **high watermark**). A three-node **Raft** ownership service detects broker failures and replaces a failed partition leader through a **fenced, epoch-numbered election**, so two brokers never act as leader for the same partition at once. Consumer groups share partitions, rebalance when members join or leave, and store their offsets durably in the ownership service, which rejects commits from members that no longer own a partition.

The research question was **how replication and leader election keep committed data safe when a broker crashes, and what this costs**. Across every failure test (repeated hard kills of a partition leader under load, consumer crashes, rebalances and a crash of the Raft leader itself), **no acknowledged event was lost** and per-key order was preserved. The system provides **at-least-once** delivery: we observed and counted a small number of duplicates caused by retries. On one laptop the cluster sustains about **21,000 events/s** with acknowledgement after majority replication and an `fsync` on every append. A leader failure is repaired in **3.0–3.7 s**, of which 3 s is the deliberately conservative failure-detection timeout.

The write-up's rule for a rejoining replica (truncate to its own high watermark) can lose committed data when a follower restarts and the leader then fails. We reproduced that loss deterministically and, as the first Phase 2 extension, replaced the rule with Kafka's **leader-epoch truncation (KIP-101)**. With it, the same double failure keeps every acknowledged event, both in the reproduction and on the real cluster.

---

## 1. Introduction

Event logs such as Apache Kafka let services publish events that other services read later, at their own pace, in order. Their core promises are:

1. an event that was acknowledged is never lost,
2. events with the same key are read in the order they were written, and
3. a group of consumers can share the work and resume after failures.

Keeping these promises while servers crash is the central problem.

Our goals were taken from the approved write-up:
- a partitioned log on disk
- key-based routing
- leader/follower replication with a majority commit point
- leader election through a consensus-backed ownership service
- consumer groups with durable offsets
- demonstrations of leader failure, consumer restart and rebalancing
- measurements of throughput and recovery time

Beyond the write-up we added a web console to drive and observe the cluster, and an automated verifier.

---

## 2. Background

* **Partitioned log:** a topic is split into partitions. Each partition is a totally ordered, append-only sequence of records, each identified by an *offset*.
* **Leader-based replication:** one replica (the leader) orders writes, and followers copy its log.
* **Commit point:** a record is *committed* once enough replicas hold it to survive the failures we tolerate. With 3 replicas and majority quorums, any single crash is survivable because every two majorities intersect.
* **Raft:** a consensus algorithm that keeps a replicated log consistent among 2f + 1 nodes, tolerating f failures. Our ownership service uses Raft (via `pysyncobj`) for its metadata only; it is not used on the data path.
* **Epochs / fencing tokens:** a monotonically increasing number attached to each leadership period. Requests carrying an older epoch are rejected, which stops a deposed leader ("zombie") from doing harm.

---

## 3. System design

Full diagrams and explanations: [HLD.md](../HLD.md) (context, container and deployment views; guarantees) and [LLD.md](../LLD.md) (classes, sequences, state machines, formats). All 18 diagrams are exported as PNG in [`docs/diagrams/`](../diagrams/). Every design decision with its alternatives and trade-offs: [decision.md](../decision.md) (D1–D36).

![Container view: clients, brokers (data plane) and the Raft ownership service (control plane)](../diagrams/hld-02-3-container-component-view.png)

### 3.1 Storage
Each partition replica is a directory of 16 MB **segments** (`.log`), each with a **sparse index** (`.index`, one entry per 4 KB). The unit of writing, replication and checksumming is a **record batch**, which carries the leader epoch that wrote it and a CRC32. Followers copy batches byte for byte, so replicas are identical. On restart, each segment's tail after the last trusted index entry is re-validated, and a torn write is truncated. Appends are `fsync`ed by default.

### 3.2 Replication and the commit point
Followers **pull** from the leader with long-polling `Fetch(offset = my log end, epoch)` requests. The fetch offset doubles as the acknowledgement. The leader computes

> **HW = the 2nd-highest log-end offset among the three replicas** (the majority-th highest)

and acknowledges a producer only once the HW has passed its batch. Consumers are served only offsets below the HW.

When a new leader takes over, it first appends an **epoch-start marker**, and the HW may not advance until a majority holds that marker. This is Raft's rule that a leader commits only entries of its own term. It closes the case where records written by an older leader to a majority could later be overwritten.

### 3.3 Ownership service and leader election
Three controllers replicate one deterministic state machine through Raft. It holds the broker registry, topics, `partition → (leader, epoch, replicas, status)`, consumer-group generations and assignments, and committed offsets. Mutations are **commands** (`ReserveEpoch`, `SetLeader`, `CommitOffsets`, …), each re-checking its own precondition, so duplicate or stale submissions are harmless. Only the Raft leader is *active*.

**Failure detection.** Brokers heartbeat every 500 ms. A broker without heartbeats for 3 s is declared dead. Every successful heartbeat grants a **2 s lease**, and a leader whose lease has expired refuses all reads and writes.

**Election** (for each partition the dead broker led, all partitions concurrently):
1. **Reserve** epoch E+1 in Raft (the partition becomes leaderless).
2. **Fence:** ask every live replica to stop following or leading at ≤ E and report `(last epoch, log end)`.
3. Require replies from a **majority** of the replicas; otherwise mark the partition `OFFLINE` and retry.
4. Choose the replica with the largest `(last epoch, log end)`, commit `SetLeader(E+1)` in Raft, and push the change to the brokers.

**Why no committed record is lost:** every committed record is on a majority, the respondents are a majority, two majorities intersect, and we pick the most up-to-date respondent.

**Why there are never two active leaders:**
- Epochs are allocated through Raft, so they are unique.
- Fenced followers reject the old epoch, so a deposed leader can no longer reach a majority.
- Its lease (2 s) has expired before the successor can exist (detection takes 3 s).

### 3.4 Rejoining replicas: leader-epoch truncation (Phase 2)
A replica that starts following a new leader may hold a tail the leader never had: records written by a deposed leader and never committed. That tail must be cut before fetching.

* **The write-up's rule** cuts to the replica's *own* high watermark. That HW lags the leader's (it is learned one fetch later), so committed records can be cut too. If the leader then fails before they are re-fetched, and the third replica also lacks them, they are lost (§6.3).
* **The rule we now use** comes from Kafka (KIP-101). Every replica keeps a **leader-epoch cache**, `epoch → first offset`, which is complete because each epoch starts with its marker batch. A rejoining follower asks the leader `OffsetForLeaderEpoch(my latest epoch)`, and the leader answers where that epoch ends on its log. The follower cuts exactly there, or at the end of the newest epoch both logs share. One leader writes each epoch, so everything below that point is identical on both replicas: only genuinely divergent records are removed.
* Both rules are `TruncationStrategy` implementations, and the old one remains selectable for comparison.

![Old leader rejoins with leader-epoch truncation](../diagrams/lld-08-3-3-old-leader-rejoins-leader-epoch-truncation-pha.png)

### 3.5 Consumer groups
The coordinator (on the controller leader) runs an **eager rebalance with server-side assignment** (Range by default, RoundRobin optional):
- A join or leave moves the group to *PreparingRebalance*, and members learn about it through their heartbeats.
- After everyone has rejoined (or a timeout passes), the new **generation** and its assignment are committed in Raft.
- Offset commits carry `(member, generation)` and are validated **inside** the state machine. A consumer that lost its partitions therefore cannot overwrite the new owner's offsets, even if its commit races the rebalance.

### 3.6 Clients
The producer routes by key with **murmur2**, bit-compatible with Kafka (verified against Kafka's test vectors). It keeps exactly **one batch in flight per partition** and retries a failed batch before any later one, which preserves order within a partition. The consumer fetches from leaders, tracks a position per partition, and commits after processing.

### 3.7 Web console
A FastAPI gateway, which is just another client of the cluster, serves a React/TypeScript console. It shows Raft roles, broker leases, per-replica committed/uncommitted bars, live throughput and an event timeline, and lets the user produce, run consumers, inject failures and run the three demonstrations.

![Web console during a leader failover: broker-2 declared dead, partitions re-elected at a higher epoch, throughput dip](screenshots/failover-recovered.png)

---

## 4. Implementation

| Component | Python lines | Main classes |
|---|---|---|
| Storage engine | 661 | `RecordBatch`, `LogSegment`, `OffsetIndex`, `PartitionLog`, `LeaderEpochCache`, `Checkpoint` |
| Broker | 860 | `ReplicaManager`, `Partition` + `LeaderRole`/`FollowerRole`/`OfflineRole`, `ReplicaFetcher`, `TruncationStrategy`, `ControllerSession` |
| Ownership service | 1,341 | `ConsensusLog` (pysyncobj / in-memory), commands, `FailureDetector`, `LeaderElector`, `GroupCoordinator`, assignors |
| Clients | 772 | `Producer`, `Consumer`, `ConsumerCoordinator`, `AdminClient`, `MetadataCache`, partitioners |
| CLI, supervisor, scenarios, common | 1,487 | `LocalProcessChaos`, `ScenarioReport`, `Verifier` |
| Gateway / web console | 596 / 760 (TS) | `Hub`, `ManagedConsumer`, `LoadGenerator` / React components |
| Tests / benchmarks | 805 / 165 | 35 unit + 11 integration tests |

**Engineering choices** (details in decision.md):
- Object-oriented design with the State, Command, Strategy, Adapter, Facade and Observer patterns, and dependency inversion for consensus.
- gRPC/protobuf for every interaction, with Kafka-style error codes in the response body.
- One asyncio event loop per process.
- Every node runs as a separate OS process. Failure injection is a hard kill (TerminateProcess/SIGKILL), with the same semantics as `docker kill`.
- Docker Compose files are provided as well.
- Code quality: `ruff` and `mypy` are clean, and CI (GitHub Actions) runs lint, type checks, unit tests, the real-cluster integration suite and the web build.

---

## 5. Correctness evidence

### 5.1 Automated verifier
Every failure scenario ends with an independent verifier:
1. every record whose send was **acknowledged** must be found **at the acknowledged offset**;
2. for every key, the first occurrences must appear in send order;
3. duplicates are **counted** (at-least-once allows them);
4. all live replicas must converge to identical log-end offsets and high watermarks.

### 5.2 Test suite
* **35 unit tests** cover:
  - storage: codec, CRC corruption, segment rolling and reopening, torn-write recovery, truncation, idempotent replication
  - routing: murmur2 vectors, assignors, replica placement, the leader-choice rule
  - every state-machine command, including epoch guards and offset fencing
  - the leader's commit rules: majority, epoch marker, acks timeout, epoch and lease fencing, failing waiters on loss of leadership
  - the group protocol
  - leader-epoch truncation: the epoch cache (look-ups, persistence, rebuild from headers), both divergence cases, and a deterministic replay of the KIP-101 double failure under both rules
* **11 integration tests** run against a real 6-process cluster: a produce/consume round trip, demos 1–3, the double failure, controller failover, and the gateway API (snapshot, produce errors, a consumer group, a scenario run, chaos with recovery).

All 46 pass.

### 5.3 Bugs found by the verifier and the measurements
1. **Records skipped by the consumer.** `poll()` advanced positions past records it then dropped because of the per-poll limit. Demo 2 hung because records went missing. Fix: rewind to the first record not returned (D20).
2. **Recovery time grew with the partition count** because elections ran one after another (D19).
3. Two performance problems specific to Windows: the producer linger timer (D17) and idle follower polling (D18).
4. **The write-up's truncation rule loses committed data in a double failure.** We reproduced this deterministically (§6.3) and replaced the rule (D36).

---

## 6. Evaluation

**Setup:** one laptop (AMD Ryzen 7 4800H, 8 cores / 16 threads, 7.4 GB RAM, Windows 11), with all 3 controllers, 3 brokers and the client running locally as separate processes. Topics have replication factor 3, producers wait for majority acknowledgement, and every append is `fsync`ed. Values are 100 bytes and batches hold up to 1000 records. Raw data: `bench/results/*.json`; script: `bench/benchmark.py`.

### 6.1 Throughput vs number of partitions

| Partitions | Trials (events/s) | Mean events/s | Mean MB/s | p50 / p99 commit latency under a 30k burst |
|---|---|---|---|---|
| 1 | 23,517 · 18,049 · 19,852 | **20,473** | 2.05 | 826 / 1007 ms |
| 2 | 19,822 · 23,336 · 19,695 | **20,951** | 2.10 | 731 / 820 ms |
| 4 | 15,591 · 21,199 · 27,049 | **21,280** | 2.13 | 519 / 793 ms |

![Producer throughput and p99 commit latency vs number of partitions (RF 3, acks = majority, fsync on)](figures/throughput_vs_partitions.png)

*Latency here is time spent queued behind a 30,000-record burst. An isolated single record commits in about 14 ms (p50).*

**Analysis.** Throughput rises only slightly with more partitions, and latency falls as more batches are in flight. Throughput does **not** scale, because with replication factor 3 on exactly three brokers **every broker stores every record whatever the partition count**, and all seven processes share one CPU. Partitions add parallelism (one in-flight batch each), but not hardware. Profiling a broker showed that the time goes to per-request work (gRPC, event-loop wake-ups) rather than to the disk: disabling `fsync` did not change throughput. Partition scaling should appear once there are more brokers than the replication factor, or brokers on separate machines. The setup for this (two laptops, one command per laptop) is described in the README.

### 6.2 Recovery time after a leader failure

The leader of a partition was hard-killed while it received 1000 events/s. We measured the time from the kill until (a) the new leader was visible in metadata and (b) the first event was acknowledged on that partition.

| Trial | New leader visible | First committed write | Duplicates | Acked events lost |
|---|---|---|---|---|
| 0 | 2,953 ms | 2,984 ms | 4 | 0 / 3000 |
| 1 | 3,031 ms | 3,078 ms | 1 | 0 / 3000 |
| 2 | 3,390 ms | 3,531 ms | 0 | 0 / 3000 |
| 3 | 3,406 ms | 3,484 ms | 3 | 0 / 3000 |
| 4 | 3,250 ms | 3,718 ms | 1 | 0 / 3000 |
| **mean** | **3,206 ms** | **3,359 ms** | 9 total | **0** |

![Time from a hard leader kill to the new leader being visible and to the first committed write (5 trials)](figures/recovery_time.png)

**Breakdown:**
- **Detection:** ≈ 3,000 ms (the session timeout). It can be slightly less, because the last heartbeat arrived up to 500 ms before the kill.
- **Election:** 190–330 ms (two Raft commits plus one fencing round trip, from controller logs).
- **Client side:** the metadata refresh and a retry with 100 ms backoff.

Recovery time is therefore governed almost entirely by the failure-detection timeout. That is a tunable trade-off: a shorter timeout recovers faster but risks unnecessary failovers when a broker is merely slow. Before we made elections concurrent, recovery grew to 5.5 s as more partitions accumulated on the failed broker.

### 6.3 Double failure: follower restart, then leader failure

**Deterministic reproduction** (unit test, real on-disk replicas, network calls replaced by direct calls):
1. Leader A writes `m2`. Follower B stores it and acknowledges it, so the HW passes `m2` and the producer is told `m2` is safe.
2. B crashes before it learns the new HW, so its checkpoint holds the old one. Follower C is lagging and never received `m2`.
3. B restarts and rejoins, then A crashes. The controller elects the more up-to-date of B and C.

| Truncation rule | What B does on rejoin | Elected leader's log | Acknowledged `m2` |
|---|---|---|---|
| Write-up: truncate to own HW | cuts `m2` (above its stale HW) | `[m1]` | **lost** |
| Phase 2: leader-epoch (KIP-101) | asks A where its epoch ends: keeps `m2` | `[m1, m2]` | kept |

**On the real cluster** (`eventlog demo double-failure`): a follower of partition 0 is restarted under 1,500 events/s, and the leader is hard-killed the moment the follower reports it has rejoined.
* With leader-epoch truncation the restarted follower had a local HW of **184** and an LEO of **223**. It removed nothing on that partition (the old rule would have removed 39 offsets), and on a partition it had *led* before the restart it correctly removed a 3-offset tail it had never replicated. Result: **6000/6000** acknowledged events found, order preserved, replicas converged.
* With the old rule (`deploy/cluster.hwrule.json`) the restarted follower **discarded 62 offsets** of partition 0. The run still passed only because the third replica happened to hold everything and won the election. The old rule makes safety depend on that luck; the new rule does not.

### 6.4 Cost of safety
Majority acknowledgement costs at least two replica round trips per batch and an `fsync` on two machines. Each election adds one marker batch. A controller failover pauses nothing as long as it completes inside the 2 s lease: in our test, 1000 events were produced across a Raft-leader kill with only retries, and nothing was lost.

---

## 7. Demonstrations

| Demonstration | What is shown | Result |
|---|---|---|
| 1 · Leader failure | kill the leader of partition 0 mid-load; restart it later | new leader at a higher epoch; **6000/6000** acknowledged events at their offsets; order preserved; replicas converge; 5 duplicates |
| 2 · Consumer restart | consumer A commits 1000, processes 500 more, crashes; B joins | B starts **exactly** at A's committed offsets; no gaps; exactly the 500 uncommitted events re-delivered |
| 3 · Rebalancing | add C1, C2, C3, remove C2 while producing | 4 generations, one owner per partition each time, a zombie commit rejected (`ILLEGAL_GENERATION`), 8,005/8,005 events consumed |
| 4 · Double failure *(Phase 2)* | restart a follower under load, kill the leader as soon as the follower rejoins | new leader elected; **6000/6000** acknowledged events at their offsets; order preserved; replicas converge |

All four run from the CLI (`eventlog demo …`), from the console's *Scenarios* tab, and in the test suite. A scripted walk-through is in [DEMO.md](../DEMO.md).

![Web console Scenarios tab: verifier report of the double-failure demonstration](screenshots/scenarios.png)

---

## 8. Guarantees

* **At-least-once delivery.** An acknowledged event survives any single broker failure, including a leader failure that happens while another replica is still rejoining (§6.3). Duplicates can appear when an acknowledgement is lost (the producer retries) or when a consumer crashes before committing (its successor re-reads). Both effects were observed and counted.
* **Ordering within a partition.** Events with the same key go to the same partition and are stored in send order; retries never reorder because only one batch is in flight. There is no ordering across partitions.
* **No reads of uncommitted data**, and **no two active leaders** per partition (epochs plus leases).
* **CP behaviour.** With two of a partition's three replicas down, that partition is unavailable rather than inconsistent.

---

## 9. Limitations and future work

1. **Resolved in Phase 2: the double-failure window.** The write-up's truncate-to-own-HW rule could lose committed events when a follower restarts and the leader then fails. We replaced it with leader-epoch truncation (§3.4, §6.3). Two simultaneous failures of a 3-replica partition still make it unavailable (CP); that is inherent to majority quorums, not a bug.
2. **Single-machine evaluation.** Partition scaling could not be shown on one laptop (§6.1). A two-laptop configuration is prepared.
3. **Planned extensions:**
   - an idempotent producer (no duplicates from retries)
   - network-partition tests (`docker network disconnect`) to show lease fencing of a live, isolated leader
   - batched replica fetches and a group-commit disk writer for throughput
   - cooperative rebalancing
   - a hand-written Raft behind the existing interface
   - Prometheus metrics

---

## 10. Conclusion

A majority-quorum commit point, combined with leader elections that reserve an epoch through consensus, fence a majority of replicas and choose the most up-to-date one, and with leases that retire old leaders before new ones exist, kept every acknowledged event safe through repeated crashes. With leader-epoch truncation added in Phase 2, this holds even when a leader fails while another replica is still rejoining, a case where the write-up's original rule provably loses data. The price is about two replica round trips per write and a recovery time dominated by the failure-detection timeout (≈ 3.4 s with a 3 s timeout). Delivery is at-least-once with per-partition ordering, and the duplicates this allows were measured rather than assumed away.

---

## References

1. J. Kreps, N. Narkhede, J. Rao. *Kafka: a Distributed Messaging System for Log Processing.* NetDB 2011.
2. D. Ongaro, J. Ousterhout. *In Search of an Understandable Consensus Algorithm (Raft).* USENIX ATC 2014.
3. Apache Kafka. *KIP-101: Alter Replication Protocol to use Leader Epoch rather than High Watermark for Truncation.*
4. Apache Kafka. *KIP-500: Replace ZooKeeper with a Self-Managed Metadata Quorum (KRaft).*
5. M. Kleppmann. *Designing Data-Intensive Applications*, ch. 5 (Replication), 8 (Fencing tokens), 9 (Consensus). O'Reilly, 2017.
6. PySyncObj: https://github.com/bakwc/PySyncObj

---

## Appendix A: Reproducing every result

```powershell
pip install -e ".[gateway,dev]"; sh scripts/gen_proto.sh
eventlog dev up --clean
eventlog demo leader-failure; eventlog demo consumer-restart; eventlog demo rebalance
eventlog demo double-failure                                        # Phase 2 (KIP-101)
eventlog dev up --clean --config deploy/cluster.hwrule.json; eventlog demo double-failure --config deploy/cluster.hwrule.json  # old rule
python bench/benchmark.py throughput --records 30000 --trials 3
python bench/benchmark.py recovery --trials 5            # regenerates figures/
pytest tests/unit; pytest tests/integration -m integration
```

## Appendix B: Work split
* **Yogendra Patel:** brokers, log storage, replication (storage engine, `Partition` roles, fetcher, high watermark).
* **Rinkesh Verma:** ownership service, consumer groups, offset storage (Raft state machine, elections, group coordinator).
* **Together:** failure tests, verifier, benchmarks, web console, documentation.
