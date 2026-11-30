# Low-Level Design: Kafka-Inspired Distributed Event Log

> Read [HLD.md](HLD.md) first. Every diagram below is followed by an explanation of the key points.
> Every diagram is also exported as PNG/SVG in [`docs/diagrams/`](diagrams/) (regenerate with `python scripts/export_diagrams.py`).
> Code references use `module.Class` names from the `eventlog/` package.

---

## 1. Package structure and dependency rules

```mermaid
flowchart TB
    cli["eventlog.cli<br/>(typer commands)"]
    gw["gateway<br/>(FastAPI, chaos, hub)"]
    sc["eventlog.scenarios<br/>(demos + verifier)"]
    dc["eventlog.devcluster<br/>(ChaosController, LocalProcessChaos)"]
    client["eventlog.client<br/>Producer · Consumer · AdminClient<br/>MetadataCache · ControllerClient · Partitioner"]
    broker["eventlog.broker<br/>BrokerServer · ReplicaManager · Partition<br/>roles · ReplicaFetcher · ControllerSession"]
    ctrl["eventlog.controller<br/>Controller · ConsensusLog · state/commands<br/>FailureDetector · LeaderElector · GroupCoordinator<br/>strategies"]
    storage["eventlog.storage<br/>PartitionLog · LogSegment · OffsetIndex<br/>RecordBatch codec · Checkpoint"]
    common["eventlog.common<br/>config · errors · types · rpc · util"]
    proto["eventlog.proto<br/>(generated gRPC stubs)"]

    cli --> client & broker & ctrl & sc & dc
    gw --> client & sc & dc
    sc --> client & dc
    client --> storage & common & proto
    broker --> storage & common & proto
    ctrl --> common & proto
    storage --> common
```

**Rules:**
* `storage` knows nothing about the network.
* `controller.state` (the Raft state machine) knows nothing about I/O, clocks or randomness. It is pure.
* `broker` and `controller` never import each other; they communicate only through the gRPC contract in `eventlog.proto`.
* The client decodes record batches with the same `storage.record` codec the broker writes, so there is no re-encoding on the read path.

---

## 2. Class diagrams

### 2.1 Storage

```mermaid
classDiagram
    class Record {
        +bytes value
        +bytes|None key
        +int timestamp_ms
    }
    class RecordBatch {
        +int base_offset
        +int leader_epoch
        +list~Record~ records
        +bool is_control
        +last_offset() int
        +next_offset() int
        +encode() bytes
        +control(base, epoch)$ RecordBatch
    }
    class OffsetIndex {
        -list offsets
        -list positions
        +append(offset, position)
        +lookup(offset) int
        +truncate_entries(keep)
    }
    class LogSegment {
        +int base_offset
        +int size
        +int next_offset
        +int last_epoch
        +recover() int
        +append(raw, base, next, epoch, fsync)
        +read(offset, max_bytes, upper) bytes
        +truncate_to(offset)
    }
    class PartitionLog {
        +list~LogSegment~ segments
        +log_end_offset() int
        +last_epoch() int
        +append_as_leader(records, epoch, is_control) (int,int)
        +append_replicated(raw) int
        +read(offset, max_bytes, upper_offset) bytes
        +truncate_to(offset)
    }
    class Checkpoint {
        +read(default) dict
        +write(data)
    }
    class LeaderEpochCache {
        +list entries  (epoch, start_offset)
        +latest_epoch() int
        +end_offset_for(epoch, leo) (int,int)
        +assign(epoch, start)
        +truncate_from(offset)
        +rebuild(headers)
    }
    RecordBatch "1" *-- "many" Record
    PartitionLog "1" *-- "1" LeaderEpochCache
    LogSegment "1" *-- "1" OffsetIndex
    PartitionLog "1" *-- "1..*" LogSegment
    PartitionLog ..> RecordBatch : encodes/decodes
```

**Notes.**
* `append_as_leader` assigns offsets. `append_replicated` accepts raw batches from the leader, skips those already present and rejects gaps, which keeps follower logs a byte-identical prefix of the leader's.
* `LeaderEpochCache` (Phase 2) records where every leader epoch starts. It is updated on every append and truncation, checkpointed in `leader-epoch-checkpoint`, and rebuilt from batch headers if the checkpoint is missing or stale.
* `read(upper_offset=HW)` returns only *whole* batches that end at or before the bound. This works because the HW always falls on a batch boundary: follower LEOs advance a batch at a time.
* `truncate_to` works at batch granularity and may delete whole segments.

### 2.2 Broker (State pattern for replica roles)

```mermaid
classDiagram
    class BrokerServer {
        +ReplicaManager replicas
        +ControllerSession session
        +start() / stop()
    }
    class ControllerSession {
        +float lease_until
        +lease_valid() bool
        +run()  register → heartbeat loop
        +sync_metadata()
    }
    class ReplicaManager {
        +dict partitions
        +get(tp) Partition
        +get_or_load(tp) Partition
        +apply_partition_state(topic, p, leader, epoch, replicas, status)
    }
    class Partition {
        +TopicPartition tp
        +PartitionLog log
        +int hw
        +int leader_epoch
        +int fenced_epoch
        +ReplicaRole role
        +become_leader(epoch, replicas)
        +become_follower(epoch, leader, replicas)
        +fence(new_epoch)
        +produce(records, epoch, timeout)
        +fetch(offset, max, replica_id, epoch, wait)
        +set_hw(hw) / checkpoint()
    }
    class ReplicaRole {
        <<abstract>>
        +enter() / exit()
        +produce()
        +fetch()
    }
    class OfflineRole
    class LeaderRole {
        +dict follower_leo
        +int epoch_start_offset
        +list waiters
        -_check(req_epoch)
        -_advance_hw()
    }
    class FollowerRole {
        -Task fetcher_task
    }
    class ReplicaFetcher {
        +reconcile()  truncate divergent tail first
        +replicate()  Fetch → append → hw=min(leaderHW, LEO)
    }
    class TruncationStrategy {
        <<interface>>
        +truncation_offset(partition, ask_leader) int
    }
    class LeaderEpochTruncation
    class HighWatermarkTruncation
    class BrokerServicer {
        +Produce() Fetch() FenceReplica()
        +UpdateLeadership() DescribePartitions()
    }
    BrokerServer *-- ReplicaManager
    BrokerServer *-- ControllerSession
    BrokerServer *-- BrokerServicer
    ReplicaManager "1" *-- "*" Partition
    Partition *-- PartitionLog
    Partition o-- ReplicaRole
    ReplicaRole <|-- OfflineRole
    ReplicaRole <|-- LeaderRole
    ReplicaRole <|-- FollowerRole
    FollowerRole ..> ReplicaFetcher : runs
    TruncationStrategy <|.. LeaderEpochTruncation
    TruncationStrategy <|.. HighWatermarkTruncation
    Partition o-- TruncationStrategy
    ReplicaFetcher ..> TruncationStrategy : reconcile()
    BrokerServicer ..> ReplicaManager : adapter
```

**Notes.**
* `Partition` delegates `produce` and `fetch` to its current `ReplicaRole`. Only `LeaderRole` implements them; the other roles raise `NOT_LEADER`.
* Role changes always go through `exit()` then `enter()`, under a per-partition lock.
  * `LeaderRole.enter` appends the epoch-start marker.
  * `LeaderRole.exit` fails every pending acks=all waiter with `NOT_LEADER`.
  * `FollowerRole.enter` starts the fetcher. The fetcher first **reconciles**: it asks the `TruncationStrategy` where to cut a divergent tail (by default leader-epoch truncation, which makes one `OffsetForLeaderEpoch` RPC to the leader), truncates, and only then fetches. Reconciliation runs outside the partition lock so that a slow leader can never block fencing.
  * `FollowerRole.exit` cancels the fetcher, so a fenced follower can never append again.

### 2.3 Ownership service

```mermaid
classDiagram
    class ConsensusLog {
        <<interface>>
        +state ClusterState
        +submit(Command) Any
        +is_leader() bool
        +leader_address() str
        +barrier()
        +add_leadership_listener(cb)
    }
    class PySyncObjConsensusLog
    class InMemoryConsensusLog
    ConsensusLog <|.. PySyncObjConsensusLog
    ConsensusLog <|.. InMemoryConsensusLog

    class ClusterState {
        +dict brokers
        +dict topics
        +dict partitions
        +dict groups
        +dict offsets
        +int metadata_version
    }
    class Command {
        <<abstract>>
        +apply(state) Any
        +to_payload() str
        +from_payload(str)$ Command
    }
    Command <|-- RegisterBroker
    Command <|-- CreateTopic
    Command <|-- ReserveEpoch
    Command <|-- SetLeader
    Command <|-- MarkOffline
    Command <|-- CompleteRebalance
    Command <|-- CommitOffsets
    Command <|-- Noop

    class Controller {
        +bool active
        +register_broker()
        +broker_heartbeat()
        +create_topic()
        -_activate() barrier, reset, loops
        -_failure_loop()
    }
    class FailureDetector {
        +reset(ids)
        +heartbeat(id) bool
        +expire() list
    }
    class LeaderElector {
        +begin(tp, reason) epoch
        -_finish(tp, epoch)
        -_fence(broker, tp, epoch)
        +push(partitions)
    }
    class GroupCoordinator {
        +join() heartbeat() leave()
        +commit() fetch_offsets()
        +expire_members()
        +load_from_state()
    }
    class AssignmentStrategy {
        <<interface>>
        +assign(subscriptions, partitions) Assignment
    }
    AssignmentStrategy <|.. RangeAssignor
    AssignmentStrategy <|.. RoundRobinAssignor
    class ReplicaPlacer { +place(brokers, n, rf) }

    Controller *-- FailureDetector
    Controller *-- LeaderElector
    Controller *-- GroupCoordinator
    Controller o-- ConsensusLog
    ConsensusLog *-- ClusterState
    ConsensusLog ..> Command : applies
    GroupCoordinator o-- AssignmentStrategy
    Controller *-- ReplicaPlacer
```

**Notes.**
* *Dependency inversion:* `Controller`, `LeaderElector` and `GroupCoordinator` depend only on the `ConsensusLog` interface. Unit tests use `InMemoryConsensusLog`, and production uses pysyncobj. A hand-written Raft can be dropped in later.
* *Command pattern:* each replicated mutation is a dataclass, serialised as JSON with a `type` tag. Each command re-checks its own precondition (an expected epoch or generation), so duplicate or stale submissions are harmless no-ops.

### 2.4 Clients

```mermaid
classDiagram
    class Producer {
        +ProducerConfig config
        +send(topic, value, key) RecordMetadata
        +send_nowait(...) Future
        +flush() / close()
        -_send_batch(tp, batch)
    }
    class PartitionSender {
        +deque queue
        +bool busy
        -_run()  one batch in flight
    }
    class Partitioner { <<interface>> +partition(topic, key, n) int }
    class HashPartitioner
    class RoundRobinPartitioner
    class Consumer {
        +list assignment
        +dict positions
        +poll(timeout) list~ConsumerRecord~
        +commit(offsets)
        +assign(tps) / seek()
        +close(leave)
    }
    class ConsumerCoordinator {
        +str member_id
        +int generation
        +bool needs_rejoin
        +ensure_active()
        -_heartbeat_loop()
        +commit() fetch_committed()
    }
    class MetadataCache { +refresh() +leader(tp) +num_partitions(topic) }
    class ControllerClient { +call(method, request) follows NOT_CONTROLLER hints }
    class AdminClient
    Producer *-- "*" PartitionSender
    Producer o-- Partitioner
    Partitioner <|.. HashPartitioner
    Partitioner <|.. RoundRobinPartitioner
    Producer *-- MetadataCache
    Consumer *-- ConsumerCoordinator
    Consumer *-- MetadataCache
    MetadataCache --> ControllerClient
    AdminClient *-- MetadataCache
```

### 2.5 Design patterns used (resume summary)

| Pattern | Where | Why |
|---|---|---|
| State | `ReplicaRole` (Leader / Follower / Offline), group `GroupState` | Role-specific behaviour lives in one class each; transitions are explicit |
| Command | `controller.state.Command` subclasses | Raft replicates *operations*; deterministic replay; easy to test |
| Strategy | `Partitioner`, `AssignmentStrategy`, `ChaosController`, `fsync` policy | Swap policies without touching callers |
| Dependency Inversion | `ConsensusLog` interface | Controller logic testable without Raft; Raft implementation swappable |
| Adapter | `BrokerServicer`, `ControllerServicer` | Keep protobuf types out of domain classes |
| Facade | `Producer`, `Consumer`, `AdminClient`, gateway `Hub` | Simple API over batching, retries, discovery |
| Observer | Leadership listeners, `ChangeNotifier` (long-poll wake-up), gateway event bus | Decouple producers of events from consumers |
| Value Object | `TopicPartition`, `RecordMetadata`, `ConsumerRecord` | Immutable, hashable identifiers |
| Template Method | `LogSegment.recover` / `_scan` | Fixed recovery algorithm with a pluggable scan step |

---

## 3. Sequence diagrams

### 3.1 Produce with acks = majority (happy path)

```mermaid
sequenceDiagram
    autonumber
    participant App as Application
    participant P as Producer
    participant L as Leader (broker-1)
    participant F2 as Follower broker-2
    participant F3 as Follower broker-3
    App->>P: send(topic, value, key)
    P->>P: partition = murmur2(key) mod 4<br/>enqueue in PartitionSender
    Note over F2,L: followers are already long-polling<br/>Fetch(offset=LEO, epoch=E)
    P->>L: Produce(tp, epoch=E, records)
    L->>L: checks: fenced? lease valid? epoch == E?
    L->>L: append batch → offsets [b..b+n-1] (fsync)<br/>notify long-polls
    L-->>F2: FetchResponse(records, HW)
    L-->>F3: FetchResponse(records, HW)
    F2->>F2: append_replicated (fsync)
    F2->>L: Fetch(offset = new LEO)
    L->>L: follower_leo[2] = new LEO<br/>HW = 2nd highest LEO → advances past b+n-1
    L-->>P: ProduceResponse(base_offset=b)
    P-->>App: RecordMetadata(partition, offset)
    F3->>L: Fetch(offset = new LEO) (HW unchanged, already committed)
```

**Explanation.** The commit needs only the *fastest* follower (2 of 3). The producer waits until the HW passes its batch; this wait *is* acks=majority. Consumers fetching from L in the meantime see offsets only up to the old HW.

### 3.2 Leader failure: detect → fence → elect → propagate

```mermaid
sequenceDiagram
    autonumber
    participant B1 as broker-1 (leader, epoch E)
    participant C as Controller (Raft leader)
    participant R as Raft followers
    participant B2 as broker-2
    participant B3 as broker-3
    participant P as Producer
    B1->>C: heartbeats every 500 ms (lease renewed to +2 s)
    Note over B1: 💥 process killed
    P->>B1: Produce → connection refused
    P->>C: GetMetadata (leader still B1, retry with backoff)
    Note over C: 3 s without heartbeat → broker-1 DEAD
    C->>R: Raft: ReserveEpoch(tp, expected=E) → E+1, status ELECTING
    R-->>C: committed
    par fence live replicas
        C->>B2: FenceReplica(tp, E+1)
        B2->>B2: fenced_epoch=E+1, stop fetching
        B2-->>C: (last_epoch, LEO)=(E, 1500)
    and
        C->>B3: FenceReplica(tp, E+1)
        B3-->>C: (E, 1498)
    end
    C->>C: majority (2 of 3) replied → choose max (last_epoch, LEO) = broker-2
    C->>R: Raft: SetLeader(tp, 2, E+1)
    R-->>C: committed (metadata_version++)
    C->>B2: UpdateLeadership(tp: leader 2, epoch E+1)
    C->>B3: UpdateLeadership(tp: leader 2, epoch E+1)
    B2->>B2: become_leader: append epoch marker at 1500
    B3->>B3: become_follower: reconcile epochs with B2, fetch
    P->>C: GetMetadata → leader 2, epoch E+1
    P->>B2: Produce(epoch=E+1) (retry of same batch)
    B2-->>P: ack once B3 has the marker + batch
```

**Explanation.**
* *Why B2 is safe:* every committed record is on 2 of 3 replicas. With B1 dead, both B2 and B3 had to answer, so whichever holds the most data holds every committed record.
* *Why there are never two leaders:* before the 3 s timeout fired, B1's 2 s lease had already expired. And once fenced, B2 and B3 reject epoch-E fetches, so even a merely partitioned B1 could never advance its HW.

### 3.3 Old leader rejoins: leader-epoch truncation (Phase 2, KIP-101)

```mermaid
sequenceDiagram
    autonumber
    participant B1 as broker-1 (restarted, last epoch E)
    participant C as Controller
    participant B2 as broker-2 (leader E+1)
    B1->>B1: open logs: recover segments (CRC), load hw-checkpoint,<br/>leader-epoch-checkpoint [(…, E@1400)]
    B1->>C: RegisterBroker(1)
    C->>C: Raft: RegisterBroker (incarnation++)<br/>if it led anything still: ReserveEpoch first
    C-->>B1: ok + lease
    B1->>C: GetMetadata
    C-->>B1: tp: leader 2, epoch E+1, ONLINE
    B1->>B1: become_follower → start fetcher (no truncation yet)
    B1->>B2: OffsetForLeaderEpoch(epoch=E, current=E+1)
    B2->>B2: cache [(…, E@1400), (E+1@1510)]<br/>epoch E ends where E+1 starts
    B2-->>B1: (epoch E, end 1510)
    B1->>B1: LEO 1520 → truncate_to(min(1510, 1520)) = 1510<br/>(drops only its 10 uncommitted records)
    loop catch-up
        B1->>B2: Fetch(offset=1510, epoch=E+1)
        B2-->>B1: batches 1510.. (B2's marker + new data)
        B1->>B1: append_replicated (cache gains E+1@1510)
    end
    Note over B1,B2: committed records 1400-1509 were never removed,<br/>even though B1's checkpointed HW (say 1490) was stale
```

**Explanation.**
* Phase 1 (the write-up rule) truncated to the replica's *own* high watermark, 1490 in this example. Records 1490–1509 were committed, but B1 had not yet learned that. If B2 had then crashed before B1 re-fetched them, and the third replica also lacked them, they would have been lost.
* Phase 2 asks the leader where B1's latest epoch E ends on the leader's log and cuts exactly there. One leader writes each epoch, so offsets below that point hold identical records on both replicas.
* If the leader never had epoch E (E was an uncommitted tail of a deposed leader), it answers with the largest epoch it does know, and B1 cuts at the end of that epoch on *its own* log as well.
* The unit test `test_kip101_double_failure_*` replays the exact double failure under both rules: the old rule loses an acknowledged record; the new rule keeps it.

### 3.4 Consumer group join and eager rebalance

```mermaid
sequenceDiagram
    autonumber
    participant C1 as Consumer C1 (gen 1, owns p0-p3)
    participant G as GroupCoordinator (controller)
    participant R as Raft
    participant C2 as Consumer C2 (new)
    C2->>G: JoinGroup(group, member_id="")
    G->>G: add member, state → PreparingRebalance<br/>(wait ≥ 1 s delay)
    C1->>G: GroupHeartbeat(gen 1)
    G-->>C1: REBALANCE_IN_PROGRESS
    C1->>G: CommitOffsets(gen 1) (still allowed)
    G->>R: CommitOffsets → validated in state machine
    C1->>G: JoinGroup(member C1)
    G->>G: all known members joined (and delay elapsed)<br/>RangeAssignor → C1:[p0,p1], C2:[p2,p3]
    G->>R: CompleteRebalance(gen 2, members, assignment)
    R-->>G: committed
    G-->>C1: JoinGroupResponse(gen 2, [p0,p1])
    G-->>C2: JoinGroupResponse(gen 2, [p2,p3])
    C2->>G: FetchOffsets([p2,p3]) → resume from C1's commits
    C1->>G: CommitOffsets(gen 1, p2) later (zombie)
    G->>R: CommitOffsets → ILLEGAL_GENERATION (rejected)
```

### 3.5 Consumer crash and restart

```mermaid
sequenceDiagram
    autonumber
    participant A as Consumer A
    participant G as Coordinator
    participant B as Consumer B
    A->>A: poll → process 1000 records
    A->>G: CommitOffsets({p0: 501, ...})
    A->>A: poll → process 500 more (not committed)
    Note over A: 💥 crash: no LeaveGroup, heartbeats stop
    B->>G: JoinGroup → PreparingRebalance (waits for A)
    Note over G: A's session (3 s in the demo) expires → removed
    G-->>B: gen N+1, all partitions
    B->>G: FetchOffsets → {p0: 501, ...}
    B->>B: positions = committed → re-reads the 500 uncommitted (at-least-once)
```

### 3.6 Controller (Raft leader) failover

```mermaid
sequenceDiagram
    autonumber
    participant C2 as controller-2 (Raft leader)
    participant C1 as controller-1
    participant C3 as controller-3
    participant B as Brokers
    Note over C2: 💥 killed
    B->>C2: heartbeat fails → rotate to next controller
    B->>C1: heartbeat → NOT_CONTROLLER (hint "")
    Note over C1,C3: Raft election timeout 0.4–1.0 s → controller-1 wins term T+1
    C1->>C1: leadership listener → barrier (commit Noop)<br/>state is now fully applied
    C1->>C1: FailureDetector.reset (all brokers alive, fresh 3 s grace)<br/>GroupCoordinator.load_from_state (members get grace)
    C1->>B: UpdateLeadership(all partitions) (push)
    B->>C1: heartbeat OK (lease renewed, before 2 s lease ran out)
```

**Explanation.** Liveness is not replicated; it would cost a Raft write every 500 ms per broker. A new controller therefore *assumes* every registered broker is alive and gives it a full session timeout to prove it. The price is that detecting a broker failure that happens during a controller failover takes up to one extra timeout.

---

## 4. State machines

### 4.1 Partition replica role (broker side)

```mermaid
stateDiagram-v2
    [*] --> Offline : open / recover log
    Offline --> Leader : UpdateLeadership(leader = me, epoch ≥ fenced)
    Offline --> Follower : UpdateLeadership(leader = other)
    Leader --> Offline : FenceReplica(E+1) / status ELECTING
    Follower --> Offline : FenceReplica(E+1)
    Leader --> Follower : new epoch, other leader
    Follower --> Leader : new epoch, leader = me
    Follower --> Follower : new epoch, different leader (epoch reconcile, refetch)
    note right of Leader
      enter: append epoch marker
      serves Produce / Fetch only with a valid lease
      exit: fail pending acks with NOT_LEADER
    end note
    note right of Follower
      enter: start fetcher → reconcile (OffsetForLeaderEpoch, cut divergent tail) → fetch
      exit: cancel fetcher
    end note
```

### 4.2 Partition status (controller side)

```mermaid
stateDiagram-v2
    [*] --> ONLINE : CreateTopic (leader = first replica, epoch 0)
    ONLINE --> ELECTING : ReserveEpoch (leader dead / restarted)
    ELECTING --> ONLINE : SetLeader (majority fenced)
    ELECTING --> OFFLINE : MarkOffline (< majority reachable)
    OFFLINE --> ELECTING : reconcile loop retries (new epoch)
    ELECTING --> ELECTING : controller failover → retry with new epoch
```

### 4.3 Consumer group

```mermaid
stateDiagram-v2
    [*] --> Empty
    Empty --> PreparingRebalance : JoinGroup
    PreparingRebalance --> Stable : all members joined & delay elapsed, or rebalance timeout → CompleteRebalance(gen+1)
    PreparingRebalance --> Empty : no members left (gen+1 with empty assignment)
    Stable --> PreparingRebalance : join / leave / member session expired
```

### 4.4 Broker lifecycle (as seen by the controller)

```mermaid
stateDiagram-v2
    [*] --> Registered : RegisterBroker (Raft)
    Registered --> Alive : heartbeat
    Alive --> Alive : heartbeat (lease +2 s)
    Alive --> Dead : no heartbeat for 3 s → elections for its partitions
    Dead --> Alive : heartbeat or re-register
    Alive --> Alive : re-register (restart) → ReserveEpoch for partitions it led
```

---

## 5. On-disk formats

### 5.1 Record batch (also the wire format of `Fetch.records`)

| Offset | Field | Type | Notes |
|---|---|---|---|
| 0 | base_offset | int64 | offset of the first record |
| 8 | length | int32 | bytes after this field |
| 12 | leader_epoch | int32 | epoch of the leader that appended it |
| 16 | crc | uint32 | CRC32 of bytes [20, end) |
| 20 | attributes | int16 | bit 0 = control batch (epoch marker) |
| 22 | record_count | int32 | control batch: 0 records, occupies 1 offset |
| 26 | timestamp_ms | int64 | append time |
| 34 | records… | | `ts int64 · key_len int32 (-1 = null) · key · value_len int32 · value` |

### 5.2 Files

```
data/
  broker-1/
    orders-0/
      00000000000000000000.log      record batches
      00000000000000000000.index    (relative_offset uint32, position uint32) every 4 KB
      00000000000000016384.log      next segment after 16 MB
      hw-checkpoint                 {"hw": 1490, "leader_epoch": 3, "fenced_epoch": 3}
      leader-epoch-checkpoint       {"entries": [[0, 0], [2, 812], [3, 1400]]}  epoch → start offset
  controller-1/
    raft.journal                    pysyncobj Raft log
    raft.snapshot                   serialized ClusterState
  pids/  logs/                      dev-cluster supervisor
```

---

## 6. API (gRPC, `eventlog/proto/eventlog.proto`)

| Service | RPC | Caller → callee | Purpose |
|---|---|---|---|
| ControllerService | RegisterBroker | broker → controller | join cluster, get a lease |
| | BrokerHeartbeat | broker → controller | liveness + lease renewal + metadata version |
| | GetMetadata | any → controller | brokers (alive), topics, partition leaders and epochs |
| | CreateTopic | admin → controller | place replicas, commit topic |
| | ControllerStatus | any → any controller | Raft role, term, commit index (works without a leader) |
| | JoinGroup / GroupHeartbeat / LeaveGroup | consumer → controller | group membership |
| | CommitOffsets / FetchOffsets | consumer → controller | durable positions |
| | DescribeGroups | admin → controller | inspection |
| BrokerService | Produce | producer → leader | append + wait for commit |
| | Fetch | consumer / follower → leader | read (< HW for consumers, < LEO for followers) |
| | FenceReplica | controller → broker | election step 2 |
| | UpdateLeadership | controller → broker | push leader/epoch changes |
| | OffsetForLeaderEpoch | follower → leader | where does epoch E end on the leader's log? (KIP-101 truncation) |
| | DescribePartitions | admin → broker | per-replica LEO/HW/role (UI) |

### 6.1 Error codes and client reaction

| Code | Raised when | Client reaction |
|---|---|---|
| NOT_CONTROLLER | call reached a non-leader controller | follow `leader_hint` or try next |
| NOT_LEADER | broker is not leader (or fenced) | refresh metadata, retry |
| FENCED_EPOCH | request epoch < replica epoch | refresh metadata, retry |
| UNKNOWN_LEADER_EPOCH | request epoch > replica epoch (replica behind) | back off, retry |
| LEASE_EXPIRED | leader lost its controller lease | refresh metadata, retry |
| REQUEST_TIMED_OUT | batch not committed in time (may still commit) | retry (→ possible duplicate) |
| LEADER_NOT_AVAILABLE | partition ELECTING / OFFLINE | back off, retry |
| OFFSET_OUT_OF_RANGE | fetch beyond LEO | consumer resets; follower truncates |
| REBALANCE_IN_PROGRESS / ILLEGAL_GENERATION / UNKNOWN_MEMBER | group changed | rejoin |
| NOT_PARTITION_OWNER | commit for a partition not owned | rejoin, do not commit |
| TOPIC_ALREADY_EXISTS / INVALID_REQUEST / NOT_ENOUGH_REPLICAS | admin errors | surface to user |

---

## 7. Concurrency model

* Every process runs **one asyncio event loop**. Disk I/O is synchronous inside the loop; it is simple, keeps per-partition appends strictly ordered, and a 16 MB segment write is short. The cost is that a slow `fsync` stalls the whole broker. A Phase 2 improvement is a group-commit thread.
* Per partition, role transitions are serialised by an `asyncio.Lock`. `produce` and `fetch` do not take the lock: they run atomically between `await` points.
* pysyncobj runs Raft on its own thread. `PySyncObjConsensusLog.submit` resolves an asyncio future from that thread with `loop.call_soon_threadsafe`.
* Long-poll wake-ups use `ChangeNotifier`: an `asyncio.Event` replaced on each notify, so a waiter never misses a change that happens between its read and its wait.
