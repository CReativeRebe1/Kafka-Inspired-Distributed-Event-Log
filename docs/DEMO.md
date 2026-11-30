# Live demo runbook (about 15 minutes)

Two ways to present: the **terminal** (scripted, deterministic) and the **web console** (visual). A good flow is to run the terminal script for the three required demos, then switch to the console for a visual failover.

## 0. Before the session (5 min, once)

```powershell
cd Kafka-Inspired-Distributed-Event-Log
.venv\Scripts\activate
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -NoPause   # rehearsal: must end with "Demo complete."
cd web; npm run build; cd ..                                            # the gateway serves web/dist
```

Close other heavy apps, because all 7 processes share one CPU. Keep `docs/report/figures/*.png` open in a second window for questions about throughput and recovery.

## 1. Terminal demo: `scripts\demo.ps1` (pauses before each step)

| Step | What happens | Talking point | Expected output |
|---|---|---|---|
| 1 | `dev up --clean` | 6 separate OS processes; Raft elects a controller | `cluster ready: controller leader N, brokers [1, 2, 3]` |
| 2 | `topic create orders` | leaders spread round-robin; RF 3 | `created topic orders (4 partitions, RF=3)` |
| 3 | `produce --count 2000` | ack = stored on 2 of 3; murmur2 key routing | `2000/2000 committed` |
| 4 | `cluster status` | **HW** vs **LEO**; one marker record per epoch (LEO = 1 + records) | every replica `LEO == HW` |
| 5 | `demo leader-failure` | detect (3 s) → reserve epoch → fence → pick max (epoch, LEO) → commit | 4 × PASS, `recovery_time_ms ≈ 3000–3700`, a few duplicates |
| 6 | `demo consumer-restart` | commit after processing = at-least-once | B resumes at A's committed offsets; 500 re-delivered = 500 uncommitted |
| 7 | `demo rebalance` | generations are Raft entries; zombie commit fenced | 6 × PASS incl. `ILLEGAL_GENERATION` |
| 7b | `demo double-failure` *(Phase 2)* | follower restarts, leader dies right after; leader-epoch truncation keeps committed data | 4 × PASS |
| 8 | kill the Raft leader, produce 500 | controller failover < 1 s; leases (2 s) survive it | `500/500 committed` |

## 2. Visual demo: web console

```powershell
eventlog dev up --clean
uvicorn gateway.app:app --port 8000        # then open http://localhost:8000
```

1. **Produce tab:** create `orders`, start the load generator at 300/s.
2. **Consumers tab:** add two consumers to group `billing`, and point out the 2 + 2 partition split and committed offsets climbing.
3. **Cluster tab** (bookmark `http://localhost:8000/#cluster`): show the replica bars. Green is committed (below the HW); striped is uncommitted.
4. **Chaos tab:** *Kill partition leader* for `orders-0`. Switch back to Cluster:
   - the broker card turns red (**declared dead**, **lease expired**) after about 3 s
   - `orders-0` shows a new leader and **epoch +1**
   - the throughput chart dips to 0 for the recovery window, then recovers
   - the timeline lists every epoch bump
   - load generator: **failed 0**, because the producer retried through the election
5. **Consumers tab:** **Crash** one consumer. After about 6 s the survivor owns all 4 partitions (a new generation).
6. **Scenarios tab:** run any demo for a verifier report with ✔ checks.
7. **Chaos tab:** *Start* the killed broker, and watch it rejoin as a follower and catch up (bars refill).

Screenshots of each step: `docs/report/screenshots/`.

## 3. Likely questions and short answers

| Question | Answer |
|---|---|
| Why can't two brokers lead at once? | Epochs are reserved in Raft before anyone is contacted. Followers fenced at E+1 reject E. The old leader's 2 s lease ends before the 3 s detection timeout. |
| Why is no acknowledged record lost? | An ack needs 2 of 3 copies. The election needs replies from 2 of 3 replicas. Any two majorities intersect, and we pick the most up-to-date respondent. |
| Why duplicates? | A lost ack (leader died after the commit) makes the producer retry, so it is at-least-once. The verifier counts them; an idempotent producer is Phase 2. |
| Why is recovery ~3.4 s? | 3 s of it is the failure-detection timeout, a deliberate trade-off against false failovers. The election itself takes 0.2–0.5 s. |
| Why doesn't throughput scale with partitions? | RF 3 on 3 brokers means every broker writes every record, and everything shares one CPU. Scaling needs brokers > RF or more machines (see the two-laptop section in the README). |
| What about a double failure (follower restarts, then the leader dies)? | The write-up rule (truncate to the local HW) can lose committed data there. We implemented Kafka's fix (KIP-101, leader-epoch truncation): the follower asks the leader where its last epoch ends and cuts only there. `eventlog demo double-failure` shows it live, and a unit test reproduces the loss under the old rule. |
