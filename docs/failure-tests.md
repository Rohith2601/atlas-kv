# AtlasKV — Failure Test Scenarios

## Scenario A: Follower Failure

```
Initial State:
  Node 1 = Leader (term 3)
  Node 2 = Follower
  Node 3 = Follower

Action: Kill Node 3

Expected:
  - Cluster continues operating (2/3 majority)
  - PUT/GET/DELETE succeed
  - Leader logs show: "peer node3 unreachable"
  - matchIndex[node3] stops advancing

Action: Restart Node 3

Expected:
  - Node 3 recovers from WAL
  - Node 3 rejoins as follower
  - Leader replicates missed entries to Node 3
  - matchIndex[node3] catches up
```

## Scenario B: Leader Failure

```
Initial State:
  Node 1 = Leader (term 5)
  Node 2 = Follower
  Node 3 = Follower

Action: Kill Node 1

Expected:
  - Node 2 or Node 3 times out (no heartbeat)
  - Timeout triggers election (term 6)
  - One of Node 2/3 becomes leader
  - Client operations resume after failover
  - Failover time < 500ms (election timeout + election)

Action: Restart Node 1

Expected:
  - Node 1 recovers from WAL
  - Node 1 discovers higher term → becomes follower
  - Node 1 catches up with new leader's log
```

## Scenario C: Network Partition (Majority vs Minority)

```
Initial State:
  Node 1 = Leader (term 4)
  Node 2 = Follower
  Node 3 = Follower

Action: Partition [Node 1] from [Node 2, Node 3]

  Partition A (minority): Node 1
  Partition B (majority): Node 2, Node 3

Expected (Partition B — majority side):
  - Node 2 or Node 3 times out → election (term 5)
  - New leader elected
  - PUT/GET/DELETE succeed on majority side

Expected (Partition A — minority side):
  - Node 1 still thinks it's leader (term 4)
  - Node 1 cannot commit writes (no majority)
  - PUT requests timeout (or return error after AppendEntries failures)
  - GET requests fail (ReadIndex cannot get quorum ack)

Action: Heal partition

Expected:
  - Node 1 discovers term 5 → steps down to follower
  - Node 1 truncates any uncommitted suffix in its log
  - Node 1 catches up with new leader
  - Cluster fully operational
```

## Scenario D: Stale Leader with Conflicting Log

```
Initial State:
  Node 1 = Leader (term 3)
  Node 2 = Follower
  Node 3 = Follower
  Log: [1:t1, 2:t1, 3:t2, 4:t3, 5:t3]

Action:
  1. Partition [Node 1] from [Node 2, Node 3]
  2. Client writes to Node 1: entries 6:t3, 7:t3 (cannot commit — no majority)
  3. Node 2 wins election (term 4) on majority side
  4. Client writes to Node 2: entries 6:t4, 7:t4, 8:t4 (committed with majority)
  5. Heal partition

State before heal:
  Node 1 log: [1:t1, 2:t1, 3:t2, 4:t3, 5:t3, 6:t3, 7:t3]  ← uncommitted suffix
  Node 2 log: [1:t1, 2:t1, 3:t2, 4:t3, 5:t3, 6:t4, 7:t4, 8:t4]  ← committed
  Node 3 log: [1:t1, 2:t1, 3:t2, 4:t3, 5:t3, 6:t4, 7:t4, 8:t4]

After heal:
  - Node 1 discovers term 4 → steps down
  - Leader (Node 2) sends AppendEntries to Node 1
  - prevLogIndex=5, prevLogTerm=3 succeeds
  - Node 1's entries 6:t3, 7:t3 are OVERWRITTEN with 6:t4, 7:t4, 8:t4
  - All nodes converge to: [1:t1, 2:t1, 3:t2, 4:t3, 5:t3, 6:t4, 7:t4, 8:t4]
```

## Scenario E: Split Vote

```
Initial State:
  Node 1 = Follower
  Node 2 = Follower
  Node 3 = Follower
  (No current leader — all timed out simultaneously)

Action: Node 1 and Node 2 both start election (term 6)

  Node 1 votes for self, requests votes from Node 2, Node 3
  Node 2 votes for self, requests votes from Node 1, Node 3

Possible outcome:
  Node 3 votes for whichever RequestVote arrives first
  → One candidate gets 2/3 votes → becomes leader
  
  OR: Node 1 gets vote from Node 3, Node 2 doesn't get majority
  → Node 2's election fails
  → Node 1 becomes leader

  OR: Neither gets majority (extremely rare with 3 nodes)
  → Both time out with DIFFERENT randomized timeouts
  → One starts new election (term 7) first → wins
```

## Scenario F: Snapshot and Recovery

```
Initial State:
  Node 1 = Leader, 50,000 log entries
  Node 2 = Follower, up to date
  Node 3 = Down for extended period

Action:
  1. Node 1 creates snapshot at index 40,000
  2. Node 1 truncates log: keeps entries 40,001—50,000
  3. Restart Node 3

Expected:
  - Node 3 recovers from its WAL (far behind)
  - Leader tries AppendEntries but Node 3 is too far behind
  - Leader sends InstallSnapshot (snapshot at 40,000)
  - Node 3 installs snapshot: discards its entire log
  - Node 3 rebuilds KV state from snapshot data
  - Leader sends remaining entries 40,001—50,000
  - Node 3 fully caught up
```

## Scenario G: Rapid Leader Churn

```
Action:
  1. Start 5-node cluster
  2. Kill leader every 2 seconds for 30 seconds
  3. Continuously send PUT/GET requests

Expected:
  - Each kill triggers new election
  - Term number increases rapidly
  - Brief availability gaps during elections
  - All committed writes survive
  - No data corruption
  - Final state is consistent across all surviving nodes
```

## Scenario H: Message Reordering and Duplication

```
Action:
  1. Enable message duplication (10% of RPCs sent twice)
  2. Enable message reordering (random delay 0-100ms)
  3. Run 10,000 PUT operations
  4. Compare final state across all nodes

Expected:
  - Raft handles duplicates (idempotent RPC handling)
  - Log entries applied in order regardless of message arrival order
  - All nodes have identical final state
  - Client deduplication prevents double-application
```

## Benchmark Expectations

| Experiment | Expected Result |
|-----------|----------------|
| Normal 3-node cluster | 5,000–15,000 ops/s |
| Kill one follower | ~Same ops/s (still has majority) |
| Kill leader | 200–500ms failover, then normal ops/s |
| 200ms network delay | ~200ms added to P95 |
| 30% packet loss | 30–50% throughput reduction |
| Snapshot recovery (10K entries) | < 1s |
| Restart and rejoin | < 2s |

These will be actual measured values filled in after benchmarking.
