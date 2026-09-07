# AtlasKV — Requirements Specification

## 1. Overview

AtlasKV is a fault-tolerant, distributed key-value store built from scratch in Go.
It uses the Raft consensus protocol (implemented from first principles) to replicate
state across a cluster of nodes, providing strong consistency (linearizability)
even when nodes crash or the network partitions.

## 2. Functional Requirements

### 2.1 Key-Value Operations

| Operation | Description | Consistency |
|-----------|-------------|-------------|
| `PUT key value` | Store or overwrite a key-value pair | Linearizable |
| `GET key` | Retrieve the value for a key | Linearizable |
| `DELETE key` | Remove a key-value pair | Linearizable |

- Keys and values are arbitrary byte strings (UTF-8 in practice).
- Maximum key size: 1 KB.
- Maximum value size: 1 MB.
- All operations must be linearizable — every read reflects the most recent committed write.

### 2.2 Raft Consensus

The Raft implementation must include ALL of the following:

#### 2.2.1 Leader Election
- Three node states: Follower, Candidate, Leader
- Randomized election timeout (300–500 ms)
- RequestVote RPC with term, candidate ID, last log index/term
- Election restriction: candidate's log must be at least as up-to-date as voter's
- Split vote handling via randomized backoff
- At most one leader per term

#### 2.2.2 Log Replication
- AppendEntries RPC with term, leader ID, prev log index/term, entries, leader commit
- Consistency check: follower rejects if prev log doesn't match
- Leader maintains nextIndex[] and matchIndex[] per follower
- Backtracking on conflict: leader decrements nextIndex, retries
- Commit index advances when a majority has replicated an entry of the current term

#### 2.2.3 Heartbeats
- Leader sends empty AppendEntries as heartbeats
- Heartbeat interval: 50 ms (must be << election timeout)
- Heartbeats reset follower election timers

#### 2.2.4 Term Management
- Monotonically increasing term number
- Any RPC with a higher term → step down to follower
- Persisted to disk (survives crash)

#### 2.2.5 Safety
- Election safety: at most one leader per term
- Leader append-only: leader never overwrites/deletes its log
- Log matching: if two logs contain an entry with the same index and term, all preceding entries are identical
- Leader completeness: a committed entry appears in the log of all future leaders
- State machine safety: if a server has applied an entry at index i, no other server applies a different entry at i

### 2.3 Persistence

#### 2.3.1 Write-Ahead Log (WAL)
- Every Raft log entry is written to a durable, append-only file before being acknowledged
- WAL format: `[4-byte length][serialized entry][4-byte CRC32 checksum]`
- Sync to disk after each write (fsync)
- Support reading entire WAL for recovery

#### 2.3.2 Raft State Persistence
- `currentTerm`, `votedFor`, and the log must survive crashes
- On restart, these are recovered from the WAL + a metadata file

#### 2.3.3 Crash Recovery
```
Node crashes
    ↓
Process restart
    ↓
Load latest snapshot (if any)
    ↓
Replay WAL from snapshot index
    ↓
Recover currentTerm, votedFor, log
    ↓
Rebuild KV state machine
    ↓
Rejoin cluster as follower
```

### 2.4 Snapshots / Log Compaction

- Trigger snapshot when log exceeds a configurable threshold (default: 10,000 entries)
- Snapshot contains:
  - Last included index and term
  - Full KV state machine state (serialized map)
  - Serialized cluster membership configuration
- After snapshot, truncate log entries up to last included index
- InstallSnapshot RPC: leader sends snapshot to lagging followers
- Follower receiving snapshot: discard entire log, install snapshot, continue from there

### 2.5 Membership Changes

- `AddServer(nodeID, address)` — add a node to the cluster
- `RemoveServer(nodeID)` — remove a node from the cluster
- Membership changes are committed as special Raft log entries
- Single-server change model (one change at a time) for safety
- New server catch-up and joint-consensus membership are future work; the current
  single-server-change endpoints are experimental and must not be used for
  production membership changes.
- A removed leader steps down after committing the removal entry

### 2.6 Client SDK

The Go client SDK must provide:
```go
client := client.New(client.Config{
    Endpoints: []string{"localhost:8001", "localhost:8002", "localhost:8003"},
})
client.Put("user:101", "Rohith")
value, err := client.Get("user:101")
client.Delete("user:101")
```

For live configuration updates, the SDK also exposes:

```go
events, errs := client.Watch(ctx, "payments/")
for event := range events {
    // Apply committed PUT, UPDATE, DELETE, or EXPIRE events.
	_ = event
}
_ = errs
```

Client responsibilities:
- Discover the current leader (via redirect responses)
- Retry on timeout (with exponential backoff)
- Deduplicate requests using client-assigned request IDs
- Handle leader changes transparently

### 2.7 Linearizable Reads

- Reads must NOT return stale data
- Implementation: leader confirms it still holds leadership by getting acknowledgment from a quorum (ReadIndex protocol)
- Flow:
  1. Client sends GET to leader
  2. Leader records current commit index as readIndex
  3. Leader sends heartbeat to quorum
  4. On quorum acknowledgment, leader serves read from state machine at readIndex

### 2.8 Failure Simulator

The simulator must support:

| Action | Description |
|--------|-------------|
| Kill node | Stop a node's Raft and RPC processing |
| Restart node | Recover and rejoin from persistent state |
| Delay messages | Add configurable latency to RPCs |
| Drop messages | Discard a percentage of RPCs |
| Partition network | Block traffic between specified node groups |
| Heal partition | Restore full connectivity |
| Duplicate message | Send the same RPC twice |
| Reorder messages | Deliver RPCs out of order via `SetReorderWindow` |

Predefined scenarios:
- **Leader failure**: kill leader → verify new election → verify continued writes
- **Network partition**: split cluster → verify majority continues → verify minority rejects writes → heal → verify convergence
- **Stale leader**: partition leader → elect new leader → heal → verify old leader steps down and adopts new log

### 2.9 Benchmarks

Measure under configurations: 1-node, 3-node, 5-node.

Workloads:
- 90% GET / 10% PUT
- 50% GET / 50% PUT
- 100% PUT

Metrics:
- Throughput (ops/sec)
- P50 latency
- P95 latency
- P99 latency
- Leader failover time
- Snapshot creation time
- Recovery time (restart to first successful operation)
- Replication lag

Scale:
- 1K, 10K, 100K, 1M operations

## 3. Non-Functional Requirements

### 3.1 Concurrency
- Raft event loop runs in a dedicated goroutine
- RPC handlers run in separate goroutines
- Log replication to each follower runs in a separate goroutine
- All shared state protected by mutexes
- Go race detector must pass: `go test -race ./...`

### 3.2 Observability
- Structured logging with node ID, term, role
- `GET /metrics` exposes Prometheus-compatible local-node metrics: Raft term,
  commit index, leader status, key count, request count, in-flight requests,
  and cumulative request duration. Leader-change and per-peer replication-lag
  metrics remain future instrumentation work.

### 3.3 Deployment
- Single binary with CLI flags
- Docker image via multi-stage build
- Docker Compose for 3-node cluster

## 4. Control Plane Extensions

### 4.1 Prefix configuration and watches

- `GET /config?prefix=payments/` returns a leader-verified range of
  configuration values for bootstrap.
- `GET /watch?prefix=payments/` is a Server-Sent Events stream of committed
  PUT, UPDATE, DELETE, and EXPIRE events. Each event carries its Raft log index
  as `revision`.
- Watches are best-effort live streams, not a durable event log. Reconnecting
  clients must re-list their prefix before relying on new events.

### 4.2 Leases / TTL

- A PUT request may include `ttl_seconds` from 1 through 2,592,000 (30 days).
- The leader assigns an absolute deadline before the PUT is replicated.
- On expiry, only the current leader proposes an `EXPIRE` command. Replicas
  delete the key only when that command's deadline still matches the key's
  replicated lease, preventing a stale expiry from deleting a renewed key.

### 4.3 Feature flags

- `GET /flags`, `GET /flags/{key}`, `PUT /flags/{key}`, and
  `DELETE /flags/{key}` are backed by the replicated `flags/` keyspace.
- Flags include `enabled`, `rollout_percentage` (0-100), and an optional
  description.

## 5. Out of Scope (current control-plane MVP)

- Sharding / shard router (stretch goal)
- Multi-datacenter replication
- Authentication / TLS
- Transactions
- Range queries
- Durable/resumable watch history
- Authentication, organizations, and RBAC
- React dashboard and demo microservices
