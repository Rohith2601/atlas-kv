# AtlasKV — Consistency Model

## Overview

AtlasKV provides **linearizable** consistency for all operations (PUT, GET, DELETE).

Linearizability means: every operation appears to take effect atomically at some point
between its invocation and its response. If operation A completes before operation B
starts, then A's effect is visible to B.

## Write Path (PUT / DELETE)

Writes are linearizable because they go through Raft consensus:

```
Client                 Leader                Follower 1           Follower 2
  │                      │                      │                      │
  │── PUT(k,v) ─────────▶│                      │                      │
  │                      │── append to log       │                      │
  │                      │── WAL write + fsync   │                      │
  │                      │                      │                      │
  │                      │── AppendEntries ─────▶│                      │
  │                      │── AppendEntries ──────────────────────────▶│
  │                      │                      │                      │
  │                      │                      │── WAL write + fsync  │
  │                      │                      │── reply success ────▶│
  │                      │                      │                      │
  │                      │◀─ success ───────────│                      │
  │                      │◀─ success ──────────────────────────────────│
  │                      │                      │                      │
  │                      │ majority replicated → commit                │
  │                      │ apply to state machine                      │
  │                      │                      │                      │
  │◀── OK ──────────────│                      │                      │
```

**Guarantee**: A PUT is only acknowledged after a majority of nodes have durably
stored the log entry. Any future leader is guaranteed to have this entry.

## Read Path (GET)

### Why Naive Reads Are Unsafe

A stale leader (one that has been partitioned but doesn't know it yet) could serve
reads from its local state machine, returning data that doesn't reflect recent writes
committed by the new leader. This violates linearizability.

### ReadIndex Protocol

AtlasKV uses the ReadIndex protocol for linearizable reads:

```
1. Client sends GET(key) to leader
2. Leader saves its current commitIndex as readIndex
3. Leader sends heartbeats to all peers
4. Leader waits for acknowledgment from a majority
   → This confirms the leader is still the active leader
5. Leader waits until its lastApplied >= readIndex
6. Leader reads value from state machine and responds
```

This ensures:
- The leader hasn't been superseded (quorum confirmation)
- All entries up to the read point have been applied
- The read reflects the latest committed state

### Consistency Levels (Future Extension)

| Level | Mechanism | Performance | Staleness |
|-------|-----------|-------------|-----------|
| **Linearizable** (default) | ReadIndex (quorum) | 1 round trip | None |
| Lease-based | Leader lease | Local read | Bounded by lease |
| Serializable | Read from any node | Fastest | Unbounded |

Only linearizable reads are implemented in v1.

## Request Deduplication

The client SDK attaches a `(clientID, requestID)` pair to every request.

```
Client assigns:
  clientID  = unique per client instance (UUID)
  requestID = monotonically increasing counter per client

Server tracks:
  lastApplied[clientID] = highest requestID applied
  lastResponse[clientID] = response for that request

On apply:
  if requestID <= lastApplied[clientID]:
      return cached lastResponse[clientID]  // duplicate
  else:
      apply command
      update lastApplied[clientID] = requestID
      cache lastResponse[clientID] = result
```

This ensures exactly-once semantics even when the client retries due to timeout.

## Failure Modes and Consistency

| Scenario | Behavior | Linearizability |
|----------|----------|-----------------|
| Leader crash after commit | New leader has the entry | ✅ Preserved |
| Leader crash before commit | Entry may be lost, client retries | ✅ Preserved (client sees error) |
| Network partition (majority side) | Continues operating | ✅ Preserved |
| Network partition (minority side) | Cannot commit writes, reads fail | ✅ Preserved (operations fail rather than return stale data) |
| Stale leader | ReadIndex fails (no quorum ack) | ✅ Preserved |
| Duplicate request | Deduplication returns cached result | ✅ Preserved |
