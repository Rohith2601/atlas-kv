# AtlasKV — Architecture

## System Architecture

```
┌─────────────────────────────────────────────────────────┐
│                      Client SDK                         │
│  ┌─────────┐ ┌──────────────┐ ┌───────────────────────┐ │
│  │ Leader  │ │   Retry +    │ │  Request Dedup        │ │
│  │ Tracker │ │  Backoff     │ │  (Client Request ID)  │ │
│  └─────────┘ └──────────────┘ └───────────────────────┘ │
└──────────────────────┬──────────────────────────────────┘
                       │ HTTP (PUT/GET/DELETE)
                       ▼
┌──────────────────────────────────────────────────────────┐
│                    KV API (HTTP)                         │
│  ┌──────────────┐ ┌───────────────┐ ┌────────────────┐  │
│  │ PUT handler  │ │ GET handler   │ │ DELETE handler │  │
│  │ (write path) │ │ (read path)   │ │ (write path)   │  │
│  └──────┬───────┘ └───────┬───────┘ └───────┬────────┘  │
│         │  Propose        │ ReadIndex        │ Propose   │
│         ▼                 ▼                  ▼           │
│  ┌──────────────────────────────────────────────────┐    │
│  │                 Raft Node                        │    │
│  │                                                  │    │
│  │  ┌──────────┐ ┌──────────┐ ┌────────────────┐   │    │
│  │  │ Election │ │ Replicat.│ │   Snapshot      │   │    │
│  │  │ Module   │ │ Module   │ │   Module        │   │    │
│  │  └──────────┘ └──────────┘ └────────────────┘   │    │
│  │                                                  │    │
│  │  ┌──────────────────────────────────────────┐    │    │
│  │  │            Raft Log (in-memory)          │    │    │
│  │  │  [idx:1,t:1] [idx:2,t:1] [idx:3,t:2]... │    │    │
│  │  └──────────────────────────────────────────┘    │    │
│  └──────────────────────┬───────────────────────┘   │    │
│                         │ Apply committed entries    │    │
│                         ▼                            │    │
│  ┌──────────────────────────────────────────────┐    │    │
│  │            KV State Machine                  │    │    │
│  │  map[string]string { "user:101": "Rohith" }  │    │    │
│  └──────────────────────────────────────────────┘    │    │
└──────────────────────────────────────────────────────┘
                       │
            ┌──────────┼──────────┐
            ▼          ▼          ▼
     ┌──────────┐ ┌──────────┐ ┌──────────┐
     │   WAL    │ │ Snapshot │ │ Metadata │
     │  File    │ │   File   │ │  File    │
     └──────────┘ └──────────┘ └──────────┘
            (Persistent Storage)
```

## Component Overview

### 1. Raft Node (`raft/`)

The core consensus engine. Runs an event loop in a dedicated goroutine.

**Goroutine Model:**
```
Main goroutine
    │
    ├── Raft event loop (1 goroutine)
    │   ├── Election timer
    │   ├── Heartbeat timer (leader only)
    │   └── Apply committed entries
    │
    ├── RPC server listener (1 goroutine)
    │   └── Per-connection handler (N goroutines)
    │
    ├── Per-peer replicator (N-1 goroutines, leader only)
    │   └── Sends AppendEntries / InstallSnapshot
    │
    └── HTTP API server (1 goroutine)
        └── Per-request handler (M goroutines)
```

**State Transitions:**
```
                    ┌──────────────┐
         timeout    │              │  discovers higher term
        ┌──────────▶│  Candidate   │──────────────┐
        │           │              │               │
        │           └──────┬───────┘               │
        │                  │                       │
        │          wins    │ election              │
        │                  ▼                       ▼
  ┌─────┴──────┐   ┌──────────────┐        ┌──────────────┐
  │            │   │              │ higher  │              │
  │  Follower  │◀──│   Leader     │──term──▶│  Follower    │
  │            │   │              │         │              │
  └────────────┘   └──────────────┘        └──────────────┘
        ▲                                         │
        │           discovers higher term         │
        └─────────────────────────────────────────┘
```

### 2. Transport Layer (`transport/`)

TCP-based RPC using Go's `encoding/gob` serialization.

**RPC Types:**
| RPC | Direction | Purpose |
|-----|-----------|---------|
| RequestVote | Candidate → All | Request votes during election |
| AppendEntries | Leader → Followers | Replicate log entries / heartbeat |
| InstallSnapshot | Leader → Lagging follower | Send full snapshot |

**Connection Model:**
- Each node maintains a connection pool to every peer
- Connections are lazily established and reused
- Failed connections are retried with backoff
- RPC timeout: 500ms (configurable)

### 3. Storage Layer (`storage/`)

**WAL (Write-Ahead Log):**
```
┌────────────────────────────────────────────────┐
│  Entry 1       Entry 2       Entry 3     ...   │
│ ┌──────────┐ ┌──────────┐ ┌──────────┐        │
│ │ len (4B) │ │ len (4B) │ │ len (4B) │        │
│ │ data     │ │ data     │ │ data     │        │
│ │ crc (4B) │ │ crc (4B) │ │ crc (4B) │        │
│ └──────────┘ └──────────┘ └──────────┘        │
└────────────────────────────────────────────────┘
```

Each WAL entry contains:
- Raft log entry (index, term, command)
- OR metadata (currentTerm, votedFor)

**Snapshot File Format:**
```
┌─────────────────────────────────┐
│ lastIncludedIndex  (8 bytes)    │
│ lastIncludedTerm   (8 bytes)    │
│ configData length  (4 bytes)    │
│ configData         (variable)   │
│ stateData length   (4 bytes)    │
│ stateData          (variable)   │
│ CRC32              (4 bytes)    │
└─────────────────────────────────┘
```

**Recovery Flow:**
```
1. Check for snapshot file
   ├── Found: Load snapshot → restore KV state machine
   │          Set lastApplied = snapshot.lastIncludedIndex
   └── Not found: Start with empty state

2. Open WAL file
   ├── Found: Read all entries after snapshot index
   │          Replay into Raft log
   │          Recover currentTerm, votedFor
   └── Not found: Start with empty log

3. Rejoin cluster as follower
```

### 4. KV State Machine (`kv/`)

A deterministic state machine that applies Raft log entries:

```go
type Command struct {
    Op        string // "PUT", "GET", "DELETE"
    Key       string
    Value     string
    ClientID  string // for deduplication
    RequestID uint64 // for deduplication
}
```

The state machine maintains:
- `data map[string]string` — the actual KV store
- `lastApplied map[string]uint64` — last applied request ID per client (dedup)
- `lastResponse map[string]string` — cached response per client (dedup)

### 5. HTTP API (`kv/api.go`)

```
PUT    /kv/{key}         → Propose PUT to Raft → wait for commit → respond
GET    /kv/{key}         → ReadIndex → wait for quorum ack → respond
DELETE /kv/{key}         → Propose DELETE to Raft → wait for commit → respond
GET    /cluster/status   → Return node state, term, leader, peers
POST   /cluster/add      → Propose AddServer to Raft
POST   /cluster/remove   → Propose RemoveServer to Raft
```

Non-leader nodes return `301 Redirect` to the leader's HTTP address.

### 6. Client SDK (`client/`)

```
Client.Put("key", "value")
    │
    ├── Send to known leader
    │   ├── Success → return
    │   ├── Redirect → update leader, retry
    │   ├── Timeout → try next endpoint
    │   └── Error → try next endpoint
    │
    └── All endpoints failed → return error
```

### 7. Linearizable Read Flow

```
Client                Leader               Follower 1          Follower 2
  │                     │                     │                     │
  │── GET key ─────────▶│                     │                     │
  │                     │                     │                     │
  │                     │── Heartbeat ───────▶│                     │
  │                     │── Heartbeat ────────────────────────────▶│
  │                     │                     │                     │
  │                     │◀─ ACK ─────────────│                     │
  │                     │◀─ ACK ──────────────────────────────────│
  │                     │                     │                     │
  │                     │ (quorum confirmed,                       │
  │                     │  read state machine                      │
  │                     │  at readIndex)                           │
  │                     │                     │                     │
  │◀── value ──────────│                     │                     │
```

## Data Flow: Write Path

```
1. Client sends PUT(key, value) to leader's HTTP API
2. API handler creates Command{Op:"PUT", Key:key, Value:value}
3. Command serialized and proposed to Raft: raft.Propose(commandBytes)
4. Raft appends entry to local log
5. Entry written to WAL (fsync)
6. Leader sends AppendEntries to all followers
7. Each follower:
   a. Checks consistency (prevLogIndex/prevLogTerm match)
   b. Appends entry to its log
   c. Writes to its WAL (fsync)
   d. Responds success
8. Leader counts successes
9. When majority has replicated: commitIndex advances
10. Raft apply loop: for lastApplied < commitIndex, apply entry
11. KV state machine applies PUT → data[key] = value
12. Result sent back to waiting HTTP handler
13. HTTP handler responds 200 OK to client
```

## Concurrency Model

**Mutex Hierarchy** (always acquire in this order to prevent deadlocks):
1. `raft.mu` — protects Raft state (term, votedFor, log, commitIndex, etc.)
2. `storage.mu` — protects WAL writes
3. `kv.mu` — protects KV state machine

**Channel Usage:**
- `applyCh chan ApplyMsg` — Raft → KV state machine (committed entries)
- `proposeCh chan Proposal` — HTTP API → Raft (new client requests)
- `commitNotify map[uint64]chan Result` — Raft → HTTP handler (per-request notification)

**Race Condition Prevention:**
- All Raft state mutations happen under `raft.mu`
- WAL writes are serialized
- KV state machine updates are serialized via `applyCh`
- `go test -race` must pass on all packages
