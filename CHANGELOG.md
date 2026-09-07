# AtlasKV — Changelog

> **Every code change, feature addition, bug fix, and refactor is recorded here.**
> Before making any code change, check this file for context.
> After every change, add an entry below with: date, files changed, what changed, and why.

---

## Format

```
## [YYYY-MM-DD] — Short Title

### What Changed
- File: `path/to/file.go`
  - Description of change

### Why
Brief rationale.

### Testing
How it was verified.
```

---

## [2026-08-23] — Project Initialization

### What Changed
- File: `go.mod` — Go module initialized (`github.com/rohith/atlas-kv`)
- File: `README.md` — Project overview, architecture, quick start guide
- File: `CHANGELOG.md` — This changelog file created
- File: `docs/requirements.md` — Full requirements specification
- File: `docs/architecture.md` — Architecture deep-dive
- File: `docs/tech-stack.md` — Technology choices and rationale
- File: `docs/consistency.md` — Consistency model documentation
- File: `docs/failure-tests.md` — Failure test scenarios

### Why
Initial project scaffold. All documentation written first so that any contributor
can understand the project scope, design decisions, and implementation plan
before reading any code.

---

## [2026-08-23] — Raft Core Implementation

### What Changed
- File: `raft/state.go` — All Raft types, enums, log entry structures
- File: `raft/raft.go` — Core RaftNode struct, event loop, initialization, apply logic
- File: `raft/election.go` — Leader election: RequestVote RPC, candidacy, vote counting
- File: `raft/replication.go` — Log replication: AppendEntries RPC, nextIndex/matchIndex tracking
- File: `raft/snapshot.go` — Snapshot creation, InstallSnapshot RPC, log truncation
- File: `raft/membership.go` — AddServer/RemoveServer via Raft configuration entries

### Why
The Raft consensus module is the foundation. All distributed KV operations depend on it.
Implements the full Raft protocol per the extended Raft paper (Ongaro & Ousterhout 2014):
leader election with randomized timeouts, log replication with consistency checks,
commit index advancement, and safety guarantees.

### Testing
- `go build ./raft/...` — compiles cleanly
- `go vet ./raft/...` — no issues
- Race detector: `go test -race ./raft/...`

---

## [2026-08-23] — Transport Layer

### What Changed
- File: `transport/rpc.go` — RPC message types, encoding, RPC client for outbound calls
- File: `transport/server.go` — TCP RPC server, connection handling, request dispatch

### Why
Raft nodes communicate via RPCs. The transport layer provides a clean abstraction
over TCP connections. Uses Go's `encoding/gob` for serialization — zero external
dependencies. The transport interface is designed so it can be swapped for gRPC later.

---

## [2026-08-23] — Storage Layer (WAL + Snapshots + Recovery)

### What Changed
- File: `storage/wal.go` — Append-only write-ahead log with CRC32 checksums
- File: `storage/snapshot.go` — Snapshot file management (save/load/list/cleanup)
- File: `storage/recovery.go` — Recovery orchestrator: load snapshot → replay WAL → rebuild state

### Why
Without persistence, a crashed node loses all state. The WAL ensures every Raft log
entry is durable before being acknowledged. The snapshot system prevents unbounded
log growth. Recovery allows a node to rejoin the cluster after a crash.

WAL format: `[4-byte length][entry bytes][4-byte CRC32]` — simple, verifiable, fast.

---

## [2026-08-23] — KV State Machine + HTTP API

### What Changed
- File: `kv/state_machine.go` — In-memory KV store that consumes applied Raft log entries
- File: `kv/api.go` — HTTP API: PUT/GET/DELETE with leader forwarding, linearizable reads

### Why
The KV state machine is the "application" on top of Raft. It applies committed log
entries to an in-memory map. The HTTP API makes the system usable as an actual database.
Leader forwarding ensures clients don't need to know which node is the leader.

---

## [2026-08-23] — Client SDK

### What Changed
- File: `client/client.go` — Go client SDK with leader discovery, retry, duplicate detection

### Why
A client SDK turns a protocol implementation into a usable database.
Handles: leader redirect, automatic retry on timeout, request deduplication
via client-assigned request IDs.

---

## [2026-08-23] — Failure Simulator

### What Changed
- File: `simulator/partition.go` — Network partition simulation (block/allow traffic between nodes)
- File: `simulator/failure.go` — Node kill/restart simulation
- File: `simulator/latency.go` — Latency injection, packet loss, message reordering

### Why
A Raft implementation without fault injection testing is incomplete.
The simulator enables automated verification of correctness under:
- Leader failure → new election → continued operation
- Network partition → majority side continues, minority cannot commit
- Stale leader returns → conflicting log suffix removed
- Message delays/drops → protocol still makes progress

---

## [2026-08-23] — Benchmark Harness

### What Changed
- File: `benchmark/workload.go` — Workload generators (read-heavy, write-heavy, mixed)
- File: `benchmark/benchmark.go` — Benchmark runner with latency histograms, throughput measurement

### Why
"High performance" without numbers is meaningless. The benchmark harness measures:
throughput (ops/sec), P50/P95/P99 latency, leader failover time, snapshot time,
and recovery time. Produces results that can be plotted for the README.

---

## [2026-08-23] — Server + Client Entry Points

### What Changed
- File: `cmd/server/main.go` — Server main: flag parsing, node startup, graceful shutdown
- File: `cmd/client/main.go` — CLI client: put/get/delete commands, simulate commands

### Why
Entry points that wire everything together. The server creates a Raft node, storage,
transport, KV state machine, and HTTP API. The client provides a user-friendly CLI.

---

## [2026-08-23] — Docker + Deployment

### What Changed
- File: `Dockerfile` — Multi-stage build for minimal container image
- File: `docker-compose.yml` — 3-node cluster definition with persistent volumes

### Why
Docker Compose enables one-command cluster deployment for testing and demonstration.

---

## How to Add Future Entries

When you make ANY change to the codebase:

1. Open this file
2. Add a new entry at the bottom with today's date
3. List every file you changed and what you changed
4. Explain WHY you made the change
5. Note how you tested it

This prevents wasted tokens re-investigating what was already done.
