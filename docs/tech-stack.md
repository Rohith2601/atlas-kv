# AtlasKV — Technology Stack

## Core Stack

| Layer | Technology | Rationale |
|-------|-----------|-----------|
| **Language** | Go 1.22+ | Goroutines for concurrent RPCs, channels for coordination, excellent networking stdlib, race detector for correctness |
| **RPC** | Custom TCP + `encoding/gob` | Zero external dependencies for core. Demonstrates understanding of wire protocols. Easily swappable for gRPC. |
| **Client API** | `net/http` (JSON) | Standard REST interface. No framework needed — Go's stdlib HTTP is production-grade. |
| **Storage** | Custom WAL + file-based snapshots | From-scratch persistence layer. Demonstrates storage engineering. |
| **Serialization** | `encoding/gob` (internal), `encoding/json` (client API) | gob is Go-native, efficient for internal RPCs. JSON for external API compatibility. |
| **Testing** | `testing` + `-race` flag | Go's built-in test framework. Race detector catches data races. |
| **Deployment** | Docker + Docker Compose | One-command cluster deployment. Multi-stage build for minimal images. |

## Why Go Over Other Languages

### Go vs C++
| Aspect | Go | C++ |
|--------|-----|-----|
| Concurrency | Goroutines + channels (trivial) | Threads + mutexes (manual) |
| Networking | Excellent stdlib | Needs Boost.Asio or similar |
| Memory safety | GC (no use-after-free) | Manual management |
| Build time | Seconds | Minutes |
| Deployment | Single static binary | Complex linking |
| Distributed systems ecosystem | Dominant (etcd, CockroachDB, Consul) | Less common for new projects |

### Go vs Node.js
Node.js is single-threaded. A Raft implementation needs true concurrency for:
- Simultaneous RPC handling
- Parallel log replication to multiple followers
- Background election timer
- Concurrent client request handling

Go's goroutine model makes this natural. Node.js would require `worker_threads` and complex IPC.

### Go vs Rust
Rust would work well but adds implementation time. The borrow checker, while valuable, slows development for a portfolio project where the goal is demonstrating distributed systems concepts, not memory safety.

## Dependency Choices

### Zero External Dependencies (Core)

The entire Raft implementation, storage layer, transport, and KV engine use only Go's standard library. This is a deliberate choice:

1. **Demonstrates competence**: No hiding behind libraries
2. **Fully understandable**: Every line of code is ours
3. **Interview-ready**: Can explain any component in detail
4. **No supply-chain risk**: Standard library only

### Standard Library Packages Used

| Package | Used For |
|---------|----------|
| `net` | TCP connections for Raft RPCs |
| `net/http` | Client-facing HTTP API |
| `encoding/gob` | Binary serialization for RPCs |
| `encoding/json` | JSON for HTTP API |
| `encoding/binary` | WAL binary format |
| `hash/crc32` | WAL entry checksums |
| `sync` | Mutexes, WaitGroups, Cond |
| `os` | File I/O for WAL and snapshots |
| `time` | Timers for election timeout, heartbeat |
| `math/rand` | Randomized election timeout |
| `sort` | Finding median matchIndex for commit |
| `log` | Structured logging |
| `flag` | CLI argument parsing |
| `fmt` | String formatting |
| `bytes` | Buffer management |
| `io` | Stream reading/writing |
| `path/filepath` | File path management |
| `strings` | String manipulation |
| `strconv` | String ↔ number conversion |
| `crypto/rand` | Unique request IDs |

### Optional External Tools (Non-Core)

| Tool | Used For | Required? |
|------|----------|-----------|
| Docker | Containerized deployment | No (can run directly) |
| Docker Compose | Multi-node cluster | No |
| Python + matplotlib | Benchmark visualization | No |
| Prometheus | Metrics export | No (stretch goal) |
| Grafana | Metrics dashboard | No (stretch goal) |

## Build & Run Requirements

### Minimum Requirements
- Go 1.22 or later
- Any OS (Linux, macOS, Windows)
- No CGo dependencies

### For Docker Deployment
- Docker Engine 20.10+
- Docker Compose v2

### Build Commands
```bash
# Build everything
go build ./...

# Build server binary
go build -o atlaskv-server ./cmd/server

# Build client binary
go build -o atlaskv-client ./cmd/client

# Run tests
go test ./...

# Run tests with race detector
go test -race ./...

# Run benchmarks
go test -bench=. ./...
```

## File Format Specifications

### WAL Entry Format
```
Offset  Size     Field
0       4        Entry data length (uint32, big-endian)
4       N        Entry data (gob-encoded RaftEntry or Metadata)
4+N     4        CRC32 checksum (IEEE, big-endian)
```

### Snapshot File Format
```
Offset  Size     Field
0       8        Magic number (0x41544C4153_4B56)  "ATLASKV\0"
8       8        Last included index (uint64, big-endian)
16      8        Last included term (uint64, big-endian)
24      4        Config data length (uint32, big-endian)
28      M        Config data (gob-encoded cluster config)
28+M    4        State data length (uint32, big-endian)
32+M    N        State data (gob-encoded KV state)
32+M+N  4        CRC32 checksum (IEEE, big-endian)
```

### Metadata File Format (`raft-meta.json`)

Raft term and vote metadata is stored atomically as JSON using a temporary file
and rename:

```json
{"term": 42, "voted_for": "node2"}
```

## Network Protocol

### Raft RPC (TCP, port 9001-900N)
- Custom binary protocol using `encoding/gob`
- Request format: `[1-byte RPC type][gob-encoded args]`
- Response format: `[gob-encoded reply]`
- RPC types: `0x01` = RequestVote, `0x02` = AppendEntries, `0x03` = InstallSnapshot

### Client API (HTTP, port 8001-800N)
```
PUT    /kv/{key}           Body: {"value": "..."}     → 200 {"value": "..."}
GET    /kv/{key}                                       → 200 {"value": "..."} | 404
DELETE /kv/{key}                                       → 200 {} | 404
GET    /cluster/status                                 → 200 {"state":"leader","term":5,...}
POST   /cluster/add        Body: {"id":"n4","addr":..} → 200 {}
POST   /cluster/remove     Body: {"id":"n4"}           → 200 {}
```

Non-leader nodes return:
```
301 Redirect
Location: http://{leader-http-addr}/kv/{key}
Body: {"error": "not leader", "leader": "http://..."}
```
