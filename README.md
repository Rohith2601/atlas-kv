# AtlasKV & Atlas Control

[![Live Demo](https://img.shields.io/badge/Live%20Demo-atlas--control-00f0ff?style=for-the-badge&logo=render&logoColor=white)](https://atlas-control-ctu3.onrender.com)
[![Go Version](https://img.shields.io/badge/Go-1.22+-00ADD8?style=for-the-badge&logo=go&logoColor=white)](https://golang.org)
[![React](https://img.shields.io/badge/React-18-61DAFB?style=for-the-badge&logo=react&logoColor=black)](https://react.dev)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.5-3178C6?style=for-the-badge&logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![License](https://img.shields.io/badge/License-MIT-green?style=for-the-badge)](LICENSE)

> **Live Deployment:** 🌐 **[https://atlas-control-ctu3.onrender.com](https://atlas-control-ctu3.onrender.com)**  
> *A distributed configuration and feature-flag platform built on an etcd-style custom Raft consensus engine in Go, featuring zero simulated state.*

---

## 🎯 Project Overview

**Atlas Control** is a lightweight, distributed configuration management and feature-flag control plane. Unlike dashboards that mock consensus behavior with timers or animations, **Atlas Control runs on top of AtlasKV**, an etcd-style distributed key-value store powered by a custom implementation of the **Raft Consensus Algorithm** in Go.

Every configuration update and feature-flag toggle submitted in the UI:
1. Routes strictly to the elected Raft Leader.
2. Is written to an append-only Write-Ahead Log (WAL) with CRC32 checksums.
3. Is replicated across peers via raw TCP sockets using a custom binary framing protocol.
4. Advances the commit index only upon majority quorum acknowledgment ($\lfloor N/2 \rfloor + 1$).
5. Applies to the deterministic key-value state machine.
6. Emits committed updates across native RFC 6455 WebSockets to dynamically alter the behavior of **AtlasMart**, an embedded e-commerce reference application.

---

## 🏛️ System Architecture

```text
                           ┌──────────────────────────────────────────────────┐
                           │          Client Applications & Browsers           │
                           └───────────────────────┬──────────────────────────┘
                                                   │
                            HTTP REST API / Native RFC 6455 WebSockets
                                                   │
                                                   ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ Atlas Control Plane (Node)                                                                             │
│                                                                                                        │
│   ┌────────────────────────────────────────────────────────────────────────────────────────────────┐   │
│   │ HTTP & WebSocket Gateway (kv/api.go, kv/websocket.go)                                          │   │
│   │   • Embedded React Single-Page Application (go:embed)                                          │   │
│   │   • Endpoints: /api/config, /api/features, /api/cluster, /api/raft/operations, /ws/events      │   │
│   └───────────────────────────────────────────────┬────────────────────────────────────────────────┘   │
│                                                   │                                                    │
│                                                   ▼                                                    │
│   ┌────────────────────────────────────────────────────────────────────────────────────────────────┐   │
│   │ Replicated Key-Value State Machine (kv/state_machine.go)                                       │   │
│   │   • Linearizable Reads (ReadIndex)       • Prefix Watch Subscriptions (SSE & WS)               │   │
│   │   • Dynamic Feature Flag Rollouts        • TTL Automatic Expiration Engine                     │   │
│   └───────────────────────────────────────────────▲────────────────────────────────────────────────┘   │
│                                                   │                                                    │
│                                        Committed Log Entries                                           │
│                                                   │                                                    │
│   ┌───────────────────────────────────────────────┴────────────────────────────────────────────────┐   │
│   │ Raft Consensus Subsystem (raft/node.go, raft/log.go, raft/state.go)                            │   │
│   │   • Randomized Election Timers (300-600ms) • Two-Phase Commit Replication                      │   │
│   │   • Log Compaction & Snapshotting          • Dynamic Cluster Membership                        │   │
│   └───────────────────────┬───────────────────────────────────────────────┬────────────────────────┘   │
│                           │                                               │                            │
│                           ▼                                               ▼                            │
│   ┌──────────────────────────────────────────────┐ ┌──────────────────────────────────────────────┐   │
│   │ Storage Engine (storage/wal.go)              │ │ Transport Layer (transport/server.go)        │   │
│   │   • Append-only binary WAL                   │ │   • Direct raw TCP sockets (port 9001)       │   │
│   │   • CRC32 IEEE payload verification          │ │   • 1-byte opcode headers + Go gob encoding  │   │
│   │   • Atomically synced state.json metadata    │ │   • Chaos network simulation harness         │   │
│   └──────────────────────────────────────────────┘ └──────────────────────────────────────────────┘   │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## ✨ Key Features

### 1. Custom Raft Consensus Core (`raft/`)
- **Leader Election**: Randomized election timeouts eliminate split-vote deadlocks; candidates request votes and transition seamlessly upon majority quorum.
- **Log Replication**: Two-phase commit protocol guaranteeing that no entry is applied until persisted to disk across a quorum.
- **Strict Safety Invariants**: Enforces Election Safety, Leader Append-Only, and Log Matching. Candidates must have logs at least as up-to-date as majority voters.
- **Log Compaction & Snapshots**: Truncates committed WAL entries into compact snapshots (`storage/snapshot.go`), transmitting them to slow or newly joined peers via `InstallSnapshot` RPCs.

### 2. Storage & State Machine (`storage/`, `kv/`)
- **Fault-Tolerant WAL**: Disk entries are serialized with 4-byte CRC32 IEEE checksums. Damaged or partially written records from sudden power losses are detected and safely truncated during startup recovery.
- **Linearizable ReadIndex**: Strong consistency reads are verified by confirming leader authority with majority heartbeats prior to servicing client requests, preventing stale reads during network partitions.
- **TTL Expiration**: Leader coordinates time-to-live keys by proposing consensus-backed delete commands upon deadline expiry, ensuring exact multi-node eviction synchronization.

### 3. Realtime Control Plane & Dashboard (`dashboard/`)
- **Interactive Cluster Topology**: Displays node states (`Leader`, `Follower`, `Candidate`, `DOWN`), commit index, and replication lag.
- **Configuration Management**: Real-time CRUD for hierarchical keys with prefix search and live TTL updates.
- **Feature Flags with Percentage Rollouts**: Dynamic feature toggles propagating instantly across connected clients.
- **Consensus Operation Timeline**: Step-by-step trace showing every proposal's path: Client Request $\rightarrow$ WAL Append $\rightarrow$ Quorum Ack $\rightarrow$ Commit Index Advance $\rightarrow$ State Machine Apply.
- **Audit Ledger**: Chronological, immutable audit trail reconstructed directly from applied Raft log entries.
- **Chaos Playground**: Inject artificial latency, drop rates, node pausing, and network partitions to observe Raft election and recovery live.

### 4. AtlasMart E-Commerce Demonstration (`dashboard/src/components/AtlasMart.tsx`)
- Demonstrates real-world business impact:
  - Toggling `express_payment` enables instant 1-click checkout in the storefront.
  - Setting `payments/maintenance_mode` immediately locks checkout operations with graceful user warnings.
  - Modifying `checkout/free_shipping_threshold` updates shopping cart calculations in real time.

---

## 🚀 Quick Start

### Prerequisites
- **Go 1.22+**
- **Node.js 18+** (only if editing the React frontend)
- **Docker & Docker Compose** (optional)

### Option 1: Run Single Node Locally

```bash
# Clone the repository
git clone https://github.com/Rohith2601/atlas-kv.git
cd atlas-kv

# Build and start node1 (HTTP on 8001, Raft RPC on 9001)
go run ./cmd/server -id node1 -addr localhost:9001 -http localhost:8001 -data ./data/node1
```
Open **`http://localhost:8001`** in your browser to view the Atlas Control dashboard.

Interact via CLI:
```bash
# Set a configuration value
go run ./cmd/client -server http://localhost:8001 put app/theme dark

# Retrieve the value
go run ./cmd/client -server http://localhost:8001 get app/theme
```

---

### Option 2: Run a 3-Node Cluster Locally

Run three distinct processes in separate terminals:

```bash
# Terminal 1: Node 1
go run ./cmd/server -id node1 -addr localhost:9001 -http localhost:8001 -peers node1=localhost:9001,node2=localhost:9002,node3=localhost:9003 -data ./data/node1

# Terminal 2: Node 2
go run ./cmd/server -id node2 -addr localhost:9002 -http localhost:8002 -peers node1=localhost:9001,node2=localhost:9002,node3=localhost:9003 -data ./data/node2

# Terminal 3: Node 3
go run ./cmd/server -id node3 -addr localhost:9003 -http localhost:8003 -peers node1=localhost:9001,node2=localhost:9002,node3=localhost:9003 -data ./data/node3
```
Access the dashboard at `http://localhost:8001`. The nodes will conduct an election, establish a leader, and replicate all mutations across all three data directories.

---

### Option 3: Docker Compose

```bash
docker compose up --build
```
This spawns an isolated bridge network with 3 nodes:
- Node 1: `http://localhost:8001`
- Node 2: `http://localhost:8002`
- Node 3: `http://localhost:8003`

---

## 📡 REST API Reference

All write mutations automatically redirect to the current Raft leader.

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/cluster` | Returns status of all nodes, active leader, and terms |
| `GET` | `/api/config?prefix={prefix}` | Retrieves keys matching an optional prefix |
| `PUT` | `/api/config/{key}` | Proposes a key-value write through Raft |
| `DELETE` | `/api/config/{key}` | Proposes key deletion through Raft |
| `GET` | `/api/features` | Retrieves all registered feature flags |
| `PUT` | `/api/features/{key}` | Creates or updates a feature flag |
| `GET` | `/api/audit` | Retrieves chronological ledger of committed log changes |
| `GET` | `/api/raft/operations` | Retrieves deep operational traces for recent proposals |
| `GET` | `/ws/events` | RFC 6455 WebSocket stream broadcasting committed mutations |
| `GET` | `/metrics` | Prometheus-compatible telemetry metrics |

---

## 🧪 Testing & Verification

```bash
# Run all unit and integration tests
go test ./... -v

# Run with data-race detection
go test -race ./...

# Validate code formatting
go vet ./...
```

---

## 📂 Repository Structure

```text
├── cmd/
│   ├── server/           # Main AtlasKV server binary entrypoint
│   └── client/           # Command-line interface for KV operations
├── raft/                 # Raft consensus engine (election, log, snapshots, terms)
├── storage/              # Disk persistence (CRC32-checksummed WAL, snapshots)
├── transport/            # Raw TCP socket transport with binary framing
├── kv/                   # State machine, HTTP REST APIs, and native WebSocket hub
│   └── ui/               # Embedded React frontend production bundle
├── dashboard/            # React 18 + TypeScript + Vite source code
├── simulator/            # Network partition, drop, and latency chaos harness
└── deploy/               # Container deployment configurations and entrypoint scripts
```

---

## 👤 Author

**Puchakayala Rohith**
- GitHub: [@Rohith2601](https://github.com/Rohith2601)
- Email: `2023mcb1312@iitrpr.ac.in`

---

## 📄 License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
