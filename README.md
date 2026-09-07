# AtlasKV

AtlasKV is a fault-tolerant, Raft-backed distributed key-value store built in Go. It pairs an etcd-style consensus core with a practical configuration and feature-flag control plane: replicated configuration, prefix reads, streaming watches, TTL expiry, and feature-flag CRUD.

It is designed as a portfolio-quality systems project: the code exposes the important distributed-systems mechanics instead of hiding them behind a managed database.

## Atlas Control and AtlasMart

Each AtlasKV node serves **Atlas Control** at its HTTP address (for example, `http://localhost:8001/`). It is a dependency-free operations dashboard backed by the node's real REST, watch, and Raft-status APIs. It shows live cluster observations, configuration, feature flags, an audit projection of committed state-machine changes, and a Raft operation timeline.

The dashboard also includes **AtlasMart**, a small storefront demonstration. Checkout mode, payment maintenance, payment timeout, free-shipping threshold, recommendations, and Express Payment are read from AtlasKV. Changes propagate via the existing SSE watch stream; the UI does not poll configuration to imitate live updates.

The dashboard does not simulate consensus. A configuration write is sent to the AtlasKV leader, appended and replicated by the Raft engine, acknowledged only after commit, applied to the state machine, and then emitted through the watch API. The timeline describes this committed result and its real term/index.

## What it does

- Elects a leader and replicates writes with Raft.
- Persists log entries to a write-ahead log (WAL) and restores state after restart.
- Compacts committed state into snapshots and installs snapshots on lagging followers.
- Supports linearizable `ReadIndex` reads.
- Provides a JSON-over-HTTP control plane for configuration and feature flags.
- Streams best-effort, prefix-filtered change notifications with Server-Sent Events (SSE).
- Expires TTL-backed keys through leader-proposed replicated delete commands.
- Includes a Go client, CLI, Docker Compose cluster, benchmark harness, and a fault simulator.

## Architecture

```text
 CLI / Go client / HTTP clients
              |
              v
        HTTP control plane
   config, flags, watches, metrics
              |
              v
      replicated KV state machine
              |
              v
      Raft consensus subsystem
 election | log replication | ReadIndex
 snapshots | membership metadata | recovery
              |
              v
      WAL / snapshot persistence
              |
              v
        TCP transport between nodes
```

## Quick start

### Prerequisites

- Go 1.22 or newer
- Docker Desktop (optional, for the three-node Compose cluster)

From the repository root:

```powershell
go test ./...
go vet ./...
go build ./...
```

> On Windows, `go test -race ./...` also needs a working 64-bit C compiler (for example, a 64-bit MinGW-w64 toolchain).

### Run one node

```powershell
go run ./cmd/server -id node1 -addr localhost:9001 -http localhost:8001 -data ./data/node1
```

In a second terminal:

```powershell
go run ./cmd/client -server http://localhost:8001 put app/theme dark
go run ./cmd/client -server http://localhost:8001 get app/theme
go run ./cmd/client -server http://localhost:8001 delete app/theme
```

The single node elects itself leader and can accept writes.

### Run a three-node cluster locally

Open three terminals in the repository root and run:

```powershell
go run ./cmd/server -id node1 -addr localhost:9001 -http localhost:8001 -peers node2=localhost:9002,node3=localhost:9003 -data ./data/node1
```

```powershell
go run ./cmd/server -id node2 -addr localhost:9002 -http localhost:8002 -peers node1=localhost:9001,node3=localhost:9003 -data ./data/node2
```

```powershell
go run ./cmd/server -id node3 -addr localhost:9003 -http localhost:8003 -peers node1=localhost:9001,node2=localhost:9002 -data ./data/node3
```

Send a request to the elected leader. Followers return a leader redirect; the bundled Go client follows it automatically.

### Run with Docker Compose

```powershell
docker compose up --build
```

The HTTP endpoints are exposed at `localhost:8001`, `localhost:8002`, and `localhost:8003`. Stop the cluster with `Ctrl+C`; use `docker compose down -v` only when you intentionally want to remove the persisted Docker volumes.

Open `http://localhost:8001/` after a leader is elected. If node1 is a follower, open the leader's address shown by the cluster page (`8002` or `8003`).

### Atlas Control demo walkthrough

1. Run `docker compose up --build` and open the elected leader's dashboard.
2. In **Configuration**, write `checkout/new_ui = true`, `payments/maintenance_mode = false`, `payments/payment_timeout = 2`, and `checkout/free_shipping_threshold = 75`.
3. In **Feature flags**, create `express_payment` with `enabled = true` and `recommendations` with `enabled = true`.
4. Open **AtlasMart** in the sidebar. Express Payment and recommendations appear without a page refresh as the SSE watch observes committed changes.
5. Open **Raft operations** and **Audit log** to inspect the term and committed log index for each state-machine update.

For failure testing, use the deterministic development harness in `simulator/`. It can kill/restart simulated nodes and inject partitions, delay, drops, duplication, and reordering against the real AtlasKV Raft implementation. The dashboard intentionally does not expose host/Docker process-kill buttons: an application container has no safe, portable authority to terminate sibling containers, and pretending otherwise would be a fake failure control.

## HTTP API

All mutation requests must reach the leader. A follower responds with a redirect to the known leader.

### Key-value configuration

```powershell
# Write a value
curl.exe -X PUT http://localhost:8001/config/app/theme -H "Content-Type: application/json" -d '{"value":"dark"}'

# Write a value that expires after 60 seconds
curl.exe -X PUT http://localhost:8001/config/session/banner -H "Content-Type: application/json" -d '{"value":"welcome","ttl_seconds":60}'

# Read one key
curl.exe http://localhost:8001/config/app/theme

# Read all keys with a prefix
curl.exe "http://localhost:8001/config?prefix=app/"

# Delete a key
curl.exe -X DELETE http://localhost:8001/config/app/theme
```

### Watches

Watch prefix-filtered changes as an SSE stream:

```powershell
curl.exe -N "http://localhost:8001/watch?prefix=app/"
```

Each event contains a JSON change record. Watches are live, best-effort subscriptions: they do not replay historical events, and clients should reconnect if the connection closes.

### Feature flags

Feature flags are stored in the replicated state machine under the `flags/` namespace.

```powershell
# Create or update a flag
curl.exe -X PUT http://localhost:8001/flags/new-checkout -H "Content-Type: application/json" -d '{"enabled":true,"description":"Roll out the new checkout flow"}'

# Fetch a flag
curl.exe http://localhost:8001/flags/new-checkout

# List all flags
curl.exe http://localhost:8001/flags

# Remove a flag
curl.exe -X DELETE http://localhost:8001/flags/new-checkout
```

### Metrics

```powershell
curl.exe http://localhost:8001/metrics
```

The endpoint exports Prometheus-compatible plaintext counters and gauges for local observability.

### Product APIs

The original REST endpoints remain available. Atlas Control additionally uses the following aliases:

- `GET /api/cluster` — aggregate, independently fetched status for configured nodes; unreachable nodes are reported as `DOWN`.
- `GET|PUT|DELETE /api/config/{key}` and `GET /api/config?prefix=` — configuration backed by AtlasKV.
- `GET|PUT|DELETE /api/features/{name}` and `GET /api/features` — replicated feature flags.
- `GET /api/audit` — bounded local audit projection sourced from committed watch events.
- `GET /api/watch?prefix=` — SSE stream of committed changes.

`/api/audit` is intentionally not a durable source of truth. The replicated KV/WAL/snapshot path is the source of truth; audit records are rebuilt for the lifetime of the running node.

## Go client

```go
client := client.New("http://localhost:8001")

if err := client.Put(ctx, "app/theme", "dark"); err != nil {
    log.Fatal(err)
}

value, err := client.Get(ctx, "app/theme")
if err != nil {
    log.Fatal(err)
}
fmt.Println(value)

events, err := client.Watch(ctx, "app/")
if err != nil {
    log.Fatal(err)
}
for event := range events {
    fmt.Printf("%s %s\n", event.Type, event.Key)
}
```

The watch client reconnects when a stream drops. See `client/` for the complete API and tests.

## Repository layout

```text
cmd/server/       AtlasKV node executable
cmd/client/       command-line client
raft/             leader election, replication, ReadIndex, snapshots
kv/               replicated state machine and HTTP control plane
storage/          WAL and snapshot persistence
transport/        TCP RPC transport
client/           redirect-aware Go client and SSE watches
simulator/        deterministic failure-injection transport harness
benchmark/        benchmark helpers
docs/             design requirements and implementation log
```

## Verification and development

```powershell
# Unit and integration tests
go test ./...

# Static checks
go vet ./...

# Format all Go source files
gofmt -w .

# Optional race-detector run (requires a supported C toolchain on Windows)
go test -race ./...
```

The test suite covers leader election, replication, persistence/recovery, snapshots, linearizable reads, configuration APIs, watches, TTL behavior, client redirects, and fault-injection scenarios.

## Design notes and current scope

AtlasKV deliberately keeps the wire protocol and storage format approachable for study. It is suitable for local development, demonstrations, and learning. Before deploying it as production infrastructure, add TLS and authentication, durable watch replay, production-grade membership changes using Raft joint consensus, stronger operational telemetry, and comprehensive chaos/load testing.

The membership configuration path is experimental; it persists membership metadata but does not yet implement joint-consensus reconfiguration. Watches are intentionally best-effort and carry no replay cursor.

For implementation detail, see [requirements](docs/requirements.md) and the [implementation log](docs/implementation-log.md).

## Resume-ready summary

Built a distributed configuration and feature-flag platform in Go using Raft consensus, WAL-backed recovery, snapshots, linearizable reads, SSE watches, TTL expiration, and a Dockerized three-node deployment.

## License

MIT
