# Implementation Log

## 2026-08-24 — Configuration-control-plane MVP

### What changed

| Area | Affected paths | Behaviour now guaranteed |
|---|---|---|
| Watches | `kv/watch.go`, `kv/state_machine.go`, `kv/api.go` | `GET /watch?prefix=` streams PUT, UPDATE, DELETE, and EXPIRE changes only after their corresponding Raft entry has committed and been applied. The event revision is the log index. |
| Leases | `kv/state_machine.go`, `kv/api.go`, `client/client.go` | `ttl_seconds` PUTs are assigned an absolute deadline by the leader. Only a leader can propose the later EXPIRE command, and a stale deadline cannot delete a renewed key. Lease metadata survives snapshots. |
| Configuration API | `kv/api.go` | `GET /config?prefix=` performs ReadIndex and returns the current matching key/value set. |
| Feature flags | `kv/api.go` | Flags have leader-verified CRUD endpoints and are stored in the normal replicated `flags/` keyspace, so they are durable and watchable. |
| Tests and build | `kv/kv_test.go`, `simulator/failure.go` | Watch mutation and lease-deadline tests cover the state-machine behavior. A pre-existing unused simulator import was removed so all packages compile. |

### Verification

```bash
go test ./...
go test -race ./...
```

`go test ./...` passed in this workspace on Go 1.27.0. The race-detector run
is blocked by the installed C toolchain (`cc1.exe` cannot compile 64-bit mode),
not by a Go or AtlasKV test failure.

## 2026-09-07 — Watch-client lifecycle hardening

| Area | Affected paths | Behaviour now guaranteed |
|---|---|---|
| Watch lifecycle | `kv/watch.go`, `kv/state_machine.go`, `kv/api.go` | Cancelling, stopping, or overflowing a watch closes its stream. The SSE handler disconnects when its node loses leadership, preventing a stale leader from continuing to emit live changes. |
| Client SDK | `client/watch.go` | `Client.Watch(ctx, prefix)` decodes AtlasKV SSE events and reconnects across stream closures, redirects, and transient network failures. |
| Tests | `kv/kv_test.go`, `client/watch_test.go` | Tests prove cancelled watch streams close and that the SDK decodes a real SSE payload. |
| Documentation | `README.md`, `docs/requirements.md` | The README now accurately identifies the simulator as a test harness and documents SDK watch usage. |

## 2026-09-07 — Built-in metrics endpoint

| Area | Affected paths | Behaviour now guaranteed |
|---|---|---|
| Observability | `kv/api.go` | `GET /metrics` emits Prometheus-compatible request, latency, Raft-term, commit-index, leader, and key-count metrics without adding dependencies. |
| Documentation | `README.md`, `docs/requirements.md` | The scrape endpoint and currently available metric coverage are documented accurately. |

### Current limitation

SSE watches are intentionally live and best-effort. They do not retain history
or provide a resume token, so a reconnecting consumer must issue a prefix range
request before it resumes its subscription. The feature-flag API is a backend
control-plane slice; React UI, authentication/RBAC, and demo services remain
separate work.

This file is the source of truth for source-code changes. Append an entry here
whenever a `.go`, deployment, or Markdown file changes. Each entry must state
the user-visible behavior, affected paths, verification, and any remaining
limitation so the project can be understood without re-reading the full codebase.

## 2026-08-24 — Raft durability and correctness pass

### What changed

| Area | Affected paths | Behaviour now guaranteed |
|---|---|---|
| TCP transport | `transport/rpc.go` | Every Raft RPC uses its own TCP connection. Concurrent heartbeats, replication, and ReadIndex probes cannot interleave gob frames on a shared connection. |
| State-machine acknowledgement | `raft/raft.go`, `raft/state.go`, `kv/state_machine.go` | A proposal succeeds only after the state machine has processed the committed entry. ReadIndex cannot see an entry as applied before it is visible in the KV map. |
| Single-node clusters | `raft/raft.go`, `raft/raft_test.go` | A one-node leader commits its no-op and client proposals immediately because it is its own quorum. |
| Configuration entries | `raft/state.go`, `kv/state_machine.go` | Configuration log entries are identified separately from normal KV commands and call `ApplyConfigChange` after commitment. |
| Conflict recovery | `raft/raft.go` | A follower rewrites its WAL before replacing a conflicting suffix, so a restart cannot restore overwritten log entries. |
| Snapshots | `raft/raft.go` | Snapshots persist and restore cluster membership as well as KV state. Snapshot installation only retains a suffix when its boundary index *and* term match. |
| Timers and shutdown | `raft/raft.go` | Timer resets drain stale ticks; stopping a Raft node is idempotent; receiving an RPC before `Start` cannot dereference a nil timer. |
| Client requests | `client/client.go`, `kv/api.go` | PUT and DELETE both carry client request IDs. Keys are URL-escaped; PUT bodies are bounded before reading; the HTTP API enforces the documented 1 KB key / 1 MB value limits. |
| Failure simulator | `simulator/failure.go`, `simulator/latency.go` | Duplicate RPC injection is active; `SetReorderWindow` adds randomized delivery delay to exercise out-of-order arrivals. Node lifecycle access is synchronized and stores close before an in-process restart. |

### How the write path works

```text
HTTP PUT or DELETE
  -> leader Propose
  -> WAL fsync
  -> majority AppendEntries acknowledgement
  -> commit index advances
  -> state machine applies the command
  -> Raft MarkApplied acknowledgement
  -> HTTP 200 response
```

The final acknowledgement is intentionally after `MarkApplied`; this is the
point at which a subsequent linearizable GET is guaranteed to observe the
write.

### Client SDK example

```go
c := client.New(client.Config{
    Endpoints: []string{"localhost:8001", "localhost:8002", "localhost:8003"},
})
if err := c.Put("payments/fraud_check_enabled", "false"); err != nil {
    // Retry exhaustion, unavailable quorum, or an invalid request.
}
value, err := c.Get("payments/fraud_check_enabled")
```

### Verification added

- `raft/TestSingleNodeClusterCommitsProposal` verifies that a one-node cluster elects a leader, commits a proposal, and updates its state machine.
- `raft/TestCommittedConfigEntryUpdatesMembership` verifies that a committed configuration entry reaches the membership state rather than being decoded as a KV command.
- `transport/TestTCPTransportSupportsConcurrentRPCs` issues 64 concurrent AppendEntries RPCs to prove the transport does not corrupt the wire stream.

Run locally after installing Go 1.22 or later:

```bash
go test ./...
go test -race ./...
```

Verification status for this workspace: `go test ./...` and `go vet ./...`
passed on Go 1.27.0 on 2026-09-07. The race detector remains blocked by the
Windows C compiler configuration, as recorded in the newer entry above.

### Current v1 boundary

AtlasKV now includes the backend slice of the Atlas Control Plane: prefix
configuration reads, best-effort watches, replicated leases, and feature-flag
CRUD. A React dashboard, authentication/RBAC, durable watch history, and demo
microservices are not present and must not be presented as implemented.

Membership changes are replicated and applied, but production-safe joint
consensus and a learner catch-up phase are not implemented. Treat add/remove
membership endpoints as experimental until those mechanisms are added.

### Documentation maintenance rule

For every future change:

1. Update the relevant design or API Markdown file.
2. Add a dated entry to this log with affected files and user-visible effect.
3. Add or update a test when the behavior is executable.
4. Record the exact verification command and whether it passed.
