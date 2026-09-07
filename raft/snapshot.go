package raft

// ---------------------------------------------------------------------------
// Snapshot Module
// ---------------------------------------------------------------------------
//
// Snapshots compact the Raft log to prevent unbounded growth.
//
// Flow:
//   1. State machine detects log has grown past threshold
//   2. State machine serializes its current state
//   3. Calls RaftNode.CreateSnapshot(lastAppliedIndex, stateData)
//   4. Raft truncates all log entries up to lastAppliedIndex
//   5. Snapshot saved to durable storage
//
// For lagging followers (whose nextIndex points to a compacted entry):
//   1. Leader loads latest snapshot from storage
//   2. Leader sends InstallSnapshot RPC to the follower
//   3. Follower discards its entire log
//   4. Follower installs the snapshot (replaces its state machine state)
//   5. Follower continues receiving AppendEntries from the snapshot point
//
// Note: CreateSnapshot() and HandleInstallSnapshot() are implemented in raft.go.
// This file contains snapshot-related helpers and the snapshot trigger logic.

// SnapshotMeta contains metadata about a snapshot, used for reporting.
type SnapshotMeta struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Size              int // Size of snapshot data in bytes
}

// SnapshotInfo returns metadata about the current snapshot state.
func (rn *RaftNode) SnapshotInfo() SnapshotMeta {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return SnapshotMeta{
		LastIncludedIndex: rn.lastSnapshotIndex,
		LastIncludedTerm:  rn.lastSnapshotTerm,
	}
}

// LogSize returns the number of entries in the in-memory log.
// This can be used by the state machine to decide when to snapshot.
func (rn *RaftNode) LogSize() int {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return len(rn.log)
}

// CompactLog discards log entries that are covered by a snapshot.
// This is called after a snapshot has been successfully saved.
// MUST be called with rn.mu held.
func (rn *RaftNode) compactLog(lastIncludedIndex, lastIncludedTerm uint64) {
	// Find the position in the log slice
	sliceIdx := int(lastIncludedIndex - rn.lastSnapshotIndex)

	if sliceIdx <= 0 {
		return // Already compacted past this point
	}

	if sliceIdx >= len(rn.log) {
		// Entire log is covered by the snapshot
		rn.log = nil
	} else {
		// Keep entries after the snapshot
		remaining := make([]LogEntry, len(rn.log)-sliceIdx)
		copy(remaining, rn.log[sliceIdx:])
		rn.log = remaining
	}

	rn.lastSnapshotIndex = lastIncludedIndex
	rn.lastSnapshotTerm = lastIncludedTerm

	rn.logger.Infof("log compacted | snapshotIdx=%d snapshotTerm=%d remainingEntries=%d",
		lastIncludedIndex, lastIncludedTerm, len(rn.log))
}

// needsSnapshot checks if the log has grown beyond the snapshot threshold
// and a snapshot should be created.
func (rn *RaftNode) needsSnapshot(maxLogSize uint64) bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return uint64(len(rn.log)) > maxLogSize
}

// peerNeedsSnapshot checks if a peer is so far behind that it needs
// a snapshot instead of AppendEntries.
// MUST be called with rn.mu held.
func (rn *RaftNode) peerNeedsSnapshot(peerID string) bool {
	nextIdx, ok := rn.nextIndex[peerID]
	if !ok {
		return false
	}
	return nextIdx <= rn.lastSnapshotIndex
}
