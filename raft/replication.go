package raft

import (
	"fmt"
	"sort"
)

// ---------------------------------------------------------------------------
// Log Replication
// ---------------------------------------------------------------------------
//
// The leader replicates log entries to all followers via AppendEntries RPCs.
//
// Replication flow:
//   1. Leader appends entry to its local log
//   2. Leader sends AppendEntries to each follower with:
//      - prevLogIndex/prevLogTerm for consistency check
//      - new entries starting from nextIndex[peer]
//      - leader's commitIndex
//   3. Follower responds:
//      - Success: leader advances matchIndex and nextIndex for that peer
//      - Failure: leader decrements nextIndex and retries (log backtracking)
//   4. When an entry has been replicated to a majority:
//      - Leader advances commitIndex
//      - Committed entries are applied to the state machine

// broadcastHeartbeat sends AppendEntries RPCs to all peers.
// For heartbeats, this sends empty entries lists.
// For replication, this sends pending entries.
func (rn *RaftNode) broadcastHeartbeat() {
	rn.mu.Lock()
	if rn.state != Leader {
		rn.mu.Unlock()
		return
	}
	peers := rn.getPeers()
	rn.mu.Unlock()

	for _, peerID := range peers {
		go rn.replicateTo(peerID)
	}
}

// replicateTo sends an AppendEntries (or InstallSnapshot) RPC to a single peer.
// This handles the full replication logic including:
//   - Building the correct AppendEntries args based on nextIndex[peer]
//   - Falling back to InstallSnapshot if the peer is too far behind
//   - Handling the response (advancing nextIndex/matchIndex or backtracking)
//   - Checking if commitIndex should advance
func (rn *RaftNode) replicateTo(peerID string) {
	rn.mu.Lock()

	if rn.state != Leader {
		rn.mu.Unlock()
		return
	}

	peerAddr, ok := rn.config.Servers[peerID]
	if !ok {
		rn.mu.Unlock()
		return
	}

	nextIdx := rn.nextIndex[peerID]

	// If the peer needs entries that have been compacted (snapshotted),
	// send InstallSnapshot instead
	if nextIdx <= rn.lastSnapshotIndex {
		rn.mu.Unlock()
		rn.sendInstallSnapshot(peerID, peerAddr)
		return
	}

	// Build AppendEntries args
	args := rn.buildAppendEntriesArgs(peerID)
	if args == nil {
		rn.mu.Unlock()
		return
	}

	if len(args.Entries) > 0 {
		for _, e := range args.Entries {
			rn.AddTraceStep(e.Index, "REPLICATING_TO_FOLLOWERS", fmt.Sprintf("Replicating entry #%d to follower %s", e.Index, peerID), fmt.Sprintf("Peer %s (%s)", peerID, peerAddr))
		}
	}

	rn.mu.Unlock()

	// Send the RPC
	reply, err := rn.sendAppendEntries(peerAddr, args)
	if err != nil {
		rn.logger.Debugf("AppendEntries to %s failed: %v", peerID, err)
		return
	}

	// Process the response
	rn.mu.Lock()
	defer rn.mu.Unlock()

	// Ignore if we're no longer leader or term has changed
	if rn.state != Leader || rn.currentTerm != args.Term {
		return
	}

	// If the peer has a higher term, step down
	if reply.Term > rn.currentTerm {
		rn.becomeFollower(reply.Term)
		return
	}

	if reply.Success {
		// Update nextIndex and matchIndex
		if len(args.Entries) > 0 {
			lastSent := args.Entries[len(args.Entries)-1].Index
			if lastSent+1 > rn.nextIndex[peerID] {
				rn.nextIndex[peerID] = lastSent + 1
			}
			if lastSent > rn.matchIndex[peerID] {
				rn.matchIndex[peerID] = lastSent
			}
			rn.logger.Debugf("replicated to %s | nextIndex=%d matchIndex=%d",
				peerID, rn.nextIndex[peerID], rn.matchIndex[peerID])

			for _, e := range args.Entries {
				rn.AddTraceStep(e.Index, "REPLICATED_TO_FOLLOWER", fmt.Sprintf("Follower %s successfully acknowledged entry #%d", peerID, e.Index), fmt.Sprintf("Follower matchIndex now %d", rn.matchIndex[peerID]))
			}
		}

		// Check if we can advance commitIndex
		rn.advanceCommitIndex()
	} else {
		// AppendEntries failed due to log inconsistency.
		// Use the conflict information to skip back efficiently.
		rn.handleAppendEntriesConflict(peerID, reply)
	}
}

// buildAppendEntriesArgs constructs the AppendEntries RPC arguments
// for a specific peer based on nextIndex[peer].
// MUST be called with rn.mu held.
func (rn *RaftNode) buildAppendEntriesArgs(peerID string) *AppendEntriesArgs {
	nextIdx := rn.nextIndex[peerID]

	// Determine prevLogIndex and prevLogTerm
	prevLogIndex := nextIdx - 1
	prevLogTerm := uint64(0)

	if prevLogIndex > 0 {
		var ok bool
		prevLogTerm, ok = rn.getLogTerm(prevLogIndex)
		if !ok {
			// We don't have this entry — peer needs a snapshot
			return nil
		}
	}

	// Gather entries to send (up to MaxLogEntriesPerRPC)
	var entries []LogEntry
	logSlice := rn.getLogSlice(nextIdx)
	if len(logSlice) > MaxLogEntriesPerRPC {
		entries = make([]LogEntry, MaxLogEntriesPerRPC)
		copy(entries, logSlice[:MaxLogEntriesPerRPC])
	} else if len(logSlice) > 0 {
		entries = make([]LogEntry, len(logSlice))
		copy(entries, logSlice)
	}

	return &AppendEntriesArgs{
		Term:         rn.currentTerm,
		LeaderID:     rn.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rn.commitIndex,
	}
}

// handleAppendEntriesConflict handles a failed AppendEntries response
// by using the conflict information to efficiently backtrack nextIndex.
//
// Optimization (from the Raft paper, Section 5.3):
// Instead of decrementing nextIndex by 1, the follower returns:
//   - ConflictTerm: the term of the conflicting entry
//   - ConflictIndex: the first index of that term
// The leader then skips directly to the right point.
//
// MUST be called with rn.mu held.
func (rn *RaftNode) handleAppendEntriesConflict(peerID string, reply *AppendEntriesReply) {
	if reply.ConflictTerm == 0 {
		// Follower's log is shorter than prevLogIndex
		rn.nextIndex[peerID] = reply.ConflictIndex
	} else {
		// Search our log for the last entry with ConflictTerm
		found := false
		for i := len(rn.log) - 1; i >= 0; i-- {
			if rn.log[i].Term == reply.ConflictTerm {
				rn.nextIndex[peerID] = rn.log[i].Index + 1
				found = true
				break
			}
		}
		if !found {
			// We don't have ConflictTerm — skip to ConflictIndex
			rn.nextIndex[peerID] = reply.ConflictIndex
		}
	}

	// Safety: nextIndex must be at least 1
	if rn.nextIndex[peerID] < 1 {
		rn.nextIndex[peerID] = 1
	}

	rn.logger.Debugf("conflict with %s | nextIndex adjusted to %d (conflictTerm=%d conflictIndex=%d)",
		peerID, rn.nextIndex[peerID], reply.ConflictTerm, reply.ConflictIndex)
}

// advanceCommitIndex checks if any new log entries can be committed.
//
// A log entry is committed when it has been replicated to a majority of
// servers AND the entry's term equals the current term.
//
// The current-term restriction is crucial for safety: a leader cannot
// determine whether entries from previous terms are committed by counting
// replicas alone. See Raft paper Figure 8 for the counterexample.
//
// MUST be called with rn.mu held.
func (rn *RaftNode) advanceCommitIndex() {
	// Collect all matchIndex values (including self at lastLogIndex)
	matchIndexes := make([]uint64, 0, len(rn.config.Servers))
	matchIndexes = append(matchIndexes, rn.lastLogIndex()) // Self

	for peerID := range rn.config.Servers {
		if peerID != rn.id {
			matchIndexes = append(matchIndexes, rn.matchIndex[peerID])
		}
	}

	// Sort and find the median — this is the highest index replicated
	// to a majority of servers
	sort.Slice(matchIndexes, func(i, j int) bool {
		return matchIndexes[i] > matchIndexes[j] // Descending
	})

	quorumIdx := len(matchIndexes) / 2 // Majority position
	newCommitIndex := matchIndexes[quorumIdx]

	// Only advance if the entry at newCommitIndex is from the current term
	if newCommitIndex > rn.commitIndex {
		term, ok := rn.getLogTerm(newCommitIndex)
		if ok && term == rn.currentTerm {
			rn.logger.Infof("advancing commitIndex %d → %d", rn.commitIndex, newCommitIndex)
			for idx := rn.commitIndex + 1; idx <= newCommitIndex; idx++ {
				rn.AddTraceStep(idx, "MAJORITY_ACKNOWLEDGED", "Majority acknowledgement reached across quorum", fmt.Sprintf("Replicated to %d/%d nodes", len(matchIndexes)-quorumIdx, len(rn.config.Servers)))
				rn.AddTraceStep(idx, "ENTRY_COMMITTED", fmt.Sprintf("Log entry #%d officially committed by leader", idx), fmt.Sprintf("Leader commitIndex advanced to %d in term %d", idx, rn.currentTerm))
			}
			rn.commitIndex = newCommitIndex
		}
	}
}

// sendInstallSnapshot sends the latest snapshot to a lagging peer.
func (rn *RaftNode) sendInstallSnapshot(peerID, peerAddr string) {
	rn.mu.Lock()

	if rn.state != Leader {
		rn.mu.Unlock()
		return
	}

	// Load snapshot data
	rn.mu.Unlock()
	lastIdx, lastTerm, configData, snapData, err := rn.storage.LoadSnapshot()
	if err != nil || snapData == nil {
		rn.logger.Errorf("failed to load snapshot for %s: %v", peerID, err)
		return
	}
	rn.mu.Lock()

	if rn.state != Leader {
		rn.mu.Unlock()
		return
	}

	args := &InstallSnapshotArgs{
		Term:              rn.currentTerm,
		LeaderID:          rn.id,
		LastIncludedIndex: lastIdx,
		LastIncludedTerm:  lastTerm,
		Data:              snapData,
		Config:            configData,
	}

	rn.mu.Unlock()

	rn.logger.Infof("sending InstallSnapshot to %s | lastIndex=%d", peerID, lastIdx)

	reply, err := rn.sendSnapshotRPC(peerAddr, args)
	if err != nil {
		rn.logger.Errorf("InstallSnapshot to %s failed: %v", peerID, err)
		return
	}

	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.state != Leader {
		return
	}

	if reply.Term > rn.currentTerm {
		rn.becomeFollower(reply.Term)
		return
	}

	// Update nextIndex and matchIndex after successful snapshot install
	rn.nextIndex[peerID] = lastIdx + 1
	rn.matchIndex[peerID] = lastIdx
}
