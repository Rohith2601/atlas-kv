package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

var (
	ErrNotLeader   = errors.New("not leader")
	ErrNodeStopped = errors.New("node stopped")
	ErrTimeout     = errors.New("proposal timeout")
)

// ---------------------------------------------------------------------------
// RaftNode
// ---------------------------------------------------------------------------

// RaftNode is the core Raft consensus engine.
//
// Thread-safety: All exported methods are safe for concurrent use.
// Internal state is protected by mu. The main event loop runs in a dedicated
// goroutine. Log replication to each peer runs in a separate goroutine.
type RaftNode struct {
	mu sync.Mutex

	// ---------- Identity ----------

	id     string         // Unique node identifier
	config *ClusterConfig // Current cluster membership
	logger *Logger

	// ---------- Persistent State (on all servers) ----------
	// Updated on stable storage before responding to RPCs.

	currentTerm uint64     // Latest term server has seen (monotonically increasing)
	votedFor    string     // CandidateID that received vote in current term (or None)
	log         []LogEntry // Log entries; first index is 1
	leaderChanges uint64
	rpcCount      uint64
	rpcFailures   uint64
	electionStart time.Time
	electionNS    uint64

	// ---------- Volatile State (on all servers) ----------

	commitIndex uint64    // Index of highest log entry known to be committed
	lastApplied uint64    // Index of highest log entry applied to state machine
	state       NodeState // Current role: Follower, Candidate, Leader
	leaderID    string    // ID of current leader (for client redirection)

	// ---------- Volatile State (on leaders) ----------
	// Reinitialized after election.

	nextIndex  map[string]uint64 // For each peer: index of next log entry to send
	matchIndex map[string]uint64 // For each peer: index of highest log entry known to be replicated

	// ---------- Snapshot State ----------

	lastSnapshotIndex uint64 // Last included index in the most recent snapshot
	lastSnapshotTerm  uint64 // Last included term in the most recent snapshot

	// ---------- Channels ----------

	applyCh      chan ApplyMsg              // Sends committed entries to the state machine
	proposeCh    chan Proposal              // Receives proposals from the KV API
	commitNotify map[uint64]chan PropResult // Per-index notification for waiting proposals
	readIndexCh  chan ReadIndexRequest      // Linearizable read requests

	// ---------- Timers ----------

	electionTimer  *time.Timer // Fires when election timeout expires
	heartbeatTimer *time.Timer // Fires when heartbeat should be sent (leader only)

	// ---------- Dependencies ----------

	transport Transport // Network layer for sending RPCs
	storage   Storage   // Persistent storage layer

	// ---------- Lifecycle ----------

	stopCh   chan struct{} // Closed to signal shutdown
	stopOnce sync.Once
	wg       sync.WaitGroup

	// ---------- Operation Timeline Tracing ----------
	traceMu      sync.RWMutex
	recentTraces []OperationTrace
	activeTraces map[uint64]*OperationTrace
}

// Status is a point-in-time, local observation of a node. It intentionally
// does not infer remote-node health: callers should query each node when they
// need a cluster-wide view.
type Status struct {
	ID            string            `json:"id"`
	State         string            `json:"state"`
	Term          uint64            `json:"term"`
	LeaderID      string            `json:"leader_id"`
	CommitIndex   uint64            `json:"commit_index"`
	LastApplied   uint64            `json:"last_applied"`
	LogLength     int               `json:"log_length"`
	SnapshotIndex uint64            `json:"snapshot_index"`
	MatchIndex    map[string]uint64 `json:"match_index,omitempty"`
}

// Metrics is a point-in-time view of local Raft counters.
type Metrics struct {
	LeaderChanges    uint64
	RPCCount         uint64
	RPCFailures      uint64
	ElectionDuration time.Duration
}

// NewRaftNode creates a new Raft node.
//
// Parameters:
//   - id: unique identifier for this node
//   - config: initial cluster configuration (all node IDs and addresses)
//   - transport: network transport for sending RPCs
//   - storage: persistent storage backend
//   - applyCh: channel to send committed entries to the state machine
func NewRaftNode(id string, config *ClusterConfig, transport Transport, storage Storage, applyCh chan ApplyMsg) *RaftNode {
	rn := &RaftNode{
		id:           id,
		config:       config.Clone(),
		logger:       NewLogger(id),
		currentTerm:  0,
		votedFor:     None,
		log:          make([]LogEntry, 0),
		commitIndex:  0,
		lastApplied:  0,
		state:        Follower,
		leaderID:     None,
		nextIndex:    make(map[string]uint64),
		matchIndex:   make(map[string]uint64),
		applyCh:      applyCh,
		proposeCh:    make(chan Proposal, 256),
		commitNotify: make(map[uint64]chan PropResult),
		readIndexCh:  make(chan ReadIndexRequest, 64),
		transport:    transport,
		storage:      storage,
		stopCh:       make(chan struct{}),
		recentTraces: make([]OperationTrace, 0, 50),
		activeTraces: make(map[uint64]*OperationTrace),
	}
	return rn
}

// Start begins the Raft event loop. It recovers state from storage,
// then starts the main loop, apply loop, and read index handler.
func (rn *RaftNode) Start() error {
	// ---------- Recover persistent state ----------
	if err := rn.recover(); err != nil {
		return err
	}

	rn.logger.Infof("starting node | term=%d votedFor=%s logLen=%d snapshot=(idx=%d,term=%d)",
		rn.currentTerm, rn.votedFor, len(rn.log), rn.lastSnapshotIndex, rn.lastSnapshotTerm)

	// ---------- Initialize timers ----------
	rn.electionTimer = time.NewTimer(randomElectionTimeout())
	rn.heartbeatTimer = time.NewTimer(HeartbeatInterval)
	rn.heartbeatTimer.Stop() // Only active when leader

	// ---------- Start goroutines ----------
	rn.wg.Add(3)
	go rn.eventLoop()
	go rn.applyLoop()
	go rn.readIndexLoop()

	return nil
}

// Stop gracefully shuts down the Raft node.
func (rn *RaftNode) Stop() {
	rn.stopOnce.Do(func() { close(rn.stopCh) })
	rn.wg.Wait()
	rn.logger.Infof("node stopped")
}

// ---------------------------------------------------------------------------
// State Accessors (thread-safe)
// ---------------------------------------------------------------------------

// State returns the current node state (Follower, Candidate, Leader).
func (rn *RaftNode) State() NodeState {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.state
}

// Term returns the current term.
func (rn *RaftNode) Term() uint64 {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.currentTerm
}

// LeaderID returns the ID of the current known leader.
func (rn *RaftNode) LeaderID() string {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.leaderID
}

// ID returns this node's ID.
func (rn *RaftNode) ID() string {
	return rn.id
}

// CommitIndex returns the current commit index.
func (rn *RaftNode) CommitIndex() uint64 {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.commitIndex
}

// LastApplied returns the index of the last applied entry.
func (rn *RaftNode) LastApplied() uint64 {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.lastApplied
}

// Config returns a copy of the current cluster configuration.
func (rn *RaftNode) Config() *ClusterConfig {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.config.Clone()
}

// Status returns a safe copy of the local Raft progress. match_index is
// populated only by leaders, where it represents acknowledgements actually
// received from each follower.
func (rn *RaftNode) Status() Status {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	status := Status{
		ID:            rn.id,
		State:         rn.state.String(),
		Term:          rn.currentTerm,
		LeaderID:      rn.leaderID,
		CommitIndex:   rn.commitIndex,
		LastApplied:   rn.lastApplied,
		LogLength:     len(rn.log),
		SnapshotIndex: rn.lastSnapshotIndex,
	}
	if rn.state == Leader {
		status.MatchIndex = make(map[string]uint64, len(rn.matchIndex))
		for id, index := range rn.matchIndex {
			status.MatchIndex[id] = index
		}
	}
	return status
}

// Metrics returns local counters used by the control plane.
func (rn *RaftNode) Metrics() Metrics {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return Metrics{
		LeaderChanges:    rn.leaderChanges,
		RPCCount:         rn.rpcCount,
		RPCFailures:      rn.rpcFailures,
		ElectionDuration: time.Duration(rn.electionNS),
	}
}

// ---------------------------------------------------------------------------
// Propose
// ---------------------------------------------------------------------------

// Propose submits a command to the Raft cluster for replication.
// Only succeeds if this node is the leader.
// Blocks until the command is committed or an error occurs.
func (rn *RaftNode) Propose(command []byte) (uint64, error) {
	rn.mu.Lock()
	if rn.state != Leader {
		rn.mu.Unlock()
		return 0, ErrNotLeader
	}
	rn.mu.Unlock()

	resultCh := make(chan PropResult, 1)
	proposal := Proposal{
		Command:  command,
		ResultCh: resultCh,
	}

	select {
	case rn.proposeCh <- proposal:
	case <-rn.stopCh:
		return 0, ErrNodeStopped
	}

	select {
	case result := <-resultCh:
		return result.Index, result.Err
	case <-time.After(5 * time.Second):
		return 0, ErrTimeout
	case <-rn.stopCh:
		return 0, ErrNodeStopped
	}
}

// ProposeConfig submits a membership change command.
func (rn *RaftNode) ProposeConfig(command []byte) (uint64, error) {
	rn.mu.Lock()
	if rn.state != Leader {
		rn.mu.Unlock()
		return 0, ErrNotLeader
	}

	// Create a config entry
	entry := LogEntry{
		Index:   rn.lastLogIndex() + 1,
		Term:    rn.currentTerm,
		Type:    EntryConfig,
		Command: command,
	}
	rn.log = append(rn.log, entry)

	// Persist
	if err := rn.storage.AppendLogEntries([]LogEntry{entry}); err != nil {
		rn.mu.Unlock()
		return 0, err
	}

	resultCh := make(chan PropResult, 1)
	rn.commitNotify[entry.Index] = resultCh
	// A one-node cluster has already replicated the entry to its quorum.
	rn.advanceCommitIndex()

	rn.mu.Unlock()

	// Trigger replication
	rn.triggerReplication()

	select {
	case result := <-resultCh:
		return result.Index, result.Err
	case <-time.After(5 * time.Second):
		return 0, ErrTimeout
	case <-rn.stopCh:
		return 0, ErrNodeStopped
	}
}

// ReadIndex requests a linearizable read. It blocks until the leader
// confirms its authority with a quorum.
func (rn *RaftNode) ReadIndex() error {
	rn.mu.Lock()
	if rn.state != Leader {
		rn.mu.Unlock()
		return ErrNotLeader
	}
	readIdx := rn.commitIndex
	rn.mu.Unlock()

	resultCh := make(chan error, 1)
	req := ReadIndexRequest{
		ReadIndex: readIdx,
		ResultCh:  resultCh,
	}

	select {
	case rn.readIndexCh <- req:
	case <-rn.stopCh:
		return ErrNodeStopped
	}

	select {
	case err := <-resultCh:
		return err
	case <-time.After(5 * time.Second):
		return ErrTimeout
	case <-rn.stopCh:
		return ErrNodeStopped
	}
}

// ---------------------------------------------------------------------------
// Event Loop
// ---------------------------------------------------------------------------

// eventLoop is the main Raft event loop. It handles:
//   - Election timeout (followers/candidates)
//   - Heartbeat sending (leaders)
//   - Proposal processing (leaders)
func (rn *RaftNode) eventLoop() {
	defer rn.wg.Done()

	for {
		select {
		case <-rn.stopCh:
			return

		case <-rn.electionTimer.C:
			rn.mu.Lock()
			if rn.state != Leader {
				rn.logger.Infof("election timeout, starting election | term=%d", rn.currentTerm+1)
				rn.mu.Unlock()
				rn.startElection()
			} else {
				rn.mu.Unlock()
			}

		case <-rn.heartbeatTimer.C:
			rn.mu.Lock()
			if rn.state == Leader {
				rn.mu.Unlock()
				rn.broadcastHeartbeat()
				rn.heartbeatTimer.Reset(HeartbeatInterval)
			} else {
				rn.mu.Unlock()
			}

		case prop := <-rn.proposeCh:
			rn.handleProposal(prop)
		}
	}
}

// handleProposal processes a client proposal (leader only).
func (rn *RaftNode) handleProposal(prop Proposal) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.state != Leader {
		prop.ResultCh <- PropResult{Err: ErrNotLeader}
		return
	}

	// Append to local log
	entry := LogEntry{
		Index:   rn.lastLogIndex() + 1,
		Term:    rn.currentTerm,
		Type:    EntryNormal,
		Command: prop.Command,
	}
	rn.log = append(rn.log, entry)

	// Extract command metadata if possible for human-readable tracing
	var cmdMeta struct {
		Op  string `json:"op"`
		Key string `json:"key"`
	}
	_ = json.Unmarshal(prop.Command, &cmdMeta)
	if cmdMeta.Op == "" {
		cmdMeta.Op = "COMMAND"
	}

	rn.StartTrace(entry.Index, cmdMeta.Key, cmdMeta.Op)
	rn.AddTraceStep(entry.Index, "REQUEST_RECEIVED", "Request received by API server", fmt.Sprintf("Operation %s for key %s", cmdMeta.Op, cmdMeta.Key))
	rn.AddTraceStep(entry.Index, "ROUTED_TO_LEADER", fmt.Sprintf("Routed to leader %s for term %d", rn.id, rn.currentTerm), fmt.Sprintf("Node %s validated as leader", rn.id))

	// Persist to WAL
	if err := rn.storage.AppendLogEntries([]LogEntry{entry}); err != nil {
		rn.logger.Errorf("WAL write failed: %v", err)
		rn.FinishTrace(entry.Index, false, err.Error())
		prop.ResultCh <- PropResult{Err: err}
		return
	}

	rn.AddTraceStep(entry.Index, "LOG_ENTRY_APPENDED", fmt.Sprintf("Log entry #%d appended and flushed to WAL", entry.Index), fmt.Sprintf("Term %d, %d bytes", rn.currentTerm, len(entry.Command)))

	// Register notification channel for when this entry is committed
	rn.commitNotify[entry.Index] = prop.ResultCh
	// In a single-node cluster the leader itself is already a quorum. Advancing
	// here also avoids waiting for a replication RPC that does not exist.
	rn.advanceCommitIndex()

	rn.logger.Debugf("appended entry %s", entry)

	// Trigger replication to all peers (non-blocking)
	go rn.triggerReplication()
}

// triggerReplication sends AppendEntries to all peers.
func (rn *RaftNode) triggerReplication() {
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

// ---------------------------------------------------------------------------
// Apply Loop
// ---------------------------------------------------------------------------

// applyLoop delivers committed entries in order. The state machine calls
// MarkApplied only after it has actually updated its local state; proposals and
// ReadIndex therefore cannot observe an entry merely queued on applyCh.
func (rn *RaftNode) applyLoop() {
	defer rn.wg.Done()

	for {
		select {
		case <-rn.stopCh:
			return
		default:
		}

		rn.mu.Lock()
		if rn.lastApplied >= rn.commitIndex {
			rn.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		nextIndex := rn.lastApplied + 1
		entry, ok := rn.getLogEntry(nextIndex)
		rn.mu.Unlock()
		if !ok {
			rn.logger.Errorf("missing log entry at index %d", nextIndex)
			time.Sleep(10 * time.Millisecond)
			continue
		}

		msg := ApplyMsg{
			CommandValid: true,
			Command:      entry.Command,
			CommandIndex: entry.Index,
			CommandTerm:  entry.Term,
			CommandType:  entry.Type,
		}
		select {
		case rn.applyCh <- msg:
		case <-rn.stopCh:
			return
		}

		// Wait for the state machine's acknowledgement before delivering the
		// next entry. This keeps application order and proposal acknowledgements
		// aligned with the actual state-machine state.
		for {
			rn.mu.Lock()
			applied := rn.lastApplied >= entry.Index
			rn.mu.Unlock()
			if applied {
				break
			}
			select {
			case <-rn.stopCh:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}
}

// MarkApplied acknowledges that the attached state machine has durably applied
// a committed entry. It is intentionally exported for state-machine adapters.
func (rn *RaftNode) MarkApplied(index uint64, term uint64) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	if index <= rn.lastApplied {
		return
	}
	rn.lastApplied = index
	rn.AddTraceStep(index, "STATE_MACHINE_APPLIED", fmt.Sprintf("Committed entry #%d applied to state machine", index), fmt.Sprintf("Term %d", term))
	if ch, ok := rn.commitNotify[index]; ok {
		ch <- PropResult{Index: index, Term: term}
		delete(rn.commitNotify, index)
	}
}

// ---------------------------------------------------------------------------
// Read Index Loop
// ---------------------------------------------------------------------------

// readIndexLoop processes linearizable read requests by confirming
// leadership with a quorum before allowing the read.
func (rn *RaftNode) readIndexLoop() {
	defer rn.wg.Done()

	for {
		select {
		case <-rn.stopCh:
			return

		case req := <-rn.readIndexCh:
			// Confirm leadership by sending heartbeats and counting acks
			rn.mu.Lock()
			if rn.state != Leader {
				rn.mu.Unlock()
				req.ResultCh <- ErrNotLeader
				continue
			}
			peers := rn.getPeers()
			term := rn.currentTerm
			quorum := rn.config.Quorum()
			rn.mu.Unlock()

			// Send heartbeats and count acks
			acks := 1 // Count self
			ackCh := make(chan bool, len(peers))

			for _, peerID := range peers {
				go func(pid string) {
					rn.mu.Lock()
					addr := rn.config.Servers[pid]
					args := rn.buildAppendEntriesArgs(pid)
					rn.mu.Unlock()

					if args == nil {
						ackCh <- false
						return
					}
					// Send heartbeat (no entries)
					args.Entries = nil
					reply, err := rn.sendAppendEntries(addr, args)
					if err != nil {
						ackCh <- false
						return
					}
					ackCh <- reply.Success && reply.Term == term
				}(peerID)
			}

			// Wait for responses
			for i := 0; i < len(peers); i++ {
				if <-ackCh {
					acks++
				}
				if acks >= quorum {
					break
				}
			}

			if acks >= quorum {
				rn.mu.Lock()
				stillLeader := rn.state == Leader && rn.currentTerm == term
				rn.mu.Unlock()
				if !stillLeader {
					req.ResultCh <- ErrNotLeader
					continue
				}
				// Wait until state machine has applied up to readIndex
				for {
					rn.mu.Lock()
					applied := rn.lastApplied >= req.ReadIndex
					rn.mu.Unlock()
					if applied {
						break
					}
					time.Sleep(1 * time.Millisecond)
				}
				req.ResultCh <- nil
			} else {
				req.ResultCh <- ErrNotLeader
			}
		}
	}
}

// ---------------------------------------------------------------------------
// State Management
// ---------------------------------------------------------------------------

// becomeFollower transitions the node to the Follower state.
// MUST be called with rn.mu held.
func (rn *RaftNode) becomeFollower(term uint64) {
	rn.logger.Infof("becoming follower | term=%d", term)
	rn.state = Follower
	rn.currentTerm = term
	rn.votedFor = None

	// Cancel any pending proposals
	for idx, ch := range rn.commitNotify {
		ch <- PropResult{Err: ErrNotLeader}
		delete(rn.commitNotify, idx)
	}

	// Persist state
	if err := rn.storage.SaveRaftState(rn.currentTerm, rn.votedFor); err != nil {
		rn.logger.Errorf("failed to persist state: %v", err)
	}

	// Reset election timer, stop heartbeat timer
	rn.resetElectionTimer()
	stopTimer(rn.heartbeatTimer)
}

// becomeCandidate transitions the node to the Candidate state.
// MUST be called with rn.mu held.
func (rn *RaftNode) becomeCandidate() {
	rn.state = Candidate
	rn.currentTerm++
	rn.votedFor = rn.id // Vote for self
	rn.leaderID = None
	rn.electionStart = time.Now()

	rn.logger.Infof("becoming candidate | term=%d", rn.currentTerm)

	// Persist state
	if err := rn.storage.SaveRaftState(rn.currentTerm, rn.votedFor); err != nil {
		rn.logger.Errorf("failed to persist state: %v", err)
	}

	rn.resetElectionTimer()
}

// becomeLeader transitions the node to the Leader state.
// MUST be called with rn.mu held.
func (rn *RaftNode) becomeLeader() {
	rn.logger.Infof("becoming LEADER | term=%d", rn.currentTerm)
	rn.state = Leader
	rn.leaderID = rn.id
	rn.leaderChanges++
	if !rn.electionStart.IsZero() {
		rn.electionNS = uint64(time.Since(rn.electionStart))
	}

	// Initialize nextIndex and matchIndex for all peers
	lastIdx := rn.lastLogIndex()
	for peerID := range rn.config.Servers {
		if peerID != rn.id {
			rn.nextIndex[peerID] = lastIdx + 1
			rn.matchIndex[peerID] = 0
		}
	}

	// Stop election timer, start heartbeat timer
	stopTimer(rn.electionTimer)
	resetTimer(rn.heartbeatTimer, HeartbeatInterval)

	// Append a no-op entry to commit entries from previous terms.
	// This is required for correctness: a new leader cannot determine
	// which entries from previous terms are committed without committing
	// an entry of its own term first.
	noopEntry := LogEntry{
		Index:   rn.lastLogIndex() + 1,
		Term:    rn.currentTerm,
		Type:    EntryNoop,
		Command: nil,
	}
	rn.log = append(rn.log, noopEntry)
	if err := rn.storage.AppendLogEntries([]LogEntry{noopEntry}); err != nil {
		rn.logger.Errorf("failed to append no-op: %v", err)
	} else {
		// A one-node cluster commits the leader's no-op immediately.
		rn.advanceCommitIndex()
	}

	// Trigger immediate replication
	go rn.triggerReplication()
}

// ---------------------------------------------------------------------------
// Log Helpers
// ---------------------------------------------------------------------------

// lastLogIndex returns the index of the last log entry.
// Returns lastSnapshotIndex if log is empty.
// MUST be called with rn.mu held.
func (rn *RaftNode) lastLogIndex() uint64 {
	if len(rn.log) == 0 {
		return rn.lastSnapshotIndex
	}
	return rn.log[len(rn.log)-1].Index
}

// lastLogTerm returns the term of the last log entry.
// Returns lastSnapshotTerm if log is empty.
// MUST be called with rn.mu held.
func (rn *RaftNode) lastLogTerm() uint64 {
	if len(rn.log) == 0 {
		return rn.lastSnapshotTerm
	}
	return rn.log[len(rn.log)-1].Term
}

// getLogEntry returns the log entry at the given index.
// The index is translated from the global index to the slice index,
// accounting for log compaction (snapshot).
// MUST be called with rn.mu held.
func (rn *RaftNode) getLogEntry(index uint64) (LogEntry, bool) {
	sliceIdx := int(index - rn.lastSnapshotIndex - 1)
	if sliceIdx < 0 || sliceIdx >= len(rn.log) {
		return LogEntry{}, false
	}
	return rn.log[sliceIdx], true
}

// getLogTerm returns the term of the log entry at the given index.
// MUST be called with rn.mu held.
func (rn *RaftNode) getLogTerm(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index == rn.lastSnapshotIndex {
		return rn.lastSnapshotTerm, true
	}
	entry, ok := rn.getLogEntry(index)
	if !ok {
		return 0, false
	}
	return entry.Term, true
}

// getLogSlice returns log entries from startIndex to the end.
// MUST be called with rn.mu held.
func (rn *RaftNode) getLogSlice(startIndex uint64) []LogEntry {
	sliceStart := int(startIndex - rn.lastSnapshotIndex - 1)
	if sliceStart < 0 {
		sliceStart = 0
	}
	if sliceStart >= len(rn.log) {
		return nil
	}
	return rn.log[sliceStart:]
}

// getPeers returns the IDs of all other nodes in the cluster.
// MUST be called with rn.mu held.
func (rn *RaftNode) getPeers() []string {
	peers := make([]string, 0, len(rn.config.Servers)-1)
	for id := range rn.config.Servers {
		if id != rn.id {
			peers = append(peers, id)
		}
	}
	return peers
}

// ---------------------------------------------------------------------------
// Timer Helpers
// ---------------------------------------------------------------------------

// resetElectionTimer resets the election timer with a new random timeout.
func (rn *RaftNode) resetElectionTimer() {
	resetTimer(rn.electionTimer, randomElectionTimeout())
}

// resetTimer safely reuses a timer that may have already fired. Draining an
// unread tick prevents a stale timeout from immediately firing after reset.
func resetTimer(timer *time.Timer, timeout time.Duration) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(timeout)
}

func stopTimer(timer *time.Timer) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

// randomElectionTimeout returns a random duration between
// ElectionTimeoutMin and ElectionTimeoutMax.
func randomElectionTimeout() time.Duration {
	diff := ElectionTimeoutMax - ElectionTimeoutMin
	return ElectionTimeoutMin + time.Duration(rand.Int63n(int64(diff)))
}

// ---------------------------------------------------------------------------
// Recovery
// ---------------------------------------------------------------------------

// recover loads persisted state from storage.
func (rn *RaftNode) recover() error {
	// Load snapshot first
	snapIdx, snapTerm, configData, snapData, err := rn.storage.LoadSnapshot()
	if err != nil {
		return err
	}
	if snapData != nil {
		if len(configData) > 0 {
			var config ClusterConfig
			if err := json.Unmarshal(configData, &config); err != nil {
				return fmt.Errorf("decode snapshot configuration: %w", err)
			}
			if config.Servers == nil {
				return errors.New("snapshot configuration has no servers")
			}
			rn.config = &config
		}
		rn.lastSnapshotIndex = snapIdx
		rn.lastSnapshotTerm = snapTerm
		rn.lastApplied = snapIdx
		rn.commitIndex = snapIdx
		rn.logger.Infof("recovered snapshot | lastIndex=%d lastTerm=%d", snapIdx, snapTerm)

		// Send snapshot to state machine
		rn.applyCh <- ApplyMsg{
			SnapshotValid: true,
			SnapshotData:  snapData,
			SnapshotIndex: snapIdx,
			SnapshotTerm:  snapTerm,
		}
	}

	// Load Raft state (term, votedFor)
	term, votedFor, err := rn.storage.LoadRaftState()
	if err != nil {
		rn.logger.Warnf("no persisted Raft state found, starting fresh")
	} else {
		rn.currentTerm = term
		rn.votedFor = votedFor
	}

	// Load log entries
	entries, err := rn.storage.LoadLogEntries()
	if err != nil {
		rn.logger.Warnf("no persisted log entries found, starting with empty log")
	} else {
		// Filter entries that are after the snapshot
		for _, e := range entries {
			if e.Index > rn.lastSnapshotIndex {
				rn.log = append(rn.log, e)
			}
		}
		rn.logger.Infof("recovered %d log entries", len(rn.log))
	}

	return nil
}

// ---------------------------------------------------------------------------
// RPC Handlers (called by the transport layer)
// ---------------------------------------------------------------------------

// HandleRequestVote processes an incoming RequestVote RPC.
func (rn *RaftNode) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	reply := &RequestVoteReply{
		Term:        rn.currentTerm,
		VoteGranted: false,
	}

	// Rule: if RPC term > currentTerm, step down
	if args.Term > rn.currentTerm {
		rn.becomeFollower(args.Term)
		reply.Term = rn.currentTerm
	}

	// Reject if term is stale
	if args.Term < rn.currentTerm {
		return reply
	}

	// Grant vote if:
	// 1. We haven't voted yet (or already voted for this candidate)
	// 2. Candidate's log is at least as up-to-date as ours
	if (rn.votedFor == None || rn.votedFor == args.CandidateID) &&
		rn.isLogUpToDate(args.LastLogIndex, args.LastLogTerm) {

		rn.votedFor = args.CandidateID
		reply.VoteGranted = true
		rn.resetElectionTimer() // Reset timer — we just granted a vote

		// Persist votedFor
		if err := rn.storage.SaveRaftState(rn.currentTerm, rn.votedFor); err != nil {
			rn.logger.Errorf("failed to persist votedFor: %v", err)
		}

		rn.logger.Infof("granted vote to %s | term=%d", args.CandidateID, args.Term)
	}

	return reply
}

// isLogUpToDate checks if the candidate's log is at least as up-to-date
// as this node's log. Raft determines "up-to-date" by comparing the
// term and index of the last log entry.
// MUST be called with rn.mu held.
func (rn *RaftNode) isLogUpToDate(lastLogIndex, lastLogTerm uint64) bool {
	myLastTerm := rn.lastLogTerm()
	myLastIndex := rn.lastLogIndex()

	// Higher term is more up-to-date
	if lastLogTerm != myLastTerm {
		return lastLogTerm > myLastTerm
	}
	// Same term: longer log is more up-to-date
	return lastLogIndex >= myLastIndex
}

// HandleAppendEntries processes an incoming AppendEntries RPC.
func (rn *RaftNode) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	reply := &AppendEntriesReply{
		Term:    rn.currentTerm,
		Success: false,
	}

	// Rule: if RPC term > currentTerm, step down
	if args.Term > rn.currentTerm {
		rn.becomeFollower(args.Term)
		reply.Term = rn.currentTerm
	}

	// Reject if term is stale
	if args.Term < rn.currentTerm {
		return reply
	}

	// Valid AppendEntries from leader — reset election timer
	rn.resetElectionTimer()
	rn.leaderID = args.LeaderID

	// A valid AppendEntries for our term establishes the sender as leader.
	// Stepping down also handles the defensive case of a leader receiving an
	// AppendEntries from an equally-termed peer.
	if rn.state != Follower {
		rn.becomeFollower(args.Term)
	}

	// Consistency check: verify prevLogIndex/prevLogTerm
	if args.PrevLogIndex > 0 {
		prevTerm, ok := rn.getLogTerm(args.PrevLogIndex)
		if !ok {
			// We don't have the entry at prevLogIndex — conflict
			reply.ConflictIndex = rn.lastLogIndex() + 1
			reply.ConflictTerm = 0
			return reply
		}
		if prevTerm != args.PrevLogTerm {
			// Term mismatch at prevLogIndex — find first index of conflicting term
			reply.ConflictTerm = prevTerm
			// Walk back to find the first entry with this term
			idx := args.PrevLogIndex
			for idx > rn.lastSnapshotIndex+1 {
				t, ok := rn.getLogTerm(idx - 1)
				if !ok || t != prevTerm {
					break
				}
				idx--
			}
			reply.ConflictIndex = idx
			return reply
		}
	}

	// Append new entries, handling conflicts
	if len(args.Entries) > 0 {
		// Find the point where new entries diverge from existing log
		newEntries := make([]LogEntry, 0)
		for i, entry := range args.Entries {
			existingTerm, ok := rn.getLogTerm(entry.Index)
			if !ok || existingTerm != entry.Term {
				// Conflict or beyond our log — truncate and append remaining
				newEntries = args.Entries[i:]
				break
			}
		}

		if len(newEntries) > 0 {
			// Durably discard the conflicting suffix before appending its
			// replacement. Without this rewrite, recovery can resurrect the
			// overwritten entries and violate Raft log matching.
			firstNewIndex := newEntries[0].Index
			if err := rn.storage.TruncateLogAfter(firstNewIndex - 1); err != nil {
				rn.logger.Errorf("failed to truncate conflicting WAL suffix: %v", err)
				return reply
			}
			if err := rn.storage.AppendLogEntries(newEntries); err != nil {
				rn.logger.Errorf("WAL write failed: %v", err)
				return reply
			}
			sliceIdx := int(firstNewIndex - rn.lastSnapshotIndex - 1)
			if sliceIdx >= 0 && sliceIdx < len(rn.log) {
				rn.log = rn.log[:sliceIdx]
			}
			rn.log = append(rn.log, newEntries...)
		}
	}

	// Update commit index
	if args.LeaderCommit > rn.commitIndex {
		newCommit := args.LeaderCommit
		lastIdx := rn.lastLogIndex()
		if newCommit > lastIdx {
			newCommit = lastIdx
		}
		rn.commitIndex = newCommit
	}

	reply.Success = true
	return reply
}

// HandleInstallSnapshot processes an incoming InstallSnapshot RPC.
func (rn *RaftNode) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	reply := &InstallSnapshotReply{
		Term: rn.currentTerm,
	}

	// Reject if term is stale
	if args.Term < rn.currentTerm {
		return reply
	}

	if args.Term > rn.currentTerm {
		rn.becomeFollower(args.Term)
		reply.Term = rn.currentTerm
	}

	rn.resetElectionTimer()
	rn.leaderID = args.LeaderID
	if rn.state != Follower {
		rn.becomeFollower(args.Term)
	}

	// If snapshot is older than what we already have, ignore
	if args.LastIncludedIndex <= rn.lastSnapshotIndex {
		return reply
	}

	var snapshotConfig *ClusterConfig
	if len(args.Config) > 0 {
		var config ClusterConfig
		if err := json.Unmarshal(args.Config, &config); err != nil || config.Servers == nil {
			rn.logger.Errorf("failed to decode snapshot configuration: %v", err)
			return reply
		}
		snapshotConfig = &config
	}

	rn.logger.Infof("installing snapshot | lastIndex=%d lastTerm=%d",
		args.LastIncludedIndex, args.LastIncludedTerm)

	// Keep a suffix only when it is proven to share the snapshot boundary. A
	// matching index alone is not enough: the term must match as well.
	retainSuffix := false
	if includedTerm, ok := rn.getLogTerm(args.LastIncludedIndex); ok && includedTerm == args.LastIncludedTerm {
		retainSuffix = true
	}
	if retainSuffix {
		sliceIdx := int(args.LastIncludedIndex - rn.lastSnapshotIndex)
		if sliceIdx < len(rn.log) {
			rn.log = rn.log[sliceIdx:]
		} else {
			rn.log = nil
		}
	} else {
		// Snapshot is beyond our entire log — discard everything
		rn.log = nil
	}

	rn.lastSnapshotIndex = args.LastIncludedIndex
	rn.lastSnapshotTerm = args.LastIncludedTerm
	if snapshotConfig != nil {
		rn.config = snapshotConfig
	}

	if rn.commitIndex < args.LastIncludedIndex {
		rn.commitIndex = args.LastIncludedIndex
	}
	if rn.lastApplied < args.LastIncludedIndex {
		rn.lastApplied = args.LastIncludedIndex
	}

	// Save snapshot to storage
	if err := rn.storage.SaveSnapshot(args.LastIncludedIndex, args.LastIncludedTerm, args.Config, args.Data); err != nil {
		rn.logger.Errorf("failed to save snapshot: %v", err)
	}
	if retainSuffix {
		if err := rn.storage.TruncateLogBefore(args.LastIncludedIndex); err != nil {
			rn.logger.Errorf("failed to compact WAL after snapshot install: %v", err)
		}
	} else {
		// The suffix was discarded, so remove it from disk before compacting the
		// now-covered prefix. Otherwise a restart could resurrect conflicts.
		if err := rn.storage.TruncateLogAfter(args.LastIncludedIndex); err != nil {
			rn.logger.Errorf("failed to discard stale WAL suffix: %v", err)
		}
		if err := rn.storage.TruncateLogBefore(args.LastIncludedIndex); err != nil {
			rn.logger.Errorf("failed to compact WAL after snapshot install: %v", err)
		}
	}

	// Send snapshot to state machine
	rn.applyCh <- ApplyMsg{
		SnapshotValid: true,
		SnapshotData:  args.Data,
		SnapshotIndex: args.LastIncludedIndex,
		SnapshotTerm:  args.LastIncludedTerm,
	}

	return reply
}

// ---------------------------------------------------------------------------
// Snapshot Creation
// ---------------------------------------------------------------------------

// CreateSnapshot is called by the state machine to save a snapshot.
// This allows log compaction.
func (rn *RaftNode) CreateSnapshot(index uint64, data []byte) error {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if index <= rn.lastSnapshotIndex {
		return nil // Already snapshotted past this point
	}

	term, ok := rn.getLogTerm(index)
	if !ok {
		return errors.New("snapshot index not found in log")
	}

	rn.logger.Infof("creating snapshot | index=%d term=%d", index, term)

	// Persist the membership together with the state-machine bytes. A recovering
	// member must use the same configuration as the snapshot it installs.
	configData, err := json.Marshal(rn.config)
	if err != nil {
		return fmt.Errorf("serialize snapshot configuration: %w", err)
	}
	if err := rn.storage.SaveSnapshot(index, term, configData, data); err != nil {
		return err
	}

	// Do not update in-memory compaction metadata until the durable snapshot
	// exists. This keeps a failed snapshot write recoverable from the old log.
	sliceIdx := int(index - rn.lastSnapshotIndex)
	if sliceIdx < len(rn.log) {
		rn.log = rn.log[sliceIdx:]
	} else {
		rn.log = nil
	}
	rn.lastSnapshotIndex = index
	rn.lastSnapshotTerm = term

	// Truncate WAL
	if err := rn.storage.TruncateLogBefore(index); err != nil {
		rn.logger.Errorf("failed to truncate WAL: %v", err)
	}

	return nil
}

// ShouldSnapshot returns true if the log has grown beyond the snapshot threshold.
func (rn *RaftNode) ShouldSnapshot() bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return uint64(len(rn.log)) > SnapshotThreshold
}

// ---------------------------------------------------------------------------
// Telemetry & Raft Operation Timeline Implementation
// ---------------------------------------------------------------------------

// StartTrace starts tracking a new client proposal lifecycle.
func (rn *RaftNode) StartTrace(logIndex uint64, key string, op string) *OperationTrace {
	rn.traceMu.Lock()
	defer rn.traceMu.Unlock()

	now := time.Now().UTC()
	traceID := fmt.Sprintf("trace-%d-%d", rn.currentTerm, logIndex)
	trace := &OperationTrace{
		ID:        traceID,
		Key:       key,
		Op:        op,
		Term:      rn.currentTerm,
		LogIndex:  logIndex,
		LeaderID:  rn.id,
		StartTime: now,
		Steps:     make([]OperationTimelineStep, 0, 10),
		Success:   true,
	}

	rn.activeTraces[logIndex] = trace
	return trace
}

// AddTraceStep records a verified milestone in the Raft operation pipeline.
func (rn *RaftNode) AddTraceStep(logIndex uint64, stage string, desc string, details string) {
	rn.traceMu.Lock()
	defer rn.traceMu.Unlock()

	trace, ok := rn.activeTraces[logIndex]
	if !ok {
		return
	}

	stepNum := len(trace.Steps) + 1
	step := OperationTimelineStep{
		Step:        stepNum,
		Stage:       stage,
		Description: desc,
		Timestamp:   time.Now().UTC(),
		NodeID:      rn.id,
		LogIndex:    logIndex,
		Term:        trace.Term,
		Details:     details,
	}
	trace.Steps = append(trace.Steps, step)
}

// FinishTrace finalizes an active operation trace and moves it to recent history.
func (rn *RaftNode) FinishTrace(logIndex uint64, success bool, errStr string) {
	rn.traceMu.Lock()
	defer rn.traceMu.Unlock()

	trace, ok := rn.activeTraces[logIndex]
	if !ok {
		return
	}

	trace.EndTime = time.Now().UTC()
	trace.DurationMS = float64(trace.EndTime.Sub(trace.StartTime).Microseconds()) / 1000.0
	trace.Success = success
	trace.Error = errStr

	delete(rn.activeTraces, logIndex)

	// Keep most recent 50 traces
	rn.recentTraces = append([]OperationTrace{*trace}, rn.recentTraces...)
	if len(rn.recentTraces) > 50 {
		rn.recentTraces = rn.recentTraces[:50]
	}
}

// GetOperationTraces returns the recent completed operation traces.
func (rn *RaftNode) GetOperationTraces() []OperationTrace {
	rn.traceMu.RLock()
	defer rn.traceMu.RUnlock()

	res := make([]OperationTrace, len(rn.recentTraces))
	copy(res, rn.recentTraces)
	return res
}
