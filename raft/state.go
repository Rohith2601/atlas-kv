// Package raft implements the Raft consensus protocol from scratch.
//
// This implementation covers: leader election, log replication, snapshots,
// membership changes, and linearizable reads. No external Raft library is used.
//
// Reference: "In Search of an Understandable Consensus Algorithm (Extended Version)"
// by Diego Ongaro and John Ousterhout, 2014.
package raft

import (
	"fmt"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const (
	// HeartbeatInterval is how often the leader sends heartbeats.
	// Must be much less than ElectionTimeoutMin.
	HeartbeatInterval = 50 * time.Millisecond

	// ElectionTimeoutMin and ElectionTimeoutMax define the range for
	// randomized election timeouts. A follower that doesn't hear from the
	// leader within this window starts an election.
	ElectionTimeoutMin = 300 * time.Millisecond
	ElectionTimeoutMax = 500 * time.Millisecond

	// MaxLogEntriesPerRPC limits the number of log entries sent in a single
	// AppendEntries RPC to avoid overly large messages.
	MaxLogEntriesPerRPC = 100

	// SnapshotThreshold triggers snapshot creation when the log grows beyond
	// this many entries past the last snapshot.
	SnapshotThreshold = 10000

	// RPCTimeout is the maximum time to wait for an RPC response.
	RPCTimeout = 500 * time.Millisecond

	// None indicates no vote has been cast.
	None = ""
)

// ---------------------------------------------------------------------------
// Node State
// ---------------------------------------------------------------------------

// NodeState represents the current role of a Raft node.
type NodeState int

const (
	Follower  NodeState = iota // Default state. Receives log entries from leader.
	Candidate                  // Attempting to become leader via election.
	Leader                     // Accepts client requests, replicates log.
)

// String returns a human-readable state name.
func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// ---------------------------------------------------------------------------
// Entry Types
// ---------------------------------------------------------------------------

// EntryType distinguishes normal commands from configuration changes.
type EntryType int

const (
	EntryNormal EntryType = iota // Regular KV command (PUT/GET/DELETE)
	EntryConfig                  // Cluster membership change
	EntryNoop                    // No-op entry committed by new leader
)

// ---------------------------------------------------------------------------
// Log Entry
// ---------------------------------------------------------------------------

// LogEntry is a single entry in the replicated Raft log.
type LogEntry struct {
	Index   uint64    // 1-indexed position in the log
	Term    uint64    // Term when the entry was created
	Type    EntryType // Entry type (normal, config, noop)
	Command []byte    // Serialized command (opaque to Raft)
}

// String returns a compact representation for logging.
func (e LogEntry) String() string {
	return fmt.Sprintf("[idx=%d term=%d type=%d len=%d]", e.Index, e.Term, e.Type, len(e.Command))
}

// ---------------------------------------------------------------------------
// RPC Message Types
// ---------------------------------------------------------------------------

// RequestVoteArgs is sent by candidates to request votes from peers.
type RequestVoteArgs struct {
	Term         uint64 // Candidate's current term
	CandidateID  string // ID of the candidate requesting the vote
	LastLogIndex uint64 // Index of candidate's last log entry
	LastLogTerm  uint64 // Term of candidate's last log entry
}

// RequestVoteReply is the response to a RequestVote RPC.
type RequestVoteReply struct {
	Term        uint64 // Responder's current term (for candidate to update)
	VoteGranted bool   // True if the responder grants its vote
}

// AppendEntriesArgs is sent by the leader to replicate log entries and
// serve as heartbeats (when Entries is empty).
type AppendEntriesArgs struct {
	Term         uint64     // Leader's current term
	LeaderID     string     // Leader's node ID (so followers can redirect clients)
	PrevLogIndex uint64     // Index of log entry immediately preceding new ones
	PrevLogTerm  uint64     // Term of prevLogIndex entry
	Entries      []LogEntry // Log entries to replicate (empty for heartbeat)
	LeaderCommit uint64     // Leader's commit index
}

// AppendEntriesReply is the response to an AppendEntries RPC.
type AppendEntriesReply struct {
	Term          uint64 // Responder's current term
	Success       bool   // True if follower's log matched prevLogIndex/prevLogTerm
	ConflictIndex uint64 // Optimization: first index of the conflicting term
	ConflictTerm  uint64 // Optimization: term of the conflicting entry
}

// InstallSnapshotArgs is sent by the leader to bring a lagging follower
// up to date by sending a complete snapshot.
type InstallSnapshotArgs struct {
	Term              uint64 // Leader's current term
	LeaderID          string // Leader's node ID
	LastIncludedIndex uint64 // Index of last entry in the snapshot
	LastIncludedTerm  uint64 // Term of last entry in the snapshot
	Data              []byte // Raw snapshot data (serialized state machine)
	Config            []byte // Serialized cluster configuration
}

// InstallSnapshotReply is the response to an InstallSnapshot RPC.
type InstallSnapshotReply struct {
	Term uint64 // Responder's current term
}

// ---------------------------------------------------------------------------
// Apply Message
// ---------------------------------------------------------------------------

// ApplyMsg is sent from the Raft layer to the state machine (KV store)
// when a log entry has been committed and should be applied.
type ApplyMsg struct {
	CommandValid bool      // True for normal committed entries
	Command      []byte    // Serialized command
	CommandIndex uint64    // Log index of the committed entry
	CommandTerm  uint64    // Term of the committed entry
	CommandType  EntryType // Normal command, configuration change, or no-op

	// Snapshot fields (when CommandValid is false and SnapshotValid is true)
	SnapshotValid bool   // True when this message carries a snapshot
	SnapshotData  []byte // Serialized state machine snapshot
	SnapshotIndex uint64 // Last included index
	SnapshotTerm  uint64 // Last included term
}

// ---------------------------------------------------------------------------
// Proposal
// ---------------------------------------------------------------------------

// Proposal represents a client request to be replicated through Raft.
type Proposal struct {
	Command  []byte          // Serialized command
	ResultCh chan PropResult // Channel to notify the caller of the result
}

// PropResult is the outcome of a proposal.
type PropResult struct {
	Index uint64 // Log index where the command was committed
	Term  uint64 // Term when the command was committed
	Err   error  // Non-nil if the proposal failed
}

// ---------------------------------------------------------------------------
// Raft Operation Timeline Tracing
// ---------------------------------------------------------------------------

// OperationTimelineStep records one verified phase of a Raft operation.
type OperationTimelineStep struct {
	Step        int       `json:"step"`
	Stage       string    `json:"stage"`
	Description string    `json:"description"`
	Timestamp   time.Time `json:"timestamp"`
	NodeID      string    `json:"node_id,omitempty"`
	LogIndex    uint64    `json:"log_index,omitempty"`
	Term        uint64    `json:"term,omitempty"`
	Details     string    `json:"details,omitempty"`
}

// OperationTrace represents the complete, real lifecycle of a replicated Raft write.
type OperationTrace struct {
	ID         string                  `json:"id"`
	Key        string                  `json:"key,omitempty"`
	Op         string                  `json:"op,omitempty"`
	Term       uint64                  `json:"term"`
	LogIndex   uint64                  `json:"log_index"`
	LeaderID   string                  `json:"leader_id"`
	StartTime  time.Time               `json:"start_time"`
	EndTime    time.Time               `json:"end_time"`
	DurationMS float64                 `json:"duration_ms"`
	Steps      []OperationTimelineStep `json:"steps"`
	Success    bool                    `json:"success"`
	Error      string                  `json:"error,omitempty"`
}

// ---------------------------------------------------------------------------
// Read Index Request
// ---------------------------------------------------------------------------

// ReadIndexRequest is used for linearizable reads.
type ReadIndexRequest struct {
	ReadIndex uint64     // commitIndex at the time the read was requested
	ResultCh  chan error // Notified when the read can be safely served
}

// ---------------------------------------------------------------------------
// Cluster Configuration
// ---------------------------------------------------------------------------

// ClusterConfig represents the current cluster membership.
type ClusterConfig struct {
	Servers map[string]string // nodeID → address
}

// Clone returns a deep copy of the cluster configuration.
func (c *ClusterConfig) Clone() *ClusterConfig {
	clone := &ClusterConfig{
		Servers: make(map[string]string, len(c.Servers)),
	}
	for k, v := range c.Servers {
		clone.Servers[k] = v
	}
	return clone
}

// Quorum returns the number of nodes required for a majority.
func (c *ClusterConfig) Quorum() int {
	return len(c.Servers)/2 + 1
}

// ---------------------------------------------------------------------------
// Transport Interface
// ---------------------------------------------------------------------------

// Transport defines the interface for sending RPCs between Raft nodes.
// This abstraction allows swapping TCP/gRPC/in-memory transports.
type Transport interface {
	// SendRequestVote sends a RequestVote RPC to the specified peer.
	SendRequestVote(peerAddr string, args *RequestVoteArgs) (*RequestVoteReply, error)

	// SendAppendEntries sends an AppendEntries RPC to the specified peer.
	SendAppendEntries(peerAddr string, args *AppendEntriesArgs) (*AppendEntriesReply, error)

	// SendInstallSnapshot sends an InstallSnapshot RPC to the specified peer.
	SendInstallSnapshot(peerAddr string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// ---------------------------------------------------------------------------
// Storage Interface
// ---------------------------------------------------------------------------

// Storage defines the interface for durable Raft state persistence.
type Storage interface {
	// SaveRaftState persists currentTerm and votedFor.
	SaveRaftState(term uint64, votedFor string) error

	// LoadRaftState loads the persisted currentTerm and votedFor.
	LoadRaftState() (term uint64, votedFor string, err error)

	// AppendLogEntries appends entries to the durable log.
	AppendLogEntries(entries []LogEntry) error

	// LoadLogEntries loads all log entries from durable storage.
	LoadLogEntries() ([]LogEntry, error)

	// TruncateLogAfter removes all log entries after the given index (exclusive).
	TruncateLogAfter(index uint64) error

	// TruncateLogBefore removes all log entries before the given index (inclusive).
	// Used after snapshotting.
	TruncateLogBefore(index uint64) error

	// SaveSnapshot saves a snapshot to durable storage.
	SaveSnapshot(lastIndex, lastTerm uint64, config []byte, data []byte) error

	// LoadSnapshot loads the latest snapshot. Returns nil data if no snapshot exists.
	LoadSnapshot() (lastIndex, lastTerm uint64, config []byte, data []byte, err error)
}

// ---------------------------------------------------------------------------
// Logger
// ---------------------------------------------------------------------------

// Logger provides structured logging for the Raft node.
type Logger struct {
	mu     sync.Mutex
	nodeID string
}

// NewLogger creates a logger prefixed with the node ID.
func NewLogger(nodeID string) *Logger {
	return &Logger{nodeID: nodeID}
}

// Infof logs an informational message.
func (l *Logger) Infof(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("[%s] [%s] INFO  %s\n",
		time.Now().Format("15:04:05.000"), l.nodeID, msg)
}

// Warnf logs a warning message.
func (l *Logger) Warnf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("[%s] [%s] WARN  %s\n",
		time.Now().Format("15:04:05.000"), l.nodeID, msg)
}

// Errorf logs an error message.
func (l *Logger) Errorf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("[%s] [%s] ERROR %s\n",
		time.Now().Format("15:04:05.000"), l.nodeID, msg)
}

// Debugf logs a debug message.
func (l *Logger) Debugf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("[%s] [%s] DEBUG %s\n",
		time.Now().Format("15:04:05.000"), l.nodeID, msg)
}
