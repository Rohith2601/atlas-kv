// Package transport provides the TCP-based RPC layer for Raft node communication.
//
// The transport uses Go's encoding/gob for serialization over raw TCP connections.
// Each RPC is framed as: [1-byte type][gob-encoded payload]
//
// RPC Types:
//
//	0x01 = RequestVote
//	0x02 = AppendEntries
//	0x03 = InstallSnapshot
package transport

import (
	"encoding/gob"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/rohith/atlas-kv/raft"
)

// RPC type identifiers
const (
	RPCRequestVote     byte = 0x01
	RPCAppendEntries   byte = 0x02
	RPCInstallSnapshot byte = 0x03
)

// dialTimeout is the maximum time to establish a TCP connection.
const dialTimeout = 500 * time.Millisecond

// ---------------------------------------------------------------------------
// TCP Transport (Client Side - sends RPCs to peers)
// ---------------------------------------------------------------------------

// TCPTransport implements raft.Transport using TCP connections with optional fault injection.
type TCPTransport struct {
	faultMu      sync.RWMutex
	blockedPeers map[string]bool
	baseLatency  time.Duration
	dropRate     float64
	paused       bool
}

// NewTCPTransport creates a new TCP transport.
func NewTCPTransport() *TCPTransport {
	return &TCPTransport{
		blockedPeers: make(map[string]bool),
	}
}

// SetPaused enables or disables simulated node shutdown for outbound RPCs.
func (t *TCPTransport) SetPaused(paused bool) {
	t.faultMu.Lock()
	defer t.faultMu.Unlock()
	t.paused = paused
}

// IsPaused returns whether the transport is paused.
func (t *TCPTransport) IsPaused() bool {
	t.faultMu.RLock()
	defer t.faultMu.RUnlock()
	return t.paused
}

// SetPartition configures a set of blocked peer addresses.
func (t *TCPTransport) SetPartition(blocked []string) {
	t.faultMu.Lock()
	defer t.faultMu.Unlock()
	t.blockedPeers = make(map[string]bool, len(blocked))
	for _, addr := range blocked {
		t.blockedPeers[addr] = true
	}
}

// ClearPartitions removes all active partition blocks.
func (t *TCPTransport) ClearPartitions() {
	t.faultMu.Lock()
	defer t.faultMu.Unlock()
	t.blockedPeers = make(map[string]bool)
}

// SetLatency sets an artificial network delay for all RPCs.
func (t *TCPTransport) SetLatency(d time.Duration) {
	t.faultMu.Lock()
	defer t.faultMu.Unlock()
	t.baseLatency = d
}

// SetDropRate sets a packet drop probability between 0.0 and 1.0.
func (t *TCPTransport) SetDropRate(rate float64) {
	t.faultMu.Lock()
	defer t.faultMu.Unlock()
	t.dropRate = rate
}

// GetFaultStatus returns current fault parameters.
func (t *TCPTransport) GetFaultStatus() (bool, time.Duration, float64, []string) {
	t.faultMu.RLock()
	defer t.faultMu.RUnlock()
	blocked := make([]string, 0, len(t.blockedPeers))
	for p := range t.blockedPeers {
		blocked = append(blocked, p)
	}
	return t.paused, t.baseLatency, t.dropRate, blocked
}

// getConn opens a dedicated connection for one RPC with fault checks.
func (t *TCPTransport) getConn(addr string) (net.Conn, error) {
	t.faultMu.RLock()
	paused := t.paused
	isBlocked := t.blockedPeers[addr]
	latency := t.baseLatency
	dropRate := t.dropRate
	t.faultMu.RUnlock()

	if paused {
		return nil, fmt.Errorf("node is paused (simulated crash)")
	}
	if isBlocked {
		return nil, fmt.Errorf("network partition: destination %s unreachable", addr)
	}
	if dropRate > 0 && (float64(time.Now().UnixNano()%1000)/1000.0) < dropRate {
		return nil, fmt.Errorf("simulated packet drop to %s", addr)
	}
	if latency > 0 {
		time.Sleep(latency)
	}

	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	return conn, nil
}

// SendRequestVote sends a RequestVote RPC to the specified peer.
func (t *TCPTransport) SendRequestVote(peerAddr string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	conn, err := t.getConn(peerAddr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	// Set deadline for the entire RPC
	conn.SetDeadline(time.Now().Add(raft.RPCTimeout))

	// Send RPC type
	if _, err := conn.Write([]byte{RPCRequestVote}); err != nil {
		return nil, fmt.Errorf("write rpc type: %w", err)
	}

	// Encode and send args
	enc := gob.NewEncoder(conn)
	if err := enc.Encode(args); err != nil {
		return nil, fmt.Errorf("encode args: %w", err)
	}

	// Read response
	dec := gob.NewDecoder(conn)
	var reply raft.RequestVoteReply
	if err := dec.Decode(&reply); err != nil {
		return nil, fmt.Errorf("decode reply: %w", err)
	}

	return &reply, nil
}

// SendAppendEntries sends an AppendEntries RPC to the specified peer.
func (t *TCPTransport) SendAppendEntries(peerAddr string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	conn, err := t.getConn(peerAddr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	conn.SetDeadline(time.Now().Add(raft.RPCTimeout))

	if _, err := conn.Write([]byte{RPCAppendEntries}); err != nil {
		return nil, fmt.Errorf("write rpc type: %w", err)
	}

	enc := gob.NewEncoder(conn)
	if err := enc.Encode(args); err != nil {
		return nil, fmt.Errorf("encode args: %w", err)
	}

	dec := gob.NewDecoder(conn)
	var reply raft.AppendEntriesReply
	if err := dec.Decode(&reply); err != nil {
		return nil, fmt.Errorf("decode reply: %w", err)
	}

	return &reply, nil
}

// SendInstallSnapshot sends an InstallSnapshot RPC to the specified peer.
func (t *TCPTransport) SendInstallSnapshot(peerAddr string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	conn, err := t.getConn(peerAddr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	// Longer timeout for snapshots (they can be large)
	conn.SetDeadline(time.Now().Add(30 * time.Second))

	if _, err := conn.Write([]byte{RPCInstallSnapshot}); err != nil {
		return nil, fmt.Errorf("write rpc type: %w", err)
	}

	enc := gob.NewEncoder(conn)
	if err := enc.Encode(args); err != nil {
		return nil, fmt.Errorf("encode args: %w", err)
	}

	dec := gob.NewDecoder(conn)
	var reply raft.InstallSnapshotReply
	if err := dec.Decode(&reply); err != nil {
		return nil, fmt.Errorf("decode reply: %w", err)
	}

	return &reply, nil
}

// Close implements the transport lifecycle contract. RPC connections are
// short-lived, so there is no shared connection state to close.
func (t *TCPTransport) Close() {
}
