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

// TCPTransport implements raft.Transport using TCP connections.
type TCPTransport struct {
}

// NewTCPTransport creates a new TCP transport.
func NewTCPTransport() *TCPTransport {
	return &TCPTransport{}
}

// getConn opens a dedicated connection for one RPC.
//
// Raft sends heartbeats, replication, and ReadIndex probes concurrently. A
// shared net.Conn would let those goroutines interleave bytes and corrupt the
// gob stream. Keeping an RPC connection short-lived makes each request/response
// exchange independent and preserves the transport's concurrency contract.
func (t *TCPTransport) getConn(addr string) (net.Conn, error) {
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
