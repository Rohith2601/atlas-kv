package transport

import (
	"encoding/gob"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/rohith/atlas-kv/raft"
)

// ---------------------------------------------------------------------------
// TCP RPC Server (receives RPCs from peers)
// ---------------------------------------------------------------------------

// RPCServer listens for incoming Raft RPCs over TCP.
type RPCServer struct {
	listener net.Listener
	node     *raft.RaftNode
	logger   *raft.Logger
	wg       sync.WaitGroup
	stopCh   chan struct{}
	faultMu  sync.RWMutex
	paused   bool
}

// NewRPCServer creates a new RPC server that dispatches incoming RPCs
// to the given Raft node.
func NewRPCServer(node *raft.RaftNode, logger *raft.Logger) *RPCServer {
	return &RPCServer{
		node:   node,
		logger: logger,
		stopCh: make(chan struct{}),
	}
}

// SetPaused toggles incoming RPC handling (simulating a crashed or paused node).
func (s *RPCServer) SetPaused(paused bool) {
	s.faultMu.Lock()
	defer s.faultMu.Unlock()
	s.paused = paused
}

// IsPaused returns true if the server is currently paused.
func (s *RPCServer) IsPaused() bool {
	s.faultMu.RLock()
	defer s.faultMu.RUnlock()
	return s.paused
}

// Start begins listening for incoming TCP connections on the given address.
func (s *RPCServer) Start(addr string) error {
	var err error
	s.listener, err = net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}

	s.logger.Infof("RPC server listening on %s", addr)

	s.wg.Add(1)
	go s.acceptLoop()

	return nil
}

// Stop gracefully shuts down the RPC server.
func (s *RPCServer) Stop() {
	close(s.stopCh)
	if s.listener != nil {
		s.listener.Close()
	}
	s.wg.Wait()
	s.logger.Infof("RPC server stopped")
}

// Address returns the listener's bound address. It is useful when a caller
// intentionally starts the server on port 0 and lets the OS select a port.
func (s *RPCServer) Address() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// acceptLoop accepts incoming TCP connections and spawns a handler
// goroutine for each connection.
func (s *RPCServer) acceptLoop() {
	defer s.wg.Done()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.stopCh:
				return // Expected: server is shutting down
			default:
				s.logger.Errorf("accept error: %v", err)
				continue
			}
		}

		s.wg.Add(1)
		go s.handleConnection(conn)
	}
}

// handleConnection reads and processes RPCs from a single TCP connection.
// Each connection can handle multiple sequential RPCs (connection reuse).
func (s *RPCServer) handleConnection(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()

	if s.IsPaused() {
		return
	}

	for {
		select {
		case <-s.stopCh:
			return
		default:
		}

		if s.IsPaused() {
			return
		}

		// Read RPC type (1 byte)
		typeBuf := make([]byte, 1)
		if _, err := io.ReadFull(conn, typeBuf); err != nil {
			if err != io.EOF {
				s.logger.Debugf("read rpc type: %v", err)
			}
			return
		}

		rpcType := typeBuf[0]

		switch rpcType {
		case RPCRequestVote:
			s.handleRequestVote(conn)
		case RPCAppendEntries:
			s.handleAppendEntries(conn)
		case RPCInstallSnapshot:
			s.handleInstallSnapshot(conn)
		default:
			// If an external HTTP scanner or port prober connects, do not spam warnings
			if rpcType == 'G' || rpcType == 'H' || rpcType == 'P' || rpcType == 'O' || rpcType == 'C' {
				s.logger.Debugf("non-Raft probe on RPC port: 0x%02x", rpcType)
			} else {
				s.logger.Warnf("unknown RPC type: 0x%02x", rpcType)
			}
			return
		}
	}
}

// handleRequestVote decodes a RequestVote RPC, dispatches to the Raft node,
// and encodes the reply.
func (s *RPCServer) handleRequestVote(conn net.Conn) {
	dec := gob.NewDecoder(conn)
	var args raft.RequestVoteArgs
	if err := dec.Decode(&args); err != nil {
		s.logger.Errorf("decode RequestVote args: %v", err)
		return
	}

	reply := s.node.HandleRequestVote(&args)

	enc := gob.NewEncoder(conn)
	if err := enc.Encode(reply); err != nil {
		s.logger.Errorf("encode RequestVote reply: %v", err)
	}
}

// handleAppendEntries decodes an AppendEntries RPC, dispatches to the Raft node,
// and encodes the reply.
func (s *RPCServer) handleAppendEntries(conn net.Conn) {
	dec := gob.NewDecoder(conn)
	var args raft.AppendEntriesArgs
	if err := dec.Decode(&args); err != nil {
		s.logger.Errorf("decode AppendEntries args: %v", err)
		return
	}

	reply := s.node.HandleAppendEntries(&args)

	enc := gob.NewEncoder(conn)
	if err := enc.Encode(reply); err != nil {
		s.logger.Errorf("encode AppendEntries reply: %v", err)
	}
}

// handleInstallSnapshot decodes an InstallSnapshot RPC, dispatches to the
// Raft node, and encodes the reply.
func (s *RPCServer) handleInstallSnapshot(conn net.Conn) {
	dec := gob.NewDecoder(conn)
	var args raft.InstallSnapshotArgs
	if err := dec.Decode(&args); err != nil {
		s.logger.Errorf("decode InstallSnapshot args: %v", err)
		return
	}

	reply := s.node.HandleInstallSnapshot(&args)

	enc := gob.NewEncoder(conn)
	if err := enc.Encode(reply); err != nil {
		s.logger.Errorf("encode InstallSnapshot reply: %v", err)
	}
}
