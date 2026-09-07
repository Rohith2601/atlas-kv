package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/rohith/atlas-kv/kv"
	"github.com/rohith/atlas-kv/raft"
	"github.com/rohith/atlas-kv/storage"
	"github.com/rohith/atlas-kv/transport"
)

func main() {
	var (
		nodeID   = flag.String("id", "node1", "Unique node ID in the Raft cluster")
		rpcAddr  = flag.String("addr", "localhost:9001", "TCP address for internal Raft RPCs")
		httpAddr = flag.String("http", "localhost:8001", "HTTP address for client REST API")
		peersRaw = flag.String("peers", "node1=localhost:9001,node2=localhost:9002,node3=localhost:9003", "Comma-separated list of peer_id=rpc_addr")
		dataDir  = flag.String("data", "", "Directory for WAL and snapshot persistence (defaults to ./data/<node-id>)")
	)
	flag.Parse()

	if *dataDir == "" {
		*dataDir = fmt.Sprintf("./data/%s", *nodeID)
	}

	logger := raft.NewLogger(*nodeID)
	logger.Infof("Initializing AtlasKV node %s", *nodeID)

	// Parse peers
	peerMap := make(map[string]string)
	if *peersRaw != "" {
		for _, pair := range strings.Split(*peersRaw, ",") {
			parts := strings.Split(strings.TrimSpace(pair), "=")
			if len(parts) == 2 {
				peerMap[parts[0]] = parts[1]
			}
		}
	}

	// Always ensure self is in the configuration
	peerMap[*nodeID] = *rpcAddr
	clusterConfig := &raft.ClusterConfig{Servers: peerMap}

	// 1. Initialize persistent storage
	store, err := storage.NewFileStorage(*dataDir)
	if err != nil {
		logger.Errorf("Failed to open storage in %s: %v", *dataDir, err)
		os.Exit(1)
	}
	defer store.Close()

	// 2. Initialize communication layers
	tcpTransport := transport.NewTCPTransport()
	defer tcpTransport.Close()

	applyCh := make(chan raft.ApplyMsg, 1024)

	// 3. Initialize State Machine
	sm := kv.NewStateMachine(*nodeID, applyCh)

	// 4. Initialize Raft Node
	raftNode := raft.NewRaftNode(*nodeID, clusterConfig, tcpTransport, store, applyCh)
	sm.SetRaftNode(raftNode)

	// 5. Initialize RPC Server
	rpcServer := transport.NewRPCServer(raftNode, logger)
	if err := rpcServer.Start(*rpcAddr); err != nil {
		logger.Errorf("Failed to start RPC server on %s: %v", *rpcAddr, err)
		os.Exit(1)
	}
	defer rpcServer.Stop()

	// 6. Initialize HTTP API Server
	httpServer := kv.NewHTTPServer(*nodeID, *httpAddr, raftNode, sm)
	httpServer.SetSimulator(tcpTransport, rpcServer)
	if err := httpServer.Start(); err != nil {
		logger.Errorf("Failed to start HTTP server on %s: %v", *httpAddr, err)
		os.Exit(1)
	}
	defer httpServer.Stop()

	// Start consumers and consensus engine
	sm.Start()
	defer sm.Stop()

	if err := raftNode.Start(); err != nil {
		logger.Errorf("Failed to start Raft engine: %v", err)
		os.Exit(1)
	}
	defer raftNode.Stop()

	logger.Infof("AtlasKV cluster node %s is ONLINE", *nodeID)
	logger.Infof("  Raft Internal RPC: %s", *rpcAddr)
	logger.Infof("  Client HTTP API:   %s", *httpAddr)
	logger.Infof("  Storage directory: %s", *dataDir)

	// Handle graceful shutdown signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	logger.Infof("Received termination signal. Gracefully shutting down...")
}
