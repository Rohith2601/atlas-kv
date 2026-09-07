package simulator

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/rohith/atlas-kv/kv"
	"github.com/rohith/atlas-kv/raft"
	"github.com/rohith/atlas-kv/storage"
)

// SimulatedTransport wraps communication with partition control and latency injection.
type SimulatedTransport struct {
	mu         sync.RWMutex
	fromNodeID string
	partitions *PartitionController
	faults     *NetworkFaultConfig
	nodes      map[string]*SimulatedNode
}

// SimulatedNode holds all components of a single simulated node.
type SimulatedNode struct {
	mu        sync.RWMutex
	ID        string
	Raft      *raft.RaftNode
	Storage   *storage.FileStorage
	SM        *kv.StateMachine
	ApplyCh   chan raft.ApplyMsg
	DataDir   string
	isRunning bool
}

func (n *SimulatedNode) running() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.isRunning
}

func (n *SimulatedNode) setRunning(running bool) {
	n.mu.Lock()
	n.isRunning = running
	n.mu.Unlock()
}

func (n *SimulatedNode) state() raft.NodeState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if !n.isRunning {
		return raft.Follower
	}
	return n.Raft.State()
}

func (n *SimulatedNode) requestVote(args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if !n.isRunning {
		return nil, fmt.Errorf("node %s is down", n.ID)
	}
	return n.Raft.HandleRequestVote(args), nil
}

func (n *SimulatedNode) appendEntries(args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if !n.isRunning {
		return nil, fmt.Errorf("node %s is down", n.ID)
	}
	return n.Raft.HandleAppendEntries(args), nil
}

func (n *SimulatedNode) installSnapshot(args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if !n.isRunning {
		return nil, fmt.Errorf("node %s is down", n.ID)
	}
	return n.Raft.HandleInstallSnapshot(args), nil
}

// ClusterSimulator manages a full multi-node in-process cluster for automated testing.
type ClusterSimulator struct {
	mu         sync.RWMutex
	nodes      map[string]*SimulatedNode
	config     *raft.ClusterConfig
	partitions *PartitionController
	faults     *NetworkFaultConfig
	baseDir    string
}

// NewClusterSimulator initializes an in-process cluster simulator.
func NewClusterSimulator(nodeIDs []string, baseDir string) (*ClusterSimulator, error) {
	_ = os.RemoveAll(baseDir)
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, err
	}

	servers := make(map[string]string)
	for _, id := range nodeIDs {
		servers[id] = "sim://" + id
	}

	cfg := &raft.ClusterConfig{Servers: servers}
	pc := NewPartitionController()
	nfc := NewNetworkFaultConfig()

	sim := &ClusterSimulator{
		nodes:      make(map[string]*SimulatedNode),
		config:     cfg,
		partitions: pc,
		faults:     nfc,
		baseDir:    baseDir,
	}

	for _, id := range nodeIDs {
		nodeDir := filepath.Join(baseDir, id)
		store, err := storage.NewFileStorage(nodeDir)
		if err != nil {
			return nil, fmt.Errorf("create storage for %s: %w", id, err)
		}

		applyCh := make(chan raft.ApplyMsg, 512)
		sm := kv.NewStateMachine(id, applyCh)

		transport := &SimulatedTransport{
			fromNodeID: id,
			partitions: pc,
			faults:     nfc,
			nodes:      sim.nodes,
		}

		rn := raft.NewRaftNode(id, cfg, transport, store, applyCh)
		sm.SetRaftNode(rn)

		sim.nodes[id] = &SimulatedNode{
			ID:        id,
			Raft:      rn,
			Storage:   store,
			SM:        sm,
			ApplyCh:   applyCh,
			DataDir:   nodeDir,
			isRunning: false,
		}
	}

	return sim, nil
}

// StartCluster starts all nodes in the simulated cluster.
func (cs *ClusterSimulator) StartCluster() error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	for _, node := range cs.nodes {
		if !node.running() {
			node.SM.Start()
			if err := node.Raft.Start(); err != nil {
				return err
			}
			node.setRunning(true)
		}
	}
	return nil
}

// StopCluster shuts down all running nodes.
func (cs *ClusterSimulator) StopCluster() {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	for _, node := range cs.nodes {
		if node.running() {
			node.setRunning(false)
			node.Raft.Stop()
			node.SM.Stop()
			_ = node.Storage.Close()
		}
	}
}

// KillNode simulates an abrupt crash of a single node.
func (cs *ClusterSimulator) KillNode(id string) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	node, exists := cs.nodes[id]
	if !exists {
		return fmt.Errorf("node %s does not exist", id)
	}
	if !node.running() {
		return nil
	}

	node.setRunning(false)
	node.Raft.Stop()
	node.SM.Stop()
	_ = node.Storage.Close()
	return nil
}

// RestartNode simulates a node rebooting from persistent storage and rejoining.
func (cs *ClusterSimulator) RestartNode(id string) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	node, exists := cs.nodes[id]
	if !exists {
		return fmt.Errorf("node %s does not exist", id)
	}
	if node.running() {
		return fmt.Errorf("node %s is already running", id)
	}

	// Reopen storage
	store, err := storage.NewFileStorage(node.DataDir)
	if err != nil {
		return fmt.Errorf("reopen storage: %w", err)
	}

	applyCh := make(chan raft.ApplyMsg, 512)
	sm := kv.NewStateMachine(id, applyCh)

	transport := &SimulatedTransport{
		fromNodeID: id,
		partitions: cs.partitions,
		faults:     cs.faults,
		nodes:      cs.nodes,
	}

	rn := raft.NewRaftNode(id, cs.config, transport, store, applyCh)
	sm.SetRaftNode(rn)

	sm.Start()
	if err := rn.Start(); err != nil {
		return err
	}
	node.mu.Lock()
	node.Raft = rn
	node.Storage = store
	node.SM = sm
	node.ApplyCh = applyCh
	node.isRunning = true
	node.mu.Unlock()

	return nil
}

// Leader returns the ID of the current leader, or empty string if none.
func (cs *ClusterSimulator) Leader() string {
	cs.mu.RLock()
	defer cs.mu.RUnlock()

	for id, node := range cs.nodes {
		if node.state() == raft.Leader {
			return id
		}
	}
	return ""
}

// Partitions returns the partition controller.
func (cs *ClusterSimulator) Partitions() *PartitionController {
	return cs.partitions
}

// Faults returns the network fault configuration.
func (cs *ClusterSimulator) Faults() *NetworkFaultConfig {
	return cs.faults
}

// GetNode returns a simulated node by ID.
func (cs *ClusterSimulator) GetNode(id string) *SimulatedNode {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.nodes[id]
}

// ---------------------------------------------------------------------------
// Simulated Transport Implementation
// ---------------------------------------------------------------------------

func (st *SimulatedTransport) SendRequestVote(peerAddr string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	st.faults.Delay()
	if st.faults.ShouldDrop() {
		return nil, fmt.Errorf("simulated packet drop")
	}

	targetNodeID := parseNodeIDFromAddr(peerAddr)
	if !st.partitions.CanCommunicate(st.fromNodeID, targetNodeID) {
		return nil, fmt.Errorf("network partition: %s cannot reach %s", st.fromNodeID, targetNodeID)
	}

	target := st.nodes[targetNodeID]
	if target == nil {
		return nil, fmt.Errorf("node %s is down", targetNodeID)
	}

	reply, err := target.requestVote(args)
	if err != nil {
		return nil, err
	}
	if st.faults.ShouldDuplicate() {
		go target.requestVote(args)
	}
	return reply, nil
}

func (st *SimulatedTransport) SendAppendEntries(peerAddr string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	st.faults.Delay()
	if st.faults.ShouldDrop() {
		return nil, fmt.Errorf("simulated packet drop")
	}

	targetNodeID := parseNodeIDFromAddr(peerAddr)
	if !st.partitions.CanCommunicate(st.fromNodeID, targetNodeID) {
		return nil, fmt.Errorf("network partition: %s cannot reach %s", st.fromNodeID, targetNodeID)
	}

	target := st.nodes[targetNodeID]
	if target == nil {
		return nil, fmt.Errorf("node %s is down", targetNodeID)
	}

	reply, err := target.appendEntries(args)
	if err != nil {
		return nil, err
	}
	if st.faults.ShouldDuplicate() {
		go target.appendEntries(args)
	}
	return reply, nil
}

func (st *SimulatedTransport) SendInstallSnapshot(peerAddr string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	st.faults.Delay()
	if st.faults.ShouldDrop() {
		return nil, fmt.Errorf("simulated packet drop")
	}

	targetNodeID := parseNodeIDFromAddr(peerAddr)
	if !st.partitions.CanCommunicate(st.fromNodeID, targetNodeID) {
		return nil, fmt.Errorf("network partition: %s cannot reach %s", st.fromNodeID, targetNodeID)
	}

	target := st.nodes[targetNodeID]
	if target == nil {
		return nil, fmt.Errorf("node %s is down", targetNodeID)
	}

	reply, err := target.installSnapshot(args)
	if err != nil {
		return nil, err
	}
	if st.faults.ShouldDuplicate() {
		go target.installSnapshot(args)
	}
	return reply, nil
}

func parseNodeIDFromAddr(addr string) string {
	// "sim://node1" -> "node1"
	if len(addr) > 6 && addr[:6] == "sim://" {
		return addr[6:]
	}
	return addr
}
