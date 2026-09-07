package raft_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rohith/atlas-kv/kv"
	"github.com/rohith/atlas-kv/raft"
	"github.com/rohith/atlas-kv/simulator"
)

func TestClusterLeaderElection(t *testing.T) {
	baseDir := filepath.Join(os.TempDir(), "atlaskv-test-election")
	sim, err := simulator.NewClusterSimulator([]string{"node1", "node2", "node3"}, baseDir)
	if err != nil {
		t.Fatalf("init simulator: %v", err)
	}
	defer sim.StopCluster()

	if err := sim.StartCluster(); err != nil {
		t.Fatalf("start cluster: %v", err)
	}

	// Allow election time
	time.Sleep(1 * time.Second)

	leaderID := sim.Leader()
	if leaderID == "" {
		t.Fatalf("expected a leader to be elected, but no leader found")
	}

	t.Logf("Elected Leader: %s", leaderID)
}

func TestSingleNodeClusterCommitsProposal(t *testing.T) {
	baseDir := filepath.Join(os.TempDir(), "atlaskv-test-single-node")
	sim, err := simulator.NewClusterSimulator([]string{"node1"}, baseDir)
	if err != nil {
		t.Fatalf("init simulator: %v", err)
	}
	defer sim.StopCluster()

	if err := sim.StartCluster(); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	time.Sleep(750 * time.Millisecond)

	node := sim.GetNode("node1")
	if node.Raft.State() != raft.Leader {
		t.Fatalf("single node did not become leader; state=%s", node.Raft.State())
	}

	command, err := (&kv.Command{Op: kv.OpPut, Key: "solo", Value: "committed"}).Encode()
	if err != nil {
		t.Fatalf("encode command: %v", err)
	}
	if _, err := node.Raft.Propose(command); err != nil {
		t.Fatalf("single-node proposal did not commit: %v", err)
	}

	value, found := node.SM.Get("solo")
	if !found || value != "committed" {
		t.Fatalf("expected committed value, got %q (found=%v)", value, found)
	}
}

func TestCommittedConfigEntryUpdatesMembership(t *testing.T) {
	baseDir := filepath.Join(os.TempDir(), "atlaskv-test-config-entry")
	sim, err := simulator.NewClusterSimulator([]string{"node1"}, baseDir)
	if err != nil {
		t.Fatalf("init simulator: %v", err)
	}
	defer sim.StopCluster()

	if err := sim.StartCluster(); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	time.Sleep(750 * time.Millisecond)

	node := sim.GetNode("node1")
	if err := node.Raft.AddServer("node2", "sim://node2"); err != nil {
		t.Fatalf("commit add-server configuration entry: %v", err)
	}
	if _, found := node.Raft.Config().Servers["node2"]; !found {
		t.Fatal("committed configuration entry did not update membership")
	}
}

func TestClusterLogReplication(t *testing.T) {
	baseDir := filepath.Join(os.TempDir(), "atlaskv-test-rep")
	sim, err := simulator.NewClusterSimulator([]string{"node1", "node2", "node3"}, baseDir)
	if err != nil {
		t.Fatalf("init simulator: %v", err)
	}
	defer sim.StopCluster()

	if err := sim.StartCluster(); err != nil {
		t.Fatalf("start cluster: %v", err)
	}

	time.Sleep(1 * time.Second)

	leaderID := sim.Leader()
	if leaderID == "" {
		t.Fatalf("no leader elected")
	}

	leaderNode := sim.GetNode(leaderID)

	// Propose a PUT command through the leader's Raft node
	cmd := &kv.Command{Op: kv.OpPut, Key: "replicated_key", Value: "42"}
	cmdBytes, _ := cmd.Encode()

	index, err := leaderNode.Raft.Propose(cmdBytes)
	if err != nil {
		t.Fatalf("propose failed: %v", err)
	}
	if index == 0 {
		t.Fatalf("expected valid log index, got 0")
	}

	time.Sleep(500 * time.Millisecond)

	// Check that value is applied in all nodes
	for _, id := range []string{"node1", "node2", "node3"} {
		node := sim.GetNode(id)
		val, found := node.SM.Get("replicated_key")
		if !found || val != "42" {
			t.Errorf("node %s did not apply replicated value: got %q (found: %v)", id, val, found)
		}
	}
}

func TestLeaderFailover(t *testing.T) {
	baseDir := filepath.Join(os.TempDir(), "atlaskv-test-failover")
	sim, err := simulator.NewClusterSimulator([]string{"node1", "node2", "node3"}, baseDir)
	if err != nil {
		t.Fatalf("init simulator: %v", err)
	}
	defer sim.StopCluster()

	if err := sim.StartCluster(); err != nil {
		t.Fatalf("start cluster: %v", err)
	}

	time.Sleep(1 * time.Second)
	firstLeader := sim.Leader()
	if firstLeader == "" {
		t.Fatalf("no initial leader")
	}

	t.Logf("Initial leader is %s. Killing it...", firstLeader)

	// Kill current leader
	if err := sim.KillNode(firstLeader); err != nil {
		t.Fatalf("failed to kill leader: %v", err)
	}

	// Wait for failover election
	time.Sleep(1500 * time.Millisecond)

	newLeader := sim.Leader()
	if newLeader == "" {
		t.Fatalf("failed to elect new leader after old leader killed")
	}
	if newLeader == firstLeader {
		t.Fatalf("killed leader cannot be elected new leader")
	}

	t.Logf("New leader successfully elected: %s", newLeader)

	// Verify writes still succeed on the surviving majority
	leaderNode := sim.GetNode(newLeader)
	cmd := &kv.Command{Op: kv.OpPut, Key: "after_failover", Value: "works"}
	cmdBytes, _ := cmd.Encode()

	_, err = leaderNode.Raft.Propose(cmdBytes)
	if err != nil {
		t.Fatalf("propose after failover failed: %v", err)
	}

	time.Sleep(300 * time.Millisecond)

	val, found := leaderNode.SM.Get("after_failover")
	if !found || val != "works" {
		t.Fatalf("expected 'after_failover'='works', got %q", val)
	}
}

func TestNetworkPartitionMajorityMinority(t *testing.T) {
	baseDir := filepath.Join(os.TempDir(), "atlaskv-test-partition")
	sim, err := simulator.NewClusterSimulator([]string{"node1", "node2", "node3"}, baseDir)
	if err != nil {
		t.Fatalf("init simulator: %v", err)
	}
	defer sim.StopCluster()

	if err := sim.StartCluster(); err != nil {
		t.Fatalf("start cluster: %v", err)
	}

	time.Sleep(1 * time.Second)
	leaderID := sim.Leader()
	if leaderID == "" {
		t.Fatalf("no initial leader")
	}

	// Isolate the leader into a minority partition [leader] vs [other two]
	var followers []string
	for _, id := range []string{"node1", "node2", "node3"} {
		if id != leaderID {
			followers = append(followers, id)
		}
	}

	t.Logf("Partitioning cluster: Minority=[%s], Majority=%v", leaderID, followers)
	sim.Partitions().SetPartitions([][]string{{leaderID}, followers})

	// Wait for majority side to elect a new leader
	time.Sleep(1500 * time.Millisecond)

	majorityLeader := ""
	for _, id := range followers {
		if sim.GetNode(id).Raft.State() == raft.Leader {
			majorityLeader = id
			break
		}
	}

	if majorityLeader == "" {
		t.Fatalf("expected majority side to elect a leader, but none found")
	}
	t.Logf("Majority partition elected leader: %s", majorityLeader)

	// Write to majority partition
	mNode := sim.GetNode(majorityLeader)
	cmd := &kv.Command{Op: kv.OpPut, Key: "partition_key", Value: "majority_win"}
	cmdBytes, _ := cmd.Encode()

	_, err = mNode.Raft.Propose(cmdBytes)
	if err != nil {
		t.Fatalf("write to majority partition failed: %v", err)
	}

	// Heal partition
	t.Log("Healing partition...")
	sim.Partitions().Heal()
	time.Sleep(1 * time.Second)

	// Verify old leader caught up with majority log
	oldLeaderNode := sim.GetNode(leaderID)
	val, found := oldLeaderNode.SM.Get("partition_key")
	if !found || val != "majority_win" {
		t.Fatalf("old leader did not catch up after partition healed: got %q (found: %v)", val, found)
	}
	t.Log("Partition healed and state successfully converged across all nodes!")
}
