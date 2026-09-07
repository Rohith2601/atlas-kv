// Package simulator provides a fault-injection framework for testing Raft resilience.
package simulator

import (
	"fmt"
	"sync"
)

// PartitionController manages simulated network connectivity between Raft nodes.
type PartitionController struct {
	mu         sync.RWMutex
	partitions map[string]int // nodeID -> partition group index
	disabled   bool           // when false, all nodes can communicate freely
}

// NewPartitionController creates a new partition controller.
func NewPartitionController() *PartitionController {
	return &PartitionController{
		partitions: make(map[string]int),
		disabled:   true,
	}
}

// SetPartitions splits nodes into isolated network groups.
// Nodes in the same group can communicate; nodes in different groups cannot.
// Example: SetPartitions([][]string{{"node1", "node2"}, {"node3"}})
func (pc *PartitionController) SetPartitions(groups [][]string) {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	pc.partitions = make(map[string]int)
	for groupIdx, group := range groups {
		for _, nodeID := range group {
			pc.partitions[nodeID] = groupIdx
		}
	}
	pc.disabled = false
}

// Heal restores full connectivity among all nodes.
func (pc *PartitionController) Heal() {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	pc.partitions = make(map[string]int)
	pc.disabled = true
}

// CanCommunicate returns true if fromNode can send network packets to toNode.
func (pc *PartitionController) CanCommunicate(fromNode, toNode string) bool {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	if pc.disabled {
		return true
	}

	fromGroup, fromExists := pc.partitions[fromNode]
	toGroup, toExists := pc.partitions[toNode]

	if !fromExists || !toExists {
		return false // Unassigned nodes are isolated
	}

	return fromGroup == toGroup
}

// String returns a human-readable representation of active partitions.
func (pc *PartitionController) String() string {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	if pc.disabled {
		return "Partitions: None (Fully Connected)"
	}

	groups := make(map[int][]string)
	for node, grp := range pc.partitions {
		groups[grp] = append(groups[grp], node)
	}

	res := "Active Partitions: "
	for grp, nodes := range groups {
		res += fmt.Sprintf("[Group %d: %v] ", grp, nodes)
	}
	return res
}
