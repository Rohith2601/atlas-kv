package raft

import (
	"encoding/json"
	"errors"
)

// ---------------------------------------------------------------------------
// Membership Changes
// ---------------------------------------------------------------------------
//
// AtlasKV supports dynamic cluster membership changes using the single-server
// change model described in the Raft dissertation (Chapter 4).
//
// Safety invariant: Only one membership change can be in progress at a time.
// Each change is committed as a special EntryConfig log entry.
//
// Add server flow:
//   1. Client sends AddServer(nodeID, address) to the leader
//   2. Leader creates a ConfigChange command
//   3. Leader replicates it through Raft as a config entry
//   4. When committed, all nodes update their cluster configuration
//   5. New server starts receiving AppendEntries from the leader
//
// Remove server flow:
//   1. Client sends RemoveServer(nodeID) to the leader
//   2. Leader creates a ConfigChange command
//   3. Leader replicates it through Raft
//   4. When committed, all nodes remove the server from their configuration
//   5. If the leader removes itself, it steps down after committing
//
// The single-server model ensures that there is always a majority overlap
// between the old and new configurations, maintaining safety.

// ConfigChangeType indicates the type of membership change.
type ConfigChangeType int

const (
	ConfigAddServer    ConfigChangeType = iota // Add a new server to the cluster
	ConfigRemoveServer                         // Remove a server from the cluster
)

// ConfigChange represents a cluster membership change command.
type ConfigChange struct {
	Type    ConfigChangeType `json:"type"`
	NodeID  string           `json:"node_id"`
	Address string           `json:"address,omitempty"` // Only for AddServer
}

// SerializeConfigChange serializes a ConfigChange to JSON bytes.
func SerializeConfigChange(cc *ConfigChange) ([]byte, error) {
	return json.Marshal(cc)
}

// DeserializeConfigChange deserializes a ConfigChange from JSON bytes.
func DeserializeConfigChange(data []byte) (*ConfigChange, error) {
	var cc ConfigChange
	err := json.Unmarshal(data, &cc)
	return &cc, err
}

// AddServer proposes adding a new server to the cluster.
// This is only valid when called on the leader.
func (rn *RaftNode) AddServer(nodeID, address string) error {
	rn.mu.Lock()
	if rn.state != Leader {
		rn.mu.Unlock()
		return ErrNotLeader
	}

	// Check if the node is already in the cluster
	if _, exists := rn.config.Servers[nodeID]; exists {
		rn.mu.Unlock()
		return errors.New("server already in cluster")
	}

	// Check for pending config changes
	if rn.hasPendingConfigChange() {
		rn.mu.Unlock()
		return errors.New("another config change is already in progress")
	}
	rn.mu.Unlock()

	// Create the config change command
	cc := &ConfigChange{
		Type:    ConfigAddServer,
		NodeID:  nodeID,
		Address: address,
	}
	data, err := SerializeConfigChange(cc)
	if err != nil {
		return err
	}

	rn.logger.Infof("proposing AddServer | nodeID=%s address=%s", nodeID, address)

	// Propose through Raft
	_, err = rn.ProposeConfig(data)
	if err != nil {
		return err
	}

	return nil
}

// RemoveServer proposes removing a server from the cluster.
// This is only valid when called on the leader.
func (rn *RaftNode) RemoveServer(nodeID string) error {
	rn.mu.Lock()
	if rn.state != Leader {
		rn.mu.Unlock()
		return ErrNotLeader
	}

	// Check if the node exists in the cluster
	if _, exists := rn.config.Servers[nodeID]; !exists {
		rn.mu.Unlock()
		return errors.New("server not in cluster")
	}

	// Don't allow removing the last server
	if len(rn.config.Servers) <= 1 {
		rn.mu.Unlock()
		return errors.New("cannot remove the last server")
	}

	// Check for pending config changes
	if rn.hasPendingConfigChange() {
		rn.mu.Unlock()
		return errors.New("another config change is already in progress")
	}
	rn.mu.Unlock()

	// Create the config change command
	cc := &ConfigChange{
		Type:   ConfigRemoveServer,
		NodeID: nodeID,
	}
	data, err := SerializeConfigChange(cc)
	if err != nil {
		return err
	}

	rn.logger.Infof("proposing RemoveServer | nodeID=%s", nodeID)

	// Propose through Raft
	_, err = rn.ProposeConfig(data)
	if err != nil {
		return err
	}

	return nil
}

// ApplyConfigChange applies a committed configuration change to the cluster.
// Called by the state machine when a config entry is committed.
func (rn *RaftNode) ApplyConfigChange(data []byte) error {
	cc, err := DeserializeConfigChange(data)
	if err != nil {
		return err
	}

	rn.mu.Lock()
	defer rn.mu.Unlock()

	switch cc.Type {
	case ConfigAddServer:
		rn.config.Servers[cc.NodeID] = cc.Address
		// If we're the leader, initialize replication state for the new server
		if rn.state == Leader {
			rn.nextIndex[cc.NodeID] = rn.lastLogIndex() + 1
			rn.matchIndex[cc.NodeID] = 0
		}
		rn.logger.Infof("applied AddServer | nodeID=%s address=%s | cluster size=%d",
			cc.NodeID, cc.Address, len(rn.config.Servers))

	case ConfigRemoveServer:
		delete(rn.config.Servers, cc.NodeID)
		delete(rn.nextIndex, cc.NodeID)
		delete(rn.matchIndex, cc.NodeID)
		rn.logger.Infof("applied RemoveServer | nodeID=%s | cluster size=%d",
			cc.NodeID, len(rn.config.Servers))

		// If the leader removed itself, step down
		if cc.NodeID == rn.id && rn.state == Leader {
			rn.logger.Infof("leader removed itself, stepping down")
			rn.becomeFollower(rn.currentTerm)
		}

	default:
		return errors.New("unknown config change type")
	}

	return nil
}

// hasPendingConfigChange checks if there's an uncommitted configuration
// change entry in the log. Only one config change is allowed at a time.
// MUST be called with rn.mu held.
func (rn *RaftNode) hasPendingConfigChange() bool {
	for i := int(rn.commitIndex - rn.lastSnapshotIndex); i < len(rn.log); i++ {
		if i >= 0 && rn.log[i].Type == EntryConfig {
			return true
		}
	}
	return false
}

// SerializeConfig serializes the current cluster configuration.
func (rn *RaftNode) SerializeConfig() ([]byte, error) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return json.Marshal(rn.config)
}

// RestoreConfig restores the cluster configuration from serialized data.
func (rn *RaftNode) RestoreConfig(data []byte) error {
	var config ClusterConfig
	if err := json.Unmarshal(data, &config); err != nil {
		return err
	}
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.config = &config
	return nil
}
