// Package kv implements the in-memory Key-Value state machine replicated by Raft.
package kv

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/rohith/atlas-kv/raft"
)

// CommandOp defines the KV mutation operation.
type CommandOp string

const (
	OpPut    CommandOp = "PUT"
	OpDelete CommandOp = "DELETE"
	OpGet    CommandOp = "GET"
	OpExpire CommandOp = "EXPIRE"
)

// Command represents a replicated KV command.
type Command struct {
	Op        CommandOp `json:"op"`
	Key       string    `json:"key"`
	Value     string    `json:"value,omitempty"`
	ClientID  string    `json:"client_id,omitempty"`
	RequestID uint64    `json:"request_id,omitempty"`
	// ExpiresAtUnixNano is assigned by the leader before replication, so all
	// replicas apply the exact same lease deadline.
	ExpiresAtUnixNano int64 `json:"expires_at_unix_nano,omitempty"`
}

// Encode serializes a Command using JSON.
func (c *Command) Encode() ([]byte, error) {
	return json.Marshal(c)
}

// DecodeCommand deserializes a Command from JSON bytes.
func DecodeCommand(data []byte) (*Command, error) {
	var c Command
	err := json.Unmarshal(data, &c)
	return &c, err
}

// StateMachine is the in-memory KV store updated deterministically via Raft.
type StateMachine struct {
	mu            sync.RWMutex
	data          map[string]string // In-memory key-value database
	lastApplied   map[string]uint64 // ClientID -> highest applied RequestID (dedup)
	lastResponse  map[string]string // ClientID -> cached response (dedup)
	expiresAt     map[string]int64  // key -> absolute UTC deadline in nanoseconds
	expiryPending map[string]int64  // expiry proposals already in flight
	raftNode      *raft.RaftNode
	applyCh       <-chan raft.ApplyMsg
	stopCh        chan struct{}
	wg            sync.WaitGroup
	stopOnce      sync.Once
	logger        *raft.Logger
	watchMu       sync.RWMutex
	watchers      map[uint64]*watcher
	nextWatchID   uint64
}

// NewStateMachine creates a new KV StateMachine.
func NewStateMachine(nodeID string, applyCh <-chan raft.ApplyMsg) *StateMachine {
	return &StateMachine{
		data:          make(map[string]string),
		lastApplied:   make(map[string]uint64),
		lastResponse:  make(map[string]string),
		expiresAt:     make(map[string]int64),
		expiryPending: make(map[string]int64),
		applyCh:       applyCh,
		stopCh:        make(chan struct{}),
		logger:        raft.NewLogger(nodeID + "-kv"),
		watchers:      make(map[uint64]*watcher),
	}
}

// SetRaftNode links the StateMachine to its underlying RaftNode for snapshotting.
func (sm *StateMachine) SetRaftNode(node *raft.RaftNode) {
	sm.raftNode = node
}

// Start begins the consumer loop processing committed apply messages.
func (sm *StateMachine) Start() {
	sm.wg.Add(2)
	go sm.applyLoop()
	go sm.expiryLoop()
}

// Stop terminates the state machine consumer loop.
func (sm *StateMachine) Stop() {
	sm.stopOnce.Do(func() {
		close(sm.stopCh)
		sm.closeWatchers()
	})
	sm.wg.Wait()
}

func (sm *StateMachine) applyLoop() {
	defer sm.wg.Done()

	for {
		select {
		case <-sm.stopCh:
			return

		case msg, ok := <-sm.applyCh:
			if !ok {
				return
			}

			if msg.SnapshotValid {
				sm.installSnapshot(msg.SnapshotData)
				continue
			}

			if msg.CommandValid {
				if msg.CommandType == raft.EntryConfig {
					if sm.raftNode != nil {
						if err := sm.raftNode.ApplyConfigChange(msg.Command); err != nil {
							sm.logger.Errorf("failed to apply config change at log index %d: %v", msg.CommandIndex, err)
						}
					}
				} else {
					sm.applyCommand(msg.Command, msg.CommandIndex)
				}

				// Auto-snapshotting if threshold exceeded
				if sm.raftNode != nil && sm.raftNode.ShouldSnapshot() {
					if snapData, err := sm.Snapshot(); err == nil {
						_ = sm.raftNode.CreateSnapshot(msg.CommandIndex, snapData)
					}
				}
				if sm.raftNode != nil {
					sm.raftNode.MarkApplied(msg.CommandIndex, msg.CommandTerm)
				}
			}
		}
	}
}

// applyCommand applies a single committed command to in-memory state.
func (sm *StateMachine) applyCommand(rawCmd []byte, logIndex uint64) {
	if len(rawCmd) == 0 {
		return // No-op entry
	}

	cmd, err := DecodeCommand(rawCmd)
	if err != nil {
		sm.logger.Errorf("failed to decode command at log index %d: %v", logIndex, err)
		return
	}

	sm.mu.Lock()

	// Check for duplicate request if ClientID is present
	if cmd.ClientID != "" && cmd.RequestID > 0 {
		if lastReq, exists := sm.lastApplied[cmd.ClientID]; exists && cmd.RequestID <= lastReq {
			sm.logger.Debugf("duplicate command client=%s req=%d (already applied %d)", cmd.ClientID, cmd.RequestID, lastReq)
			sm.mu.Unlock()
			return
		}
	}

	oldValue, existed := sm.data[cmd.Key]
	var event *WatchEvent
	switch cmd.Op {
	case OpPut:
		sm.data[cmd.Key] = cmd.Value
		if cmd.ExpiresAtUnixNano > 0 {
			sm.expiresAt[cmd.Key] = cmd.ExpiresAtUnixNano
		} else {
			delete(sm.expiresAt, cmd.Key)
		}
		delete(sm.expiryPending, cmd.Key)
		eventType := EventPut
		if existed {
			eventType = EventUpdate
		}
		event = &WatchEvent{Type: eventType, Key: cmd.Key, OldValue: oldValue, Value: cmd.Value, Revision: logIndex, ExpiresAt: cmd.ExpiresAtUnixNano}
		sm.logger.Debugf("applied PUT key=%s valLen=%d idx=%d", cmd.Key, len(cmd.Value), logIndex)

	case OpDelete:
		delete(sm.data, cmd.Key)
		delete(sm.expiresAt, cmd.Key)
		delete(sm.expiryPending, cmd.Key)
		if existed {
			event = &WatchEvent{Type: EventDelete, Key: cmd.Key, OldValue: oldValue, Revision: logIndex}
		}
		sm.logger.Debugf("applied DELETE key=%s idx=%d", cmd.Key, logIndex)

	case OpExpire:
		// An expiration can be delayed while a newer lease is committed. Delete
		// only when the replicated deadline still matches this command.
		if deadline, ok := sm.expiresAt[cmd.Key]; ok && deadline == cmd.ExpiresAtUnixNano {
			delete(sm.data, cmd.Key)
			delete(sm.expiresAt, cmd.Key)
			delete(sm.expiryPending, cmd.Key)
			if existed {
				event = &WatchEvent{Type: EventExpire, Key: cmd.Key, OldValue: oldValue, Revision: logIndex}
			}
		}

	case OpGet:
		// Read-only command through log (optional)
	}

	// Update deduplication table
	if cmd.ClientID != "" && cmd.RequestID > 0 {
		sm.lastApplied[cmd.ClientID] = cmd.RequestID
		if cmd.Op == OpGet {
			sm.lastResponse[cmd.ClientID] = sm.data[cmd.Key]
		}
	}
	sm.mu.Unlock()
	if event != nil {
		if sm.raftNode != nil {
			sm.raftNode.AddTraceStep(event.Revision, "WATCH_EVENT_EMITTED", fmt.Sprintf("Watch event emitted for %s (%s)", event.Key, event.Type), fmt.Sprintf("Revision #%d published to subscribers", event.Revision))
			sm.raftNode.AddTraceStep(event.Revision, "APPLICATION_UPDATED", "AtlasMart demo application updated via live watch", fmt.Sprintf("Configuration %s applied in store", event.Key))
			sm.raftNode.FinishTrace(event.Revision, true, "")
		}
		sm.publish(*event)
	}
}

// expiryLoop runs on every replica, but only the elected leader converts an
// elapsed lease into a replicated EXPIRE command. This keeps deletion order
// identical on all nodes.
func (sm *StateMachine) expiryLoop() {
	defer sm.wg.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-sm.stopCh:
			return
		case now := <-ticker.C:
			if sm.raftNode == nil || sm.raftNode.State() != raft.Leader {
				continue
			}
			for key, deadline := range sm.claimExpired(now.UnixNano()) {
				cmd, _ := (&Command{Op: OpExpire, Key: key, ExpiresAtUnixNano: deadline}).Encode()
				if _, err := sm.raftNode.Propose(cmd); err != nil {
					sm.releaseExpiryClaim(key, deadline)
				}
			}
		}
	}
}

func (sm *StateMachine) claimExpired(now int64) map[string]int64 {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	expired := make(map[string]int64)
	for key, deadline := range sm.expiresAt {
		if deadline <= now && sm.expiryPending[key] != deadline {
			sm.expiryPending[key] = deadline
			expired[key] = deadline
		}
	}
	return expired
}

func (sm *StateMachine) releaseExpiryClaim(key string, deadline int64) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.expiryPending[key] == deadline {
		delete(sm.expiryPending, key)
	}
}

// Get performs an in-memory key lookup.
func (sm *StateMachine) Get(key string) (string, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	val, ok := sm.data[key]
	return val, ok
}

// Keys returns a slice of all stored keys.
func (sm *StateMachine) Keys() []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	keys := make([]string, 0, len(sm.data))
	for k := range sm.data {
		keys = append(keys, k)
	}
	return keys
}

// Snapshot serializes the complete in-memory database and client deduplication tables.
func (sm *StateMachine) Snapshot() ([]byte, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)

	if err := enc.Encode(sm.data); err != nil {
		return nil, fmt.Errorf("encode data: %w", err)
	}
	if err := enc.Encode(sm.lastApplied); err != nil {
		return nil, fmt.Errorf("encode lastApplied: %w", err)
	}
	if err := enc.Encode(sm.lastResponse); err != nil {
		return nil, fmt.Errorf("encode lastResponse: %w", err)
	}
	if err := enc.Encode(sm.expiresAt); err != nil {
		return nil, fmt.Errorf("encode expiresAt: %w", err)
	}

	return buf.Bytes(), nil
}

// installSnapshot deserializes and replaces in-memory state from a snapshot.
func (sm *StateMachine) installSnapshot(data []byte) {
	if len(data) == 0 {
		return
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()

	dec := gob.NewDecoder(bytes.NewReader(data))

	var snapshotData map[string]string
	var lastApplied map[string]uint64
	var lastResponse map[string]string
	var expiresAt map[string]int64

	if err := dec.Decode(&snapshotData); err != nil {
		sm.logger.Errorf("failed to restore snapshot data: %v", err)
		return
	}
	if err := dec.Decode(&lastApplied); err != nil {
		sm.logger.Errorf("failed to restore snapshot lastApplied: %v", err)
		return
	}
	if err := dec.Decode(&lastResponse); err != nil {
		sm.logger.Errorf("failed to restore snapshot lastResponse: %v", err)
		return
	}
	// Snapshots created before leases were introduced have only three values.
	// Treat their missing expiry map as empty for a safe rolling upgrade.
	if err := dec.Decode(&expiresAt); err != nil && !errors.Is(err, io.EOF) {
		sm.logger.Errorf("failed to restore snapshot expirations: %v", err)
		return
	}
	if expiresAt == nil {
		expiresAt = make(map[string]int64)
	}

	sm.data = snapshotData
	sm.lastApplied = lastApplied
	sm.lastResponse = lastResponse
	sm.expiresAt = expiresAt
	sm.expiryPending = make(map[string]int64)

	sm.logger.Infof("installed snapshot with %d keys", len(sm.data))
}

// GetAll returns a copy of the entire dataset.
func (sm *StateMachine) GetAll() map[string]string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	res := make(map[string]string, len(sm.data))
	for k, v := range sm.data {
		res[k] = v
	}
	return res
}

// ErrKeyNotFound indicates a key is not present.
var ErrKeyNotFound = errors.New("key not found")
