package kv_test

import (
	"testing"
	"time"

	"github.com/rohith/atlas-kv/kv"
	"github.com/rohith/atlas-kv/raft"
)

func TestKVStateMachineOperations(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 100)
	sm := kv.NewStateMachine("test-node", applyCh)
	sm.Start()
	defer sm.Stop()

	// 1. Send PUT command
	putCmd := &kv.Command{
		Op:        kv.OpPut,
		Key:       "user:101",
		Value:     "Rohith",
		ClientID:  "client-1",
		RequestID: 1,
	}
	putBytes, _ := putCmd.Encode()

	applyCh <- raft.ApplyMsg{
		CommandValid: true,
		Command:      putBytes,
		CommandIndex: 1,
		CommandTerm:  1,
	}

	time.Sleep(50 * time.Millisecond)

	val, found := sm.Get("user:101")
	if !found || val != "Rohith" {
		t.Fatalf("expected key 'user:101' to be 'Rohith', got %q (found: %v)", val, found)
	}

	// 2. Send DELETE command
	delCmd := &kv.Command{
		Op:        kv.OpDelete,
		Key:       "user:101",
		ClientID:  "client-1",
		RequestID: 2,
	}
	delBytes, _ := delCmd.Encode()

	applyCh <- raft.ApplyMsg{
		CommandValid: true,
		Command:      delBytes,
		CommandIndex: 2,
		CommandTerm:  1,
	}

	time.Sleep(50 * time.Millisecond)

	_, found = sm.Get("user:101")
	if found {
		t.Fatalf("expected key 'user:101' to be deleted")
	}
}

func TestKVSnapshotAndRestore(t *testing.T) {
	applyCh1 := make(chan raft.ApplyMsg, 100)
	sm1 := kv.NewStateMachine("node1", applyCh1)
	sm1.Start()

	putCmd := &kv.Command{Op: kv.OpPut, Key: "alpha", Value: "123"}
	data, _ := putCmd.Encode()
	applyCh1 <- raft.ApplyMsg{CommandValid: true, Command: data, CommandIndex: 1, CommandTerm: 1}

	time.Sleep(50 * time.Millisecond)
	snapBytes, err := sm1.Snapshot()
	if err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}
	sm1.Stop()

	// Restore in new state machine
	applyCh2 := make(chan raft.ApplyMsg, 100)
	sm2 := kv.NewStateMachine("node2", applyCh2)
	sm2.Start()
	defer sm2.Stop()

	applyCh2 <- raft.ApplyMsg{
		SnapshotValid: true,
		SnapshotData:  snapBytes,
		SnapshotIndex: 1,
		SnapshotTerm:  1,
	}

	time.Sleep(50 * time.Millisecond)

	val, found := sm2.Get("alpha")
	if !found || val != "123" {
		t.Fatalf("expected key 'alpha' to be restored as '123', got %q", val)
	}
}

func TestWatchEmitsCommittedUpdateAndDelete(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 10)
	sm := kv.NewStateMachine("watch-node", applyCh)
	sm.Start()
	defer sm.Stop()

	events, cancel := sm.Watch("payments/", 2)
	defer cancel()

	put, _ := (&kv.Command{Op: kv.OpPut, Key: "payments/fraud_check_enabled", Value: "true"}).Encode()
	applyCh <- raft.ApplyMsg{CommandValid: true, Command: put, CommandIndex: 7}
	select {
	case event := <-events:
		if event.Type != kv.EventPut || event.Key != "payments/fraud_check_enabled" || event.Revision != 7 {
			t.Fatalf("unexpected put event: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for watch PUT event")
	}

	deleteCmd, _ := (&kv.Command{Op: kv.OpDelete, Key: "payments/fraud_check_enabled"}).Encode()
	applyCh <- raft.ApplyMsg{CommandValid: true, Command: deleteCmd, CommandIndex: 8}
	select {
	case event := <-events:
		if event.Type != kv.EventDelete || event.OldValue != "true" || event.Revision != 8 {
			t.Fatalf("unexpected delete event: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for watch DELETE event")
	}
}

func TestWatchCancelClosesStream(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 1)
	sm := kv.NewStateMachine("watch-cancel-node", applyCh)
	sm.Start()
	defer sm.Stop()

	events, cancel := sm.Watch("payments/", 1)
	cancel()
	if _, open := <-events; open {
		t.Fatal("cancelled watch stream remained open")
	}
}

func TestLeaseExpiryRequiresMatchingDeadline(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 10)
	sm := kv.NewStateMachine("lease-node", applyCh)
	sm.Start()
	defer sm.Stop()

	deadline := time.Now().Add(time.Second).UnixNano()
	put, _ := (&kv.Command{Op: kv.OpPut, Key: "service/payments/leader", Value: "node-1", ExpiresAtUnixNano: deadline}).Encode()
	applyCh <- raft.ApplyMsg{CommandValid: true, Command: put, CommandIndex: 1}
	time.Sleep(20 * time.Millisecond)

	staleExpire, _ := (&kv.Command{Op: kv.OpExpire, Key: "service/payments/leader", ExpiresAtUnixNano: deadline - 1}).Encode()
	applyCh <- raft.ApplyMsg{CommandValid: true, Command: staleExpire, CommandIndex: 2}
	time.Sleep(20 * time.Millisecond)
	if _, found := sm.Get("service/payments/leader"); !found {
		t.Fatal("stale expiration removed a renewed key")
	}

	expire, _ := (&kv.Command{Op: kv.OpExpire, Key: "service/payments/leader", ExpiresAtUnixNano: deadline}).Encode()
	applyCh <- raft.ApplyMsg{CommandValid: true, Command: expire, CommandIndex: 3}
	deadlineAt := time.After(time.Second)
	for {
		if _, found := sm.Get("service/payments/leader"); !found {
			break
		}
		select {
		case <-deadlineAt:
			t.Fatal("matching expiration did not remove key")
		case <-time.After(5 * time.Millisecond):
		}
	}
}
