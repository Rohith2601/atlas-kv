package storage_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/rohith/atlas-kv/raft"
	"github.com/rohith/atlas-kv/storage"
)

func TestWALAppendAndRecovery(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "atlaskv-wal-test-*")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	wal, err := storage.OpenWAL(tmpDir)
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}

	entries := []raft.LogEntry{
		{Index: 1, Term: 1, Type: raft.EntryNormal, Command: []byte("SET a=1")},
		{Index: 2, Term: 1, Type: raft.EntryNormal, Command: []byte("SET b=2")},
		{Index: 3, Term: 2, Type: raft.EntryNormal, Command: []byte("SET c=3")},
	}

	if err := wal.Append(entries); err != nil {
		t.Fatalf("append to WAL: %v", err)
	}
	wal.Close()

	// Reopen and verify data survived
	reopenedWAL, err := storage.OpenWAL(tmpDir)
	if err != nil {
		t.Fatalf("reopen WAL: %v", err)
	}
	defer reopenedWAL.Close()

	recovered, err := reopenedWAL.ReadAll()
	if err != nil {
		t.Fatalf("read WAL entries: %v", err)
	}

	if len(recovered) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(recovered))
	}

	for i, entry := range recovered {
		if entry.Index != entries[i].Index || entry.Term != entries[i].Term {
			t.Errorf("entry mismatch at %d: got index=%d term=%d, want index=%d term=%d",
				i, entry.Index, entry.Term, entries[i].Index, entries[i].Term)
		}
	}
}

func TestSnapshotSaveAndLoad(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "atlaskv-snap-test-*")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	snapStore := storage.NewSnapshotStore(tmpDir)

	config := []byte(`{"node1":"localhost:9001"}`)
	data := []byte(`{"user:101":"Rohith"}`)

	if err := snapStore.Save(100, 3, config, data); err != nil {
		t.Fatalf("save snapshot: %v", err)
	}

	idx, term, recConfig, recData, err := snapStore.LoadLatest()
	if err != nil {
		t.Fatalf("load snapshot: %v", err)
	}

	if idx != 100 || term != 3 {
		t.Errorf("snapshot index/term mismatch: got (%d, %d), want (100, 3)", idx, term)
	}
	if string(recConfig) != string(config) {
		t.Errorf("config mismatch: got %s, want %s", recConfig, config)
	}
	if string(recData) != string(data) {
		t.Errorf("data mismatch: got %s, want %s", recData, data)
	}
}

func TestMetadataSaveAndLoad(t *testing.T) {
	tmpDir := filepath.Join(os.TempDir(), "atlaskv-meta-test")
	_ = os.RemoveAll(tmpDir)
	defer os.RemoveAll(tmpDir)

	if err := storage.SaveMetadata(tmpDir, 42, "node2"); err != nil {
		t.Fatalf("save metadata: %v", err)
	}

	term, votedFor, err := storage.LoadMetadata(tmpDir)
	if err != nil {
		t.Fatalf("load metadata: %v", err)
	}

	if term != 42 || votedFor != "node2" {
		t.Errorf("metadata mismatch: got term=%d votedFor=%s, want term=42 votedFor=node2", term, votedFor)
	}
}
