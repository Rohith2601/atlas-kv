package storage

import (
	"fmt"
	"sync"

	"github.com/rohith/atlas-kv/raft"
)

// FileStorage implements raft.Storage using durable disk files.
type FileStorage struct {
	mu        sync.Mutex
	dir       string
	wal       *WAL
	snapshots *SnapshotStore
}

// NewFileStorage creates or opens a durable FileStorage in the specified directory.
func NewFileStorage(dir string) (*FileStorage, error) {
	wal, err := OpenWAL(dir)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	snapStore := NewSnapshotStore(dir)

	return &FileStorage{
		dir:       dir,
		wal:       wal,
		snapshots: snapStore,
	}, nil
}

// SaveRaftState persists currentTerm and votedFor.
func (fs *FileStorage) SaveRaftState(term uint64, votedFor string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return SaveMetadata(fs.dir, term, votedFor)
}

// LoadRaftState loads the persisted currentTerm and votedFor.
func (fs *FileStorage) LoadRaftState() (term uint64, votedFor string, err error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return LoadMetadata(fs.dir)
}

// AppendLogEntries appends entries to the durable WAL.
func (fs *FileStorage) AppendLogEntries(entries []raft.LogEntry) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.wal.Append(entries)
}

// LoadLogEntries loads all valid log entries from the durable WAL.
func (fs *FileStorage) LoadLogEntries() ([]raft.LogEntry, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.wal.ReadAll()
}

// TruncateLogAfter removes all log entries strictly after the given index.
// Used when conflicting uncommitted log entries from a stale term are overwritten.
func (fs *FileStorage) TruncateLogAfter(index uint64) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	entries, err := fs.wal.ReadAll()
	if err != nil {
		return err
	}

	var kept []raft.LogEntry
	for _, e := range entries {
		if e.Index <= index {
			kept = append(kept, e)
		}
	}

	return fs.wal.Rewrite(kept)
}

// TruncateLogBefore removes all log entries before the given index (inclusive).
// Used during log compaction after a snapshot is created.
func (fs *FileStorage) TruncateLogBefore(index uint64) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	entries, err := fs.wal.ReadAll()
	if err != nil {
		return err
	}

	var kept []raft.LogEntry
	for _, e := range entries {
		if e.Index > index {
			kept = append(kept, e)
		}
	}

	return fs.wal.Rewrite(kept)
}

// SaveSnapshot saves a snapshot to durable disk storage.
func (fs *FileStorage) SaveSnapshot(lastIndex, lastTerm uint64, config []byte, data []byte) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.snapshots.Save(lastIndex, lastTerm, config, data)
}

// LoadSnapshot loads the latest snapshot from durable disk storage.
func (fs *FileStorage) LoadSnapshot() (lastIndex, lastTerm uint64, config []byte, data []byte, err error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.snapshots.LoadLatest()
}

// Close closes any open file handles.
func (fs *FileStorage) Close() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.wal.Close()
}
