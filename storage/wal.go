// Package storage provides durable persistence for Raft state and log entries.
//
// Persistence format:
//
// WAL File (wal.log):
//   Sequential binary records:
//   [4-byte Data Length (uint32, BigEndian)] [Gob-encoded Payload] [4-byte CRC32 (IEEE, BigEndian)]
//
// Metadata File (raft-meta.json):
//   JSON file containing:
//   { "term": uint64, "voted_for": string }
package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/rohith/atlas-kv/raft"
)

// WAL manages the append-only write-ahead log file with CRC32 verification.
type WAL struct {
	mu       sync.Mutex
	file     *os.File
	filePath string
}

// OpenWAL opens or creates a WAL file in the specified directory.
func OpenWAL(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create storage dir: %w", err)
	}

	filePath := filepath.Join(dir, "wal.log")
	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("open WAL file: %w", err)
	}

	return &WAL{
		file:     file,
		filePath: filePath,
	}, nil
}

// Append appends a slice of Raft log entries to the WAL and fsyncs to disk.
func (w *WAL) Append(entries []raft.LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, entry := range entries {
		var buf bytes.Buffer
		enc := gob.NewEncoder(&buf)
		if err := enc.Encode(entry); err != nil {
			return fmt.Errorf("encode WAL entry: %w", err)
		}

		data := buf.Bytes()
		length := uint32(len(data))
		checksum := crc32.ChecksumIEEE(data)

		// Record framing: [4 bytes length][data bytes][4 bytes CRC32]
		frame := make([]byte, 8+len(data))
		binary.BigEndian.PutUint32(frame[0:4], length)
		copy(frame[4:4+len(data)], data)
		binary.BigEndian.PutUint32(frame[4+len(data):], checksum)

		if _, err := w.file.Write(frame); err != nil {
			return fmt.Errorf("write WAL record: %w", err)
		}
	}

	return w.file.Sync()
}

// ReadAll scans the entire WAL file, validates checksums, and returns all valid entries.
func (w *WAL) ReadAll() ([]raft.LogEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Seek to beginning of file for reading
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek WAL start: %w", err)
	}

	var entries []raft.LogEntry
	headerBuf := make([]byte, 4)
	crcBuf := make([]byte, 4)

	for {
		// Read 4-byte length
		_, err := io.ReadFull(w.file, headerBuf)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read WAL record length: %w", err)
		}

		length := binary.BigEndian.Uint32(headerBuf)
		data := make([]byte, length)

		// Read payload
		if _, err := io.ReadFull(w.file, data); err != nil {
			return nil, fmt.Errorf("corrupt WAL: truncated payload: %w", err)
		}

		// Read CRC32
		if _, err := io.ReadFull(w.file, crcBuf); err != nil {
			return nil, fmt.Errorf("corrupt WAL: missing CRC: %w", err)
		}
		expectedCRC := binary.BigEndian.Uint32(crcBuf)
		actualCRC := crc32.ChecksumIEEE(data)

		if expectedCRC != actualCRC {
			return nil, fmt.Errorf("corrupt WAL: checksum mismatch (expected %d, got %d)", expectedCRC, actualCRC)
		}

		var entry raft.LogEntry
		dec := gob.NewDecoder(bytes.NewReader(data))
		if err := dec.Decode(&entry); err != nil {
			return nil, fmt.Errorf("decode WAL log entry: %w", err)
		}

		entries = append(entries, entry)
	}

	// Seek back to end for future appends
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return nil, fmt.Errorf("seek WAL end: %w", err)
	}

	return entries, nil
}

// Rewrite rewrites the WAL with only the given entries (used after compaction or truncation).
func (w *WAL) Rewrite(entries []raft.LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.file.Close()

	// Truncate/recreate file
	file, err := os.OpenFile(w.filePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("recreate WAL file: %w", err)
	}
	w.file = file

	for _, entry := range entries {
		var buf bytes.Buffer
		enc := gob.NewEncoder(&buf)
		if err := enc.Encode(entry); err != nil {
			return fmt.Errorf("encode WAL entry: %w", err)
		}

		data := buf.Bytes()
		length := uint32(len(data))
		checksum := crc32.ChecksumIEEE(data)

		frame := make([]byte, 8+len(data))
		binary.BigEndian.PutUint32(frame[0:4], length)
		copy(frame[4:4+len(data)], data)
		binary.BigEndian.PutUint32(frame[4+len(data):], checksum)

		if _, err := w.file.Write(frame); err != nil {
			return fmt.Errorf("write WAL record during rewrite: %w", err)
		}
	}

	return w.file.Sync()
}

// Close closes the underlying WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}

// ---------------------------------------------------------------------------
// Meta File (currentTerm, votedFor)
// ---------------------------------------------------------------------------

type metaState struct {
	Term     uint64 `json:"term"`
	VotedFor string `json:"voted_for"`
}

// SaveMetadata writes term and votedFor atomically using a temp file.
func SaveMetadata(dir string, term uint64, votedFor string) error {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	state := metaState{Term: term, VotedFor: votedFor}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	tmpFile := filepath.Join(dir, "raft-meta.json.tmp")
	targetFile := filepath.Join(dir, "raft-meta.json")

	if err := os.WriteFile(tmpFile, data, 0644); err != nil {
		return err
	}

	return os.Rename(tmpFile, targetFile)
}

// LoadMetadata reads term and votedFor from disk.
func LoadMetadata(dir string) (uint64, string, error) {
	targetFile := filepath.Join(dir, "raft-meta.json")
	data, err := os.ReadFile(targetFile)
	if err != nil {
		return 0, raft.None, err
	}

	var state metaState
	if err := json.Unmarshal(data, &state); err != nil {
		return 0, raft.None, err
	}

	return state.Term, state.VotedFor, nil
}
