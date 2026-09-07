package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// SnapshotHeader holds metadata prefixing each snapshot file.
type SnapshotHeader struct {
	Magic             uint64 // Magic identifier 0x41544C41535F4B56 ("ATLAS_KV")
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	ConfigLen         uint32
	DataLen           uint32
}

const (
	SnapshotMagic uint64 = 0x41544C41535F4B56 // "ATLAS_KV" in hex
)

// SnapshotStore manages reading, writing, and pruning snapshot files.
type SnapshotStore struct {
	mu  sync.Mutex
	dir string
}

// NewSnapshotStore creates a new snapshot store in the given directory.
func NewSnapshotStore(dir string) *SnapshotStore {
	return &SnapshotStore{dir: dir}
}

// Save writes a new snapshot file atomically.
// File format:
// [8 bytes Magic][8 bytes LastIncludedIndex][8 bytes LastIncludedTerm]
// [4 bytes ConfigLen][Config bytes]
// [4 bytes DataLen][Data bytes]
// [4 bytes CRC32 Checksum]
func (s *SnapshotStore) Save(lastIndex, lastTerm uint64, config []byte, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := os.MkdirAll(s.dir, 0755); err != nil {
		return err
	}

	var buf bytes.Buffer

	// Header
	header := SnapshotHeader{
		Magic:             SnapshotMagic,
		LastIncludedIndex: lastIndex,
		LastIncludedTerm:  lastTerm,
		ConfigLen:         uint32(len(config)),
		DataLen:           uint32(len(data)),
	}

	if err := binary.Write(&buf, binary.BigEndian, header.Magic); err != nil {
		return err
	}
	if err := binary.Write(&buf, binary.BigEndian, header.LastIncludedIndex); err != nil {
		return err
	}
	if err := binary.Write(&buf, binary.BigEndian, header.LastIncludedTerm); err != nil {
		return err
	}
	if err := binary.Write(&buf, binary.BigEndian, header.ConfigLen); err != nil {
		return err
	}
	if _, err := buf.Write(config); err != nil {
		return err
	}
	if err := binary.Write(&buf, binary.BigEndian, header.DataLen); err != nil {
		return err
	}
	if _, err := buf.Write(data); err != nil {
		return err
	}

	// Calculate checksum of all written payload bytes
	checksum := crc32.ChecksumIEEE(buf.Bytes())
	if err := binary.Write(&buf, binary.BigEndian, checksum); err != nil {
		return err
	}

	fileName := fmt.Sprintf("snapshot-%016d-%016d.snap", lastIndex, lastTerm)
	tmpPath := filepath.Join(s.dir, fileName+".tmp")
	finalPath := filepath.Join(s.dir, fileName)

	if err := os.WriteFile(tmpPath, buf.Bytes(), 0644); err != nil {
		return fmt.Errorf("write temp snapshot: %w", err)
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("rename snapshot: %w", err)
	}

	// Retain only latest snapshots, prune older ones
	s.pruneOldSnapshots(2)

	return nil
}

// LoadLatest loads the latest snapshot file from the storage directory.
func (s *SnapshotStore) LoadLatest() (lastIndex, lastTerm uint64, config []byte, data []byte, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	files, err := s.listSnapshotFiles()
	if err != nil || len(files) == 0 {
		return 0, 0, nil, nil, nil // No snapshots available
	}

	// Latest snapshot is the last one in sorted order
	latestFile := files[len(files)-1]
	filePath := filepath.Join(s.dir, latestFile)

	raw, err := os.ReadFile(filePath)
	if err != nil {
		return 0, 0, nil, nil, fmt.Errorf("read snapshot file: %w", err)
	}

	if len(raw) < 8+8+8+4+4+4 {
		return 0, 0, nil, nil, fmt.Errorf("snapshot file too short")
	}

	// Verify CRC32
	payloadLen := len(raw) - 4
	payload := raw[:payloadLen]
	expectedCRC := binary.BigEndian.Uint32(raw[payloadLen:])
	actualCRC := crc32.ChecksumIEEE(payload)
	if expectedCRC != actualCRC {
		return 0, 0, nil, nil, fmt.Errorf("corrupt snapshot: CRC mismatch (expected %d, got %d)", expectedCRC, actualCRC)
	}

	r := bytes.NewReader(payload)

	var magic, idx, term uint64
	var cfgLen, dtLen uint32

	if err := binary.Read(r, binary.BigEndian, &magic); err != nil || magic != SnapshotMagic {
		return 0, 0, nil, nil, fmt.Errorf("invalid snapshot magic: %x", magic)
	}
	if err := binary.Read(r, binary.BigEndian, &idx); err != nil {
		return 0, 0, nil, nil, err
	}
	if err := binary.Read(r, binary.BigEndian, &term); err != nil {
		return 0, 0, nil, nil, err
	}
	if err := binary.Read(r, binary.BigEndian, &cfgLen); err != nil {
		return 0, 0, nil, nil, err
	}

	config = make([]byte, cfgLen)
	if _, err := io.ReadFull(r, config); err != nil {
		return 0, 0, nil, nil, err
	}

	if err := binary.Read(r, binary.BigEndian, &dtLen); err != nil {
		return 0, 0, nil, nil, err
	}

	data = make([]byte, dtLen)
	if _, err := io.ReadFull(r, data); err != nil {
		return 0, 0, nil, nil, err
	}

	return idx, term, config, data, nil
}

// listSnapshotFiles returns sorted snapshot file names (oldest to newest).
func (s *SnapshotStore) listSnapshotFiles() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var snapFiles []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), "snapshot-") && strings.HasSuffix(entry.Name(), ".snap") {
			snapFiles = append(snapFiles, entry.Name())
		}
	}

	sort.Slice(snapFiles, func(i, j int) bool {
		idxI := parseSnapshotIndex(snapFiles[i])
		idxJ := parseSnapshotIndex(snapFiles[j])
		return idxI < idxJ
	})

	return snapFiles, nil
}

func parseSnapshotIndex(filename string) uint64 {
	// snapshot-0000000000000100-0000000000000001.snap
	parts := strings.Split(filename, "-")
	if len(parts) >= 2 {
		idx, err := strconv.ParseUint(parts[1], 10, 64)
		if err == nil {
			return idx
		}
	}
	return 0
}

func (s *SnapshotStore) pruneOldSnapshots(retain int) {
	files, err := s.listSnapshotFiles()
	if err != nil || len(files) <= retain {
		return
	}

	toRemove := files[:len(files)-retain]
	for _, f := range toRemove {
		_ = os.Remove(filepath.Join(s.dir, f))
	}
}
