// Package snapshot handles creation, compression (zstd), and chunked transfer
// of Raft snapshots.
//
// NOTE: Full implementation (zstd encode/decode, chunked reader/writer, GC)
// is scheduled for Phase 3 Part 2.
package snapshot

import (
	"fmt"
	"os"
)

// ChunkSize is the default chunk size for snapshot transfers (1 MiB).
const ChunkSize = 1 << 20

// Meta holds snapshot metadata.
type Meta struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	ConfigData        []byte
	Size              uint64
	Path              string
}

// Manager handles snapshot lifecycle in a given directory.
// STUB — full implementation in Phase 3 Part 2.
type Manager struct {
	dir string
}

// NewManager creates a Manager that stores snapshots in dir.
func NewManager(dir string) (*Manager, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("snapshot: mkdir %s: %w", dir, err)
	}
	return &Manager{dir: dir}, nil
}

// Dir returns the snapshot directory.
func (m *Manager) Dir() string { return m.dir }
