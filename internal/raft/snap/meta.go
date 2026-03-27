package snap

import (
	"fmt"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// Meta holds all metadata for a Raft snapshot.
type Meta struct {
	// LastIncludedIndex is the highest log index captured in this snapshot.
	LastIncludedIndex raft.Index
	// LastIncludedTerm is the term of LastIncludedIndex.
	LastIncludedTerm raft.Term
	// ConfigData is the marshalled ClusterConfig at snapshot time.
	ConfigData []byte
	// CompressedSize is the on-disk size of the zstd-compressed snapshot file.
	CompressedSize uint64
	// UncompressedSize is the total size of the raw KV data.
	UncompressedSize uint64
	// Path is the filesystem path to the snapshot file.
	Path string
}

// ToRaftMeta converts to the raft.SnapshotMeta type used by the core state machine.
func (m Meta) ToRaftMeta() raft.SnapshotMeta {
	return raft.SnapshotMeta{
		LastIncludedIndex: m.LastIncludedIndex,
		LastIncludedTerm:  m.LastIncludedTerm,
		ConfigData:        m.ConfigData,
		Size:              m.UncompressedSize,
		Path:              m.Path,
	}
}

// Validate checks that the metadata is internally consistent.
func (m Meta) Validate() error {
	if m.LastIncludedIndex == 0 {
		return fmt.Errorf("snap: meta: LastIncludedIndex must be > 0")
	}
	if m.Path == "" {
		return fmt.Errorf("snap: meta: Path must not be empty")
	}
	return nil
}
