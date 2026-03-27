package wal

import (
	"fmt"
	"sync"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// RaftLog is a WAL-backed durable Raft log.  It wraps the in-memory raftLog
// (inside the raft package) with WAL persistence: every append is written to
// the WAL before being acknowledged.
//
// On startup, call Recover() to reconstruct state from the WAL, then pass the
// result to raft.NewRaftNode.
type RaftLog struct {
	mu  sync.Mutex
	wal *WAL
}

// NewRaftLog opens (or creates) the WAL at the given directory and returns a
// RaftLog ready for use.
func NewRaftLog(dir string) (*RaftLog, error) {
	w, err := Open(Options{Dir: dir, SyncOnWrite: false})
	if err != nil {
		return nil, fmt.Errorf("raftlog: open wal: %w", err)
	}
	return &RaftLog{wal: w}, nil
}

// SaveHardState atomically persists hs to the WAL.
// Must be called before any outbound RPC is dispatched.
func (r *RaftLog) SaveHardState(hs raft.HardState) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.wal.AppendHardState(hs); err != nil {
		return fmt.Errorf("raftlog: save hard state: %w", err)
	}
	return r.wal.Sync()
}

// SaveEntries appends entries to the WAL atomically and syncs.
func (r *RaftLog) SaveEntries(entries []raft.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.wal.AppendRaftEntries(entries); err != nil {
		return fmt.Errorf("raftlog: save entries: %w", err)
	}
	return r.wal.Sync()
}

// SaveStateAndEntries persists hard state + entries in a single WAL batch
// with one fsync.  This is the hot path called for every Ready.
func (r *RaftLog) SaveStateAndEntries(hs *raft.HardState, entries []raft.Entry) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var records []Record
	if hs != nil {
		records = append(records, Record{Type: RecordTypeState, Payload: raft.MarshalHardState(*hs)})
	}
	for _, e := range entries {
		records = append(records, Record{Type: RecordTypeEntry, Payload: raft.MarshalEntry(e)})
	}
	if len(records) == 0 {
		return nil
	}
	return r.wal.AppendBatch(records)
}

// SaveSnapshot writes snapshot metadata and truncates obsolete WAL segments.
func (r *RaftLog) SaveSnapshot(meta raft.SnapshotMeta) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.wal.AppendSnapshotMeta(meta); err != nil {
		return fmt.Errorf("raftlog: save snapshot meta: %w", err)
	}
	if err := r.wal.Sync(); err != nil {
		return err
	}
	// Truncate WAL segments that are fully covered by this snapshot.
	// We keep the active segment even if it starts before the snapshot index.
	return r.wal.TruncateBefore(r.wal.active.id)
}

// Recover reconstructs Raft state from the WAL.
func (r *RaftLog) Recover() (*RaftRecoveryResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.wal.RecoverRaft()
}

// Close flushes and closes the underlying WAL.
func (r *RaftLog) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.wal.Close()
}
