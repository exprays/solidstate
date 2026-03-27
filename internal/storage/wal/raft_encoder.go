package wal

import (
	"fmt"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// raft_encoder.go — encode/decode Raft-specific types into WAL Records.
//
// The WAL record types RecordTypeState, RecordTypeEntry, RecordTypeSnapshot,
// and RecordTypeConfig are already defined in record.go from Phase 1.
// This file adds the marshalling bridge between the raft package types and
// the WAL byte payloads.

// AppendHardState writes a Raft HardState record to the WAL.
func (w *WAL) AppendHardState(hs raft.HardState) error {
	payload := raft.MarshalHardState(hs)
	return w.Append(Record{Type: RecordTypeState, Payload: payload})
}

// AppendRaftEntry writes a single Raft log entry to the WAL.
func (w *WAL) AppendRaftEntry(e raft.Entry) error {
	payload := raft.MarshalEntry(e)
	return w.Append(Record{Type: RecordTypeEntry, Payload: payload})
}

// AppendRaftEntries writes a batch of Raft log entries atomically.
func (w *WAL) AppendRaftEntries(entries []raft.Entry) error {
	records := make([]Record, len(entries))
	for i, e := range entries {
		records[i] = Record{Type: RecordTypeEntry, Payload: raft.MarshalEntry(e)}
	}
	return w.AppendBatch(records)
}

// AppendSnapshotMeta writes a snapshot metadata record to the WAL.
func (w *WAL) AppendSnapshotMeta(meta raft.SnapshotMeta) error {
	payload := raft.MarshalSnapshotMeta(meta)
	return w.Append(Record{Type: RecordTypeSnapshot, Payload: payload})
}

// AppendClusterConfig writes a cluster configuration record to the WAL.
func (w *WAL) AppendClusterConfig(cfg raft.ClusterConfig) error {
	payload := raft.MarshalConfig(cfg)
	return w.Append(Record{Type: RecordTypeConfig, Payload: payload})
}

// ─────────────────────────────────────────────────────────────────────────────
// Recovery helpers
// ─────────────────────────────────────────────────────────────────────────────

// RaftRecoveryResult holds the state recovered from the WAL on startup.
type RaftRecoveryResult struct {
	HardState  *raft.HardState
	Entries    []raft.Entry
	SnapMeta   *raft.SnapshotMeta
	ClusterCfg *raft.ClusterConfig
}

// RecoverRaft reads all WAL records and reconstructs Raft state.
// It returns the latest HardState, all log entries after the snapshot,
// the latest snapshot metadata, and the latest cluster config.
func (w *WAL) RecoverRaft() (*RaftRecoveryResult, error) {
	records, err := w.Recover()
	if err != nil {
		return nil, fmt.Errorf("wal: recover raft: %w", err)
	}

	result := &RaftRecoveryResult{}

	for _, rec := range records {
		switch rec.Type {
		case RecordTypeState:
			hs, err := raft.UnmarshalHardState(rec.Payload)
			if err != nil {
				return nil, fmt.Errorf("wal: decode hard state: %w", err)
			}
			result.HardState = &hs

		case RecordTypeEntry:
			e, err := raft.UnmarshalEntry(rec.Payload)
			if err != nil {
				return nil, fmt.Errorf("wal: decode raft entry: %w", err)
			}
			result.Entries = append(result.Entries, e)

		case RecordTypeSnapshot:
			meta, err := raft.UnmarshalSnapshotMeta(rec.Payload)
			if err != nil {
				return nil, fmt.Errorf("wal: decode snapshot meta: %w", err)
			}
			result.SnapMeta = &meta
			// After a snapshot, all prior entries are compacted.
			// Discard entries that are covered by the snapshot.
			result.Entries = discardCompactedEntries(result.Entries, meta.LastIncludedIndex)

		case RecordTypeConfig:
			cfg, err := raft.UnmarshalConfig(rec.Payload)
			if err != nil {
				return nil, fmt.Errorf("wal: decode cluster config: %w", err)
			}
			result.ClusterCfg = &cfg
		}
	}

	return result, nil
}

// discardCompactedEntries removes entries with index <= snapIndex.
func discardCompactedEntries(entries []raft.Entry, snapIndex raft.Index) []raft.Entry {
	for i, e := range entries {
		if e.Index > snapIndex {
			return entries[i:]
		}
	}
	return nil
}
