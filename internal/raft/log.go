package raft

import (
	"fmt"
	"sync"
)

// raftLog is the in-memory Raft log.  It mirrors the logical log described in
// the paper: entries are 1-indexed and the log is never sparse.
//
// After a snapshot is installed the log may start at an index > 1.
// All access is serialised by the caller (RaftNode holds the state machine lock).
type raftLog struct {
	mu sync.RWMutex

	// entries is the slice of log entries currently in memory.
	// entries[0].Index == offset + 1  (the lowest index in the slice).
	entries []Entry

	// offset is the index of the last snapshotted entry.
	// Entries at indices <= offset have been compacted.
	offset Index

	// offsetTerm is the term of the last snapshotted entry.
	offsetTerm Term

	// committed is the highest index known to be committed.
	committed Index

	// applied is the highest index applied to the state machine.
	applied Index
}

// newRaftLog creates an empty raft log starting from index 0.
func newRaftLog() *raftLog {
	return &raftLog{}
}

// newRaftLogFromSnapshot creates a log that starts at the given snapshot position.
func newRaftLogFromSnapshot(lastIdx Index, lastTerm Term) *raftLog {
	return &raftLog{
		offset:     lastIdx,
		offsetTerm: lastTerm,
		committed:  lastIdx,
		applied:    lastIdx,
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Reads
// ─────────────────────────────────────────────────────────────────────────────

// lastIndex returns the index of the last entry in the log.
// If the log is empty (after a snapshot), returns the snapshot's last index.
func (l *raftLog) lastIndex() Index {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.entries) == 0 {
		return l.offset
	}
	return l.entries[len(l.entries)-1].Index
}

// lastTerm returns the term of the last entry in the log.
func (l *raftLog) lastTerm() Term {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.entries) == 0 {
		return l.offsetTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// term returns the term of the entry at the given index.
// Returns 0 and an error if the index is compacted or out of range.
func (l *raftLog) term(idx Index) (Term, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if idx == l.offset {
		return l.offsetTerm, nil
	}
	if idx < l.offset {
		return 0, fmt.Errorf("raftlog: index %d is compacted (offset=%d)", idx, l.offset)
	}
	if idx > l.lastIndexLocked() {
		return 0, fmt.Errorf("raftlog: index %d out of range (last=%d)", idx, l.lastIndexLocked())
	}
	return l.entries[l.sliceIdx(idx)].Term, nil
}

// entry returns the entry at the given index.
func (l *raftLog) entry(idx Index) (Entry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if idx <= l.offset {
		return Entry{}, fmt.Errorf("raftlog: index %d is compacted (offset=%d)", idx, l.offset)
	}
	if idx > l.lastIndexLocked() {
		return Entry{}, fmt.Errorf("raftlog: index %d out of range (last=%d)", idx, l.lastIndexLocked())
	}
	return l.entries[l.sliceIdx(idx)], nil
}

// slice returns entries in the half-open range [lo, hi).
// Callers must ensure lo > offset (not compacted) and hi <= lastIndex+1.
func (l *raftLog) slice(lo, hi Index) ([]Entry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if lo <= l.offset {
		return nil, fmt.Errorf("raftlog: lo=%d is compacted (offset=%d)", lo, l.offset)
	}
	last := l.lastIndexLocked()
	if hi > last+1 {
		return nil, fmt.Errorf("raftlog: hi=%d > last+1=%d", hi, last+1)
	}
	if lo >= hi {
		return nil, nil
	}
	a := l.sliceIdx(lo)
	b := l.sliceIdx(hi)
	result := make([]Entry, b-a)
	copy(result, l.entries[a:b])
	return result, nil
}

// sliceLimited returns up to maxEntries entries starting from lo (capped at last).
func (l *raftLog) sliceLimited(lo Index, maxEntries int) ([]Entry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if lo <= l.offset {
		return nil, fmt.Errorf("raftlog: lo=%d is compacted (offset=%d)", lo, l.offset)
	}
	last := l.lastIndexLocked()
	if lo > last {
		return nil, nil
	}
	hi := lo + Index(maxEntries)
	if hi > last+1 {
		hi = last + 1
	}
	a := l.sliceIdx(lo)
	b := l.sliceIdx(hi)
	result := make([]Entry, b-a)
	copy(result, l.entries[a:b])
	return result, nil
}

// matchTerm returns true if the log contains an entry at idx with the given term.
func (l *raftLog) matchTerm(idx Index, t Term) bool {
	got, err := l.term(idx)
	return err == nil && got == t
}

// committedIndex returns the current commit index.
func (l *raftLog) committedIndex() Index {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.committed
}

// appliedIndex returns the current applied index.
func (l *raftLog) appliedIndex() Index {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.applied
}

// ─────────────────────────────────────────────────────────────────────────────
// Writes
// ─────────────────────────────────────────────────────────────────────────────

// append adds entries to the end of the log.
// Entries must be contiguous and follow the last entry.
func (l *raftLog) append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	first := entries[0].Index
	last := l.lastIndexLocked()

	if first != last+1 {
		return fmt.Errorf("raftlog: append gap: first=%d, last=%d", first, last)
	}
	l.entries = append(l.entries, entries...)
	return nil
}

// maybeAppend appends entries from a leader's AppendEntries, handling
// the conflict-resolution rule from §5.3: if an existing entry conflicts
// with a new one (same index but different terms), delete the existing entry
// and all that follow it.
//
// prevLogIndex/prevLogTerm must match before appending.
// Returns the last new index on success (0 on conflict).
func (l *raftLog) maybeAppend(prevIdx Index, prevTerm Term, leaderCommit Index, entries []Entry) (Index, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// §5.3: Reply false if log doesn't contain entry at prevLogIndex matching prevTerm.
	if !l.matchTermLocked(prevIdx, prevTerm) {
		return 0, false
	}

	// Find conflicting entry.
	conflictIdx := l.findConflictLocked(entries)
	if conflictIdx != 0 {
		// Entries from conflictIdx onwards conflict — truncate and append.
		l.truncateSuffixLocked(conflictIdx - 1)
		start := conflictIdx - entries[0].Index
		l.entries = append(l.entries, entries[start:]...)
	}

	lastNew := prevIdx + Index(len(entries))
	if leaderCommit > l.committed {
		if leaderCommit < lastNew {
			l.committed = leaderCommit
		} else {
			l.committed = lastNew
		}
	}
	return lastNew, true
}

// commitTo advances the commit index (monotonic).
func (l *raftLog) commitTo(idx Index) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if idx > l.committed {
		l.committed = idx
	}
}

// appliedTo advances the applied index (monotonic).
func (l *raftLog) appliedTo(idx Index) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if idx > l.applied {
		l.applied = idx
	}
}

// compactTo discards all entries at index <= idx, replacing them with
// the snapshot metadata.  Used after a snapshot is taken or installed.
func (l *raftLog) compactTo(idx Index, term Term) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if idx <= l.offset {
		// Already compacted past this point.
		return nil
	}
	if idx > l.lastIndexLocked() {
		// Compact the entire in-memory log.
		l.entries = nil
		l.offset = idx
		l.offsetTerm = term
		return nil
	}
	// Keep entries after idx.
	keep := l.sliceIdx(idx + 1)
	newEntries := make([]Entry, len(l.entries)-keep)
	copy(newEntries, l.entries[keep:])
	l.entries = newEntries
	l.offset = idx
	l.offsetTerm = term
	return nil
}

// restore replaces the log state after installing a snapshot from the leader.
func (l *raftLog) restore(snap *SnapshotMeta) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.offset = snap.LastIncludedIndex
	l.offsetTerm = snap.LastIncludedTerm
	l.committed = snap.LastIncludedIndex
	l.applied = snap.LastIncludedIndex
	l.entries = nil
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers (must be called with l.mu held)
// ─────────────────────────────────────────────────────────────────────────────

func (l *raftLog) lastIndexLocked() Index {
	if len(l.entries) == 0 {
		return l.offset
	}
	return l.entries[len(l.entries)-1].Index
}

// sliceIdx translates a log index to a slice position.
// Precondition: idx > offset && idx <= lastIndex.
func (l *raftLog) sliceIdx(idx Index) int {
	return int(idx - l.offset - 1)
}

func (l *raftLog) matchTermLocked(idx Index, t Term) bool {
	if idx == l.offset {
		return l.offsetTerm == t
	}
	if idx == 0 {
		return true // before the log
	}
	last := l.lastIndexLocked()
	if idx > last || idx < l.offset {
		return false
	}
	return l.entries[l.sliceIdx(idx)].Term == t
}

// findConflictLocked returns the first index of a conflicting entry, or 0.
func (l *raftLog) findConflictLocked(entries []Entry) Index {
	for _, e := range entries {
		if e.Index > l.lastIndexLocked() {
			// All remaining entries are new.
			return 0
		}
		existing := l.entries[l.sliceIdx(e.Index)]
		if existing.Term != e.Term {
			return e.Index
		}
	}
	return 0
}

// truncateSuffixLocked removes all entries with index > idx.
func (l *raftLog) truncateSuffixLocked(idx Index) {
	if idx >= l.lastIndexLocked() {
		return
	}
	if idx <= l.offset {
		l.entries = nil
		return
	}
	l.entries = l.entries[:l.sliceIdx(idx+1)]
}

// ─────────────────────────────────────────────────────────────────────────────
// Committed entries retrieval
// ─────────────────────────────────────────────────────────────────────────────

// nextEntriesTo returns entries in (applied, committed] — ready to apply.
func (l *raftLog) nextEntriesTo(maxIdx Index) []Entry {
	l.mu.RLock()
	defer l.mu.RUnlock()

	lo := l.applied + 1
	hi := l.committed + 1
	if maxIdx+1 < hi {
		hi = maxIdx + 1
	}
	if lo >= hi {
		return nil
	}
	if lo <= l.offset {
		return nil // compacted region — snapshot must be applied first
	}
	last := l.lastIndexLocked()
	if lo > last {
		return nil
	}
	if hi > last+1 {
		hi = last + 1
	}
	a := l.sliceIdx(lo)
	b := l.sliceIdx(hi)
	result := make([]Entry, b-a)
	copy(result, l.entries[a:b])
	return result
}

// hasNextEntries returns true if there are committed but unapplied entries.
func (l *raftLog) hasNextEntries() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.applied < l.committed
}
