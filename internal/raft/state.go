package raft

import (
	"fmt"
	"sync"
)

// stateStore is an in-memory mirror of the Raft hard state that must be
// persisted to the WAL before any response is sent to peers.
//
// The WAL write itself is handled by the application loop (via Ready.HardState);
// stateStore only tracks the in-memory copy and detects changes.
type stateStore struct {
	mu      sync.Mutex
	current HardState
	dirty   bool // true if not yet flushed to WAL
}

func newStateStore(initial HardState) *stateStore {
	return &stateStore{current: initial}
}

// get returns the current hard state.
func (s *stateStore) get() HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current
}

// setTerm updates the term and clears the vote.
// Returns true if the state changed.
func (s *stateStore) setTerm(t Term) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t <= s.current.CurrentTerm {
		return false
	}
	s.current.CurrentTerm = t
	s.current.VotedFor = ""
	s.dirty = true
	return true
}

// setVote records a vote for candidate in the current term.
// Returns an error if a conflicting vote already exists for this term.
func (s *stateStore) setVote(candidate NodeID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current.VotedFor != "" && s.current.VotedFor != candidate {
		return fmt.Errorf("raft: already voted for %s in term %d", s.current.VotedFor, s.current.CurrentTerm)
	}
	s.current.VotedFor = candidate
	s.dirty = true
	return nil
}

// setCommit advances the commit index (monotonic).
func (s *stateStore) setCommit(idx Index) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if idx > s.current.CommitIndex {
		s.current.CommitIndex = idx
		s.dirty = true
	}
}

// takeDirty returns the current state if dirty and clears the flag.
// Returns nil if nothing has changed since the last flush.
func (s *stateStore) takeDirty() *HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dirty {
		return nil
	}
	hs := s.current
	s.dirty = false
	return &hs
}

// isEqual returns true if two HardState values are identical.
func isHardStateEqual(a, b HardState) bool {
	return a.CurrentTerm == b.CurrentTerm &&
		a.VotedFor == b.VotedFor &&
		a.CommitIndex == b.CommitIndex
}
