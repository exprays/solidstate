package raft

import "time"

// progressState is the replication state for a single follower.
type progressState uint8

const (
	// progressStateProbe: leader sends one entry at a time and waits for
	// a response before sending more (used after a rejection or on startup).
	progressStateProbe progressState = iota

	// progressStatePipeline: leader sends entries without waiting; tracks
	// in-flight batches via the Inflight counter.
	progressStatePipeline

	// progressStateSnapshot: leader is streaming a snapshot to this peer.
	progressStateSnapshot
)

// Progress tracks the replication state for a single follower as maintained
// by the leader.  This directly mirrors §5.3 of the Raft paper.
type Progress struct {
	// NextIndex is the next log index to send to the follower.
	// Initialised to leader's lastIndex+1 on election.
	NextIndex Index

	// MatchIndex is the highest log index known to be replicated on this peer.
	// Initialised to 0.
	MatchIndex Index

	// State controls the replication pipeline mode.
	State progressState

	// Inflight is the count of AppendEntries batches sent but not yet acked.
	// Only relevant in progressStatePipeline.
	Inflight int

	// MaxInflight is the cap on in-flight batches (copied from RaftConfig).
	MaxInflight int

	// PendingSnapshot is the index of the snapshot being sent (if any).
	PendingSnapshot Index

	// RecentActive is set to true whenever we receive any message from this peer.
	// Used by CheckQuorum to detect whether a quorum is reachable.
	RecentActive bool

	// IsLearner marks this peer as non-voting.
	IsLearner bool

	// LastContact is the wall-clock time of the last message received from
	// this peer (used for lease reads and CheckQuorum).
	LastContact time.Time
}

// newProgress creates a Progress for a peer starting replication from nextIdx.
func newProgress(nextIdx Index, maxInflight int, isLearner bool) *Progress {
	return &Progress{
		NextIndex:   nextIdx,
		MatchIndex:  0,
		State:       progressStateProbe,
		MaxInflight: maxInflight,
		IsLearner:   isLearner,
	}
}

// isPaused returns true when the leader should not send new entries to this peer.
func (p *Progress) isPaused() bool {
	switch p.State {
	case progressStateProbe:
		// In probe mode we send one message and wait.
		return p.Inflight > 0
	case progressStatePipeline:
		return p.Inflight >= p.MaxInflight
	case progressStateSnapshot:
		return true
	}
	return false
}

// becomeProbe transitions to probe mode (e.g., after a rejection).
func (p *Progress) becomeProbe() {
	if p.State == progressStateSnapshot {
		// After a snapshot completes, probe from just past the snapshot.
		p.NextIndex = p.PendingSnapshot + 1
		p.PendingSnapshot = 0
	} else {
		p.NextIndex = p.MatchIndex + 1
	}
	p.State = progressStateProbe
	p.Inflight = 0
}

// becomePipeline transitions to pipeline mode (normal replication).
func (p *Progress) becomePipeline() {
	p.State = progressStatePipeline
	p.Inflight = 0
}

// becomeSnapshot transitions to snapshot mode.
func (p *Progress) becomeSnapshot(snapIdx Index) {
	p.State = progressStateSnapshot
	p.PendingSnapshot = snapIdx
	p.Inflight = 0
}

// maybeUpdate advances MatchIndex and NextIndex when we receive a success
// AppendEntriesResponse.  Returns true if the match index advanced.
func (p *Progress) maybeUpdate(matchIdx Index) bool {
	if matchIdx <= p.MatchIndex {
		return false
	}
	p.MatchIndex = matchIdx
	if p.NextIndex <= matchIdx {
		p.NextIndex = matchIdx + 1
	}
	if p.State == progressStateProbe {
		p.becomePipeline()
	}
	if p.Inflight > 0 {
		p.Inflight--
	}
	return true
}

// maybeDecrTo rolls back NextIndex after a rejected AppendEntries.
// rejected is the index of the first conflicting entry reported by the follower.
// last is the follower's lastIndex (if known, otherwise 0).
func (p *Progress) maybeDecrTo(rejected, last Index) bool {
	if p.State == progressStatePipeline {
		if rejected <= p.MatchIndex {
			// Stale rejection — ignore.
			return false
		}
		p.NextIndex = p.MatchIndex + 1
		return true
	}
	// progressStateProbe
	if p.NextIndex-1 != rejected {
		return false
	}
	if last+1 < p.NextIndex {
		p.NextIndex = last + 1
	} else {
		p.NextIndex--
	}
	if p.NextIndex < 1 {
		p.NextIndex = 1
	}
	p.Inflight = 0
	return true
}

// sentEntries records that n entries have been dispatched.
func (p *Progress) sentEntries(n int) {
	p.Inflight++
	p.NextIndex += Index(n)
}

// touch records that we heard from this peer right now.
func (p *Progress) touch() {
	p.RecentActive = true
	p.LastContact = timeNow()
}

// resetActivity clears the recent-active flag (called once per election timeout).
func (p *Progress) resetActivity() {
	p.RecentActive = false
}

// timeNow is a variable so tests can override it.
var timeNow = func() time.Time { return time.Now() }
