package raft

// quorum.go — vote counting and quorum helpers for both normal and
// joint-consensus configurations (§6 of Ongaro & Ousterhout).

// voteResult summarises the outcome of a round of voting.
type voteResult uint8

const (
	votePending voteResult = iota // not enough responses yet
	voteWon                       // quorum achieved
	voteLost                      // quorum impossible
)

// quorumVotes tracks votes cast for a given term/round.
type quorumVotes struct {
	votes map[NodeID]bool // true = granted, false = denied
	cfg   *ClusterConfig
}

func newQuorumVotes(cfg *ClusterConfig) *quorumVotes {
	return &quorumVotes{
		votes: make(map[NodeID]bool),
		cfg:   cfg,
	}
}

// record records a vote from peer. Only the first vote from a peer is counted.
func (q *quorumVotes) record(peer NodeID, granted bool) {
	if _, exists := q.votes[peer]; !exists {
		q.votes[peer] = granted
	}
}

// tally evaluates the current vote state.
// For joint consensus both the new and old voter sets must independently
// achieve quorum (§6).
func (q *quorumVotes) tally() voteResult {
	if q.cfg.IsJoint() {
		newResult := q.tallySet(q.cfg.Voters)
		oldResult := q.tallySet(q.cfg.OldVoters)
		if newResult == voteWon && oldResult == voteWon {
			return voteWon
		}
		if newResult == voteLost || oldResult == voteLost {
			return voteLost
		}
		return votePending
	}
	return q.tallySet(q.cfg.Voters)
}

// tallySet evaluates votes within a specific voter set.
func (q *quorumVotes) tallySet(voters map[NodeID]string) voteResult {
	n := len(voters)
	if n == 0 {
		return voteWon
	}
	quorum := QuorumSize(n)
	granted := 0
	denied := 0
	for id := range voters {
		v, voted := q.votes[id]
		if !voted {
			continue
		}
		if v {
			granted++
		} else {
			denied++
		}
	}
	if granted >= quorum {
		return voteWon
	}
	// If remaining votes cannot reach quorum, it's lost.
	remaining := n - granted - denied
	if granted+remaining < quorum {
		return voteLost
	}
	return votePending
}

// ─────────────────────────────────────────────────────────────────────────────
// Commit index advancement (§5.4)
// ─────────────────────────────────────────────────────────────────────────────

// maybeAdvanceCommit computes the highest log index that has been replicated
// on a quorum of nodes and whose term matches the leader's current term.
//
// Returns the new commit index (or oldCommit if no advance is possible).
//
// The leader MUST NOT commit entries from prior terms by counting replicas
// alone — it can only do so indirectly by committing a current-term entry
// (§5.4.2).
func maybeAdvanceCommit(
	progress map[NodeID]*Progress,
	cfg *ClusterConfig,
	currentTerm Term,
	log *raftLog,
	oldCommit Index,
) Index {
	if cfg.IsJoint() {
		// In joint consensus we need quorum in both old and new sets.
		newCommit := computeQuorumIndex(progress, cfg.Voters, log)
		oldCommit2 := computeQuorumIndex(progress, cfg.OldVoters, log)
		idx := newCommit
		if oldCommit2 < idx {
			idx = oldCommit2
		}
		if idx > oldCommit {
			// §5.4.2: only advance if the entry at idx is from the current term.
			if t, err := log.term(idx); err == nil && t == currentTerm {
				return idx
			}
		}
		return oldCommit
	}

	idx := computeQuorumIndex(progress, cfg.Voters, log)
	if idx > oldCommit {
		if t, err := log.term(idx); err == nil && t == currentTerm {
			return idx
		}
	}
	return oldCommit
}

// computeQuorumIndex finds the highest index that a quorum in voters has matched.
func computeQuorumIndex(progress map[NodeID]*Progress, voters map[NodeID]string, log *raftLog) Index {
	n := len(voters)
	if n == 0 {
		return log.lastIndex()
	}
	// Collect matchIndex values for all voters.
	matches := make([]Index, 0, n)
	for id := range voters {
		if p, ok := progress[id]; ok {
			matches = append(matches, p.MatchIndex)
		} else {
			matches = append(matches, 0)
		}
	}
	// Sort descending; the quorum index is at position quorum-1.
	sortIndicesDesc(matches)
	q := QuorumSize(n)
	if q > len(matches) {
		return 0
	}
	return matches[q-1]
}

// sortIndicesDesc is a simple insertion sort (n is always small).
func sortIndicesDesc(s []Index) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] > s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
