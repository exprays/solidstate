package raft

// prevote.go — Pre-Vote extension (§9.6 of the Ongaro dissertation).
//
// Problem: A partitioned follower repeatedly increments its term trying to
// win an election it can never win.  When it reconnects it forces all nodes
// to step down (because its term is now higher), disrupting the cluster.
//
// Solution: Before incrementing its term, a candidate first runs a "pre-vote"
// round using term+1.  It only proceeds to a real election if a quorum
// would grant it a vote.  The pre-vote does NOT update any persistent state.
//
// This file contains helpers specific to the pre-vote phase.  The actual
// state machine is in node.go / raft.go; this file keeps the logic isolated
// for clarity and testability.

// preVoteGranted returns true if this node should grant a pre-vote to the
// candidate described in req, given our current state.
//
// Rules (from the dissertation §9.6):
//  1. The candidate's log must be at least as up-to-date as ours (§5.4.1).
//  2. The candidate's prospective term (req.Term) must be >= our current term.
//  3. We must not have heard from a current leader recently — i.e. we are
//     not suppressing elections because the leader is healthy.
//
// Note: we do NOT check votedFor because pre-votes don't consume the vote.
func preVoteGranted(
	candidateTerm Term,
	candidateLastLogIndex Index,
	candidateLastLogTerm Term,
	ourTerm Term,
	ourLastLogIndex Index,
	ourLastLogTerm Term,
	heardFromLeaderRecently bool,
) bool {
	if heardFromLeaderRecently {
		return false
	}
	if candidateTerm < ourTerm {
		return false
	}
	// §5.4.1 log up-to-date check.
	if candidateLastLogTerm > ourLastLogTerm {
		return true
	}
	if candidateLastLogTerm == ourLastLogTerm && candidateLastLogIndex >= ourLastLogIndex {
		return true
	}
	return false
}

// preVoteQuorumReached returns true if the accumulated pre-vote responses
// constitute a quorum win according to cfg.
func preVoteQuorumReached(votes *quorumVotes) bool {
	return votes.tally() == voteWon
}
