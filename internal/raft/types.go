// Package raft implements the Raft consensus algorithm as described in
// "In Search of an Understandable Consensus Algorithm" (Ongaro & Ousterhout, 2014).
//
// This implementation covers:
//   - Full RaftNode state machine (Follower / Candidate / Leader)
//   - Persistent state stored on WAL (currentTerm, votedFor, log entries)
//   - Pre-Vote extension (§9.6) to prevent disruptive elections
//   - Parallel RequestVote RPCs
//   - Pipelined AppendEntries with batching
//   - Snapshotting (zstd-compressed, chunked transfer)
//   - Joint-consensus membership changes (§6)
//   - Adaptive election timer
//
// All Raft invariants from the paper are enforced with explicit assertions in
// debug builds and heavy unit tests via the deterministic simulation harness
// in the sim sub-package.
package raft

import (
	"fmt"
	"time"
)

// Core Types and Constants for Raft state and RPCs

// NodeID uniquely identifies a Raft peer within a cluster.
type NodeID string

// Term is a Raft term number (monotonically increasing).
type Term uint64

// Index is a Raft log index (1-based; 0 == "before any entry").
type Index uint64

// Role represents the current role of a Raft node.
type Role uint8

const (
	RoleFollower  Role = iota // default on startup
	RoleCandidate             // running for election
	RoleLeader                // leading the cluster
)

// String returns the human-readable role name.
func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "Follower"
	case RoleCandidate:
		return "Candidate"
	case RoleLeader:
		return "Leader"
	default:
		return fmt.Sprintf("Role(%d)", r)
	}
}

// EntryType classifies a log entry.
type EntryType uint8

const (
	// EntryNormal carries an application command (KV mutation, etc.).
	EntryNormal EntryType = iota
	// EntryConfig carries a cluster-membership change (joint-consensus).
	EntryConfig
	// EntryBarrier is a no-op entry appended by a new leader to commit
	// prior-term entries (§8 of the paper).
	EntryBarrier
)

// Entry is a single Raft log entry.
type Entry struct {
	// Term in which this entry was created.
	Term Term
	// Index is the 1-based position of this entry in the log.
	Index Index
	// Type classifies the payload.
	Type EntryType
	// Data is the opaque command payload (marshalled by the application).
	Data []byte
}

// HardState is the Raft persistent state that must survive crashes.
// It is written to the WAL atomically before any response is sent.
type HardState struct {
	// CurrentTerm is the latest term the server has seen.
	CurrentTerm Term
	// VotedFor is the candidate ID this node voted for in CurrentTerm
	// (empty string if none).
	VotedFor NodeID
	// CommitIndex is persisted so we can restore correctly after a crash.
	CommitIndex Index
}

// SoftState is volatile Raft state that is recomputed on startup.
type SoftState struct {
	// Role is the node's current role.
	Role Role
	// Leader is the NodeID of the current cluster leader (best guess).
	Leader NodeID
}

// Progress tracks replication progress for a single follower (kept by the leader).
type Progress struct {
	// NextIndex is the next log index to send to the follower.
	NextIndex Index
	// MatchIndex is the highest log index known to be replicated on the follower.
	MatchIndex Index
	// Paused indicates flow-control has halted new sends to this peer.
	Paused bool
	// Inflight is the number of AppendEntries batches in flight.
	Inflight int
	// RecentActive indicates the follower has responded recently.
	RecentActive bool
	// IsLearner marks this peer as a non-voting learner.
	IsLearner bool
	// SnapshotPending indicates a snapshot is being sent to this peer.
	SnapshotPending bool
	// LastContact is when we last heard from this peer.
	LastContact time.Time
}

// ──────────────────────────────────────────────────────────────────────────
// RPC message types
// ─────────────────────────────────────────────────────────────────────────────

// RequestVoteRequest is sent by a candidate to gather votes.
type RequestVoteRequest struct {
	// Term is the candidate's current term.
	Term Term
	// CandidateID is the node requesting the vote.
	CandidateID NodeID
	// LastLogIndex is the index of the candidate's last log entry.
	LastLogIndex Index
	// LastLogTerm is the term of the candidate's last log entry.
	LastLogTerm Term
	// PreVote, when true, means this is a pre-vote probe (no term increment).
	PreVote bool
}

// RequestVoteResponse is the reply to a RequestVoteRequest.
type RequestVoteResponse struct {
	// Term is the current term of the responding node.
	Term Term
	// VoteGranted is true if the candidate received the vote.
	VoteGranted bool
	// PreVote mirrors the request flag.
	PreVote bool
}

// AppendEntriesRequest is sent by the leader to replicate log entries and
// serve as heartbeats (when Entries is empty).
type AppendEntriesRequest struct {
	// Term is the leader's term.
	Term Term
	// LeaderID allows followers to redirect clients.
	LeaderID NodeID
	// PrevLogIndex is the index of the log entry immediately preceding the new ones.
	PrevLogIndex Index
	// PrevLogTerm is the term of PrevLogIndex entry.
	PrevLogTerm Term
	// Entries are the log entries to store (empty for heartbeat).
	Entries []Entry
	// LeaderCommit is the leader's commitIndex.
	LeaderCommit Index
}

// AppendEntriesResponse is the reply to an AppendEntriesRequest.
type AppendEntriesResponse struct {
	// Term is the current term of the responding node.
	Term Term
	// Success is true if follower contained entry matching PrevLogIndex and PrevLogTerm.
	Success bool
	// FollowerID identifies the respondent (for routing).
	FollowerID NodeID
	// MatchIndex is the highest index the follower has appended (on success).
	MatchIndex Index
	// ConflictTerm is the term of the conflicting entry (for fast log rollback).
	ConflictTerm Term
	// ConflictIndex is the first index of ConflictTerm (for fast log rollback).
	ConflictIndex Index
}

// InstallSnapshotRequest transfers a snapshot chunk to a follower.
type InstallSnapshotRequest struct {
	// Term is the leader's term.
	Term Term
	// LeaderID identifies the sender.
	LeaderID NodeID
	// LastIncludedIndex is the snapshot's last log index.
	LastIncludedIndex Index
	// LastIncludedTerm is the snapshot's last log term.
	LastIncludedTerm Term
	// Offset is the byte offset within the snapshot file.
	Offset uint64
	// Data is the raw (zstd-compressed) snapshot chunk.
	Data []byte
	// Done is true on the final chunk.
	Done bool
	// ConfigData is the cluster config at snapshot time (sent with final chunk).
	ConfigData []byte
}

// InstallSnapshotResponse is the reply to an InstallSnapshotRequest.
type InstallSnapshotResponse struct {
	// Term is the current term of the responding node.
	Term Term
	// Success is true if the chunk was accepted.
	Success bool
	// BytesStored is the total bytes accumulated so far.
	BytesStored uint64
}

// ─────────────────────────────────────────────────────────────────────────────
// Cluster configuration (joint-consensus §6)
// ─────────────────────────────────────────────────────────────────────────────

// ClusterConfig describes the set of nodes in the cluster. During a joint-
// consensus membership change both Old and New are non-nil.
type ClusterConfig struct {
	// Voters is the current (or new) set of voting members.
	Voters map[NodeID]string // NodeID -> peer address
	// OldVoters is the previous voter set during joint consensus.
	// Nil when not in a joint-consensus transition.
	OldVoters map[NodeID]string
	// Learners are non-voting members that receive log replication.
	Learners map[NodeID]string
	// Index is the log index at which this config was committed.
	Index Index
}

// IsJoint returns true when the config represents a joint-consensus state.
func (c *ClusterConfig) IsJoint() bool {
	return len(c.OldVoters) > 0
}

// AllVoters returns the union of Voters and OldVoters (for joint quorum).
func (c *ClusterConfig) AllVoters() []NodeID {
	seen := make(map[NodeID]struct{})
	var ids []NodeID
	for id := range c.Voters {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
	}
	for id := range c.OldVoters {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
	}
	return ids
}

// QuorumSize returns the majority quorum size for a set of n voters.
func QuorumSize(n int) int {
	return n/2 + 1
}

// ─────────────────────────────────────────────────────────────────────────────
// Ready — the output batch consumed by the application loop
// ─────────────────────────────────────────────────────────────────────────────

// Ready contains all outputs the application must process before calling
// Node.Advance(). Inspired by etcd's Ready struct.
type Ready struct {
	// HardState must be persisted to stable storage before Messages are sent.
	// Zero-value means no change.
	HardState *HardState

	// Entries must be appended to the WAL before Messages are sent.
	Entries []Entry

	// CommittedEntries are entries that can now be applied to the state machine.
	CommittedEntries []Entry

	// Messages are the outbound RPCs to send to peers.
	Messages []Message

	// Snapshot, if non-nil, must be applied to the state machine (follower side).
	Snapshot *SnapshotMeta

	// SoftState reflects volatile state changes (role change, new leader).
	SoftState *SoftState

	// MustSync indicates the WAL fsync must happen before messages are sent.
	MustSync bool
}

// IsEmpty returns true when the Ready has no work to do.
func (r *Ready) IsEmpty() bool {
	return r.HardState == nil &&
		len(r.Entries) == 0 &&
		len(r.CommittedEntries) == 0 &&
		len(r.Messages) == 0 &&
		r.Snapshot == nil &&
		r.SoftState == nil
}

// Message wraps a Raft RPC with its destination peer.
type Message struct {
	To   NodeID
	Type MessageType
	// Exactly one of the following is non-nil, depending on Type.
	AppendEntries           *AppendEntriesRequest
	AppendEntriesResponse   *AppendEntriesResponse
	RequestVote             *RequestVoteRequest
	RequestVoteResponse     *RequestVoteResponse
	InstallSnapshot         *InstallSnapshotRequest
	InstallSnapshotResponse *InstallSnapshotResponse
}

// MessageType identifies the RPC type of a Message.
type MessageType uint8

const (
	MsgAppendEntries MessageType = iota
	MsgAppendEntriesResponse
	MsgRequestVote
	MsgRequestVoteResponse
	MsgInstallSnapshot
	MsgInstallSnapshotResponse
	MsgHeartbeat
	MsgHeartbeatResponse
	MsgPropose     // local: application submits a command
	MsgReadIndex   // local: linearisable read
	MsgSnapRequest // local: trigger snapshot
)

func (m MessageType) String() string {
	switch m {
	case MsgAppendEntries:
		return "AppendEntries"
	case MsgAppendEntriesResponse:
		return "AppendEntriesResponse"
	case MsgRequestVote:
		return "RequestVote"
	case MsgRequestVoteResponse:
		return "RequestVoteResponse"
	case MsgInstallSnapshot:
		return "InstallSnapshot"
	case MsgInstallSnapshotResponse:
		return "InstallSnapshotResponse"
	case MsgHeartbeat:
		return "Heartbeat"
	case MsgHeartbeatResponse:
		return "HeartbeatResponse"
	case MsgPropose:
		return "Propose"
	case MsgReadIndex:
		return "ReadIndex"
	case MsgSnapRequest:
		return "SnapRequest"
	default:
		return fmt.Sprintf("Msg(%d)", m)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Snapshot metadata
// ─────────────────────────────────────────────────────────────────────────────

// SnapshotMeta carries the metadata for a Raft snapshot.
type SnapshotMeta struct {
	// LastIncludedIndex is the highest log index captured.
	LastIncludedIndex Index
	// LastIncludedTerm is the term of LastIncludedIndex.
	LastIncludedTerm Term
	// ConfigData is the marshalled ClusterConfig at snapshot time.
	ConfigData []byte
	// Size is the total uncompressed snapshot size in bytes.
	Size uint64
	// Path is the local filesystem path to the snapshot file.
	Path string
}

// ─────────────────────────────────────────────────────────────────────────────
// Tick / Timer constants
// ─────────────────────────────────────────────────────────────────────────────

const (
	// DefaultHeartbeatTick is the number of logical ticks between heartbeats.
	DefaultHeartbeatTick = 1

	// DefaultElectionTickMin is the minimum election timeout in ticks.
	DefaultElectionTickMin = 10

	// DefaultElectionTickMax is the maximum election timeout in ticks (adaptive).
	DefaultElectionTickMax = 20

	// MaxInflightMessages is the maximum number of in-flight AppendEntries
	// batches per follower before flow-control kicks in.
	MaxInflightMessages = 16

	// MaxAppendBatchSize is the maximum number of entries in one AppendEntries.
	MaxAppendBatchSize = 64

	// SnapshotChunkSize is the size of each snapshot chunk in bytes (1 MiB).
	SnapshotChunkSize = 1 << 20
)
