package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"time"

	"go.uber.org/zap"
)

// ─────────────────────────────────────────────────────────────────────────────
// RaftNode
// ─────────────────────────────────────────────────────────────────────────────

// RaftNode is the Raft state machine.  It is driven by the application via
// two methods:
//
//  1. Tick() — called at a fixed rate (e.g., every 10ms) to drive timeouts.
//  2. Step(msg) — delivers an incoming message (local proposal or peer RPC).
//
// Outputs are collected in Ready() which the application must drain before
// calling Advance().  This is the same "Ready/Advance" pattern used by etcd.
//
// All methods are safe for concurrent use from multiple goroutines.
type RaftNode struct {
	mu sync.Mutex

	// ── Identity ──────────────────────────────────────────────────────────
	id  NodeID
	log *zap.Logger

	// ── Persistent state (flushed to WAL on every change) ─────────────────
	hardState HardState // currentTerm, votedFor, commitIndex

	// ── Volatile state ─────────────────────────────────────────────────────
	role   Role
	leader NodeID

	// ── Log ────────────────────────────────────────────────────────────────
	raftLog *raftLog

	// ── Leader state (only valid when role == RoleLeader) ─────────────────
	progress    map[NodeID]*Progress
	pendingConf *Entry // queued config change waiting for application

	// ── Candidate state ────────────────────────────────────────────────────
	votes       *quorumVotes // nil when not a candidate
	preVotes    *quorumVotes // nil when not in pre-vote phase
	inPreVote   bool

	// ── Configuration ──────────────────────────────────────────────────────
	cfg    ClusterConfig
	cfgCfg Config // node config (timeouts, etc.)

	// ── Timers ─────────────────────────────────────────────────────────────
	electionTimer  *electionTimer
	heartbeatElapsed int

	// ── Pending snapshot ───────────────────────────────────────────────────
	pendingSnap *SnapshotMeta

	// ── Output buffer (drained by Ready) ───────────────────────────────────
	readyBuf ready

	// ── Pending proposals (commands from the application) ─────────────────
	pendingProposals []Entry
}

// Config holds tunables for a RaftNode.
type Config struct {
	// ID is this node's unique identifier.
	ID NodeID
	// Peers is the initial cluster configuration (NodeID -> peer address).
	Peers map[NodeID]string
	// HeartbeatTick is the number of ticks between leader heartbeats.
	HeartbeatTick int
	// ElectionTickMin is the minimum election timeout in ticks.
	ElectionTickMin int
	// ElectionTickMax is the maximum election timeout in ticks.
	ElectionTickMax int
	// MaxAppendEntries is the max log entries per AppendEntries RPC.
	MaxAppendEntries int
	// MaxInflight is the max in-flight AppendEntries RPCs per peer.
	MaxInflight int
	// PreVote enables the Pre-Vote extension (§9.6).
	PreVote bool
	// Logger is the structured logger.  nil disables logging.
	Logger *zap.Logger
}

func (c *Config) heartbeatTick() int {
	if c.HeartbeatTick <= 0 {
		return DefaultHeartbeatTick
	}
	return c.HeartbeatTick
}
func (c *Config) electionTickMin() int {
	if c.ElectionTickMin <= 0 {
		return DefaultElectionTickMin
	}
	return c.ElectionTickMin
}
func (c *Config) electionTickMax() int {
	if c.ElectionTickMax <= 0 {
		return DefaultElectionTickMax
	}
	return c.ElectionTickMax
}
func (c *Config) maxAppendEntries() int {
	if c.MaxAppendEntries <= 0 {
		return MaxAppendBatchSize
	}
	return c.MaxAppendEntries
}
func (c *Config) maxInflight() int {
	if c.MaxInflight <= 0 {
		return MaxInflightMessages
	}
	return c.MaxInflight
}

// ready is the internal buffer for pending output.
type ready struct {
	hardState        *HardState
	entries          []Entry
	committedEntries []Entry
	messages         []Message
	snapshot         *SnapshotMeta
	softState        *SoftState
	mustSync         bool
}

// ─────────────────────────────────────────────────────────────────────────────
// Construction
// ─────────────────────────────────────────────────────────────────────────────

// NewRaftNode creates and returns a new RaftNode.
// If snap != nil the node restores from that snapshot.
// prevHardState, if non-nil, restores persisted term/vote from WAL.
// prevEntries are WAL-recovered log entries.
func NewRaftNode(cfg Config, prevHardState *HardState, prevEntries []Entry, snap *SnapshotMeta) (*RaftNode, error) {
	if cfg.ID == "" {
		return nil, fmt.Errorf("raft: node ID must not be empty")
	}
	if cfg.electionTickMin() >= cfg.electionTickMax() {
		return nil, fmt.Errorf("raft: electionTickMin must be < electionTickMax")
	}

	logger := cfg.Logger
	if logger == nil {
		logger = zap.NewNop()
	}

	seed := int64(hashNodeID(cfg.ID))
	rng := rand.New(rand.NewSource(seed + time.Now().UnixNano()))

	r := &RaftNode{
		id:      cfg.ID,
		log:     logger.With(zap.String("node", string(cfg.ID))),
		cfgCfg:  cfg,
		raftLog: newRaftLog(),
		electionTimer: newElectionTimer(
			cfg.electionTickMin(),
			cfg.electionTickMax(),
			rng,
		),
	}

	// Build initial cluster config from peers.
	voters := make(map[NodeID]string, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		voters[id] = addr
	}
	if _, ok := voters[cfg.ID]; !ok && len(voters) > 0 {
		voters[cfg.ID] = ""
	}
	r.cfg = ClusterConfig{
		Voters:   voters,
		Learners: make(map[NodeID]string),
	}

	// Restore snapshot if provided.
	if snap != nil {
		r.raftLog = newRaftLogFromSnapshot(snap.LastIncludedIndex, snap.LastIncludedTerm)
		if len(snap.ConfigData) > 0 {
			restored, err := UnmarshalConfig(snap.ConfigData)
			if err != nil {
				return nil, fmt.Errorf("raft: restore config from snapshot: %w", err)
			}
			r.cfg = restored
		}
	}

	// Restore hard state from WAL.
	if prevHardState != nil {
		r.hardState = *prevHardState
	}

	// Replay WAL entries.
	if len(prevEntries) > 0 {
		if err := r.raftLog.append(prevEntries); err != nil {
			return nil, fmt.Errorf("raft: replay WAL entries: %w", err)
		}
		// Re-apply committed entries up to commitIndex.
		r.raftLog.commitTo(r.hardState.CommitIndex)
		r.raftLog.appliedTo(r.hardState.CommitIndex)
	}

	r.becomeFollower(r.hardState.CurrentTerm, "")
	r.log.Info("raft node initialised",
		zap.String("role", r.role.String()),
		zap.Uint64("term", uint64(r.hardState.CurrentTerm)),
		zap.Uint64("lastIndex", uint64(r.raftLog.lastIndex())),
	)
	return r, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// Public API
// ─────────────────────────────────────────────────────────────────────────────

// Tick advances the logical clock by one tick.  The application must call this
// at a regular interval (e.g., every 10ms) to drive election and heartbeat
// timeouts.
func (r *RaftNode) Tick() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tick()
}

// Step delivers msg to the state machine.
func (r *RaftNode) Step(msg Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.step(msg)
}

// Ready returns the latest batch of outputs the application must process.
// Returns nil if there is nothing to do.
func (r *RaftNode) Ready() *Ready {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.collectReady()
}

// Advance tells the node that the application has:
//   - persisted HardState and Entries to the WAL
//   - applied CommittedEntries to the state machine
//   - sent all Messages to peers
//
// After Advance, the node may generate new entries for the next Ready batch.
func (r *RaftNode) Advance(rd *Ready) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rd == nil {
		return
	}
	if len(rd.CommittedEntries) > 0 {
		last := rd.CommittedEntries[len(rd.CommittedEntries)-1]
		r.raftLog.appliedTo(last.Index)
	}
	if rd.Snapshot != nil {
		r.raftLog.appliedTo(rd.Snapshot.LastIncludedIndex)
	}
}

// Propose submits a command to the Raft log.  Only valid on the leader.
// Returns ErrNotLeader if this node is not currently the leader.
func (r *RaftNode) Propose(data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.role != RoleLeader {
		return ErrNotLeader
	}
	r.appendEntry(Entry{Type: EntryNormal, Data: data})
	r.bcastAppendEntries()
	return nil
}

// ProposeConfig submits a membership change.  Only valid on the leader.
func (r *RaftNode) ProposeConfig(data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.role != RoleLeader {
		return ErrNotLeader
	}
	r.appendEntry(Entry{Type: EntryConfig, Data: data})
	r.bcastAppendEntries()
	return nil
}

// HardStateSnapshot returns the current hard state (for WAL persistence).
func (r *RaftNode) HardStateSnapshot() HardState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hardState
}

// SoftStateSnapshot returns volatile state (for metrics / redirects).
func (r *RaftNode) SoftStateSnapshot() SoftState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return SoftState{Role: r.role, Leader: r.leader}
}

// ClusterConfig returns the current cluster configuration.
func (r *RaftNode) ClusterConfig() ClusterConfig {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cfg
}

// ReportSnapshot is called by the application to report the result of sending
// a snapshot to a peer.
func (r *RaftNode) ReportSnapshot(peer NodeID, success bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.progress[peer]; ok {
		p.SnapshotPending = false
		if !success {
			p.NextIndex = r.raftLog.offset + 1
		}
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Internal state machine
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) tick() {
	switch r.role {
	case RoleFollower, RoleCandidate:
		if r.electionTimer.tick() {
			r.electionTimer.reset()
			if err := r.step(Message{Type: MsgRequestVote}); err != nil {
				r.log.Warn("election tick step error", zap.Error(err))
			}
		}
	case RoleLeader:
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.cfgCfg.heartbeatTick() {
			r.heartbeatElapsed = 0
			r.bcastHeartbeat()
		}
	}
}

func (r *RaftNode) step(msg Message) error {
	// ── Term check (§5.1) ────────────────────────────────────────────────
	msgTerm := r.msgTerm(msg)
	if msgTerm > r.hardState.CurrentTerm {
		// Any message with a higher term converts this node to follower.
		if msg.Type != MsgRequestVote && msg.Type != MsgInstallSnapshot {
			r.becomeFollower(msgTerm, "")
		} else if msg.RequestVote != nil && msg.RequestVote.PreVote {
			// Pre-vote: don't update term or revert role.
		} else {
			r.becomeFollower(msgTerm, "")
		}
	}
	if msgTerm < r.hardState.CurrentTerm && msgTerm > 0 {
		// Stale message — ignore (except pre-vote which uses candidate's current term).
		if msg.RequestVote == nil || !msg.RequestVote.PreVote {
			return nil
		}
	}

	switch msg.Type {
	// ── Timeout (triggered locally by Tick) ─────────────────────────────
	case MsgRequestVote:
		if msg.RequestVote == nil {
			// Local election timeout — start election or pre-vote.
			if r.cfgCfg.PreVote && r.role == RoleFollower {
				r.startPreVote()
			} else {
				r.startElection()
			}
			return nil
		}
		return r.handleRequestVote(*msg.RequestVote)

	case MsgRequestVoteResponse:
		if msg.RequestVoteResponse != nil {
			r.handleRequestVoteResponse(msg.To, *msg.RequestVoteResponse)
		}

	case MsgAppendEntries:
		if msg.AppendEntries != nil {
			r.handleAppendEntries(*msg.AppendEntries)
		}

	case MsgAppendEntriesResponse:
		if msg.AppendEntriesResponse != nil {
			r.handleAppendEntriesResponse(*msg.AppendEntriesResponse)
		}

	case MsgInstallSnapshot:
		if msg.InstallSnapshot != nil {
			r.handleInstallSnapshot(*msg.InstallSnapshot)
		}

	case MsgInstallSnapshotResponse:
		if msg.InstallSnapshotResponse != nil {
			r.handleInstallSnapshotResponse(msg.To, *msg.InstallSnapshotResponse)
		}

	case MsgHeartbeat:
		if msg.AppendEntries != nil {
			r.handleHeartbeat(*msg.AppendEntries)
		}

	case MsgHeartbeatResponse:
		if msg.AppendEntriesResponse != nil {
			r.handleHeartbeatResponse(msg.To, *msg.AppendEntriesResponse)
		}

	case MsgPropose:
		if r.role != RoleLeader {
			return ErrNotLeader
		}
		r.appendEntry(Entry{Type: EntryNormal, Data: msg.AppendEntries.Entries[0].Data})
		r.bcastAppendEntries()

	case MsgSnapRequest:
		// Application requests a snapshot be taken.
		r.readyBuf.snapshot = r.pendingSnap

	default:
		return fmt.Errorf("raft: unknown message type %s", msg.Type)
	}
	return nil
}

// ─────────────────────────────────────────────────────────────────────────────
// Role transitions
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) becomeFollower(term Term, leader NodeID) {
	r.role = RoleFollower
	r.leader = leader
	r.votes = nil
	r.preVotes = nil
	r.inPreVote = false
	r.progress = nil
	r.setTerm(term)
	r.electionTimer.reset()
	r.emitSoftState()
	r.log.Debug("became follower", zap.Uint64("term", uint64(term)), zap.String("leader", string(leader)))
}

func (r *RaftNode) becomeCandidate() {
	r.role = RoleCandidate
	r.leader = ""
	r.progress = nil
	newTerm := r.hardState.CurrentTerm + 1
	r.setTermAndVote(newTerm, r.id)
	r.votes = newQuorumVotes(&r.cfg)
	r.votes.record(r.id, true) // vote for self
	r.inPreVote = false
	r.electionTimer.reset()
	r.emitSoftState()
	r.log.Info("became candidate", zap.Uint64("term", uint64(newTerm)))
}

func (r *RaftNode) becomeLeader() {
	r.role = RoleLeader
	r.leader = r.id
	r.votes = nil
	r.preVotes = nil
	r.inPreVote = false

	// Initialise follower progress.
	r.progress = make(map[NodeID]*Progress, len(r.cfg.Voters))
	lastIdx := r.raftLog.lastIndex()
	for id := range r.cfg.Voters {
		r.progress[id] = &Progress{
			NextIndex:  lastIdx + 1,
			MatchIndex: 0,
		}
	}
	// Leader sets its own match to last log index.
	if self, ok := r.progress[r.id]; ok {
		self.MatchIndex = lastIdx
		self.NextIndex = lastIdx + 1
	}

	// §8: Append a barrier entry in the new term so prior-term entries can be
	// committed via the quorum rule.
	r.appendEntry(Entry{Type: EntryBarrier})
	r.bcastAppendEntries()

	r.emitSoftState()
	r.log.Info("became leader", zap.Uint64("term", uint64(r.hardState.CurrentTerm)))
}

// ─────────────────────────────────────────────────────────────────────────────
// Elections & Pre-Vote (§9.6)
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) startPreVote() {
	r.inPreVote = true
	r.preVotes = newQuorumVotes(&r.cfg)
	r.preVotes.record(r.id, true)
	r.log.Debug("starting pre-vote", zap.Uint64("term", uint64(r.hardState.CurrentTerm+1)))

	req := RequestVoteRequest{
		Term:         r.hardState.CurrentTerm + 1,
		CandidateID:  r.id,
		LastLogIndex: r.raftLog.lastIndex(),
		LastLogTerm:  r.raftLog.lastTerm(),
		PreVote:      true,
	}
	for id := range r.cfg.Voters {
		if id == r.id {
			continue
		}
		r.sendMessage(Message{
			To:          id,
			Type:        MsgRequestVote,
			RequestVote: &req,
		})
	}
}

func (r *RaftNode) startElection() {
	r.becomeCandidate()
	r.log.Info("starting election", zap.Uint64("term", uint64(r.hardState.CurrentTerm)))

	// Single-node cluster wins immediately.
	if r.votes.tally() == voteWon {
		r.becomeLeader()
		return
	}

	req := RequestVoteRequest{
		Term:         r.hardState.CurrentTerm,
		CandidateID:  r.id,
		LastLogIndex: r.raftLog.lastIndex(),
		LastLogTerm:  r.raftLog.lastTerm(),
		PreVote:      false,
	}
	for id := range r.cfg.Voters {
		if id == r.id {
			continue
		}
		r.sendMessage(Message{
			To:          id,
			Type:        MsgRequestVote,
			RequestVote: &req,
		})
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// RequestVote handler (§5.2)
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) handleRequestVote(req RequestVoteRequest) error {
	lastIdx := r.raftLog.lastIndex()
	lastTerm := r.raftLog.lastTerm()

	// §5.4.1: Candidate's log must be at least as up-to-date as ours.
	logOK := req.LastLogTerm > lastTerm ||
		(req.LastLogTerm == lastTerm && req.LastLogIndex >= lastIdx)

	var grant bool
	if req.PreVote {
		// Pre-vote: grant if log is OK and we haven't heard from a leader recently.
		grant = logOK && req.Term >= r.hardState.CurrentTerm
	} else {
		// Normal vote: §5.2 — grant if term is OK, log is OK, and we haven't voted.
		termOK := req.Term >= r.hardState.CurrentTerm
		notVoted := r.hardState.VotedFor == "" || r.hardState.VotedFor == req.CandidateID
		grant = termOK && logOK && notVoted
		if grant {
			r.setVote(req.CandidateID)
			r.electionTimer.reset() // §5.2: reset timer when granting vote
		}
	}

	resp := &RequestVoteResponse{
		Term:        r.hardState.CurrentTerm,
		VoteGranted: grant,
		PreVote:     req.PreVote,
	}
	r.log.Debug("request-vote",
		zap.String("from", string(req.CandidateID)),
		zap.Bool("granted", grant),
		zap.Bool("prevote", req.PreVote),
	)
	r.sendMessage(Message{
		To:                  req.CandidateID,
		Type:                MsgRequestVoteResponse,
		RequestVoteResponse: resp,
	})
	return nil
}

// ─────────────────────────────────────────────────────────────────────────────
// RequestVote response handler
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) handleRequestVoteResponse(from NodeID, resp RequestVoteResponse) {
	if resp.Term > r.hardState.CurrentTerm {
		r.becomeFollower(resp.Term, "")
		return
	}
	if resp.PreVote {
		if !r.inPreVote || r.preVotes == nil {
			return
		}
		r.preVotes.record(from, resp.VoteGranted)
		switch r.preVotes.tally() {
		case voteWon:
			r.inPreVote = false
			r.startElection()
		case voteLost:
			r.inPreVote = false
			r.becomeFollower(r.hardState.CurrentTerm, "")
		}
		return
	}

	if r.role != RoleCandidate || r.votes == nil {
		return
	}
	r.votes.record(from, resp.VoteGranted)
	switch r.votes.tally() {
	case voteWon:
		r.becomeLeader()
	case voteLost:
		r.becomeFollower(r.hardState.CurrentTerm, "")
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// AppendEntries handler (§5.3)
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) handleAppendEntries(req AppendEntriesRequest) {
	if req.Term < r.hardState.CurrentTerm {
		r.sendAppendReject(req.LeaderID, req.Term, 0, 0)
		return
	}

	r.becomeFollower(req.Term, req.LeaderID)
	r.electionTimer.reset()

	// §5.3: Reject if log doesn't contain prevLog entry.
	if !r.raftLog.matchTerm(req.PrevLogIndex, req.PrevLogTerm) {
		conflictTerm, conflictIdx := r.findConflict(req.PrevLogIndex)
		r.log.Debug("append-entries reject",
			zap.Uint64("prevLogIndex", uint64(req.PrevLogIndex)),
			zap.Uint64("conflictTerm", uint64(conflictTerm)),
		)
		r.sendAppendReject(req.LeaderID, req.Term, conflictTerm, conflictIdx)
		return
	}

	lastNew, ok := r.raftLog.maybeAppend(req.PrevLogIndex, req.PrevLogTerm, req.LeaderCommit, req.Entries)
	if !ok {
		conflictTerm, conflictIdx := r.findConflict(req.PrevLogIndex)
		r.sendAppendReject(req.LeaderID, req.Term, conflictTerm, conflictIdx)
		return
	}

	// Persist entries to WAL output buffer.
	if len(req.Entries) > 0 {
		r.readyBuf.entries = append(r.readyBuf.entries, req.Entries...)
		r.readyBuf.mustSync = true
	}

	// Update commit and collect committed entries.
	newCommit := req.LeaderCommit
	if lastNew < newCommit {
		newCommit = lastNew
	}
	if newCommit > r.hardState.CommitIndex {
		r.setCommit(newCommit)
	}
	r.collectCommittedEntries()

	r.sendMessage(Message{
		To:   req.LeaderID,
		Type: MsgAppendEntriesResponse,
		AppendEntriesResponse: &AppendEntriesResponse{
			Term:       r.hardState.CurrentTerm,
			Success:    true,
			FollowerID: r.id,
			MatchIndex: lastNew,
		},
	})
}

func (r *RaftNode) handleHeartbeat(req AppendEntriesRequest) {
	if req.Term < r.hardState.CurrentTerm {
		return
	}
	r.becomeFollower(req.Term, req.LeaderID)
	r.electionTimer.reset()
	if req.LeaderCommit > r.hardState.CommitIndex {
		r.setCommit(req.LeaderCommit)
		r.collectCommittedEntries()
	}
	r.sendMessage(Message{
		To:   req.LeaderID,
		Type: MsgHeartbeatResponse,
		AppendEntriesResponse: &AppendEntriesResponse{
			Term:       r.hardState.CurrentTerm,
			Success:    true,
			FollowerID: r.id,
			MatchIndex: r.raftLog.lastIndex(),
		},
	})
}

// ─────────────────────────────────────────────────────────────────────────────
// AppendEntries response handler (leader side)
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) handleAppendEntriesResponse(resp AppendEntriesResponse) {
	if r.role != RoleLeader {
		return
	}
	if resp.Term > r.hardState.CurrentTerm {
		r.becomeFollower(resp.Term, "")
		return
	}

	p, ok := r.progress[resp.FollowerID]
	if !ok {
		return
	}
	p.RecentActive = true
	p.LastContact = time.Now()
	if p.Inflight > 0 {
		p.Inflight--
	}

	if resp.Success {
		// Advance follower's match/next.
		if resp.MatchIndex > p.MatchIndex {
			p.MatchIndex = resp.MatchIndex
		}
		p.NextIndex = p.MatchIndex + 1
		p.Paused = false
		r.maybeCommit()
		// Pipeline: immediately send more if available.
		r.maybeSendAppend(resp.FollowerID)
	} else {
		// Fast log conflict resolution (Leader Completeness property §5.4).
		if resp.ConflictTerm > 0 {
			// Find the last entry with ConflictTerm in our log.
			idx := r.findLastTermEntry(resp.ConflictTerm)
			if idx > 0 {
				p.NextIndex = idx + 1
			} else {
				p.NextIndex = resp.ConflictIndex
			}
		} else if resp.ConflictIndex > 0 {
			p.NextIndex = resp.ConflictIndex
		} else if p.NextIndex > 1 {
			p.NextIndex--
		}
		if p.NextIndex < 1 {
			p.NextIndex = 1
		}
		r.maybeSendAppend(resp.FollowerID)
	}
}

func (r *RaftNode) handleHeartbeatResponse(from NodeID, resp AppendEntriesResponse) {
	if r.role != RoleLeader {
		return
	}
	if resp.Term > r.hardState.CurrentTerm {
		r.becomeFollower(resp.Term, "")
		return
	}
	p, ok := r.progress[from]
	if !ok {
		return
	}
	p.RecentActive = true
	p.LastContact = time.Now()
	// If follower is behind, start replication.
	if p.MatchIndex < r.raftLog.lastIndex() {
		r.maybeSendAppend(from)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// InstallSnapshot handler
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) handleInstallSnapshot(req InstallSnapshotRequest) {
	if req.Term < r.hardState.CurrentTerm {
		r.sendMessage(Message{
			To:   req.LeaderID,
			Type: MsgInstallSnapshotResponse,
			InstallSnapshotResponse: &InstallSnapshotResponse{
				Term:    r.hardState.CurrentTerm,
				Success: false,
			},
		})
		return
	}
	r.becomeFollower(req.Term, req.LeaderID)
	r.electionTimer.reset()

	snap := &SnapshotMeta{
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		ConfigData:        req.ConfigData,
	}

	if req.Done {
		// Full snapshot received — restore log and config.
		if req.LastIncludedIndex > r.raftLog.lastIndex() {
			r.raftLog.restore(snap)
			r.setCommit(req.LastIncludedIndex)
			if len(req.ConfigData) > 0 {
				if cfg, err := UnmarshalConfig(req.ConfigData); err == nil {
					r.cfg = cfg
				}
			}
			r.readyBuf.snapshot = snap
		}
	}

	r.sendMessage(Message{
		To:   req.LeaderID,
		Type: MsgInstallSnapshotResponse,
		InstallSnapshotResponse: &InstallSnapshotResponse{
			Term:    r.hardState.CurrentTerm,
			Success: true,
		},
	})
}

func (r *RaftNode) handleInstallSnapshotResponse(from NodeID, resp InstallSnapshotResponse) {
	if r.role != RoleLeader {
		return
	}
	if resp.Term > r.hardState.CurrentTerm {
		r.becomeFollower(resp.Term, "")
		return
	}
	p, ok := r.progress[from]
	if !ok {
		return
	}
	p.SnapshotPending = false
	if resp.Success {
		p.MatchIndex = r.pendingSnap.LastIncludedIndex
		p.NextIndex = r.pendingSnap.LastIncludedIndex + 1
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Leader helpers: broadcast / pipeline
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) bcastAppendEntries() {
	for id := range r.cfg.Voters {
		if id == r.id {
			continue
		}
		r.maybeSendAppend(id)
	}
	for id := range r.cfg.OldVoters {
		if id == r.id {
			continue
		}
		r.maybeSendAppend(id)
	}
}

func (r *RaftNode) bcastHeartbeat() {
	for id := range r.cfg.Voters {
		if id == r.id {
			continue
		}
		r.sendHeartbeat(id)
	}
	for id := range r.cfg.OldVoters {
		if id == r.id {
			continue
		}
		r.sendHeartbeat(id)
	}
}

func (r *RaftNode) maybeSendAppend(to NodeID) {
	p, ok := r.progress[to]
	if !ok {
		return
	}
	if p.SnapshotPending {
		return
	}
	if p.Inflight >= r.cfgCfg.maxInflight() {
		p.Paused = true
		return
	}

	nextIdx := p.NextIndex
	lastIdx := r.raftLog.lastIndex()

	// Check if follower needs a snapshot.
	if nextIdx <= r.raftLog.offset {
		if r.pendingSnap != nil {
			r.sendSnapshot(to, p)
		}
		return
	}
	if nextIdx > lastIdx {
		// Nothing to send.
		return
	}

	entries, err := r.raftLog.sliceLimited(nextIdx, r.cfgCfg.maxAppendEntries())
	if err != nil || len(entries) == 0 {
		return
	}

	prevIdx := nextIdx - 1
	prevTerm, err := r.raftLog.term(prevIdx)
	if err != nil {
		// Can't get prev term — need snapshot.
		if r.pendingSnap != nil {
			r.sendSnapshot(to, p)
		}
		return
	}

	req := &AppendEntriesRequest{
		Term:         r.hardState.CurrentTerm,
		LeaderID:     r.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: r.hardState.CommitIndex,
	}
	p.Inflight++
	p.NextIndex += Index(len(entries))

	r.sendMessage(Message{
		To:            to,
		Type:          MsgAppendEntries,
		AppendEntries: req,
	})
}

func (r *RaftNode) sendHeartbeat(to NodeID) {
	commit := r.hardState.CommitIndex
	if p, ok := r.progress[to]; ok && p.MatchIndex < commit {
		commit = p.MatchIndex
	}
	r.sendMessage(Message{
		To:   to,
		Type: MsgHeartbeat,
		AppendEntries: &AppendEntriesRequest{
			Term:         r.hardState.CurrentTerm,
			LeaderID:     r.id,
			LeaderCommit: commit,
		},
	})
}

func (r *RaftNode) sendSnapshot(to NodeID, p *Progress) {
	if r.pendingSnap == nil {
		return
	}
	p.SnapshotPending = true
	cfgData := MarshalConfig(r.cfg)
	r.sendMessage(Message{
		To:   to,
		Type: MsgInstallSnapshot,
		InstallSnapshot: &InstallSnapshotRequest{
			Term:              r.hardState.CurrentTerm,
			LeaderID:          r.id,
			LastIncludedIndex: r.pendingSnap.LastIncludedIndex,
			LastIncludedTerm:  r.pendingSnap.LastIncludedTerm,
			ConfigData:        cfgData,
			Done:              true, // chunked transfer handled by transport layer
		},
	})
}

func (r *RaftNode) sendAppendReject(to NodeID, term Term, conflictTerm Term, conflictIdx Index) {
	r.sendMessage(Message{
		To:   to,
		Type: MsgAppendEntriesResponse,
		AppendEntriesResponse: &AppendEntriesResponse{
			Term:          r.hardState.CurrentTerm,
			Success:       false,
			FollowerID:    r.id,
			ConflictTerm:  conflictTerm,
			ConflictIndex: conflictIdx,
		},
	})
}

// ─────────────────────────────────────────────────────────────────────────────
// Commit helpers
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) maybeCommit() {
	oldCommit := r.hardState.CommitIndex
	newCommit := maybeAdvanceCommit(r.progress, &r.cfg, r.hardState.CurrentTerm, r.raftLog, oldCommit)
	if newCommit > oldCommit {
		r.setCommit(newCommit)
		r.collectCommittedEntries()
		// After advancing commit, replicate the new commitIndex.
		r.bcastAppendEntries()
	}
}

func (r *RaftNode) collectCommittedEntries() {
	applied := r.raftLog.appliedIndex()
	committed := r.raftLog.committedIndex()
	if committed <= applied {
		return
	}
	entries := r.raftLog.nextEntriesTo(committed)
	r.readyBuf.committedEntries = append(r.readyBuf.committedEntries, entries...)
}

// ─────────────────────────────────────────────────────────────────────────────
// Entry helpers
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) appendEntry(e Entry) {
	lastIdx := r.raftLog.lastIndex()
	e.Index = lastIdx + 1
	e.Term = r.hardState.CurrentTerm
	if err := r.raftLog.append([]Entry{e}); err != nil {
		r.log.Warn("append entry failed", zap.Error(err))
		return
	}
	// Leader's own progress.
	if p, ok := r.progress[r.id]; ok {
		p.MatchIndex = e.Index
		p.NextIndex = e.Index + 1
	}
	// Stage for WAL.
	r.readyBuf.entries = append(r.readyBuf.entries, e)
	r.readyBuf.mustSync = true
}

// ─────────────────────────────────────────────────────────────────────────────
// Conflict resolution helpers
// ─────────────────────────────────────────────────────────────────────────────

// findConflict returns (conflictTerm, firstIndexOfTerm) for fast log rollback.
func (r *RaftNode) findConflict(conflictIdx Index) (Term, Index) {
	t, err := r.raftLog.term(conflictIdx)
	if err != nil {
		return 0, conflictIdx
	}
	// Find the first index with this term.
	firstIdx := conflictIdx
	for firstIdx > r.raftLog.offset+1 {
		prev, err := r.raftLog.term(firstIdx - 1)
		if err != nil || prev != t {
			break
		}
		firstIdx--
	}
	return t, firstIdx
}

// findLastTermEntry finds the last log index with the given term (for fast rollback).
func (r *RaftNode) findLastTermEntry(t Term) Index {
	lastIdx := r.raftLog.lastIndex()
	for i := lastIdx; i > r.raftLog.offset; i-- {
		et, err := r.raftLog.term(i)
		if err != nil {
			break
		}
		if et == t {
			return i
		}
		if et < t {
			break
		}
	}
	return 0
}

// ─────────────────────────────────────────────────────────────────────────────
// Persistent state mutations (always stage to readyBuf)
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) setTerm(t Term) {
	if t > r.hardState.CurrentTerm {
		r.hardState.CurrentTerm = t
		r.hardState.VotedFor = ""
		r.stageHardState()
	}
}

func (r *RaftNode) setTermAndVote(t Term, vote NodeID) {
	r.hardState.CurrentTerm = t
	r.hardState.VotedFor = vote
	r.stageHardState()
}

func (r *RaftNode) setVote(vote NodeID) {
	r.hardState.VotedFor = vote
	r.stageHardState()
}

func (r *RaftNode) setCommit(idx Index) {
	if idx > r.hardState.CommitIndex {
		r.hardState.CommitIndex = idx
		r.raftLog.commitTo(idx)
		r.stageHardState()
	}
}

func (r *RaftNode) stageHardState() {
	hs := r.hardState
	r.readyBuf.hardState = &hs
}

// ─────────────────────────────────────────────────────────────────────────────
// Soft state emission
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) emitSoftState() {
	ss := &SoftState{Role: r.role, Leader: r.leader}
	r.readyBuf.softState = ss
}

// ─────────────────────────────────────────────────────────────────────────────
// Message dispatch
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) sendMessage(msg Message) {
	r.readyBuf.messages = append(r.readyBuf.messages, msg)
}

// ─────────────────────────────────────────────────────────────────────────────
// Ready collection
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) collectReady() *Ready {
	rd := &Ready{
		HardState:        r.readyBuf.hardState,
		Entries:          r.readyBuf.entries,
		CommittedEntries: r.readyBuf.committedEntries,
		Messages:         r.readyBuf.messages,
		Snapshot:         r.readyBuf.snapshot,
		SoftState:        r.readyBuf.softState,
		MustSync:         r.readyBuf.mustSync,
	}
	if rd.IsEmpty() {
		return nil
	}
	// Clear the buffer.
	r.readyBuf = ready{}
	return rd
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

func (r *RaftNode) msgTerm(msg Message) Term {
	switch msg.Type {
	case MsgAppendEntries, MsgHeartbeat:
		if msg.AppendEntries != nil {
			return msg.AppendEntries.Term
		}
	case MsgAppendEntriesResponse, MsgHeartbeatResponse:
		if msg.AppendEntriesResponse != nil {
			return msg.AppendEntriesResponse.Term
		}
	case MsgRequestVote:
		if msg.RequestVote != nil {
			return msg.RequestVote.Term
		}
	case MsgRequestVoteResponse:
		if msg.RequestVoteResponse != nil {
			return msg.RequestVoteResponse.Term
		}
	case MsgInstallSnapshot:
		if msg.InstallSnapshot != nil {
			return msg.InstallSnapshot.Term
		}
	case MsgInstallSnapshotResponse:
		if msg.InstallSnapshotResponse != nil {
			return msg.InstallSnapshotResponse.Term
		}
	}
	return 0
}

// hashNodeID returns a simple hash of a NodeID for RNG seeding.
func hashNodeID(id NodeID) uint64 {
	h := uint64(14695981039346656037) // FNV-1a offset basis
	for _, b := range []byte(id) {
		h ^= uint64(b)
		h *= 1099511628211 // FNV prime
	}
	return h
}

// ─────────────────────────────────────────────────────────────────────────────
// Errors
// ─────────────────────────────────────────────────────────────────────────────

// ErrNotLeader is returned when a write operation is attempted on a non-leader.
var ErrNotLeader = fmt.Errorf("raft: not leader")

// ErrCompacted is returned when an operation requires an already-compacted log entry.
var ErrCompacted = fmt.Errorf("raft: log compacted")
