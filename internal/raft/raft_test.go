package raft

import (
	"testing"
)

func TestLeaderElectionSingleNode(t *testing.T) {
	cfg := Config{
		ID:              "node-1",
		Peers:           map[NodeID]string{"node-1": ""},
		HeartbeatTick:   1,
		ElectionTickMin: 5,
		ElectionTickMax: 10,
	}
	node, err := NewRaftNode(cfg, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewRaftNode: %v", err)
	}
	// Tick past election timeout — single node should self-elect.
	for i := 0; i < 15; i++ {
		node.Tick()
	}
	ss := node.SoftStateSnapshot()
	if ss.Role != RoleLeader {
		t.Fatalf("expected Leader, got %s", ss.Role)
	}
}

func TestTermMonotonicity(t *testing.T) {
	cfg := Config{
		ID:              "node-1",
		Peers:           map[NodeID]string{"node-1": ""},
		HeartbeatTick:   1,
		ElectionTickMin: 5,
		ElectionTickMax: 10,
	}
	node, err := NewRaftNode(cfg, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewRaftNode: %v", err)
	}
	initialTerm := node.HardStateSnapshot().CurrentTerm
	// Simulate receiving a higher-term RequestVote.
	_ = node.Step(Message{
		Type: MsgRequestVote,
		RequestVote: &RequestVoteRequest{
			Term:        initialTerm + 5,
			CandidateID: "node-2",
			PreVote:     false,
		},
	})
	hs := node.HardStateSnapshot()
	if hs.CurrentTerm < initialTerm+5 {
		t.Fatalf("term did not advance: got %d, want >= %d", hs.CurrentTerm, initialTerm+5)
	}
}

func TestNotLeaderReject(t *testing.T) {
	cfg := Config{
		ID:              "node-1",
		Peers:           map[NodeID]string{"node-1": "node-2"},
		HeartbeatTick:   1,
		ElectionTickMin: 5,
		ElectionTickMax: 10,
	}
	node, err := NewRaftNode(cfg, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewRaftNode: %v", err)
	}
	if err := node.Propose([]byte("hello")); err != ErrNotLeader {
		t.Fatalf("expected ErrNotLeader, got %v", err)
	}
}

func TestHardStatePersistence(t *testing.T) {
	hs := HardState{CurrentTerm: 7, VotedFor: "node-3", CommitIndex: 42}
	data := MarshalHardState(hs)
	got, err := UnmarshalHardState(data)
	if err != nil {
		t.Fatalf("UnmarshalHardState: %v", err)
	}
	if got != hs {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, hs)
	}
}

func TestVoteGrantedOnlyOncePerTerm(t *testing.T) {
	cfg := Config{
		ID:              "node-1",
		Peers:           map[NodeID]string{"node-1": "", "node-2": "", "node-3": ""},
		HeartbeatTick:   1,
		ElectionTickMin: 5,
		ElectionTickMax: 10,
	}
	node, err := NewRaftNode(cfg, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewRaftNode: %v", err)
	}
	vote1 := Message{
		Type:        MsgRequestVote,
		RequestVote: &RequestVoteRequest{Term: 1, CandidateID: "node-2"},
	}
	vote2 := Message{
		Type:        MsgRequestVote,
		RequestVote: &RequestVoteRequest{Term: 1, CandidateID: "node-3"},
	}
	_ = node.Step(vote1)
	_ = node.Step(vote2)
	rd := node.Ready()
	if rd == nil {
		return
	}
	grantedCount := 0
	for _, m := range rd.Messages {
		if m.RequestVoteResponse != nil && m.RequestVoteResponse.VoteGranted {
			grantedCount++
		}
	}
	if grantedCount > 1 {
		t.Fatalf("granted vote twice in same term: count=%d", grantedCount)
	}
}

func TestAppendEntriesUpdatesCommit(t *testing.T) {
	cfg := Config{
		ID:              "node-2",
		Peers:           map[NodeID]string{"node-1": "", "node-2": ""},
		HeartbeatTick:   1,
		ElectionTickMin: 5,
		ElectionTickMax: 10,
	}
	node, err := NewRaftNode(cfg, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewRaftNode: %v", err)
	}
	ae := AppendEntriesRequest{
		Term:         1,
		LeaderID:     "node-1",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		LeaderCommit: 1,
		Entries: []Entry{
			{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("x=1")},
		},
	}
	_ = node.Step(Message{Type: MsgAppendEntries, AppendEntries: &ae})
	hs := node.HardStateSnapshot()
	if hs.CommitIndex != 1 {
		t.Fatalf("expected commitIndex=1, got %d", hs.CommitIndex)
	}
}
