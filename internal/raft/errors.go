package raft

import "errors"

var (
	ErrNotLeader        = errors.New("raft: not leader")
	ErrCompacted        = errors.New("raft: log entry compacted")
	ErrUnavailable      = errors.New("raft: log entry unavailable")
	ErrSnapOutOfDate    = errors.New("raft: snapshot out of date")
	ErrProposalDropped  = errors.New("raft: proposal dropped")
	ErrStepLocalMsg     = errors.New("raft: cannot step local message")
	ErrStepPeerNotFound = errors.New("raft: peer not found")
	ErrConfigChange     = errors.New("raft: config change rejected")
	ErrShuttingDown     = errors.New("raft: node is shutting down")
)
