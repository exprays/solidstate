package raft

import "fmt"

// RaftConfig holds all tunables for a RaftNode instance.
type RaftConfig struct {
	// ID is this node's unique identifier within the cluster.
	ID NodeID

	// Peers is the initial peer map: NodeID -> dial address.
	// Only used on first boot; after that config is persisted in the log.
	Peers map[NodeID]string

	// HeartbeatTick is the number of logical ticks between leader heartbeats.
	// Must be less than ElectionTickMin.
	HeartbeatTick int

	// ElectionTickMin is the minimum randomised election timeout in ticks.
	ElectionTickMin int

	// ElectionTickMax is the maximum randomised election timeout in ticks.
	ElectionTickMax int

	// MaxAppendEntries caps the number of entries in a single AppendEntries RPC.
	MaxAppendEntries int

	// MaxInflightMsgs caps the number of in-flight AppendEntries RPCs per peer
	// before flow-control pauses new sends.
	MaxInflightMsgs int

	// SnapshotThreshold is the number of committed log entries that triggers
	// an automatic snapshot.  0 disables automatic snapshots.
	SnapshotThreshold uint64

	// PreVote enables the Pre-Vote extension (§9.6) to prevent disruptive
	// term bumps from partitioned nodes.
	PreVote bool

	// CheckQuorum causes the leader to step down if it has not heard from a
	// quorum of peers within one election timeout.
	CheckQuorum bool

	// DataDir is the directory for WAL segments and snapshot files.
	DataDir string
}

// Validate checks cfg for consistency.
func (c *RaftConfig) Validate() error {
	if c.ID == "" {
		return fmt.Errorf("raft: config: ID must not be empty")
	}
	min := c.ElectionTickMin
	max := c.ElectionTickMax
	hb := c.HeartbeatTick
	if min <= 0 {
		min = DefaultElectionTickMin
	}
	if max <= 0 {
		max = DefaultElectionTickMax
	}
	if hb <= 0 {
		hb = DefaultHeartbeatTick
	}
	if hb >= min {
		return fmt.Errorf("raft: config: HeartbeatTick(%d) must be < ElectionTickMin(%d)", hb, min)
	}
	if min >= max {
		return fmt.Errorf("raft: config: ElectionTickMin(%d) must be < ElectionTickMax(%d)", min, max)
	}
	if c.DataDir == "" {
		return fmt.Errorf("raft: config: DataDir must not be empty")
	}
	return nil
}

// withDefaults returns a copy of c with zero fields filled in.
func (c RaftConfig) withDefaults() RaftConfig {
	if c.HeartbeatTick <= 0 {
		c.HeartbeatTick = DefaultHeartbeatTick
	}
	if c.ElectionTickMin <= 0 {
		c.ElectionTickMin = DefaultElectionTickMin
	}
	if c.ElectionTickMax <= 0 {
		c.ElectionTickMax = DefaultElectionTickMax
	}
	if c.MaxAppendEntries <= 0 {
		c.MaxAppendEntries = MaxAppendBatchSize
	}
	if c.MaxInflightMsgs <= 0 {
		c.MaxInflightMsgs = MaxInflightMessages
	}
	if c.Peers == nil {
		c.Peers = make(map[NodeID]string)
	}
	return c
}
