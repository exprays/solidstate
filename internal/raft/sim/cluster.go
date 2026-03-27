package sim

import (
	"fmt"
	"math/rand"

	"go.uber.org/zap"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// SimNode is an in-process RaftNode wired to the simulated network.
type SimNode struct {
	ID      raft.NodeID
	node    *raft.RaftNode
	inbox   []raft.Message
	outbox  []raft.Message
	applied []raft.Entry
	log     *zap.Logger
}

// Cluster is a group of SimNodes connected through a simulated Network.
type Cluster struct {
	Nodes   map[raft.NodeID]*SimNode
	Network *Network
	tick    int
}

// NewCluster creates n nodes, each with the given PreVote setting.
func NewCluster(n int, preVote bool, seed int64) (*Cluster, error) {
	if n < 1 {
		return nil, fmt.Errorf("sim: cluster size must be >= 1")
	}
	net := NewNetwork(seed)
	peers := make(map[raft.NodeID]string, n)
	for i := 0; i < n; i++ {
		id := raft.NodeID(fmt.Sprintf("node-%d", i+1))
		peers[id] = fmt.Sprintf("localhost:%d", 7000+i)
	}

	c := &Cluster{
		Nodes:   make(map[raft.NodeID]*SimNode, n),
		Network: net,
	}

	log := zap.NewNop()
	for id := range peers {
		cfg := raft.RaftConfig{
			ID:              id,
			Peers:           peers,
			HeartbeatTick:   1,
			ElectionTickMin: 5,
			ElectionTickMax: 10,
			PreVote:         preVote,
			DataDir:         "/tmp/sim/" + string(id),
		}
		rng := rand.New(rand.NewSource(seed + int64(len(id))))
		_ = rng
		node, err := raft.NewRaftNode(
			raft.Config{
				ID:              cfg.ID,
				Peers:           cfg.Peers,
				HeartbeatTick:   cfg.HeartbeatTick,
				ElectionTickMin: cfg.ElectionTickMin,
				ElectionTickMax: cfg.ElectionTickMax,
				PreVote:         cfg.PreVote,
				Logger:          log,
			},
			nil, nil, nil,
		)
		if err != nil {
			return nil, fmt.Errorf("sim: create node %s: %w", id, err)
		}
		sn := &SimNode{ID: id, node: node, log: log}
		c.Nodes[id] = sn
		net.AddNode(sn)
	}
	return c, nil
}

// Tick advances every node by one logical tick and routes all messages.
func (c *Cluster) Tick() {
	c.tick++
	for _, sn := range c.Nodes {
		sn.node.Tick()
		c.drainReady(sn)
	}
	for _, sn := range c.Nodes {
		c.Network.DeliverAll(sn)
	}
	for _, sn := range c.Nodes {
		for _, msg := range sn.inbox {
			if err := sn.node.Step(msg); err != nil {
				sn.log.Warn("step error", zap.Error(err))
			}
		}
		sn.inbox = nil
		c.drainReady(sn)
	}
}

// TickN advances the cluster by n ticks.
func (c *Cluster) TickN(n int) {
	for i := 0; i < n; i++ {
		c.Tick()
	}
}

// Leader returns the current leader node, or nil if there is none.
func (c *Cluster) Leader() *SimNode {
	for _, sn := range c.Nodes {
		ss := sn.node.SoftStateSnapshot()
		if ss.Role == raft.RoleLeader {
			return sn
		}
	}
	return nil
}

// MustHaveLeader panics if no leader is elected after maxTicks ticks.
func (c *Cluster) MustHaveLeader(maxTicks int) *SimNode {
	for i := 0; i < maxTicks; i++ {
		c.Tick()
		if l := c.Leader(); l != nil {
			return l
		}
	}
	panic(fmt.Sprintf("sim: no leader elected after %d ticks", maxTicks))
}

// Propose submits a command to the current leader.
func (c *Cluster) Propose(data []byte) error {
	l := c.Leader()
	if l == nil {
		return fmt.Errorf("sim: no leader")
	}
	return l.node.Propose(data)
}

// Applied returns all entries applied on the given node.
func (c *Cluster) Applied(id raft.NodeID) []raft.Entry {
	if sn, ok := c.Nodes[id]; ok {
		return sn.applied
	}
	return nil
}

// drainReady collects a node's Ready output and simulates WAL persistence.
func (c *Cluster) drainReady(sn *SimNode) {
	rd := sn.node.Ready()
	if rd == nil {
		return
	}
	// Simulate WAL write (no-op in sim).
	// Collect committed entries.
	sn.applied = append(sn.applied, rd.CommittedEntries...)
	// Queue outbound messages for delivery.
	for _, msg := range rd.Messages {
		sn.outbox = append(sn.outbox, msg)
	}
	sn.node.Advance(rd)
}
