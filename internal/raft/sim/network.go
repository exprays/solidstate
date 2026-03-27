package sim

import (
	"math/rand"
	"sync"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// Network is a fully simulated, deterministic message bus.
// Partitions, drops, and reorders are all under test control.
type Network struct {
	mu         sync.Mutex
	nodes      map[raft.NodeID]*SimNode
	partitions map[raft.NodeID]map[raft.NodeID]bool // src -> dst -> partitioned
	dropRate   float64                              // 0.0 = no drop, 1.0 = drop all
	rng        *rand.Rand
	msgLog     []NetworkEvent
}

// NetworkEvent records a message delivery attempt for post-hoc analysis.
type NetworkEvent struct {
	Msg     raft.Message
	Dropped bool
}

// NewNetwork creates an empty simulated network.
func NewNetwork(seed int64) *Network {
	return &Network{
		nodes:      make(map[raft.NodeID]*SimNode),
		partitions: make(map[raft.NodeID]map[raft.NodeID]bool),
		rng:        rand.New(rand.NewSource(seed)),
	}
}

// AddNode registers a SimNode with the network.
func (n *Network) AddNode(node *SimNode) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[node.ID] = node
}

// Partition cuts the link between src and dst (bidirectional).
func (n *Network) Partition(a, b raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.setPartition(a, b, true)
	n.setPartition(b, a, true)
}

// Heal restores communication between a and b.
func (n *Network) Heal(a, b raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.setPartition(a, b, false)
	n.setPartition(b, a, false)
}

// HealAll removes all partitions.
func (n *Network) HealAll() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.partitions = make(map[raft.NodeID]map[raft.NodeID]bool)
}

// SetDropRate sets the probability (0.0–1.0) that any message is silently dropped.
func (n *Network) SetDropRate(rate float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = rate
}

// Deliver routes msg to the destination node's inbox.
func (n *Network) Deliver(msg raft.Message) {
	n.mu.Lock()
	defer n.mu.Unlock()

	dropped := false
	defer func() {
		n.msgLog = append(n.msgLog, NetworkEvent{Msg: msg, Dropped: dropped})
	}()

	// Check partition.
	if dsts, ok := n.partitions[msg.To]; ok && dsts[msg.To] {
		dropped = true
		return
	}
	// Check random drop.
	if n.dropRate > 0 && n.rng.Float64() < n.dropRate {
		dropped = true
		return
	}
	dst, ok := n.nodes[msg.To]
	if !ok {
		dropped = true
		return
	}
	dst.inbox = append(dst.inbox, msg)
}

// DeliverAll routes all pending messages from src's outbox.
func (n *Network) DeliverAll(src *SimNode) {
	for _, msg := range src.outbox {
		n.Deliver(msg)
	}
	src.outbox = nil
}

// Events returns the recorded message log.
func (n *Network) Events() []NetworkEvent {
	n.mu.Lock()
	defer n.mu.Unlock()
	cp := make([]NetworkEvent, len(n.msgLog))
	copy(cp, n.msgLog)
	return cp
}

func (n *Network) setPartition(src, dst raft.NodeID, val bool) {
	if n.partitions[src] == nil {
		n.partitions[src] = make(map[raft.NodeID]bool)
	}
	n.partitions[src][dst] = val
}
