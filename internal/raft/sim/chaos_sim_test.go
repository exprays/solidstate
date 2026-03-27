package sim

import (
	"math/rand"
	"testing"

	"github.com/solidstate-db/solidstate/internal/raft"
)

func TestSimChaosRandomPartitions(t *testing.T) {
	const nodes = 5
	const ticks = 300
	const seed = 2025

	c, err := NewCluster(nodes, true, seed)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	rng := rand.New(rand.NewSource(seed))

	nodeIDs := make([]raft.NodeID, 0, nodes)
	for id := range c.Nodes {
		nodeIDs = append(nodeIDs, id)
	}

	for tick := 0; tick < ticks; tick++ {
		// Every 30 ticks, randomly partition or heal a pair.
		if tick%30 == 0 && len(nodeIDs) >= 2 {
			a := nodeIDs[rng.Intn(len(nodeIDs))]
			b := nodeIDs[rng.Intn(len(nodeIDs))]
			if a != b {
				if rng.Intn(2) == 0 {
					c.Network.Partition(a, b)
				} else {
					c.Network.Heal(a, b)
				}
			}
		}
		// Every 10 ticks, try to propose if there's a leader.
		if tick%10 == 0 {
			_ = c.Propose([]byte("chaos-cmd"))
		}
		c.Tick()
	}

	// Final heal — let cluster converge.
	c.Network.HealAll()
	c.TickN(100)

	// There must be exactly one leader.
	leaderCount := 0
	for _, sn := range c.Nodes {
		if sn.node.SoftStateSnapshot().Role == raft.RoleLeader {
			leaderCount++
		}
	}
	if leaderCount != 1 {
		t.Fatalf("expected exactly 1 leader after chaos, got %d", leaderCount)
	}
}
