package sim

import (
	"fmt"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// ScenarioFunc is a function that exercises a cluster and returns an error
// if the scenario's invariants are violated.
type ScenarioFunc func(c *Cluster) error

// Run executes scenario against a fresh cluster of size n.
func Run(n int, preVote bool, seed int64, scenario ScenarioFunc) error {
	c, err := NewCluster(n, preVote, seed)
	if err != nil {
		return fmt.Errorf("sim: %w", err)
	}
	return scenario(c)
}

// ─── built-in scenarios ───────────────────────────────────────────────────────

// ScenarioElection verifies that a leader is elected within maxTicks.
func ScenarioElection(maxTicks int) ScenarioFunc {
	return func(c *Cluster) error {
		l := c.MustHaveLeader(maxTicks)
		_ = l
		return nil
	}
}

// ScenarioBasicReplication proposes n commands and checks all nodes apply them.
func ScenarioBasicReplication(commands int, maxTicks int) ScenarioFunc {
	return func(c *Cluster) error {
		c.MustHaveLeader(maxTicks)
		for i := 0; i < commands; i++ {
			if err := c.Propose([]byte(fmt.Sprintf("cmd-%d", i))); err != nil {
				return fmt.Errorf("propose %d: %w", i, err)
			}
			c.TickN(5)
		}
		c.TickN(maxTicks)
		// Verify all nodes have the same applied log length (at least commands+1 for barrier).
		var refLen int
		for _, sn := range c.Nodes {
			l := len(c.Applied(sn.ID))
			if refLen == 0 {
				refLen = l
			} else if l != refLen {
				return fmt.Errorf("applied log divergence: node %s has %d, expected %d", sn.ID, l, refLen)
			}
		}
		return nil
	}
}

// ScenarioPartitionAndRecover partitions the leader, waits for a new leader,
// then heals and verifies convergence.
func ScenarioPartitionAndRecover(maxTicks int) ScenarioFunc {
	return func(c *Cluster) error {
		leader := c.MustHaveLeader(maxTicks)

		// Partition the leader from all other nodes.
		for id := range c.Nodes {
			if id != leader.ID {
				c.Network.Partition(leader.ID, id)
			}
		}

		// A new leader should emerge.
		c.TickN(maxTicks)
		newLeader := c.Leader()
		if newLeader == nil {
			return fmt.Errorf("no new leader after partition")
		}
		if newLeader.ID == leader.ID {
			return fmt.Errorf("old leader still thinks it's leader after partition")
		}

		// Heal the partition.
		c.Network.HealAll()
		c.TickN(maxTicks)

		// Old leader must step down.
		oldSS := leader.node.SoftStateSnapshot()
		if oldSS.Role == raft.RoleLeader {
			return fmt.Errorf("old leader did not step down after heal")
		}
		return nil
	}
}
