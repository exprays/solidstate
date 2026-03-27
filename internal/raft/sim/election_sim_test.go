package sim

import (
	"testing"
)

func TestSimElection3Nodes(t *testing.T) {
	err := Run(3, false, 42, ScenarioElection(50))
	if err != nil {
		t.Fatalf("election sim: %v", err)
	}
}

func TestSimElectionWithPreVote(t *testing.T) {
	err := Run(3, true, 42, ScenarioElection(80))
	if err != nil {
		t.Fatalf("pre-vote election sim: %v", err)
	}
}

func TestSimElection5Nodes(t *testing.T) {
	err := Run(5, false, 99, ScenarioElection(80))
	if err != nil {
		t.Fatalf("5-node election sim: %v", err)
	}
}

func TestSimPartitionedLeaderReelection(t *testing.T) {
	err := Run(3, false, 7, ScenarioPartitionAndRecover(100))
	if err != nil {
		t.Fatalf("partition sim: %v", err)
	}
}
