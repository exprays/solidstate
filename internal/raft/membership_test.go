package raft

import (
	"testing"
)

func TestApplyConfigChangeAddVoter(t *testing.T) {
	cfg := ClusterConfig{
		Voters:   map[NodeID]string{"n1": "a1", "n2": "a2"},
		Learners: make(map[NodeID]string),
	}
	cc := ConfigChange{Type: ConfigChangeAddVoter, NodeID: "n3", Address: "a3"}
	newCfg, err := ApplyConfigChange(cfg, cc, 10)
	if err != nil {
		t.Fatalf("ApplyConfigChange: %v", err)
	}
	if !newCfg.IsJoint() {
		t.Fatal("expected joint config after AddVoter")
	}
	if _, ok := newCfg.Voters["n3"]; !ok {
		t.Fatal("n3 not in new Voters")
	}
	if _, ok := newCfg.OldVoters["n1"]; !ok {
		t.Fatal("n1 not in OldVoters")
	}
}

func TestApplyConfigChangeRemoveVoter(t *testing.T) {
	cfg := ClusterConfig{
		Voters:   map[NodeID]string{"n1": "a1", "n2": "a2", "n3": "a3"},
		Learners: make(map[NodeID]string),
	}
	cc := ConfigChange{Type: ConfigChangeRemoveVoter, NodeID: "n3"}
	newCfg, err := ApplyConfigChange(cfg, cc, 11)
	if err != nil {
		t.Fatalf("ApplyConfigChange: %v", err)
	}
	if !newCfg.IsJoint() {
		t.Fatal("expected joint config after RemoveVoter")
	}
	if _, ok := newCfg.Voters["n3"]; ok {
		t.Fatal("n3 should not be in new Voters")
	}
}

func TestRemoveLastVoterRejected(t *testing.T) {
	cfg := ClusterConfig{Voters: map[NodeID]string{"n1": "a1"}}
	cc := ConfigChange{Type: ConfigChangeRemoveVoter, NodeID: "n1"}
	if err := ValidateConfigChange(cfg, cc); err == nil {
		t.Fatal("expected error when removing last voter")
	}
}

func TestFinalizeConfigChange(t *testing.T) {
	cfg := ClusterConfig{
		Voters:    map[NodeID]string{"n1": "a1", "n2": "a2", "n3": "a3"},
		OldVoters: map[NodeID]string{"n1": "a1", "n2": "a2"},
		Learners:  make(map[NodeID]string),
	}
	final := FinalizeConfigChange(cfg, 15)
	if final.IsJoint() {
		t.Fatal("expected non-joint config after finalize")
	}
	if len(final.OldVoters) != 0 {
		t.Fatalf("OldVoters should be empty after finalize, got %v", final.OldVoters)
	}
}

func TestConfigMarshalRoundTrip(t *testing.T) {
	cfg := ClusterConfig{
		Voters:    map[NodeID]string{"n1": "addr1", "n2": "addr2"},
		OldVoters: map[NodeID]string{"n0": "addr0"},
		Learners:  map[NodeID]string{"n3": "addr3"},
		Index:     99,
	}
	data := MarshalConfig(cfg)
	got, err := UnmarshalConfig(data)
	if err != nil {
		t.Fatalf("UnmarshalConfig: %v", err)
	}
	if got.Index != cfg.Index {
		t.Errorf("Index: got %d, want %d", got.Index, cfg.Index)
	}
	if got.Voters["n1"] != "addr1" {
		t.Errorf("Voters[n1]: got %q", got.Voters["n1"])
	}
	if got.OldVoters["n0"] != "addr0" {
		t.Errorf("OldVoters[n0]: got %q", got.OldVoters["n0"])
	}
	if got.Learners["n3"] != "addr3" {
		t.Errorf("Learners[n3]: got %q", got.Learners["n3"])
	}
}
