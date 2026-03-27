package raft

import "fmt"

// membership.go — joint-consensus membership changes (§6 of Ongaro & Ousterhout).
//
// A membership change proceeds in two phases:
//
//  1. Leader appends a C_old,new entry that contains both the old and new
//     voter sets.  Once committed, this config takes effect and both sets
//     must independently agree on any future commit.
//
//  2. Leader appends a C_new entry containing only the new voter set.
//     Once committed, the transition is complete and old voters may be
//     safely decommissioned.
//
// This file defines the MembershipChanger which encodes/decodes config change
// payloads and validates transitions.

// ConfigChangeType identifies the kind of membership mutation.
type ConfigChangeType uint8

const (
	ConfigChangeAddVoter    ConfigChangeType = iota
	ConfigChangeRemoveVoter
	ConfigChangeAddLearner
	ConfigChangePromoteLearner
	ConfigChangeUpdateAddr
)

// ConfigChange is a single membership mutation request.
type ConfigChange struct {
	Type    ConfigChangeType
	NodeID  NodeID
	Address string // peer gRPC/TCP address
}

// MarshalConfigChange serialises a ConfigChange for embedding in a log Entry.
func MarshalConfigChange(cc ConfigChange) []byte {
	addrBytes := []byte(cc.Address)
	idBytes := []byte(cc.NodeID)
	buf := make([]byte, 1+1+2+len(idBytes)+2+len(addrBytes))
	off := 0
	buf[off] = encVersion1
	off++
	buf[off] = byte(cc.Type)
	off++
	// NodeID
	buf[off] = byte(len(idBytes) >> 8)
	buf[off+1] = byte(len(idBytes))
	off += 2
	copy(buf[off:], idBytes)
	off += len(idBytes)
	// Address
	buf[off] = byte(len(addrBytes) >> 8)
	buf[off+1] = byte(len(addrBytes))
	off += 2
	copy(buf[off:], addrBytes)
	return buf
}

// UnmarshalConfigChange deserialises a ConfigChange.
func UnmarshalConfigChange(buf []byte) (ConfigChange, error) {
	if len(buf) < 1+1+2 {
		return ConfigChange{}, fmt.Errorf("raft: config change too short")
	}
	off := 0
	if buf[off] != encVersion1 {
		return ConfigChange{}, fmt.Errorf("raft: unknown config change version 0x%02x", buf[off])
	}
	off++
	typ := ConfigChangeType(buf[off])
	off++
	idLen := int(buf[off])<<8 | int(buf[off+1])
	off += 2
	if len(buf) < off+idLen+2 {
		return ConfigChange{}, fmt.Errorf("raft: config change id truncated")
	}
	id := NodeID(buf[off : off+idLen])
	off += idLen
	addrLen := int(buf[off])<<8 | int(buf[off+1])
	off += 2
	if len(buf) < off+addrLen {
		return ConfigChange{}, fmt.Errorf("raft: config change addr truncated")
	}
	addr := string(buf[off : off+addrLen])
	return ConfigChange{Type: typ, NodeID: id, Address: addr}, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// ApplyConfigChange applies a committed ConfigChange to cfg, returning the
// new ClusterConfig.  This follows the joint-consensus protocol:
//
//   - When there is no ongoing change (cfg.OldVoters is nil), applying an
//     AddVoter/RemoveVoter first creates the joint config.
//   - A subsequent ConfigChangeFinalize call transitions to C_new only.
//
// ─────────────────────────────────────────────────────────────────────────────
func ApplyConfigChange(cfg ClusterConfig, cc ConfigChange, commitIdx Index) (ClusterConfig, error) {
	// Deep-copy all maps to avoid mutation of the caller's config.
	newVoters := cloneNodeMap(cfg.Voters)
	oldVoters := cloneNodeMap(cfg.OldVoters)
	learners := cloneNodeMap(cfg.Learners)

	switch cc.Type {
	case ConfigChangeAddVoter:
		if cfg.IsJoint() {
			return cfg, fmt.Errorf("raft: cannot add voter during joint consensus")
		}
		if _, isLearner := learners[cc.NodeID]; isLearner {
			delete(learners, cc.NodeID)
		}
		// Enter joint consensus: preserve old set, add new node to new set.
		oldVoters = cloneNodeMap(cfg.Voters)
		newVoters[cc.NodeID] = cc.Address

	case ConfigChangeRemoveVoter:
		if cfg.IsJoint() {
			return cfg, fmt.Errorf("raft: cannot remove voter during joint consensus")
		}
		oldVoters = cloneNodeMap(cfg.Voters)
		delete(newVoters, cc.NodeID)

	case ConfigChangeAddLearner:
		if _, isVoter := newVoters[cc.NodeID]; isVoter {
			return cfg, fmt.Errorf("raft: node %s is already a voter", cc.NodeID)
		}
		learners[cc.NodeID] = cc.Address

	case ConfigChangePromoteLearner:
		if _, ok := learners[cc.NodeID]; !ok {
			return cfg, fmt.Errorf("raft: node %s is not a learner", cc.NodeID)
		}
		oldVoters = cloneNodeMap(cfg.Voters)
		delete(learners, cc.NodeID)
		newVoters[cc.NodeID] = cc.Address

	case ConfigChangeUpdateAddr:
		if _, ok := newVoters[cc.NodeID]; ok {
			newVoters[cc.NodeID] = cc.Address
		} else if _, ok := learners[cc.NodeID]; ok {
			learners[cc.NodeID] = cc.Address
		} else {
			return cfg, fmt.Errorf("raft: node %s not found", cc.NodeID)
		}
		// Address update doesn't require joint consensus.
		return ClusterConfig{
			Voters:    newVoters,
			OldVoters: cfg.OldVoters,
			Learners:  learners,
			Index:     commitIdx,
		}, nil
	}

	return ClusterConfig{
		Voters:    newVoters,
		OldVoters: oldVoters,
		Learners:  learners,
		Index:     commitIdx,
	}, nil
}

// FinalizeConfigChange removes the OldVoters set, completing the joint-consensus
// transition to C_new.  This is called when the C_new entry is committed.
func FinalizeConfigChange(cfg ClusterConfig, commitIdx Index) ClusterConfig {
	return ClusterConfig{
		Voters:   cloneNodeMap(cfg.Voters),
		Learners: cloneNodeMap(cfg.Learners),
		Index:    commitIdx,
	}
}

// ValidateConfigChange checks whether a config change is safe to apply.
// In particular it prevents removing the last voter in a cluster.
func ValidateConfigChange(cfg ClusterConfig, cc ConfigChange) error {
	switch cc.Type {
	case ConfigChangeRemoveVoter:
		if len(cfg.Voters) == 1 {
			for id := range cfg.Voters {
				if id == cc.NodeID {
					return fmt.Errorf("raft: cannot remove last voter %s", cc.NodeID)
				}
			}
		}
	}
	return nil
}

func cloneNodeMap(m map[NodeID]string) map[NodeID]string {
	if m == nil {
		return nil
	}
	c := make(map[NodeID]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}
