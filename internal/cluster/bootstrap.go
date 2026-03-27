package cluster

import (
	"fmt"
	"os"
	"path/filepath"

	"go.uber.org/zap"

	"github.com/solidstate-db/solidstate/internal/raft"
	"github.com/solidstate-db/solidstate/internal/storage/wal"
)

// BootstrapMode describes how a node enters the cluster.
type BootstrapMode uint8

const (
	// BootstrapSingle creates a brand-new single-node cluster.
	BootstrapSingle BootstrapMode = iota
	// BootstrapJoin joins an existing cluster via a peer's address.
	BootstrapJoin
	// BootstrapRestart recovers from persisted WAL state (normal restart).
	BootstrapRestart
)

// BootstrapConfig holds parameters for node startup.
type BootstrapConfig struct {
	Mode      BootstrapMode
	NodeID    raft.NodeID
	DataDir   string
	JoinAddr  string // peer address for BootstrapJoin
	InitPeers map[raft.NodeID]string
	RaftCfg   raft.RaftConfig
	Logger    *zap.Logger
}

// Bootstrap initialises a RaftNode according to cfg.
// Returns the RaftNode and a WAL-backed log ready for use.
func Bootstrap(cfg BootstrapConfig) (*raft.RaftNode, *wal.RaftLog, error) {
	walDir := filepath.Join(cfg.DataDir, "wal")
	if err := os.MkdirAll(walDir, 0755); err != nil {
		return nil, nil, fmt.Errorf("bootstrap: mkdir wal: %w", err)
	}

	rlog, err := wal.NewRaftLog(walDir)
	if err != nil {
		return nil, nil, fmt.Errorf("bootstrap: open raftlog: %w", err)
	}

	var (
		prevHS      *raft.HardState
		prevEntries []raft.Entry
		snap        *raft.SnapshotMeta
	)

	switch cfg.Mode {
	case BootstrapRestart:
		result, err := rlog.Recover()
		if err != nil {
			return nil, nil, fmt.Errorf("bootstrap: recover: %w", err)
		}
		prevHS = result.HardState
		prevEntries = result.Entries
		snap = result.SnapMeta

	case BootstrapSingle:
		// Fresh single-node cluster: no prior state.
		cfg.RaftCfg.Peers = map[raft.NodeID]string{cfg.NodeID: ""}

	case BootstrapJoin:
		// Multi-node join: peers are supplied externally.
		if len(cfg.InitPeers) == 0 {
			return nil, nil, fmt.Errorf("bootstrap: BootstrapJoin requires InitPeers")
		}
		cfg.RaftCfg.Peers = cfg.InitPeers
	}

	log := cfg.Logger
	if log == nil {
		log = zap.NewNop()
	}

	node, err := raft.NewRaftNode(
		raft.Config{
			ID:               cfg.NodeID,
			Peers:            cfg.RaftCfg.Peers,
			HeartbeatTick:    cfg.RaftCfg.HeartbeatTick,
			ElectionTickMin:  cfg.RaftCfg.ElectionTickMin,
			ElectionTickMax:  cfg.RaftCfg.ElectionTickMax,
			MaxAppendEntries: cfg.RaftCfg.MaxAppendEntries,
			MaxInflightMsgs:  cfg.RaftCfg.MaxInflightMsgs,
			PreVote:          cfg.RaftCfg.PreVote,
			Logger:           log,
		},
		prevHS,
		prevEntries,
		snap,
	)
	if err != nil {
		rlog.Close()
		return nil, nil, fmt.Errorf("bootstrap: create raft node: %w", err)
	}

	cfg.Logger.Info("bootstrap complete",
		zap.String("mode", fmt.Sprintf("%d", cfg.Mode)),
		zap.String("nodeID", string(cfg.NodeID)),
	)
	return node, rlog, nil
}
