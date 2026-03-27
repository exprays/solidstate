package transport

import (
	"context"
	"fmt"
	"sync"

	"go.uber.org/zap"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// Handler is implemented by the application to receive inbound Raft RPCs.
type Handler interface {
	HandleAppendEntries(ctx context.Context, req *raft.AppendEntriesRequest) (*raft.AppendEntriesResponse, error)
	HandleRequestVote(ctx context.Context, req *raft.RequestVoteRequest) (*raft.RequestVoteResponse, error)
	HandleInstallSnapshot(ctx context.Context, req *raft.InstallSnapshotRequest) (*raft.InstallSnapshotResponse, error)
}

// Transport manages outbound peer connections and dispatches inbound RPCs.
type Transport struct {
	mu      sync.RWMutex
	self    raft.NodeID
	handler Handler
	peers   map[raft.NodeID]*peerClient
	log     *zap.Logger
	stopped chan struct{}
}

// NewTransport creates a Transport for the given node.
func NewTransport(self raft.NodeID, handler Handler, log *zap.Logger) *Transport {
	return &Transport{
		self:    self,
		handler: handler,
		peers:   make(map[raft.NodeID]*peerClient),
		log:     log,
		stopped: make(chan struct{}),
	}
}

// AddPeer registers a peer and opens a connection.
func (t *Transport) AddPeer(id raft.NodeID, addr string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.peers[id]; ok {
		return nil
	}
	c, err := newPeerClient(id, addr, t.log)
	if err != nil {
		return fmt.Errorf("transport: add peer %s: %w", id, err)
	}
	t.peers[id] = c
	return nil
}

// RemovePeer disconnects and removes a peer.
func (t *Transport) RemovePeer(id raft.NodeID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.peers[id]; ok {
		c.close()
		delete(t.peers, id)
	}
}

// Send dispatches a Raft message to its destination peer.
// Errors are logged but not returned (fire-and-forget for Raft liveness).
func (t *Transport) Send(msg raft.Message) {
	t.mu.RLock()
	c, ok := t.peers[msg.To]
	t.mu.RUnlock()
	if !ok {
		t.log.Warn("transport: unknown peer", zap.String("to", string(msg.To)))
		return
	}
	c.send(msg)
}

// SendAll dispatches a batch of messages.
func (t *Transport) SendAll(msgs []raft.Message) {
	for _, m := range msgs {
		t.Send(m)
	}
}

// Stop closes all peer connections.
func (t *Transport) Stop() {
	close(t.stopped)
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, c := range t.peers {
		c.close()
	}
	t.peers = make(map[raft.NodeID]*peerClient)
}
