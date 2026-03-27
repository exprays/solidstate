package cluster

import (
	"sync"
	"time"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// PeerStatus describes the last known health of a peer.
type PeerStatus uint8

const (
	PeerUnknown PeerStatus = iota
	PeerHealthy
	PeerUnreachable
)

// Peer holds address and health metadata for a cluster member.
type Peer struct {
	ID          raft.NodeID
	Addr        string
	Status      PeerStatus
	LastContact time.Time
	IsLearner   bool
}

// PeerRegistry is a thread-safe address book for cluster members.
type PeerRegistry struct {
	mu    sync.RWMutex
	peers map[raft.NodeID]*Peer
}

// NewPeerRegistry creates an empty registry.
func NewPeerRegistry() *PeerRegistry {
	return &PeerRegistry{peers: make(map[raft.NodeID]*Peer)}
}

// Upsert adds or updates a peer record.
func (r *PeerRegistry) Upsert(id raft.NodeID, addr string, isLearner bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.peers[id]; ok {
		p.Addr = addr
		p.IsLearner = isLearner
	} else {
		r.peers[id] = &Peer{ID: id, Addr: addr, Status: PeerUnknown, IsLearner: isLearner}
	}
}

// Remove deletes a peer from the registry.
func (r *PeerRegistry) Remove(id raft.NodeID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.peers, id)
}

// Get returns the peer record for id, or nil if not found.
func (r *PeerRegistry) Get(id raft.NodeID) *Peer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p := r.peers[id]
	return p
}

// All returns a snapshot of all peers.
func (r *PeerRegistry) All() []*Peer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Peer, 0, len(r.peers))
	for _, p := range r.peers {
		cp := *p
		out = append(out, &cp)
	}
	return out
}

// MarkContact records that we received a message from id at now.
func (r *PeerRegistry) MarkContact(id raft.NodeID, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.peers[id]; ok {
		p.LastContact = now
		p.Status = PeerHealthy
	}
}

// MarkUnreachable marks id as currently unreachable.
func (r *PeerRegistry) MarkUnreachable(id raft.NodeID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.peers[id]; ok {
		p.Status = PeerUnreachable
	}
}
