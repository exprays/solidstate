package transport

import (
	"sync"
	"time"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// batchWindow is how long the batcher waits for additional messages before flushing.
const batchWindow = 2 * time.Millisecond

// Batcher coalesces multiple AppendEntries messages destined for the same peer
// into a single RPC to reduce network round-trips.
type Batcher struct {
	mu      sync.Mutex
	pending map[raft.NodeID][]raft.Message
	flush   func(raft.NodeID, []raft.Message)
	timer   *time.Timer
	running bool
}

// NewBatcher creates a Batcher that calls flush when a batch is ready.
func NewBatcher(flush func(raft.NodeID, []raft.Message)) *Batcher {
	return &Batcher{
		pending: make(map[raft.NodeID][]raft.Message),
		flush:   flush,
	}
}

// Add adds a message to the pending batch for its destination.
// If the message is not an AppendEntries, it is flushed immediately.
func (b *Batcher) Add(msg raft.Message) {
	if msg.Type != raft.MsgAppendEntries {
		b.flush(msg.To, []raft.Message{msg})
		return
	}
	b.mu.Lock()
	b.pending[msg.To] = append(b.pending[msg.To], msg)
	if !b.running {
		b.running = true
		b.timer = time.AfterFunc(batchWindow, b.flushAll)
	}
	b.mu.Unlock()
}

// flushAll sends all pending batches.
func (b *Batcher) flushAll() {
	b.mu.Lock()
	pending := b.pending
	b.pending = make(map[raft.NodeID][]raft.Message)
	b.running = false
	b.mu.Unlock()
	for peer, msgs := range pending {
		if len(msgs) > 0 {
			b.flush(peer, msgs)
		}
	}
}

// Stop cancels any pending timer and flushes immediately.
func (b *Batcher) Stop() {
	b.mu.Lock()
	if b.timer != nil {
		b.timer.Stop()
	}
	pending := b.pending
	b.pending = make(map[raft.NodeID][]raft.Message)
	b.running = false
	b.mu.Unlock()
	for peer, msgs := range pending {
		if len(msgs) > 0 {
			b.flush(peer, msgs)
		}
	}
}
