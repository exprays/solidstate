package transport

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/solidstate-db/solidstate/internal/raft"
)

const (
	dialTimeout  = 5 * time.Second
	sendTimeout  = 2 * time.Second
	maxQueueSize = 4096
)

// peerClient manages the outbound connection to a single peer.
// Messages are queued and sent by a background goroutine to implement
// pipelining without blocking the Raft state machine.
type peerClient struct {
	id   raft.NodeID
	addr string
	log  *zap.Logger

	mu     sync.Mutex
	queue  chan raft.Message
	stopCh chan struct{}
	once   sync.Once
}

func newPeerClient(id raft.NodeID, addr string, log *zap.Logger) (*peerClient, error) {
	c := &peerClient{
		id:     id,
		addr:   addr,
		log:    log,
		queue:  make(chan raft.Message, maxQueueSize),
		stopCh: make(chan struct{}),
	}
	go c.sendLoop()
	return c, nil
}

// send enqueues a message for dispatch.  Drops messages when the queue is full
// (Raft is designed to tolerate message loss; it will retry on the next tick).
func (c *peerClient) send(msg raft.Message) {
	select {
	case c.queue <- msg:
	default:
		c.log.Warn("transport: queue full, dropping message",
			zap.String("to", string(c.id)),
			zap.String("type", msg.Type.String()),
		)
	}
}

// sendLoop drains the queue and dispatches messages over TCP/gRPC.
// NOTE: In Phase 3 Part 2 this will use real gRPC stubs.
// For now it uses the codec to serialise messages (for unit-testability).
func (c *peerClient) sendLoop() {
	for {
		select {
		case <-c.stopCh:
			return
		case msg := <-c.queue:
			if err := c.dispatch(msg); err != nil {
				c.log.Warn("transport: dispatch failed",
					zap.String("to", string(c.id)),
					zap.Error(err),
				)
			}
		}
	}
}

func (c *peerClient) dispatch(msg raft.Message) error {
	ctx, cancel := context.WithTimeout(context.Background(), sendTimeout)
	defer cancel()
	_ = ctx
	// TODO(phase3-part2): replace with real gRPC call using generated stubs.
	// For now, encode the message so the codec is exercised in tests.
	_, err := EncodeMessage(msg)
	if err != nil {
		return fmt.Errorf("transport: encode: %w", err)
	}
	return nil
}

func (c *peerClient) close() {
	c.once.Do(func() { close(c.stopCh) })
}
