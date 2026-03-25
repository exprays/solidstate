package rackc_test

import (
	"context"
	"testing"
	"time"

	"github.com/solidstate-db/solidstate/internal/config"
	"github.com/solidstate-db/solidstate/internal/kvstore"
	"github.com/solidstate-db/solidstate/internal/logger"
	"github.com/solidstate-db/solidstate/internal/server"
	"github.com/solidstate-db/solidstate/pkg/rackc"
)

func startServer(t *testing.T) string {
	t.Helper()
	cfg := config.Default()
	cfg.Network.BindAddr = "127.0.0.1:0"
	cfg.Logging.Level = "error"
	cfg.Sentry.DSN = ""

	log, err := logger.New(cfg)
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	store := kvstore.New()
	srv := server.New(cfg, log, store)
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	t.Cleanup(func() {
		srv.Shutdown()
		store.Close()
		log.Sync()
	})
	return srv.Addr()
}

func newClient(t *testing.T, addr string) *rackc.Client {
	t.Helper()
	c, err := rackc.Dial(addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestClient_Ping(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)
	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestClient_SetGet(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)
	ctx := context.Background()

	if err := c.Set(ctx, "hello", []byte("world"), 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	val, err := c.Get(ctx, "hello")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(val) != "world" {
		t.Fatalf("Get: got %q, want %q", val, "world")
	}
}

func TestClient_GetMissing(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)

	val, err := c.Get(context.Background(), "missing")
	if err != nil {
		t.Fatalf("Get missing: unexpected error: %v", err)
	}
	if val != nil {
		t.Fatalf("Get missing: expected nil, got %q", val)
	}
}

func TestClient_Del(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)
	ctx := context.Background()

	c.Set(ctx, "d1", []byte("v"), 0)
	c.Set(ctx, "d2", []byte("v"), 0)
	n, err := c.Del(ctx, "d1", "d2", "d3")
	if err != nil {
		t.Fatalf("Del: %v", err)
	}
	if n != 2 {
		t.Fatalf("Del: got %d, want 2", n)
	}
}

func TestClient_Exists(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)
	ctx := context.Background()

	c.Set(ctx, "ex1", []byte("v"), 0)
	n, err := c.Exists(ctx, "ex1", "ghost")
	if err != nil {
		t.Fatalf("Exists: %v", err)
	}
	if n != 1 {
		t.Fatalf("Exists: got %d, want 1", n)
	}
}

func TestClient_SetWithTTL(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)
	ctx := context.Background()

	if err := c.Set(ctx, "ttlkey", []byte("v"), 80*time.Millisecond); err != nil {
		t.Fatalf("Set with TTL: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	val, _ := c.Get(ctx, "ttlkey")
	if val != nil {
		t.Fatalf("key should have expired, got %q", val)
	}
}

func TestClient_TTL(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)
	ctx := context.Background()

	c.Set(ctx, "ttl2", []byte("v"), 60*time.Second)
	d, err := c.TTL(ctx, "ttl2")
	if err != nil {
		t.Fatalf("TTL: %v", err)
	}
	if d <= 0 || d > 60*time.Second {
		t.Fatalf("TTL: got %v, expected (0, 60s]", d)
	}
}

func TestClient_DBSize(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)
	ctx := context.Background()

	c.FlushAll(ctx)
	for i := 0; i < 3; i++ {
		c.Set(ctx, "dbsz", []byte("v"), 0)
	}
	n, err := c.DBSize(ctx)
	if err != nil {
		t.Fatalf("DBSize: %v", err)
	}
	if n < 1 {
		t.Fatalf("DBSize: got %d, want >= 1", n)
	}
}

func TestClient_FlushAll(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)
	ctx := context.Background()

	c.Set(ctx, "fl1", []byte("v"), 0)
	if err := c.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	n, _ := c.DBSize(ctx)
	if n != 0 {
		t.Fatalf("after FlushAll: DBSize=%d, want 0", n)
	}
}

func TestClient_ContextTimeout(t *testing.T) {
	addr := startServer(t)
	c := newClient(t, addr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping with context: %v", err)
	}
}
