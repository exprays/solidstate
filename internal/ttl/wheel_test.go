package ttl_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/solidstate-db/solidstate/internal/ttl"
)

func TestWheel_FiresSingleKey(t *testing.T) {
	var fired atomic.Bool
	w := ttl.NewWheel(func(key string) {
		if key == "mykey" {
			fired.Store(true)
		}
	})
	w.Start()
	defer w.Stop()

	w.Set("mykey", 50*time.Millisecond)
	time.Sleep(200 * time.Millisecond)

	if !fired.Load() {
		t.Fatal("expected mykey to expire within 200ms")
	}
}

func TestWheel_CancelPreventsExpiry(t *testing.T) {
	var fired atomic.Bool
	w := ttl.NewWheel(func(key string) {
		fired.Store(true)
	})
	w.Start()
	defer w.Stop()

	w.Set("cancelkey", 80*time.Millisecond)
	w.Cancel("cancelkey")
	time.Sleep(200 * time.Millisecond)

	if fired.Load() {
		t.Fatal("cancelled key should not fire")
	}
}

func TestWheel_ResetTTL(t *testing.T) {
	var mu sync.Mutex
	var fires []string
	w := ttl.NewWheel(func(key string) {
		mu.Lock()
		fires = append(fires, key)
		mu.Unlock()
	})
	w.Start()
	defer w.Stop()

	w.Set("rkey", 60*time.Millisecond)
	// Immediately reset to a longer TTL — should only fire once.
	w.Set("rkey", 120*time.Millisecond)
	time.Sleep(300 * time.Millisecond)

	mu.Lock()
	count := len(fires)
	mu.Unlock()
	if count != 1 {
		t.Fatalf("expected exactly 1 fire, got %d", count)
	}
}

func TestWheel_MultipleKeys(t *testing.T) {
	var mu sync.Mutex
	fired := make(map[string]bool)
	keys := []string{"a", "b", "c", "d", "e"}

	w := ttl.NewWheel(func(key string) {
		mu.Lock()
		fired[key] = true
		mu.Unlock()
	})
	w.Start()
	defer w.Stop()

	for _, k := range keys {
		w.Set(k, 60*time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	for _, k := range keys {
		if !fired[k] {
			t.Errorf("key %q did not fire", k)
		}
	}
}
