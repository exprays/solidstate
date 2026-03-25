// Package kvstore provides the in-memory key-value store for SolidState Phase 1.
//
// The store is a concurrency-safe, TTL-aware map backed by a sync.RWMutex.
// It supports the core GET / SET / DEL / EXISTS / EXPIRE / TTL operations.
// In later phases this package will be replaced by the LSM-tree storage engine,
// but the Store interface defined here remains stable.
package kvstore

import (
	"sync"
	"time"

	"github.com/solidstate-db/solidstate/internal/ttl"
)

// Entry is a single stored value with optional expiry metadata.
type Entry struct {
	Value    []byte
	ExpireAt time.Time // zero means no expiry
}

// IsExpired returns true if the entry has a non-zero expiry that is in the past.
func (e Entry) IsExpired() bool {
	return !e.ExpireAt.IsZero() && time.Now().After(e.ExpireAt)
}

// SetOptions controls SET behaviour.
type SetOptions struct {
	// TTL, if > 0, sets an expiry on the key.
	TTL time.Duration
	// NX causes SET to be a no-op if the key already exists.
	NX bool
	// XX causes SET to be a no-op if the key does NOT exist.
	XX bool
	// KeepTTL preserves an existing TTL when overwriting a key's value.
	KeepTTL bool
}

// Store is the in-memory KV engine.
type Store struct {
	mu    sync.RWMutex
	data  map[string]Entry
	wheel *ttl.Wheel
}

// New allocates and returns a ready-to-use Store.
func New() *Store {
	s := &Store{
		data: make(map[string]Entry),
	}
	s.wheel = ttl.NewWheel(s.expireKey)
	s.wheel.Start()
	return s
}

// Close stops the TTL wheel. The Store must not be used after Close returns.
func (s *Store) Close() {
	s.wheel.Stop()
}

// Set stores value under key. Returns (true, nil) on success.
// Returns (false, nil) when NX/XX conditions prevent the write.
func (s *Store) Set(key string, value []byte, opts SetOptions) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	existing, exists := s.data[key]

	if opts.NX && exists {
		return false, nil // key exists; NX blocks the write
	}
	if opts.XX && !exists {
		return false, nil // key absent; XX blocks the write
	}

	e := Entry{Value: value}
	if opts.KeepTTL && exists && !existing.ExpireAt.IsZero() {
		e.ExpireAt = existing.ExpireAt
	} else if opts.TTL > 0 {
		e.ExpireAt = time.Now().Add(opts.TTL)
		s.wheel.Set(key, opts.TTL)
	} else {
		// No TTL — cancel any existing timer.
		s.wheel.Cancel(key)
	}

	s.data[key] = e
	return true, nil
}

// Get returns the value for key. Returns (nil, false) when key is absent or expired.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	e, ok := s.data[key]
	s.mu.RUnlock()

	if !ok || e.IsExpired() {
		if ok && e.IsExpired() {
			s.lazyDelete(key)
		}
		return nil, false
	}
	// Return a copy to prevent callers from mutating internal state.
	cp := make([]byte, len(e.Value))
	copy(cp, e.Value)
	return cp, true
}

// Delete removes one or more keys. Returns the number of keys actually deleted.
func (s *Store) Delete(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	for _, k := range keys {
		if _, ok := s.data[k]; ok {
			delete(s.data, k)
			s.wheel.Cancel(k)
			n++
		}
	}
	return n
}

// Exists returns the number of provided keys that currently exist (and are not expired).
func (s *Store) Exists(keys ...string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n := 0
	for _, k := range keys {
		if e, ok := s.data[k]; ok && !e.IsExpired() {
			n++
		}
	}
	return n
}

// Expire sets a TTL on an existing key. Returns true if the key exists and the TTL
// was applied, false if the key does not exist.
func (s *Store) Expire(key string, d time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.data[key]
	if !ok || e.IsExpired() {
		return false
	}
	e.ExpireAt = time.Now().Add(d)
	s.data[key] = e
	s.wheel.Set(key, d)
	return true
}

// TTL returns the remaining time-to-live for key.
// Returns -1 if the key has no expiry, -2 if the key does not exist or is expired.
func (s *Store) TTL(key string) time.Duration {
	s.mu.RLock()
	e, ok := s.data[key]
	s.mu.RUnlock()

	if !ok || e.IsExpired() {
		return -2
	}
	if e.ExpireAt.IsZero() {
		return -1
	}
	remaining := time.Until(e.ExpireAt)
	if remaining <= 0 {
		return -2
	}
	return remaining
}

// Persist removes the TTL from a key, making it persistent.
// Returns true if the key existed and had a TTL to remove.
func (s *Store) Persist(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.data[key]
	if !ok || e.IsExpired() || e.ExpireAt.IsZero() {
		return false
	}
	e.ExpireAt = time.Time{}
	s.data[key] = e
	s.wheel.Cancel(key)
	return true
}

// Len returns the number of keys currently in the store, including expired but
// not yet lazily deleted entries.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Keys returns a snapshot of all non-expired key names.
func (s *Store) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.data))
	for k, e := range s.data {
		if !e.IsExpired() {
			keys = append(keys, k)
		}
	}
	return keys
}

// FlushAll removes every key from the store.
func (s *Store) FlushAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = make(map[string]Entry)
}

// ---- internal helpers ---------------------------------------------------- //

// expireKey is the TTL wheel callback. It deletes the key under write lock.
func (s *Store) expireKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
}

// lazyDelete deletes an entry that was found to be expired on a read path.
func (s *Store) lazyDelete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Re-check under write lock to avoid a TOCTOU race.
	if e, ok := s.data[key]; ok && e.IsExpired() {
		delete(s.data, key)
	}
}
