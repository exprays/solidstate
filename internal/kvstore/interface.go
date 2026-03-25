package kvstore

import "time"

// KVStore is the abstract interface that both the Phase 1 in-memory store and
// the Phase 2 durable storage engine implement. The server and command dispatcher
// depend on this interface, not on a concrete implementation.
type KVStore interface {
	// Set stores a value under key with the given options.
	Set(key string, value []byte, opts SetOptions) (bool, error)

	// Get returns the value for key. Returns (nil, false) if absent or expired.
	Get(key string) ([]byte, bool)

	// Delete removes one or more keys. Returns the count of keys actually deleted.
	Delete(keys ...string) int

	// Exists returns how many of the provided keys currently exist.
	Exists(keys ...string) int

	// Expire sets a TTL on an existing key. Returns true if applied.
	Expire(key string, d time.Duration) bool

	// TTL returns remaining time-to-live. -1 = no expiry, -2 = missing/expired.
	TTL(key string) time.Duration

	// Persist removes TTL from a key. Returns true if a TTL was removed.
	Persist(key string) bool

	// Keys returns all non-expired key names.
	Keys() []string

	// Len returns the number of keys in the store.
	Len() int

	// FlushAll removes every key.
	FlushAll()

	// Close shuts down the store and releases resources.
	Close()
}
