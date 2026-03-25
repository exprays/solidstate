// Package memtable provides a concurrent skip-list-based in-memory sorted table.
//
// The memtable is the write buffer for the LSM-tree storage engine. All writes
// go to the memtable first; when it reaches its size threshold it is frozen as
// immutable and flushed to an SST file on disk.
//
// # Concurrency
//
// The skip list uses a sync.RWMutex for simplicity (a true lock-free CAS-based
// skip list is a Phase 3 optimisation). Reads take a read lock; writes take a
// write lock. In practice this is fast because the memtable is entirely in memory.
package memtable

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
)

const (
	// maxLevel is the maximum height of the skip list.
	maxLevel = 20

	// probability that a node is promoted to the next level.
	probability = 0.25

	// DefaultSizeThreshold is the default memtable size before flush (16MB).
	DefaultSizeThreshold = 16 * 1024 * 1024
)

// Entry is a single key-value pair stored in the memtable.
type Entry struct {
	Key       []byte // Internal key (user key + revision encoding)
	Value     []byte // Value bytes (nil == tombstone/delete)
	Tombstone bool   // true if this entry marks a deletion
}

// node is a skip list node.
type node struct {
	entry Entry
	next  []*node // forward pointers, one per level
}

// MemTable is a sorted in-memory write buffer backed by a skip list.
type MemTable struct {
	mu       sync.RWMutex
	head     *node  // sentinel head (no data)
	level    int    // current max level in use
	size     atomic.Int64 // approximate byte size of all entries
	count    atomic.Int64 // number of entries
	frozen   bool   // true when immutable (pending flush)
}

// New creates a fresh, empty MemTable.
func New() *MemTable {
	head := &node{next: make([]*node, maxLevel)}
	return &MemTable{
		head:  head,
		level: 1,
	}
}

// Put inserts or updates a key-value pair. If the key already exists, it is
// overwritten. Returns an error if the memtable is frozen.
func (m *MemTable) Put(key, value []byte) error {
	return m.insert(Entry{Key: key, Value: value, Tombstone: false})
}

// Delete marks a key as deleted by inserting a tombstone entry.
func (m *MemTable) Delete(key []byte) error {
	return m.insert(Entry{Key: key, Value: nil, Tombstone: true})
}

// Get looks up a key. Returns (value, true) if found, (nil, false) if not.
// A tombstone entry returns (nil, true) with Tombstone set in the Entry.
func (m *MemTable) Get(key []byte) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	x := m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].entry.Key, key) < 0 {
			x = x.next[i]
		}
	}
	x = x.next[0]
	if x != nil && bytes.Equal(x.entry.Key, key) {
		return x.entry, true
	}
	return Entry{}, false
}

// Iterator returns all entries in sorted key order.
func (m *MemTable) Iterator() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var entries []Entry
	x := m.head.next[0]
	for x != nil {
		entries = append(entries, x.entry)
		x = x.next[0]
	}
	return entries
}

// Size returns the approximate byte size of all entries in the memtable.
func (m *MemTable) Size() int64 {
	return m.size.Load()
}

// Count returns the number of entries in the memtable.
func (m *MemTable) Count() int64 {
	return m.count.Load()
}

// Freeze marks the memtable as immutable. After freezing, Put and Delete return errors.
func (m *MemTable) Freeze() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.frozen = true
}

// IsFrozen returns whether the memtable is frozen (immutable).
func (m *MemTable) IsFrozen() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.frozen
}

// ---- internal helpers ---------------------------------------------------- //

func (m *MemTable) insert(e Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.frozen {
		return ErrFrozen
	}

	update := make([]*node, maxLevel)
	x := m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].entry.Key, e.Key) < 0 {
			x = x.next[i]
		}
		update[i] = x
	}
	x = x.next[0]

	entrySize := int64(len(e.Key) + len(e.Value) + 1) // +1 for tombstone flag

	// Key already exists — update in place.
	if x != nil && bytes.Equal(x.entry.Key, e.Key) {
		oldSize := int64(len(x.entry.Key) + len(x.entry.Value) + 1)
		x.entry = e
		m.size.Add(entrySize - oldSize)
		return nil
	}

	// Insert new node.
	newLevel := randomLevel()
	if newLevel > m.level {
		for i := m.level; i < newLevel; i++ {
			update[i] = m.head
		}
		m.level = newLevel
	}

	newNode := &node{
		entry: e,
		next:  make([]*node, newLevel),
	}
	for i := 0; i < newLevel; i++ {
		newNode.next[i] = update[i].next[i]
		update[i].next[i] = newNode
	}

	m.size.Add(entrySize)
	m.count.Add(1)
	return nil
}

// randomLevel returns a random skip list level (1-based).
func randomLevel() int {
	level := 1
	for level < maxLevel && rand.Float64() < probability {
		level++
	}
	return level
}
