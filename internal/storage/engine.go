// Package storage provides the unified storage engine for SolidState.
//
// The Engine combines a WAL, an active memtable, immutable memtables pending
// flush, on-disk SST files, and an LSM-tree compaction manager into a single
// durable read/write interface. It implements the kvstore.KVStore interface
// so that the server can use it as a drop-in replacement for the in-memory store.
//
// # Write Path
//
//	Client write → WAL append → Active memtable insert → Ack
//	Background:   Frozen memtable → Flush to SST (L0) → LSM compaction
//
// # Read Path
//
//	Active memtable → Immutable memtables (newest first) → SST files (newest first)
package storage

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/solidstate-db/solidstate/internal/kvstore"
	"github.com/solidstate-db/solidstate/internal/storage/lsm"
	"github.com/solidstate-db/solidstate/internal/storage/memtable"
	"github.com/solidstate-db/solidstate/internal/storage/sst"
	"github.com/solidstate-db/solidstate/internal/storage/wal"
	"github.com/solidstate-db/solidstate/internal/ttl"
)

// Compile-time check that Engine implements kvstore.KVStore.
var _ kvstore.KVStore = (*Engine)(nil)

// EngineOptions configures the storage engine.
type EngineOptions struct {
	// Dir is the root directory for all storage files.
	Dir string

	// WALDir is the subdirectory for WAL segments. Defaults to Dir/wal.
	WALDir string

	// SSTDir is the subdirectory for SST files. Defaults to Dir/sst.
	SSTDir string

	// MemTableSize is the size threshold for flushing a memtable to SST (bytes).
	// Default: 16MB.
	MemTableSize int64

	// WALSyncOnWrite forces WAL fsync on every write.
	WALSyncOnWrite bool
}

func (o *EngineOptions) walDir() string {
	if o.WALDir != "" {
		return o.WALDir
	}
	return filepath.Join(o.Dir, "wal")
}

func (o *EngineOptions) sstDir() string {
	if o.SSTDir != "" {
		return o.SSTDir
	}
	return filepath.Join(o.Dir, "sst")
}

func (o *EngineOptions) memTableSize() int64 {
	if o.MemTableSize <= 0 {
		return memtable.DefaultSizeThreshold
	}
	return o.MemTableSize
}

// Engine is the unified storage engine.
type Engine struct {
	mu   sync.RWMutex
	opts EngineOptions

	wal *wal.WAL

	// active is the current writable memtable.
	active *memtable.MemTable

	// immutables are frozen memtables waiting to be flushed to SST.
	immutables []*memtable.MemTable

	// sstReaders are the on-disk SST readers, ordered newest-first.
	sstReaders []*sst.Reader

	// lsmTree manages SST file levels and compaction.
	lsmTree *lsm.Tree

	// wheel provides TTL-based key expiration (same as Phase 1).
	wheel *ttl.Wheel

	// ttls tracks per-key expiry times for TTL/PERSIST/EXPIRE support.
	ttls map[string]time.Time

	// nextSSTID is the monotonic counter for SST filenames.
	nextSSTID atomic.Uint64

	// revision is the MVCC revision counter (monotonically increasing).
	revision atomic.Uint64

	closed bool
}

// Open creates or opens a storage engine in the given directory.
func Open(opts EngineOptions) (*Engine, error) {
	// Ensure directories exist.
	for _, dir := range []string{opts.Dir, opts.walDir(), opts.sstDir()} {
		if err := mkdirAll(dir); err != nil {
			return nil, err
		}
	}

	// Open WAL.
	w, err := wal.Open(wal.Options{
		Dir:         opts.walDir(),
		SyncOnWrite: opts.WALSyncOnWrite,
	})
	if err != nil {
		return nil, fmt.Errorf("storage: open WAL: %w", err)
	}

	e := &Engine{
		opts:    opts,
		wal:     w,
		active:  memtable.New(),
		lsmTree: lsm.NewTree(lsm.Options{Dir: opts.sstDir()}),
		ttls:    make(map[string]time.Time),
	}

	// TTL wheel for key expiration.
	e.wheel = ttl.NewWheel(e.expireKey)
	e.wheel.Start()

	// Load existing SST files.
	if err := e.loadSSTs(); err != nil {
		w.Close()
		return nil, fmt.Errorf("storage: load SSTs: %w", err)
	}

	// Replay WAL records into the active memtable.
	if err := e.replayWAL(); err != nil {
		w.Close()
		return nil, fmt.Errorf("storage: replay WAL: %w", err)
	}

	return e, nil
}

// ── KVStore interface implementation ─────────────────────────────────────── //

// Set stores a value under key with the given options. Implements kvstore.KVStore.
func (e *Engine) Set(key string, value []byte, opts kvstore.SetOptions) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return false, fmt.Errorf("storage: engine closed")
	}

	// NX/XX checks.
	_, exists := e.getLocked(key)
	if opts.NX && exists {
		return false, nil
	}
	if opts.XX && !exists {
		return false, nil
	}

	// WAL first.
	walPayload := encodeKVPayload([]byte(key), value)
	if err := e.wal.Append(wal.Record{Type: wal.RecordTypeKVPut, Payload: walPayload}); err != nil {
		return false, fmt.Errorf("storage: WAL append: %w", err)
	}

	// Memtable.
	if err := e.active.Put([]byte(key), value); err != nil {
		return false, fmt.Errorf("storage: memtable put: %w", err)
	}

	// Handle TTL.
	if opts.KeepTTL && exists {
		// Preserve existing TTL — no change.
	} else if opts.TTL > 0 {
		expireAt := time.Now().Add(opts.TTL)
		e.ttls[key] = expireAt
		e.wheel.Set(key, opts.TTL)
	} else {
		// No TTL — clear any existing.
		delete(e.ttls, key)
		e.wheel.Cancel(key)
	}

	// Flush check.
	if e.active.Size() >= e.opts.memTableSize() {
		if err := e.flushMemTableLocked(); err != nil {
			return true, fmt.Errorf("storage: flush: %w", err)
		}
	}

	return true, nil
}

// Get returns the value for key. Implements kvstore.KVStore.
func (e *Engine) Get(key string) ([]byte, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// Check TTL expiry first.
	if e.isExpiredLocked(key) {
		return nil, false
	}

	return e.getLocked(key)
}

// Delete removes one or more keys. Implements kvstore.KVStore.
func (e *Engine) Delete(keys ...string) int {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return 0
	}

	n := 0
	for _, key := range keys {
		if _, exists := e.getLocked(key); exists {
			walPayload := encodeKVPayload([]byte(key), nil)
			e.wal.Append(wal.Record{Type: wal.RecordTypeKVDelete, Payload: walPayload})
			e.active.Delete([]byte(key))
			delete(e.ttls, key)
			e.wheel.Cancel(key)
			n++
		}
	}
	return n
}

// Exists returns the count of provided keys that exist. Implements kvstore.KVStore.
func (e *Engine) Exists(keys ...string) int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	n := 0
	for _, key := range keys {
		if !e.isExpiredLocked(key) {
			if _, ok := e.getLocked(key); ok {
				n++
			}
		}
	}
	return n
}

// Expire sets a TTL on an existing key. Implements kvstore.KVStore.
func (e *Engine) Expire(key string, d time.Duration) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.isExpiredLocked(key) {
		return false
	}
	if _, ok := e.getLocked(key); !ok {
		return false
	}
	e.ttls[key] = time.Now().Add(d)
	e.wheel.Set(key, d)
	return true
}

// TTL returns the remaining time-to-live. Implements kvstore.KVStore.
func (e *Engine) TTL(key string) time.Duration {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if _, ok := e.getLocked(key); !ok {
		return -2
	}
	if e.isExpiredLocked(key) {
		return -2
	}
	expireAt, hasTTL := e.ttls[key]
	if !hasTTL {
		return -1
	}
	remaining := time.Until(expireAt)
	if remaining <= 0 {
		return -2
	}
	return remaining
}

// Persist removes TTL from a key. Implements kvstore.KVStore.
func (e *Engine) Persist(key string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	if _, ok := e.getLocked(key); !ok {
		return false
	}
	if _, hasTTL := e.ttls[key]; !hasTTL {
		return false
	}
	delete(e.ttls, key)
	e.wheel.Cancel(key)
	return true
}

// Keys returns all non-expired key names. Implements kvstore.KVStore.
// NOTE: This scans the active memtable only in Phase 2. Full multi-level scan
// will be added when LSM read iterators are implemented.
func (e *Engine) Keys() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()

	entries := e.active.Iterator()
	var keys []string
	for _, entry := range entries {
		key := string(entry.Key)
		if !entry.Tombstone && !e.isExpiredLocked(key) {
			keys = append(keys, key)
		}
	}
	return keys
}

// Len returns the number of non-expired keys. Implements kvstore.KVStore.
func (e *Engine) Len() int {
	return len(e.Keys())
}

// FlushAll removes all keys. Implements kvstore.KVStore.
func (e *Engine) FlushAll() {
	e.mu.Lock()
	defer e.mu.Unlock()

	// Write all current keys as tombstones.
	entries := e.active.Iterator()
	for _, entry := range entries {
		if !entry.Tombstone {
			e.active.Delete(entry.Key)
		}
	}
	e.ttls = make(map[string]time.Time)
}

// Close shuts down the engine. Implements kvstore.KVStore.
func (e *Engine) Close() {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return
	}
	e.closed = true

	e.wheel.Stop()

	// Flush active memtable if non-empty.
	if e.active.Count() > 0 {
		_ = e.flushMemTableLocked()
	}

	e.wal.Close()
}

// ── Engine-only methods (not part of KVStore interface) ──────────────────── //

// Put stores a raw key-value pair (byte-level API, used by tests).
func (e *Engine) Put(key, value []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return fmt.Errorf("storage: engine closed")
	}

	walPayload := encodeKVPayload(key, value)
	if err := e.wal.Append(wal.Record{Type: wal.RecordTypeKVPut, Payload: walPayload}); err != nil {
		return fmt.Errorf("storage: WAL append: %w", err)
	}

	if err := e.active.Put(key, value); err != nil {
		return fmt.Errorf("storage: memtable put: %w", err)
	}

	if e.active.Size() >= e.opts.memTableSize() {
		if err := e.flushMemTableLocked(); err != nil {
			return fmt.Errorf("storage: flush: %w", err)
		}
	}

	return nil
}

// RawGet looks up a raw byte key (byte-level API, used by tests).
func (e *Engine) RawGet(key []byte) ([]byte, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.rawGetLocked(key)
}

// RawDelete deletes a raw byte key (byte-level API, used by tests).
func (e *Engine) RawDelete(key []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return fmt.Errorf("storage: engine closed")
	}

	walPayload := encodeKVPayload(key, nil)
	if err := e.wal.Append(wal.Record{Type: wal.RecordTypeKVDelete, Payload: walPayload}); err != nil {
		return fmt.Errorf("storage: WAL append: %w", err)
	}

	return e.active.Delete(key)
}

// Stats returns engine diagnostics.
func (e *Engine) Stats() EngineStats {
	e.mu.RLock()
	defer e.mu.RUnlock()

	walStats := e.wal.Stats()
	lsmStats := e.lsmTree.Stats()
	return EngineStats{
		MemTableSize:     e.active.Size(),
		MemTableCount:    e.active.Count(),
		ImmutableCount:   len(e.immutables),
		SSTCount:         len(e.sstReaders),
		WALSegmentCount:  walStats.SegmentCount,
		WALTotalSize:     walStats.TotalSize,
		CurrentRevision:  e.revision.Load(),
		CompactionsRun:   lsmStats.CompactionsRun,
		BytesCompacted:   lsmStats.BytesWritten,
	}
}

// EngineStats holds storage engine diagnostic information.
type EngineStats struct {
	MemTableSize    int64
	MemTableCount   int64
	ImmutableCount  int
	SSTCount        int
	WALSegmentCount int
	WALTotalSize    int64
	CurrentRevision uint64
	CompactionsRun  int64
	BytesCompacted  int64
}

// ── internal helpers ──────────────────────────────────────────────────────── //

// getLocked looks up a key across memtable layers and SSTs.
// Must be called with e.mu held (read or write).
func (e *Engine) getLocked(key string) ([]byte, bool) {
	return e.rawGetLocked([]byte(key))
}

// rawGetLocked is the byte-level read path.
func (e *Engine) rawGetLocked(key []byte) ([]byte, bool) {
	// 1. Active memtable.
	if entry, ok := e.active.Get(key); ok {
		if entry.Tombstone {
			return nil, false
		}
		return copyBytes(entry.Value), true
	}

	// 2. Immutable memtables (newest first).
	for i := len(e.immutables) - 1; i >= 0; i-- {
		if entry, ok := e.immutables[i].Get(key); ok {
			if entry.Tombstone {
				return nil, false
			}
			return copyBytes(entry.Value), true
		}
	}

	// 3. SST files (newest first).
	for _, reader := range e.sstReaders {
		if entry, ok := reader.Get(key); ok {
			if entry.Tombstone {
				return nil, false
			}
			return copyBytes(entry.Value), true
		}
	}

	return nil, false
}

// isExpiredLocked checks if a key has a TTL that is past due.
func (e *Engine) isExpiredLocked(key string) bool {
	expireAt, ok := e.ttls[key]
	if !ok {
		return false
	}
	return time.Now().After(expireAt)
}

// expireKey is the TTL wheel callback — deletes a key when its TTL fires.
func (e *Engine) expireKey(key string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.active.Delete([]byte(key))
	delete(e.ttls, key)
}

// flushMemTableLocked freezes the active memtable, flushes it to an SST file,
// registers it with the LSM tree as L0, and creates a new active memtable.
// Must be called with e.mu held.
func (e *Engine) flushMemTableLocked() error {
	old := e.active
	old.Freeze()
	e.immutables = append(e.immutables, old)

	e.active = memtable.New()

	// Flush to SST.
	sstID := e.nextSSTID.Add(1) - 1
	sstPath := filepath.Join(e.opts.sstDir(), fmt.Sprintf("sst-%08d.sst", sstID))

	writer, err := sst.NewWriter(sstPath)
	if err != nil {
		return err
	}

	entries := old.Iterator()
	for _, entry := range entries {
		if err := writer.Add(sst.Entry{
			Key:       entry.Key,
			Value:     entry.Value,
			Tombstone: entry.Tombstone,
		}); err != nil {
			return err
		}
	}
	if err := writer.Close(); err != nil {
		return err
	}

	// Register with LSM tree as L0.
	if err := e.lsmTree.AddL0File(sstPath); err != nil {
		// Non-fatal: SST is written, just not tracked by LSM.
		_ = err
	}

	// Trigger LSM compaction if needed.
	if e.lsmTree.NeedsCompaction() {
		go e.runCompaction()
	}

	// Open the new SST for reading.
	reader, err := sst.OpenReader(sstPath)
	if err != nil {
		return err
	}
	e.sstReaders = append([]*sst.Reader{reader}, e.sstReaders...)

	// Remove from immutable list.
	for i, imm := range e.immutables {
		if imm == old {
			e.immutables = append(e.immutables[:i], e.immutables[i+1:]...)
			break
		}
	}

	return nil
}

// runCompaction runs one compaction cycle in the background.
func (e *Engine) runCompaction() {
	level := e.lsmTree.CompactionLevel()
	if level < 0 {
		return
	}
	e.lsmTree.Compact(level)
}

// replayWAL reads all records from the WAL and replays them into the memtable.
func (e *Engine) replayWAL() error {
	records, err := e.wal.Recover()
	if err != nil {
		_ = err // partial recovery
	}

	for _, rec := range records {
		switch rec.Type {
		case wal.RecordTypeKVPut:
			key, value, err := decodeKVPayload(rec.Payload)
			if err != nil {
				continue
			}
			e.active.Put(key, value)
		case wal.RecordTypeKVDelete:
			key, _, err := decodeKVPayload(rec.Payload)
			if err != nil {
				continue
			}
			e.active.Delete(key)
		}
	}
	return nil
}

// loadSSTs discovers and opens existing SST files and registers them with the LSM tree.
func (e *Engine) loadSSTs() error {
	dir := e.opts.sstDir()
	entries, err := readDir(dir)
	if err != nil {
		return nil
	}

	for i := len(entries) - 1; i >= 0; i-- {
		path := filepath.Join(dir, entries[i])
		reader, err := sst.OpenReader(path)
		if err != nil {
			continue
		}
		e.sstReaders = append(e.sstReaders, reader)

		// Register with LSM tree (all loaded files go to L0 for simplicity).
		e.lsmTree.AddL0File(path)
	}
	return nil
}

// encodeKVPayload encodes a key-value pair for WAL storage.
func encodeKVPayload(key, value []byte) []byte {
	buf := make([]byte, 4+len(key)+len(value))
	buf[0] = byte(len(key) >> 24)
	buf[1] = byte(len(key) >> 16)
	buf[2] = byte(len(key) >> 8)
	buf[3] = byte(len(key))
	copy(buf[4:], key)
	copy(buf[4+len(key):], value)
	return buf
}

// decodeKVPayload decodes a key-value pair from WAL payload.
func decodeKVPayload(data []byte) (key, value []byte, err error) {
	if len(data) < 4 {
		return nil, nil, fmt.Errorf("storage: WAL payload too short")
	}
	keyLen := int(data[0])<<24 | int(data[1])<<16 | int(data[2])<<8 | int(data[3])
	if keyLen+4 > len(data) {
		return nil, nil, fmt.Errorf("storage: WAL payload key length exceeds data")
	}
	key = data[4 : 4+keyLen]
	value = data[4+keyLen:]
	return key, value, nil
}

func copyBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func mkdirAll(dir string) error {
	return mkdirAllOS(dir)
}

func readDir(dir string) ([]string, error) {
	return readDirOS(dir)
}
