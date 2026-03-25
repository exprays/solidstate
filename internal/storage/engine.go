// Package storage provides the unified storage engine for SolidState.
//
// The Engine combines a WAL, an active memtable, immutable memtables pending
// flush, and on-disk SST files into a single read/write interface. It provides
// the durability and performance foundation for the higher-level KV store.
//
// # Write Path
//
//	Client write → WAL append → Active memtable insert → Ack
//	Background:   Frozen memtable → Flush to SST → Remove from immutable list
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

	"github.com/solidstate-db/solidstate/internal/storage/memtable"
	"github.com/solidstate-db/solidstate/internal/storage/sst"
	"github.com/solidstate-db/solidstate/internal/storage/wal"
)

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
		opts:   opts,
		wal:    w,
		active: memtable.New(),
	}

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

// Put stores a key-value pair. The write is first persisted to the WAL, then
// applied to the active memtable. If the memtable exceeds the size threshold,
// it is frozen and a flush is triggered.
func (e *Engine) Put(key, value []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return fmt.Errorf("storage: engine closed")
	}

	// Write to WAL first (durability).
	walPayload := encodeKVPayload(key, value)
	if err := e.wal.Append(wal.Record{Type: wal.RecordTypeKVPut, Payload: walPayload}); err != nil {
		return fmt.Errorf("storage: WAL append: %w", err)
	}

	// Apply to memtable.
	if err := e.active.Put(key, value); err != nil {
		return fmt.Errorf("storage: memtable put: %w", err)
	}

	// Check if memtable needs flushing.
	if e.active.Size() >= e.opts.memTableSize() {
		if err := e.flushMemTableLocked(); err != nil {
			return fmt.Errorf("storage: flush: %w", err)
		}
	}

	return nil
}

// Get looks up a key. Searches active memtable → immutable memtables → SST files.
// Returns (value, true) if found and not deleted, (nil, false) otherwise.
func (e *Engine) Get(key []byte) ([]byte, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// 1. Check active memtable.
	if entry, ok := e.active.Get(key); ok {
		if entry.Tombstone {
			return nil, false
		}
		return copyBytes(entry.Value), true
	}

	// 2. Check immutable memtables (newest first).
	for i := len(e.immutables) - 1; i >= 0; i-- {
		if entry, ok := e.immutables[i].Get(key); ok {
			if entry.Tombstone {
				return nil, false
			}
			return copyBytes(entry.Value), true
		}
	}

	// 3. Check SST files (newest first).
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

// Delete marks a key as deleted by writing a tombstone.
func (e *Engine) Delete(key []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return fmt.Errorf("storage: engine closed")
	}

	// WAL.
	walPayload := encodeKVPayload(key, nil)
	if err := e.wal.Append(wal.Record{Type: wal.RecordTypeKVDelete, Payload: walPayload}); err != nil {
		return fmt.Errorf("storage: WAL append: %w", err)
	}

	// Memtable tombstone.
	return e.active.Delete(key)
}

// Close flushes all pending data and shuts down the engine.
func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil
	}
	e.closed = true

	// Flush active memtable if non-empty.
	if e.active.Count() > 0 {
		_ = e.flushMemTableLocked()
	}

	return e.wal.Close()
}

// Stats returns engine diagnostics.
func (e *Engine) Stats() EngineStats {
	e.mu.RLock()
	defer e.mu.RUnlock()

	walStats := e.wal.Stats()
	return EngineStats{
		MemTableSize:     e.active.Size(),
		MemTableCount:    e.active.Count(),
		ImmutableCount:   len(e.immutables),
		SSTCount:         len(e.sstReaders),
		WALSegmentCount:  walStats.SegmentCount,
		WALTotalSize:     walStats.TotalSize,
		CurrentRevision:  e.revision.Load(),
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
}

// ---- internal helpers ---------------------------------------------------- //

// flushMemTableLocked freezes the active memtable, flushes it to an SST file,
// and creates a new active memtable. Must be called with e.mu held.
func (e *Engine) flushMemTableLocked() error {
	// Freeze current memtable.
	old := e.active
	old.Freeze()
	e.immutables = append(e.immutables, old)

	// Create new active memtable.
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

	// Open the new SST for reading and prepend to readers (newest first).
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

// replayWAL reads all records from the WAL and replays them into the memtable.
func (e *Engine) replayWAL() error {
	records, err := e.wal.Recover()
	if err != nil {
		// Partial recovery — continue with what we have.
		_ = err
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

// loadSSTs discovers and opens existing SST files.
func (e *Engine) loadSSTs() error {
	dir := e.opts.sstDir()
	entries, err := readDir(dir)
	if err != nil {
		return nil // directory might be empty
	}

	for i := len(entries) - 1; i >= 0; i-- { // newest first
		path := filepath.Join(dir, entries[i])
		reader, err := sst.OpenReader(path)
		if err != nil {
			continue // skip corrupt SSTs
		}
		e.sstReaders = append(e.sstReaders, reader)
	}
	return nil
}

// encodeKVPayload encodes a key-value pair for WAL storage.
// Format: [4B keyLen | key bytes | value bytes]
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
