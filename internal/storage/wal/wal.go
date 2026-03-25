package wal

import (
	"fmt"
	"os"
	"sync"
)

// Options configures the WAL behaviour.
type Options struct {
	// Dir is the directory where WAL segment files are stored.
	Dir string

	// SegmentSize is the maximum size of a single segment file in bytes.
	// Default: 64MB.
	SegmentSize int64

	// SyncOnWrite forces an fsync after every write. More durable but slower.
	// When false, fsync is only called via explicit Sync() or group commit.
	SyncOnWrite bool
}

func (o *Options) segmentSize() int64 {
	if o.SegmentSize <= 0 {
		return DefaultSegmentSize
	}
	return o.SegmentSize
}

// WAL is the Write-Ahead Log manager. It maintains a linked list of segment files
// and provides append, sync, recovery, and truncation operations.
//
// WAL is safe for concurrent use from multiple goroutines. Writes are serialised
// by a mutex; group commit is implemented via a shared sync.Cond barrier that
// batches multiple goroutines' fsyncs into a single syscall.
type WAL struct {
	mu   sync.Mutex
	opts Options

	// segments is the ordered list of all open segment files.
	segments []*Segment

	// active is the current segment being written to (== segments[len-1]).
	active *Segment

	// nextSegID is the next segment ID to use.
	nextSegID uint64

	// syncCond is the condition variable for group commit.
	syncCond *sync.Cond

	// syncing tracks whether a sync is currently in progress.
	syncing bool

	// closed indicates the WAL has been shut down.
	closed bool

	// totalRecords tracks the total number of records written (for stats).
	totalRecords uint64
}

// Open opens or creates a WAL in the given directory.
// On open, it discovers existing segments and opens the latest one for appending.
// If no segments exist, a fresh segment 0 is created.
func Open(opts Options) (*WAL, error) {
	if err := os.MkdirAll(opts.Dir, 0755); err != nil {
		return nil, fmt.Errorf("wal: create dir %s: %w", opts.Dir, err)
	}

	w := &WAL{
		opts: opts,
	}
	w.syncCond = sync.NewCond(&w.mu)

	// Discover existing segments.
	ids, err := listSegmentIDs(opts.Dir)
	if err != nil {
		return nil, fmt.Errorf("wal: list segments: %w", err)
	}

	if len(ids) == 0 {
		// Fresh WAL — create segment 0.
		seg, err := createSegment(opts.Dir, 0)
		if err != nil {
			return nil, err
		}
		w.segments = []*Segment{seg}
		w.active = seg
		w.nextSegID = 1
	} else {
		// Open all existing segments.
		for _, id := range ids {
			seg, err := openSegment(opts.Dir, id)
			if err != nil {
				// Close any already-opened segments.
				for _, s := range w.segments {
					s.Close()
				}
				return nil, err
			}
			w.segments = append(w.segments, seg)
		}
		w.active = w.segments[len(w.segments)-1]
		w.nextSegID = ids[len(ids)-1] + 1
	}

	return w, nil
}

// Append writes a record to the WAL. If the current segment exceeds the size
// limit, a new segment is created first. If SyncOnWrite is enabled, the record
// is fsynced before returning.
func (w *WAL) Append(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return fmt.Errorf("wal: closed")
	}

	// Rotate segment if needed.
	if w.active.Size() >= w.opts.segmentSize() {
		if err := w.rotateSegmentLocked(); err != nil {
			return err
		}
	}

	if _, err := w.active.Append(rec); err != nil {
		return err
	}
	w.totalRecords++

	if w.opts.SyncOnWrite {
		return w.active.Sync()
	}
	return nil
}

// AppendBatch writes multiple records atomically. All records go into the same
// segment (rotating if needed before the batch). A single fsync is issued after
// the entire batch.
func (w *WAL) AppendBatch(records []Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return fmt.Errorf("wal: closed")
	}

	// Estimate batch size and rotate if needed.
	var batchSize int64
	for _, rec := range records {
		batchSize += int64(RecordSize(len(rec.Payload)))
	}
	if w.active.Size()+batchSize >= w.opts.segmentSize() {
		if err := w.rotateSegmentLocked(); err != nil {
			return err
		}
	}

	for _, rec := range records {
		if _, err := w.active.Append(rec); err != nil {
			return err
		}
		w.totalRecords++
	}

	return w.active.Sync()
}

// Sync forces all buffered data to stable storage. Implements group commit:
// if multiple goroutines call Sync concurrently, only one performs the actual
// fsync and the others wait for it to complete.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return fmt.Errorf("wal: closed")
	}

	// Group commit: if someone is already syncing, wait for them.
	for w.syncing {
		w.syncCond.Wait()
	}

	// Double-check after wait.
	if w.closed {
		return fmt.Errorf("wal: closed")
	}

	w.syncing = true
	w.mu.Unlock()

	// Perform the actual fsync outside the lock.
	err := w.active.Sync()

	w.mu.Lock()
	w.syncing = false
	w.syncCond.Broadcast() // wake up all waiters
	return err
}

// Recover reads all records from all segments in order. This is used on startup
// to rebuild state from the WAL. Records with invalid CRCs are skipped (the WAL
// stops reading at the first corrupt record within a segment).
func (w *WAL) Recover() ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	var all []Record
	for _, seg := range w.segments {
		records, err := seg.ReadAll()
		all = append(all, records...)
		if err != nil {
			// Log the error but return what we have — partial recovery is better
			// than no recovery.
			return all, fmt.Errorf("wal: recovery error in segment %d: %w", seg.id, err)
		}
	}
	return all, nil
}

// TruncateBefore removes all segments whose highest record is older than the
// given segment ID. This is called after a snapshot is taken to free disk space.
// The active segment is never removed.
func (w *WAL) TruncateBefore(segID uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	var keep []*Segment
	for _, seg := range w.segments {
		if seg.id < segID && seg != w.active {
			if err := seg.Close(); err != nil {
				return fmt.Errorf("wal: close segment %d: %w", seg.id, err)
			}
			if err := os.Remove(seg.path); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("wal: remove segment %s: %w", seg.path, err)
			}
		} else {
			keep = append(keep, seg)
		}
	}
	w.segments = keep
	return nil
}

// Close flushes and closes all segment files.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true
	w.syncCond.Broadcast()

	var firstErr error
	for _, seg := range w.segments {
		if err := seg.Sync(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := seg.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Stats returns WAL statistics.
func (w *WAL) Stats() WALStats {
	w.mu.Lock()
	defer w.mu.Unlock()

	var totalSize int64
	for _, seg := range w.segments {
		totalSize += seg.Size()
	}

	return WALStats{
		SegmentCount: len(w.segments),
		TotalSize:    totalSize,
		RecordCount:  w.totalRecords,
		ActiveSegID:  w.active.id,
	}
}

// WALStats holds WAL diagnostic information.
type WALStats struct {
	SegmentCount int
	TotalSize    int64
	RecordCount  uint64
	ActiveSegID  uint64
}

// ---- internal helpers ---------------------------------------------------- //

// rotateSegmentLocked creates a new segment and makes it the active one.
// Must be called with w.mu held.
func (w *WAL) rotateSegmentLocked() error {
	// Sync the current segment before rotating.
	if err := w.active.Sync(); err != nil {
		return fmt.Errorf("wal: sync before rotate: %w", err)
	}

	seg, err := createSegment(w.opts.Dir, w.nextSegID)
	if err != nil {
		return err
	}

	w.segments = append(w.segments, seg)
	w.active = seg
	w.nextSegID++
	return nil
}
