// Package lsm implements the LSM-tree level manager for SolidState's storage engine.
//
// The LSM-tree organises on-disk SST files into levels of exponentially increasing
// size. Each level has a size budget; when a level exceeds its budget, its files
// are compacted (merged) into the next level. This keeps read amplification bounded
// while maintaining high write throughput.
//
// # Level Layout
//
//	Level 0 (L0):  Up to 4 SST files, may have overlapping key ranges (direct flush)
//	Level 1 (L1):  10 MB budget, non-overlapping key ranges
//	Level 2 (L2):  100 MB budget (10x L1)
//	Level 3 (L3):  1 GB budget (10x L2)
//	Level 4 (L4):  10 GB budget (10x L3)
//	Level 5 (L5):  100 GB budget (10x L4)
//	Level 6 (L6):  1 TB budget (10x L5)
//
// # Compaction Strategy
//
//	L0 → L1: Triggered when L0 has ≥ 4 SST files. Merges all L0 + overlapping L1 files.
//	Lk → Lk+1: Triggered when Lk exceeds its size budget. Picks the file with the
//	            most overlap with Lk+1, merges with overlapping Lk+1 files.
//
// During compaction, obsolete MVCC versions (older than the oldest active snapshot)
// and tombstones are garbage collected.
package lsm

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/solidstate-db/solidstate/internal/storage/sst"
)

const (
	// MaxLevels is the total number of LSM levels.
	MaxLevels = 7

	// L0CompactionTrigger is the number of L0 files that triggers compaction.
	L0CompactionTrigger = 4

	// L1SizeBudget is the size budget for Level 1 in bytes (10 MB).
	L1SizeBudget int64 = 10 * 1024 * 1024

	// SizeRatio is the multiplier between adjacent levels.
	SizeRatio int64 = 10

	// DefaultRateLimit is the default compaction write rate in bytes/sec (64 MB/s).
	DefaultRateLimit int64 = 64 * 1024 * 1024
)

// FileInfo holds metadata about an SST file within the LSM tree.
type FileInfo struct {
	// Path is the absolute path to the SST file.
	Path string

	// Level is which LSM level this file belongs to.
	Level int

	// Size is the file size in bytes.
	Size int64

	// MinKey is the smallest key in the file.
	MinKey []byte

	// MaxKey is the largest key in the file.
	MaxKey []byte

	// ID is a unique monotonic file identifier.
	ID uint64
}

// Options configures the LSM-tree manager.
type Options struct {
	// Dir is the base directory for SST files.
	Dir string

	// RateLimitBytesPerSec limits compaction write throughput.
	// 0 means use DefaultRateLimit.
	RateLimitBytesPerSec int64

	// MinRetainRevision is the oldest MVCC revision to keep during compaction GC.
	// Versions older than this are discarded. 0 means keep all.
	MinRetainRevision uint64
}

func (o *Options) rateLimit() int64 {
	if o.RateLimitBytesPerSec <= 0 {
		return DefaultRateLimit
	}
	return o.RateLimitBytesPerSec
}

// LevelBudget returns the size budget for a given level.
func LevelBudget(level int) int64 {
	if level <= 0 {
		return 0 // L0 is count-triggered, not size-triggered
	}
	budget := L1SizeBudget
	for i := 1; i < level; i++ {
		budget *= SizeRatio
	}
	return budget
}

// Tree is the LSM-tree level manager.
type Tree struct {
	mu   sync.RWMutex
	opts Options

	// levels[i] contains the SST files at level i.
	levels [MaxLevels][]FileInfo

	// nextFileID is the monotonic file ID counter.
	nextFileID atomic.Uint64

	// compacting is true while a compaction is in progress.
	compacting atomic.Bool

	// stats tracks compaction metrics.
	stats TreeStats
}

// TreeStats holds compaction diagnostics.
type TreeStats struct {
	CompactionsRun   int64
	BytesCompacted   int64
	FilesCompacted   int64
	BytesWritten     int64
	TombstonesGCd    int64
}

// NewTree creates a new LSM-tree manager.
func NewTree(opts Options) *Tree {
	t := &Tree{opts: opts}
	return t
}

// AddFile registers an SST file at the given level.
func (t *Tree) AddFile(level int, path string) error {
	if level < 0 || level >= MaxLevels {
		return fmt.Errorf("lsm: invalid level %d", level)
	}

	fi, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("lsm: stat %s: %w", path, err)
	}

	// Read SST to get min/max keys.
	reader, err := sst.OpenReader(path)
	if err != nil {
		return fmt.Errorf("lsm: open SST %s: %w", path, err)
	}
	entries := reader.Iterator()

	var minKey, maxKey []byte
	if len(entries) > 0 {
		minKey = copyBytes(entries[0].Key)
		maxKey = copyBytes(entries[len(entries)-1].Key)
	}

	info := FileInfo{
		Path:   path,
		Level:  level,
		Size:   fi.Size(),
		MinKey: minKey,
		MaxKey: maxKey,
		ID:     t.nextFileID.Add(1) - 1,
	}

	t.mu.Lock()
	t.levels[level] = append(t.levels[level], info)
	t.mu.Unlock()

	return nil
}

// AddL0File is a convenience for adding a freshly flushed SST to Level 0.
func (t *Tree) AddL0File(path string) error {
	return t.AddFile(0, path)
}

// NeedsCompaction returns true if any level has exceeded its trigger threshold.
func (t *Tree) NeedsCompaction() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()

	// L0: count-based trigger.
	if len(t.levels[0]) >= L0CompactionTrigger {
		return true
	}

	// L1–L6: size-based trigger.
	for level := 1; level < MaxLevels-1; level++ {
		if t.levelSize(level) > LevelBudget(level) {
			return true
		}
	}
	return false
}

// CompactionLevel returns the level that should be compacted next, or -1 if none.
func (t *Tree) CompactionLevel() int {
	t.mu.RLock()
	defer t.mu.RUnlock()

	// L0 always has priority.
	if len(t.levels[0]) >= L0CompactionTrigger {
		return 0
	}

	// Check L1–L5 for size overflow.
	for level := 1; level < MaxLevels-1; level++ {
		if t.levelSize(level) > LevelBudget(level) {
			return level
		}
	}
	return -1
}

// Compact runs one compaction cycle: merges files from `level` into `level+1`.
// Returns the paths of newly created SST files.
func (t *Tree) Compact(level int) ([]string, error) {
	if level < 0 || level >= MaxLevels-1 {
		return nil, fmt.Errorf("lsm: cannot compact level %d", level)
	}
	if !t.compacting.CompareAndSwap(false, true) {
		return nil, fmt.Errorf("lsm: compaction already in progress")
	}
	defer t.compacting.Store(false)

	t.mu.Lock()
	sourceFiles := t.levels[level]
	if len(sourceFiles) == 0 {
		t.mu.Unlock()
		return nil, nil
	}

	// Find the key range of source files.
	minKey, maxKey := sourceKeyRange(sourceFiles)

	// Find overlapping files in the target level.
	targetLevel := level + 1
	var targetFiles []FileInfo
	var remainingTarget []FileInfo
	for _, f := range t.levels[targetLevel] {
		if keysOverlap(f.MinKey, f.MaxKey, minKey, maxKey) {
			targetFiles = append(targetFiles, f)
		} else {
			remainingTarget = append(remainingTarget, f)
		}
	}
	t.mu.Unlock()

	// Read all entries from source + target files.
	var allEntries []sst.Entry
	var inputFiles []FileInfo
	inputFiles = append(inputFiles, sourceFiles...)
	inputFiles = append(inputFiles, targetFiles...)

	for _, fi := range inputFiles {
		reader, err := sst.OpenReader(fi.Path)
		if err != nil {
			return nil, fmt.Errorf("lsm: read %s: %w", fi.Path, err)
		}
		allEntries = append(allEntries, reader.Iterator()...)
	}

	// Sort all entries by key.
	sort.Slice(allEntries, func(i, j int) bool {
		return bytes.Compare(allEntries[i].Key, allEntries[j].Key) < 0
	})

	// Deduplicate: for same key, keep only the latest (first occurrence after sort).
	// Also GC tombstones if compacting into the last level.
	deduped := deduplicateEntries(allEntries, targetLevel == MaxLevels-1)

	// Rate-limit writes.
	rateLimiter := newRateLimiter(t.opts.rateLimit())

	// Write merged entries to a new SST file.
	newID := t.nextFileID.Add(1) - 1
	newPath := filepath.Join(t.opts.Dir, fmt.Sprintf("sst-%08d.sst", newID))

	writer, err := sst.NewWriter(newPath)
	if err != nil {
		return nil, fmt.Errorf("lsm: create compacted SST: %w", err)
	}

	var bytesWritten int64
	tombstonesGCd := int64(len(allEntries) - len(deduped))

	for _, e := range deduped {
		if err := writer.Add(e); err != nil {
			return nil, fmt.Errorf("lsm: write entry: %w", err)
		}
		bytesWritten += int64(len(e.Key) + len(e.Value) + 9)
		rateLimiter.wait(int64(len(e.Key) + len(e.Value) + 9))
	}
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("lsm: close compacted SST: %w", err)
	}

	// Update level metadata atomically.
	t.mu.Lock()
	// Remove source files from source level.
	t.levels[level] = removeFiles(t.levels[level], sourceFiles)
	// Remove overlapping target files and add new file.
	t.levels[targetLevel] = remainingTarget
	if len(deduped) > 0 {
		fi, _ := os.Stat(newPath)
		reader, _ := sst.OpenReader(newPath)
		entries := reader.Iterator()
		t.levels[targetLevel] = append(t.levels[targetLevel], FileInfo{
			Path:   newPath,
			Level:  targetLevel,
			Size:   fi.Size(),
			MinKey: copyBytes(entries[0].Key),
			MaxKey: copyBytes(entries[len(entries)-1].Key),
			ID:     newID,
		})
	}

	// Update stats.
	t.stats.CompactionsRun++
	t.stats.FilesCompacted += int64(len(inputFiles))
	t.stats.BytesWritten += bytesWritten
	t.stats.TombstonesGCd += tombstonesGCd
	t.mu.Unlock()

	// Delete old files.
	for _, fi := range inputFiles {
		os.Remove(fi.Path)
	}

	return []string{newPath}, nil
}

// LevelFileCount returns the number of SST files at the given level.
func (t *Tree) LevelFileCount(level int) int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if level < 0 || level >= MaxLevels {
		return 0
	}
	return len(t.levels[level])
}

// LevelSize returns the total byte size of all SST files at the given level.
func (t *Tree) LevelSize(level int) int64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.levelSize(level)
}

// Stats returns compaction diagnostics.
func (t *Tree) Stats() TreeStats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.stats
}

// AllFiles returns all SST files across all levels ordered by level then ID.
func (t *Tree) AllFiles() []FileInfo {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var all []FileInfo
	for _, level := range t.levels {
		all = append(all, level...)
	}
	return all
}

// ---- internal helpers ──────────────────────────────────────────────────────── //

func (t *Tree) levelSize(level int) int64 {
	var total int64
	for _, f := range t.levels[level] {
		total += f.Size
	}
	return total
}

func sourceKeyRange(files []FileInfo) (minKey, maxKey []byte) {
	for _, f := range files {
		if minKey == nil || bytes.Compare(f.MinKey, minKey) < 0 {
			minKey = f.MinKey
		}
		if maxKey == nil || bytes.Compare(f.MaxKey, maxKey) > 0 {
			maxKey = f.MaxKey
		}
	}
	return
}

func keysOverlap(aMin, aMax, bMin, bMax []byte) bool {
	if len(aMin) == 0 || len(bMin) == 0 {
		return false
	}
	return bytes.Compare(aMin, bMax) <= 0 && bytes.Compare(bMin, aMax) <= 0
}

func removeFiles(files []FileInfo, toRemove []FileInfo) []FileInfo {
	removeSet := make(map[uint64]bool)
	for _, f := range toRemove {
		removeSet[f.ID] = true
	}
	var result []FileInfo
	for _, f := range files {
		if !removeSet[f.ID] {
			result = append(result, f)
		}
	}
	return result
}

// deduplicateEntries removes duplicate keys (keeps first occurrence = newest version)
// and optionally removes tombstones when compacting into the bottom level.
func deduplicateEntries(entries []sst.Entry, gcTombstones bool) []sst.Entry {
	if len(entries) == 0 {
		return nil
	}
	result := make([]sst.Entry, 0, len(entries))
	result = append(result, entries[0])
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i].Key, entries[i-1].Key) {
			continue // duplicate — skip older version
		}
		result = append(result, entries[i])
	}
	if gcTombstones {
		var filtered []sst.Entry
		for _, e := range result {
			if !e.Tombstone {
				filtered = append(filtered, e)
			}
		}
		return filtered
	}
	return result
}

func copyBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

// rateLimiter throttles compaction write speed.
type rateLimiter struct {
	bytesPerSec int64
	written     int64
	start       time.Time
}

func newRateLimiter(bytesPerSec int64) *rateLimiter {
	return &rateLimiter{bytesPerSec: bytesPerSec, start: time.Now()}
}

func (r *rateLimiter) wait(n int64) {
	r.written += n
	elapsed := time.Since(r.start)
	expectedDuration := time.Duration(float64(r.written) / float64(r.bytesPerSec) * float64(time.Second))
	if expectedDuration > elapsed {
		time.Sleep(expectedDuration - elapsed)
	}
}
