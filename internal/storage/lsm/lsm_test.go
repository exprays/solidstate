package lsm

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/solidstate-db/solidstate/internal/storage/sst"
)

// writeTempSST creates an SST file with the given key-value pairs.
func writeTempSST(t *testing.T, dir string, name string, entries []sst.Entry) string {
	t.Helper()
	path := filepath.Join(dir, name)
	w, err := sst.NewWriter(path)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	for _, e := range entries {
		if err := w.Add(e); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return path
}

func TestLevelBudget(t *testing.T) {
	tests := []struct {
		level  int
		expect int64
	}{
		{0, 0},
		{1, 10 * 1024 * 1024},           // 10 MB
		{2, 100 * 1024 * 1024},          // 100 MB
		{3, 1000 * 1024 * 1024},         // 1000 MB (10 * 100 MB)
	}
	for _, tt := range tests {
		got := LevelBudget(tt.level)
		if got != tt.expect {
			t.Errorf("LevelBudget(%d): got %d, want %d", tt.level, got, tt.expect)
		}
	}
}

func TestTree_AddFile(t *testing.T) {
	dir := t.TempDir()
	tree := NewTree(Options{Dir: dir})

	path := writeTempSST(t, dir, "test.sst", []sst.Entry{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("z"), Value: []byte("26")},
	})

	if err := tree.AddFile(0, path); err != nil {
		t.Fatalf("AddFile: %v", err)
	}

	if tree.LevelFileCount(0) != 1 {
		t.Errorf("L0 file count: got %d, want 1", tree.LevelFileCount(0))
	}

	// Invalid level.
	if err := tree.AddFile(10, path); err == nil {
		t.Error("expected error for invalid level")
	}
}

func TestTree_NeedsCompaction_L0(t *testing.T) {
	dir := t.TempDir()
	tree := NewTree(Options{Dir: dir})

	// Not yet.
	if tree.NeedsCompaction() {
		t.Error("should not need compaction with 0 files")
	}

	// Add L0CompactionTrigger files.
	for i := 0; i < L0CompactionTrigger; i++ {
		path := writeTempSST(t, dir, fmt.Sprintf("l0-%d.sst", i), []sst.Entry{
			{Key: []byte(fmt.Sprintf("key-%d", i)), Value: []byte("v")},
		})
		tree.AddFile(0, path)
	}

	if !tree.NeedsCompaction() {
		t.Error("should need compaction with L0CompactionTrigger files")
	}
	if tree.CompactionLevel() != 0 {
		t.Errorf("CompactionLevel: got %d, want 0", tree.CompactionLevel())
	}
}

func TestTree_Compact_L0_to_L1(t *testing.T) {
	dir := t.TempDir()
	tree := NewTree(Options{Dir: dir})

	// Add 4 L0 files with overlapping keys.
	for i := 0; i < 4; i++ {
		path := writeTempSST(t, dir, fmt.Sprintf("l0-%d.sst", i), []sst.Entry{
			{Key: []byte(fmt.Sprintf("key-%04d", i*10)), Value: []byte(fmt.Sprintf("v%d", i))},
			{Key: []byte(fmt.Sprintf("key-%04d", i*10+5)), Value: []byte(fmt.Sprintf("v%d-b", i))},
		})
		tree.AddFile(0, path)
	}

	if tree.LevelFileCount(0) != 4 {
		t.Fatalf("L0 before compact: got %d", tree.LevelFileCount(0))
	}

	// Compact.
	newFiles, err := tree.Compact(0)
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if len(newFiles) != 1 {
		t.Fatalf("expected 1 new file, got %d", len(newFiles))
	}

	// L0 should be empty, L1 should have 1 file.
	if tree.LevelFileCount(0) != 0 {
		t.Errorf("L0 after compact: got %d, want 0", tree.LevelFileCount(0))
	}
	if tree.LevelFileCount(1) != 1 {
		t.Errorf("L1 after compact: got %d, want 1", tree.LevelFileCount(1))
	}

	// Verify merged file contains all 8 entries.
	reader, err := sst.OpenReader(newFiles[0])
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	if reader.Count() != 8 {
		t.Errorf("merged file entries: got %d, want 8", reader.Count())
	}

	stats := tree.Stats()
	if stats.CompactionsRun != 1 {
		t.Errorf("CompactionsRun: got %d", stats.CompactionsRun)
	}
}

func TestTree_Compact_Deduplication(t *testing.T) {
	dir := t.TempDir()
	tree := NewTree(Options{Dir: dir})

	// Two L0 files with the same key — simulates an overwrite.
	path1 := writeTempSST(t, dir, "old.sst", []sst.Entry{
		{Key: []byte("dup"), Value: []byte("old-value")},
		{Key: []byte("unique-1"), Value: []byte("v1")},
	})
	path2 := writeTempSST(t, dir, "new.sst", []sst.Entry{
		{Key: []byte("dup"), Value: []byte("new-value")},
		{Key: []byte("unique-2"), Value: []byte("v2")},
	})
	tree.AddFile(0, path1)
	tree.AddFile(0, path2)

	// Add dummy files to trigger compaction.
	path3 := writeTempSST(t, dir, "pad1.sst", []sst.Entry{
		{Key: []byte("z1"), Value: []byte("v")},
	})
	path4 := writeTempSST(t, dir, "pad2.sst", []sst.Entry{
		{Key: []byte("z2"), Value: []byte("v")},
	})
	tree.AddFile(0, path3)
	tree.AddFile(0, path4)

	newFiles, err := tree.Compact(0)
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}

	reader, _ := sst.OpenReader(newFiles[0])
	// Should have 5 unique keys: dup (deduped), unique-1, unique-2, z1, z2.
	if reader.Count() != 5 {
		t.Errorf("expected 5 entries after dedup, got %d", reader.Count())
	}
}

func TestTree_Compact_TombstoneGC(t *testing.T) {
	dir := t.TempDir()
	tree := NewTree(Options{Dir: dir})

	// Create files at level MaxLevels-2 so they compact into the last level.
	level := MaxLevels - 2
	path := writeTempSST(t, dir, "with-tombstone.sst", []sst.Entry{
		{Key: []byte("alive"), Value: []byte("yes")},
		{Key: []byte("dead"), Value: nil, Tombstone: true},
	})
	tree.AddFile(level, path)

	newFiles, err := tree.Compact(level)
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}

	reader, _ := sst.OpenReader(newFiles[0])
	// Tombstone should be GC'd at the bottom level.
	if reader.Count() != 1 {
		t.Errorf("expected 1 entry after tombstone GC, got %d", reader.Count())
	}
	e, ok := reader.Get([]byte("alive"))
	if !ok {
		t.Fatal("alive key should exist")
	}
	if string(e.Value) != "yes" {
		t.Errorf("alive value: got %q", e.Value)
	}
}

func TestTree_ConcurrentCompactionGuard(t *testing.T) {
	dir := t.TempDir()
	tree := NewTree(Options{Dir: dir})

	// Force compacting flag.
	tree.compacting.Store(true)
	_, err := tree.Compact(0)
	if err == nil {
		t.Fatal("expected error when compaction already in progress")
	}
}

func TestTree_AllFiles(t *testing.T) {
	dir := t.TempDir()
	tree := NewTree(Options{Dir: dir})

	for i := 0; i < 3; i++ {
		path := writeTempSST(t, dir, fmt.Sprintf("f%d.sst", i), []sst.Entry{
			{Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte("v")},
		})
		tree.AddFile(i%2, path)
	}

	all := tree.AllFiles()
	if len(all) != 3 {
		t.Errorf("AllFiles: got %d, want 3", len(all))
	}
}
