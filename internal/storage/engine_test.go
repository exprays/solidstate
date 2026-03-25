package storage

import (
	"fmt"
	"testing"
)

func TestEngine_PutAndGet(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(EngineOptions{Dir: dir, WALSyncOnWrite: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()

	// Put some keys.
	if err := e.Put([]byte("name"), []byte("SolidState")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := e.Put([]byte("version"), []byte("2.0")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Get them back.
	val, ok := e.Get([]byte("name"))
	if !ok {
		t.Fatal("name not found")
	}
	if string(val) != "SolidState" {
		t.Errorf("name: got %q, want %q", val, "SolidState")
	}

	val, ok = e.Get([]byte("version"))
	if !ok {
		t.Fatal("version not found")
	}
	if string(val) != "2.0" {
		t.Errorf("version: got %q, want %q", val, "2.0")
	}

	// Missing key.
	_, ok = e.Get([]byte("nope"))
	if ok {
		t.Error("expected key to be absent")
	}
}

func TestEngine_Delete(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(EngineOptions{Dir: dir, WALSyncOnWrite: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()

	e.Put([]byte("key"), []byte("value"))
	e.Delete([]byte("key"))

	_, ok := e.Get([]byte("key"))
	if ok {
		t.Error("deleted key should not be found")
	}
}

func TestEngine_Overwrite(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(EngineOptions{Dir: dir, WALSyncOnWrite: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()

	e.Put([]byte("key"), []byte("v1"))
	e.Put([]byte("key"), []byte("v2"))

	val, ok := e.Get([]byte("key"))
	if !ok {
		t.Fatal("key not found")
	}
	if string(val) != "v2" {
		t.Errorf("value: got %q, want %q", val, "v2")
	}
}

func TestEngine_WALRecovery(t *testing.T) {
	dir := t.TempDir()

	// Write some data.
	e, err := Open(EngineOptions{Dir: dir, WALSyncOnWrite: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	e.Put([]byte("persist-1"), []byte("val-1"))
	e.Put([]byte("persist-2"), []byte("val-2"))
	e.Put([]byte("deleted"), []byte("gone"))
	e.Delete([]byte("deleted"))
	e.Close()

	// Re-open — data should be recovered from WAL.
	e2, err := Open(EngineOptions{Dir: dir, WALSyncOnWrite: true})
	if err != nil {
		t.Fatalf("re-Open: %v", err)
	}
	defer e2.Close()

	val, ok := e2.Get([]byte("persist-1"))
	if !ok || string(val) != "val-1" {
		t.Errorf("persist-1: got %q, ok=%v", val, ok)
	}
	val, ok = e2.Get([]byte("persist-2"))
	if !ok || string(val) != "val-2" {
		t.Errorf("persist-2: got %q, ok=%v", val, ok)
	}
	_, ok = e2.Get([]byte("deleted"))
	if ok {
		t.Error("deleted key should not survive recovery")
	}
}

func TestEngine_MemTableFlush(t *testing.T) {
	dir := t.TempDir()
	// Tiny memtable to force frequent flushes.
	e, err := Open(EngineOptions{Dir: dir, MemTableSize: 200, WALSyncOnWrite: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()

	// Write enough data to trigger multiple flushes.
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("key-%04d", i)
		val := fmt.Sprintf("value-%04d", i)
		if err := e.Put([]byte(key), []byte(val)); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}

	stats := e.Stats()
	if stats.SSTCount == 0 {
		t.Error("expected at least one SST file after flush")
	}

	// Verify all keys are readable (from memtable or SSTs).
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("key-%04d", i)
		val, ok := e.Get([]byte(key))
		if !ok {
			t.Errorf("key %s not found", key)
			continue
		}
		expected := fmt.Sprintf("value-%04d", i)
		if string(val) != expected {
			t.Errorf("key %s: got %q, want %q", key, val, expected)
		}
	}
}

func TestEngine_Stats(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(EngineOptions{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()

	e.Put([]byte("a"), []byte("1"))
	e.Put([]byte("b"), []byte("2"))

	stats := e.Stats()
	if stats.MemTableCount != 2 {
		t.Errorf("MemTableCount: got %d, want 2", stats.MemTableCount)
	}
	if stats.WALSegmentCount < 1 {
		t.Errorf("WALSegmentCount: got %d, want >= 1", stats.WALSegmentCount)
	}
}

func TestEngine_ClosedErrors(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(EngineOptions{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	e.Close()

	if err := e.Put([]byte("x"), []byte("y")); err == nil {
		t.Error("expected error on Put after Close")
	}
	if err := e.Delete([]byte("x")); err == nil {
		t.Error("expected error on Delete after Close")
	}
}
