package sst

import (
	"fmt"
	"path/filepath"
	"testing"
)

func TestSST_WriteAndRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")

	// Write SST.
	w, err := NewWriter(path)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	entries := []Entry{
		{Key: []byte("alpha"), Value: []byte("1")},
		{Key: []byte("bravo"), Value: []byte("2")},
		{Key: []byte("charlie"), Value: []byte("3")},
		{Key: []byte("delta"), Value: []byte("4"), Tombstone: true},
		{Key: []byte("echo"), Value: []byte("5")},
	}

	for _, e := range entries {
		if err := w.Add(e); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Read SST.
	r, err := OpenReader(path)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}

	if r.Count() != len(entries) {
		t.Fatalf("Count: got %d, want %d", r.Count(), len(entries))
	}

	// Verify all entries.
	got := r.Iterator()
	for i, e := range entries {
		if string(got[i].Key) != string(e.Key) {
			t.Errorf("entry %d key: got %q, want %q", i, got[i].Key, e.Key)
		}
		if string(got[i].Value) != string(e.Value) {
			t.Errorf("entry %d value: got %q, want %q", i, got[i].Value, e.Value)
		}
		if got[i].Tombstone != e.Tombstone {
			t.Errorf("entry %d tombstone: got %v, want %v", i, got[i].Tombstone, e.Tombstone)
		}
	}
}

func TestSST_BinarySearchGet(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "search.sst")

	w, _ := NewWriter(path)
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key-%04d", i)
		val := fmt.Sprintf("val-%04d", i)
		w.Add(Entry{Key: []byte(key), Value: []byte(val)})
	}
	w.Close()

	r, _ := OpenReader(path)

	// Hit.
	e, ok := r.Get([]byte("key-0042"))
	if !ok {
		t.Fatal("key-0042 not found")
	}
	if string(e.Value) != "val-0042" {
		t.Errorf("value: got %q, want %q", e.Value, "val-0042")
	}

	// Miss.
	_, ok = r.Get([]byte("key-9999"))
	if ok {
		t.Fatal("key-9999 should not exist")
	}

	// First and last.
	e, ok = r.Get([]byte("key-0000"))
	if !ok || string(e.Value) != "val-0000" {
		t.Error("first key lookup failed")
	}
	e, ok = r.Get([]byte("key-0099"))
	if !ok || string(e.Value) != "val-0099" {
		t.Error("last key lookup failed")
	}
}

func TestSST_EmptyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.sst")

	w, _ := NewWriter(path)
	w.Close()

	r, err := OpenReader(path)
	if err != nil {
		t.Fatalf("OpenReader empty: %v", err)
	}
	if r.Count() != 0 {
		t.Errorf("empty SST count: got %d", r.Count())
	}
}

func TestSST_Tombstone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tomb.sst")

	w, _ := NewWriter(path)
	w.Add(Entry{Key: []byte("alive"), Value: []byte("yes")})
	w.Add(Entry{Key: []byte("dead"), Value: nil, Tombstone: true})
	w.Close()

	r, _ := OpenReader(path)
	e, ok := r.Get([]byte("dead"))
	if !ok {
		t.Fatal("tombstone entry not found")
	}
	if !e.Tombstone {
		t.Error("expected tombstone=true")
	}
}
