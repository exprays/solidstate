package memtable

import (
	"fmt"
	"sync"
	"testing"
)

func TestMemTable_PutAndGet(t *testing.T) {
	m := New()

	if err := m.Put([]byte("key1"), []byte("val1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := m.Put([]byte("key2"), []byte("val2")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	e, ok := m.Get([]byte("key1"))
	if !ok {
		t.Fatal("key1 not found")
	}
	if string(e.Value) != "val1" {
		t.Errorf("key1 value: got %q, want %q", e.Value, "val1")
	}
	if e.Tombstone {
		t.Error("key1 should not be a tombstone")
	}

	e, ok = m.Get([]byte("key2"))
	if !ok {
		t.Fatal("key2 not found")
	}
	if string(e.Value) != "val2" {
		t.Errorf("key2 value: got %q, want %q", e.Value, "val2")
	}
}

func TestMemTable_GetMissing(t *testing.T) {
	m := New()
	_, ok := m.Get([]byte("nope"))
	if ok {
		t.Fatal("expected key to be absent")
	}
}

func TestMemTable_Overwrite(t *testing.T) {
	m := New()
	m.Put([]byte("key"), []byte("v1"))
	m.Put([]byte("key"), []byte("v2"))

	e, ok := m.Get([]byte("key"))
	if !ok {
		t.Fatal("key not found after overwrite")
	}
	if string(e.Value) != "v2" {
		t.Errorf("value after overwrite: got %q, want %q", e.Value, "v2")
	}
}

func TestMemTable_Delete(t *testing.T) {
	m := New()
	m.Put([]byte("key"), []byte("val"))
	m.Delete([]byte("key"))

	e, ok := m.Get([]byte("key"))
	if !ok {
		t.Fatal("tombstone should be found via Get")
	}
	if !e.Tombstone {
		t.Error("expected tombstone=true after Delete")
	}
}

func TestMemTable_Iterator_Sorted(t *testing.T) {
	m := New()
	keys := []string{"charlie", "alpha", "bravo", "delta"}
	for _, k := range keys {
		m.Put([]byte(k), []byte("v"))
	}

	entries := m.Iterator()
	if len(entries) != len(keys) {
		t.Fatalf("Iterator: got %d entries, want %d", len(entries), len(keys))
	}

	// Verify sorted order.
	expected := []string{"alpha", "bravo", "charlie", "delta"}
	for i, e := range entries {
		if string(e.Key) != expected[i] {
			t.Errorf("entry %d: got %q, want %q", i, e.Key, expected[i])
		}
	}
}

func TestMemTable_Size(t *testing.T) {
	m := New()
	if m.Size() != 0 {
		t.Fatalf("empty Size: got %d", m.Size())
	}

	m.Put([]byte("key"), []byte("value"))
	if m.Size() <= 0 {
		t.Fatal("Size should be > 0 after Put")
	}
}

func TestMemTable_Count(t *testing.T) {
	m := New()
	m.Put([]byte("a"), []byte("1"))
	m.Put([]byte("b"), []byte("2"))
	m.Put([]byte("c"), []byte("3"))

	if m.Count() != 3 {
		t.Errorf("Count: got %d, want 3", m.Count())
	}
}

func TestMemTable_Freeze(t *testing.T) {
	m := New()
	m.Put([]byte("key"), []byte("val"))
	m.Freeze()

	if !m.IsFrozen() {
		t.Fatal("expected IsFrozen=true")
	}
	if err := m.Put([]byte("key2"), []byte("val2")); err != ErrFrozen {
		t.Fatalf("expected ErrFrozen, got %v", err)
	}
	if err := m.Delete([]byte("key")); err != ErrFrozen {
		t.Fatalf("expected ErrFrozen on Delete, got %v", err)
	}

	// Reads should still work on frozen table.
	e, ok := m.Get([]byte("key"))
	if !ok {
		t.Fatal("Get on frozen table should work")
	}
	if string(e.Value) != "val" {
		t.Errorf("value on frozen: got %q", e.Value)
	}
}

func TestMemTable_ConcurrentAccess(t *testing.T) {
	m := New()
	const goroutines = 10
	const ops = 100
	var wg sync.WaitGroup

	// Concurrent writers.
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				key := fmt.Sprintf("g%d-k%d", id, i)
				m.Put([]byte(key), []byte("value"))
			}
		}(g)
	}
	wg.Wait()

	// Verify all keys are present.
	for g := 0; g < goroutines; g++ {
		for i := 0; i < ops; i++ {
			key := fmt.Sprintf("g%d-k%d", g, i)
			if _, ok := m.Get([]byte(key)); !ok {
				t.Errorf("missing key %s", key)
			}
		}
	}

	expected := int64(goroutines * ops)
	if m.Count() != expected {
		t.Errorf("Count: got %d, want %d", m.Count(), expected)
	}
}

func TestMemTable_LargeDataSet(t *testing.T) {
	m := New()
	const n = 10000

	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%06d", i)
		val := fmt.Sprintf("value-%06d", i)
		m.Put([]byte(key), []byte(val))
	}

	if m.Count() != n {
		t.Fatalf("Count: got %d, want %d", m.Count(), n)
	}

	// Spot-check a few keys.
	for _, i := range []int{0, 100, 500, 9999} {
		key := fmt.Sprintf("key-%06d", i)
		e, ok := m.Get([]byte(key))
		if !ok {
			t.Errorf("key %q not found", key)
			continue
		}
		expected := fmt.Sprintf("value-%06d", i)
		if string(e.Value) != expected {
			t.Errorf("key %q: got %q, want %q", key, e.Value, expected)
		}
	}

	// Verify iterator returns sorted.
	entries := m.Iterator()
	for i := 1; i < len(entries); i++ {
		if string(entries[i].Key) <= string(entries[i-1].Key) {
			t.Fatalf("iterator not sorted at index %d: %q <= %q",
				i, entries[i].Key, entries[i-1].Key)
		}
	}
}
