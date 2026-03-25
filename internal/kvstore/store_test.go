package kvstore_test

import (
	"testing"
	"time"

	"github.com/solidstate-db/solidstate/internal/kvstore"
)

func newStore(t *testing.T) *kvstore.Store {
	t.Helper()
	s := kvstore.New()
	t.Cleanup(s.Close)
	return s
}

func TestStore_SetAndGet(t *testing.T) {
	s := newStore(t)
	ok, err := s.Set("foo", []byte("bar"), kvstore.SetOptions{})
	if err != nil || !ok {
		t.Fatalf("Set: ok=%v err=%v", ok, err)
	}
	v, found := s.Get("foo")
	if !found {
		t.Fatal("Get: key not found after Set")
	}
	if string(v) != "bar" {
		t.Fatalf("Get: got %q, want %q", v, "bar")
	}
}

func TestStore_GetMissing(t *testing.T) {
	s := newStore(t)
	_, found := s.Get("nosuchkey")
	if found {
		t.Fatal("Get: expected not found for missing key")
	}
}

func TestStore_Delete(t *testing.T) {
	s := newStore(t)
	s.Set("k", []byte("v"), kvstore.SetOptions{})
	n := s.Delete("k")
	if n != 1 {
		t.Fatalf("Delete: got %d, want 1", n)
	}
	_, found := s.Get("k")
	if found {
		t.Fatal("key still present after Delete")
	}
}

func TestStore_DeleteMissing(t *testing.T) {
	s := newStore(t)
	n := s.Delete("ghost")
	if n != 0 {
		t.Fatalf("Delete missing: got %d, want 0", n)
	}
}

func TestStore_Exists(t *testing.T) {
	s := newStore(t)
	s.Set("a", []byte("1"), kvstore.SetOptions{})
	s.Set("b", []byte("2"), kvstore.SetOptions{})
	n := s.Exists("a", "b", "c")
	if n != 2 {
		t.Fatalf("Exists: got %d, want 2", n)
	}
}

func TestStore_SetNX(t *testing.T) {
	s := newStore(t)
	s.Set("nx", []byte("first"), kvstore.SetOptions{})
	ok, _ := s.Set("nx", []byte("second"), kvstore.SetOptions{NX: true})
	if ok {
		t.Fatal("NX: expected false when key exists")
	}
	v, _ := s.Get("nx")
	if string(v) != "first" {
		t.Fatalf("NX: value was overwritten to %q", v)
	}
}

func TestStore_SetXX(t *testing.T) {
	s := newStore(t)
	ok, _ := s.Set("xx", []byte("val"), kvstore.SetOptions{XX: true})
	if ok {
		t.Fatal("XX: expected false when key absent")
	}
	_, found := s.Get("xx")
	if found {
		t.Fatal("XX: key should not exist")
	}
}

func TestStore_TTL_Expiry(t *testing.T) {
	s := newStore(t)
	s.Set("exp", []byte("bye"), kvstore.SetOptions{TTL: 60 * time.Millisecond})
	time.Sleep(200 * time.Millisecond)
	_, found := s.Get("exp")
	if found {
		t.Fatal("key should have expired")
	}
}

func TestStore_TTL_NoExpiry(t *testing.T) {
	s := newStore(t)
	s.Set("perm", []byte("forever"), kvstore.SetOptions{})
	d := s.TTL("perm")
	if d != -1 {
		t.Fatalf("TTL: expected -1 (no expiry), got %v", d)
	}
}

func TestStore_TTL_Missing(t *testing.T) {
	s := newStore(t)
	d := s.TTL("missing")
	if d != -2 {
		t.Fatalf("TTL: expected -2 (missing), got %v", d)
	}
}

func TestStore_Expire(t *testing.T) {
	s := newStore(t)
	s.Set("e", []byte("v"), kvstore.SetOptions{})
	ok := s.Expire("e", 60*time.Millisecond)
	if !ok {
		t.Fatal("Expire: expected true for existing key")
	}
	time.Sleep(200 * time.Millisecond)
	_, found := s.Get("e")
	if found {
		t.Fatal("key should have expired after Expire() call")
	}
}

func TestStore_Persist(t *testing.T) {
	s := newStore(t)
	s.Set("p", []byte("v"), kvstore.SetOptions{TTL: 500 * time.Millisecond})
	ok := s.Persist("p")
	if !ok {
		t.Fatal("Persist: expected true")
	}
	if d := s.TTL("p"); d != -1 {
		t.Fatalf("Persist: expected TTL=-1, got %v", d)
	}
}

func TestStore_FlushAll(t *testing.T) {
	s := newStore(t)
	for i := 0; i < 10; i++ {
		s.Set(string(rune('a'+i)), []byte("v"), kvstore.SetOptions{})
	}
	s.FlushAll()
	if n := s.Len(); n != 0 {
		t.Fatalf("FlushAll: expected 0 keys, got %d", n)
	}
}

func TestStore_SetIsolation(t *testing.T) {
	// Ensure Get returns a copy; mutating the returned value does not affect the store.
	s := newStore(t)
	s.Set("iso", []byte("original"), kvstore.SetOptions{})
	v, _ := s.Get("iso")
	v[0] = 'X'
	v2, _ := s.Get("iso")
	if string(v2) != "original" {
		t.Fatalf("isolation: store value was mutated through returned slice")
	}
}
