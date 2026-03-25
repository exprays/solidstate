package mvcc

import (
	"bytes"
	"sort"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	tests := []struct {
		key string
		rev uint64
	}{
		{"hello", 1},
		{"hello", 100},
		{"hello", 0},
		{"hello", ^uint64(0)}, // max revision
		{"", 42},              // empty key
		{"a/b/c", 99},
	}

	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			encoded := EncodeKey([]byte(tt.key), tt.rev)
			gotKey, gotRev, err := DecodeKey(encoded)
			if err != nil {
				t.Fatalf("DecodeKey: %v", err)
			}
			if string(gotKey) != tt.key {
				t.Errorf("key: got %q, want %q", gotKey, tt.key)
			}
			if gotRev != tt.rev {
				t.Errorf("revision: got %d, want %d", gotRev, tt.rev)
			}
		})
	}
}

func TestEncodeKey_SortOrder(t *testing.T) {
	// Same user key, different revisions.
	// Higher revisions should sort FIRST (because of XOR flip).
	k1 := EncodeKey([]byte("mykey"), 1)
	k5 := EncodeKey([]byte("mykey"), 5)
	k10 := EncodeKey([]byte("mykey"), 10)

	if bytes.Compare(k10, k5) >= 0 {
		t.Error("rev 10 should sort before rev 5")
	}
	if bytes.Compare(k5, k1) >= 0 {
		t.Error("rev 5 should sort before rev 1")
	}

	// Different user keys should sort by user key first.
	ka := EncodeKey([]byte("aaa"), 1)
	kb := EncodeKey([]byte("bbb"), 1)
	if bytes.Compare(ka, kb) >= 0 {
		t.Error("'aaa' should sort before 'bbb'")
	}
}

func TestEncodeKey_FullSort(t *testing.T) {
	// Build a set of keys and verify they sort correctly.
	keys := []struct {
		user string
		rev  uint64
	}{
		{"b", 1},
		{"a", 3},
		{"a", 1},
		{"b", 5},
		{"a", 10},
		{"c", 1},
	}

	var encoded [][]byte
	for _, k := range keys {
		encoded = append(encoded, EncodeKey([]byte(k.user), k.rev))
	}

	sort.Slice(encoded, func(i, j int) bool {
		return bytes.Compare(encoded[i], encoded[j]) < 0
	})

	// Expected sort order: a@10, a@3, a@1, b@5, b@1, c@1
	expected := []struct {
		user string
		rev  uint64
	}{
		{"a", 10},
		{"a", 3},
		{"a", 1},
		{"b", 5},
		{"b", 1},
		{"c", 1},
	}

	for i, enc := range encoded {
		gotKey, gotRev, err := DecodeKey(enc)
		if err != nil {
			t.Fatalf("DecodeKey[%d]: %v", i, err)
		}
		if string(gotKey) != expected[i].user || gotRev != expected[i].rev {
			t.Errorf("position %d: got %s@%d, want %s@%d",
				i, gotKey, gotRev, expected[i].user, expected[i].rev)
		}
	}
}

func TestDecodeKey_Invalid(t *testing.T) {
	_, _, err := DecodeKey([]byte("short"))
	if err != ErrInvalidKey {
		t.Errorf("expected ErrInvalidKey for short data, got %v", err)
	}

	_, _, err = DecodeKey(nil)
	if err != ErrInvalidKey {
		t.Errorf("expected ErrInvalidKey for nil, got %v", err)
	}
}
