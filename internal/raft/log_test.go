package raft

import (
	"testing"
)

func TestRaftLogAppendAndLookup(t *testing.T) {
	l := newRaftLog()
	entries := []Entry{
		{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("a")},
		{Term: 1, Index: 2, Type: EntryNormal, Data: []byte("b")},
		{Term: 2, Index: 3, Type: EntryNormal, Data: []byte("c")},
	}
	if err := l.append(entries); err != nil {
		t.Fatalf("append: %v", err)
	}
	if l.lastIndex() != 3 {
		t.Fatalf("lastIndex: got %d, want 3", l.lastIndex())
	}
	if l.lastTerm() != 2 {
		t.Fatalf("lastTerm: got %d, want 2", l.lastTerm())
	}
	e, err := l.entry(2)
	if err != nil {
		t.Fatalf("entry(2): %v", err)
	}
	if string(e.Data) != "b" {
		t.Fatalf("entry(2).Data: got %q, want %q", e.Data, "b")
	}
}

func TestRaftLogConflictTruncation(t *testing.T) {
	l := newRaftLog()
	_ = l.append([]Entry{
		{Term: 1, Index: 1},
		{Term: 1, Index: 2},
		{Term: 1, Index: 3},
	})
	// Leader sends conflicting entries starting at index 2.
	_, ok := l.maybeAppend(1, 1, 3, []Entry{
		{Term: 2, Index: 2},
		{Term: 2, Index: 3},
		{Term: 2, Index: 4},
	})
	if !ok {
		t.Fatal("maybeAppend returned false")
	}
	if l.lastIndex() != 4 {
		t.Fatalf("lastIndex after conflict: got %d, want 4", l.lastIndex())
	}
	got, _ := l.term(2)
	if got != 2 {
		t.Fatalf("entry 2 term after conflict: got %d, want 2", got)
	}
}

func TestRaftLogCompaction(t *testing.T) {
	l := newRaftLog()
	entries := make([]Entry, 10)
	for i := range entries {
		entries[i] = Entry{Term: 1, Index: Index(i + 1)}
	}
	_ = l.append(entries)
	if err := l.compactTo(5, 1); err != nil {
		t.Fatalf("compactTo: %v", err)
	}
	if l.lastIndex() != 10 {
		t.Fatalf("lastIndex after compact: got %d, want 10", l.lastIndex())
	}
	// Entries <= 5 should be compacted.
	if _, err := l.entry(3); err == nil {
		t.Fatal("expected error for compacted entry 3")
	}
	// Entries > 5 should be accessible.
	if _, err := l.entry(7); err != nil {
		t.Fatalf("entry(7) after compact: %v", err)
	}
}

func TestRaftLogMatchTerm(t *testing.T) {
	l := newRaftLog()
	_ = l.append([]Entry{{Term: 1, Index: 1}, {Term: 2, Index: 2}})
	if !l.matchTerm(1, 1) {
		t.Error("matchTerm(1,1) should be true")
	}
	if l.matchTerm(1, 2) {
		t.Error("matchTerm(1,2) should be false")
	}
	if !l.matchTerm(0, 0) {
		t.Error("matchTerm(0,0) should be true (before-log)")
	}
}

func TestRaftLogSlice(t *testing.T) {
	l := newRaftLog()
	entries := []Entry{
		{Term: 1, Index: 1}, {Term: 1, Index: 2}, {Term: 2, Index: 3},
	}
	_ = l.append(entries)
	got, err := l.slice(1, 3)
	if err != nil {
		t.Fatalf("slice(1,3): %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("slice length: got %d, want 2", len(got))
	}
}
