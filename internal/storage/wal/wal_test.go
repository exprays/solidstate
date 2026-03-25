package wal

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// ── Record Serialization Tests ─────────────────────────────────────────────── //

func TestMarshalUnmarshal_RoundTrip(t *testing.T) {
	tests := []struct {
		name string
		rec  Record
	}{
		{
			name: "state record",
			rec:  Record{Type: RecordTypeState, Payload: []byte("term=5,votedFor=node-2")},
		},
		{
			name: "entry record",
			rec:  Record{Type: RecordTypeEntry, Payload: []byte("SET mykey myvalue")},
		},
		{
			name: "empty payload",
			rec:  Record{Type: RecordTypeCheckpoint, Payload: []byte{}},
		},
		{
			name: "large payload",
			rec:  Record{Type: RecordTypeKVPut, Payload: make([]byte, 4096)},
		},
		{
			name: "snapshot metadata",
			rec:  Record{Type: RecordTypeSnapshot, Payload: []byte(`{"lastIndex":100,"lastTerm":3}`)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := MarshalRecord(tt.rec)

			// Verify CRC is valid.
			if !ValidateCRC(data) {
				t.Fatal("CRC validation failed on freshly marshalled record")
			}

			// Unmarshal back.
			got, err := UnmarshalRecord(data)
			if err != nil {
				t.Fatalf("UnmarshalRecord: %v", err)
			}
			if got.Type != tt.rec.Type {
				t.Errorf("type: got %v, want %v", got.Type, tt.rec.Type)
			}
			if len(got.Payload) != len(tt.rec.Payload) {
				t.Errorf("payload length: got %d, want %d", len(got.Payload), len(tt.rec.Payload))
			}
		})
	}
}

func TestValidateCRC_CorruptPayload(t *testing.T) {
	rec := Record{Type: RecordTypeEntry, Payload: []byte("hello world")}
	data := MarshalRecord(rec)

	// Corrupt payload byte.
	data[HeaderSize+2] ^= 0xFF

	if ValidateCRC(data) {
		t.Fatal("ValidateCRC should have failed for corrupted payload")
	}
}

func TestValidateCRC_CorruptCRC(t *testing.T) {
	rec := Record{Type: RecordTypeEntry, Payload: []byte("test data")}
	data := MarshalRecord(rec)

	// Corrupt the CRC field itself.
	data[0] ^= 0x42

	if ValidateCRC(data) {
		t.Fatal("ValidateCRC should have failed for corrupted CRC")
	}
}

func TestValidateCRC_TruncatedRecord(t *testing.T) {
	if ValidateCRC([]byte{0x01, 0x02}) {
		t.Fatal("ValidateCRC should fail on truncated data")
	}
}

func TestRecordSize(t *testing.T) {
	got := RecordSize(100)
	want := HeaderSize + 100
	if got != want {
		t.Errorf("RecordSize(100): got %d, want %d", got, want)
	}
}

func TestRecordType_String(t *testing.T) {
	if RecordTypeState.String() != "STATE" {
		t.Errorf("RecordTypeState.String(): got %q", RecordTypeState.String())
	}
	if RecordTypeEntry.String() != "ENTRY" {
		t.Errorf("RecordTypeEntry.String(): got %q", RecordTypeEntry.String())
	}
}

// ── Segment Tests ──────────────────────────────────────────────────────────── //

func TestSegment_AppendAndReadAll(t *testing.T) {
	dir := t.TempDir()
	seg, err := createSegment(dir, 0)
	if err != nil {
		t.Fatalf("createSegment: %v", err)
	}
	defer seg.Close()

	// Write several records.
	records := []Record{
		{Type: RecordTypeState, Payload: []byte("state-1")},
		{Type: RecordTypeEntry, Payload: []byte("entry-1")},
		{Type: RecordTypeEntry, Payload: []byte("entry-2")},
		{Type: RecordTypeKVPut, Payload: []byte("put-key-value")},
	}

	for _, rec := range records {
		if _, err := seg.Append(rec); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := seg.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Read them all back.
	got, err := seg.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(got) != len(records) {
		t.Fatalf("ReadAll: got %d records, want %d", len(got), len(records))
	}

	for i := range records {
		if got[i].Type != records[i].Type {
			t.Errorf("record %d type: got %v, want %v", i, got[i].Type, records[i].Type)
		}
		if string(got[i].Payload) != string(records[i].Payload) {
			t.Errorf("record %d payload: got %q, want %q", i, got[i].Payload, records[i].Payload)
		}
	}
}

func TestSegment_ReadAll_CorruptRecord(t *testing.T) {
	dir := t.TempDir()
	seg, err := createSegment(dir, 0)
	if err != nil {
		t.Fatalf("createSegment: %v", err)
	}

	// Write two valid records.
	seg.Append(Record{Type: RecordTypeEntry, Payload: []byte("good-1")})
	seg.Append(Record{Type: RecordTypeEntry, Payload: []byte("good-2")})
	seg.Sync()
	seg.Close()

	// Corrupt the second record's payload.
	path := filepath.Join(dir, segmentFilename(0))
	data, _ := os.ReadFile(path)

	// Find offset of second record (after first).
	firstRecSize := HeaderSize + len("good-1")
	if firstRecSize+HeaderSize+2 < len(data) {
		data[firstRecSize+HeaderSize+2] ^= 0xFF // corrupt payload
	}
	os.WriteFile(path, data, 0644)

	// Re-open and read.
	seg2, err := openSegment(dir, 0)
	if err != nil {
		t.Fatalf("openSegment: %v", err)
	}
	defer seg2.Close()

	records, err := seg2.ReadAll()
	// Should get the first record but error on the second.
	if err == nil {
		t.Fatal("expected CRC error, got nil")
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 valid record before corruption, got %d", len(records))
	}
	if string(records[0].Payload) != "good-1" {
		t.Errorf("first record payload: got %q, want %q", records[0].Payload, "good-1")
	}
}

func TestSegment_Size(t *testing.T) {
	dir := t.TempDir()
	seg, err := createSegment(dir, 0)
	if err != nil {
		t.Fatalf("createSegment: %v", err)
	}
	defer seg.Close()

	if seg.Size() != 0 {
		t.Fatalf("empty segment Size: got %d, want 0", seg.Size())
	}

	seg.Append(Record{Type: RecordTypeEntry, Payload: []byte("hello")})
	expected := int64(HeaderSize + len("hello"))
	if seg.Size() != expected {
		t.Fatalf("after append Size: got %d, want %d", seg.Size(), expected)
	}
}

func TestSegmentFilename_Parse(t *testing.T) {
	name := segmentFilename(42)
	id, ok := parseSegmentID(name)
	if !ok {
		t.Fatalf("parseSegmentID(%q): not ok", name)
	}
	if id != 42 {
		t.Fatalf("parseSegmentID(%q): got %d, want 42", name, id)
	}

	// Invalid names.
	if _, ok := parseSegmentID("random.txt"); ok {
		t.Fatal("should not parse non-segment file")
	}
}

// ── WAL Integration Tests ──────────────────────────────────────────────────── //

func TestWAL_OpenFresh(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	stats := w.Stats()
	if stats.SegmentCount != 1 {
		t.Errorf("SegmentCount: got %d, want 1", stats.SegmentCount)
	}
	if stats.RecordCount != 0 {
		t.Errorf("RecordCount: got %d, want 0", stats.RecordCount)
	}
}

func TestWAL_AppendAndRecover(t *testing.T) {
	dir := t.TempDir()

	// Write records.
	w, err := Open(Options{Dir: dir, SyncOnWrite: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	records := []Record{
		{Type: RecordTypeState, Payload: []byte("term=1")},
		{Type: RecordTypeEntry, Payload: []byte("SET key1 val1")},
		{Type: RecordTypeEntry, Payload: []byte("SET key2 val2")},
		{Type: RecordTypeEntry, Payload: []byte("DEL key1")},
	}
	for _, rec := range records {
		if err := w.Append(rec); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	w.Close()

	// Re-open and recover.
	w2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("re-Open: %v", err)
	}
	defer w2.Close()

	recovered, err := w2.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(recovered) != len(records) {
		t.Fatalf("Recover: got %d records, want %d", len(recovered), len(records))
	}
	for i := range records {
		if recovered[i].Type != records[i].Type {
			t.Errorf("record %d type: got %v, want %v", i, recovered[i].Type, records[i].Type)
		}
		if string(recovered[i].Payload) != string(records[i].Payload) {
			t.Errorf("record %d payload: got %q, want %q", i, recovered[i].Payload, records[i].Payload)
		}
	}
}

func TestWAL_BatchAppend(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	batch := []Record{
		{Type: RecordTypeEntry, Payload: []byte("batch-1")},
		{Type: RecordTypeEntry, Payload: []byte("batch-2")},
		{Type: RecordTypeEntry, Payload: []byte("batch-3")},
	}

	if err := w.AppendBatch(batch); err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}

	stats := w.Stats()
	if stats.RecordCount != 3 {
		t.Errorf("RecordCount: got %d, want 3", stats.RecordCount)
	}
}

func TestWAL_SegmentRotation(t *testing.T) {
	dir := t.TempDir()
	// Tiny segment size to force rotation.
	w, err := Open(Options{Dir: dir, SegmentSize: 100, SyncOnWrite: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	// Write records until we get multiple segments.
	for i := 0; i < 20; i++ {
		payload := make([]byte, 20)
		binary.BigEndian.PutUint64(payload, uint64(i))
		if err := w.Append(Record{Type: RecordTypeEntry, Payload: payload}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	stats := w.Stats()
	if stats.SegmentCount < 2 {
		t.Errorf("expected segment rotation: got %d segments", stats.SegmentCount)
	}

	// Recover all records across segments.
	records, err := w.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(records) != 20 {
		t.Errorf("recovered %d records, want 20", len(records))
	}
}

func TestWAL_TruncateBefore(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(Options{Dir: dir, SegmentSize: 100, SyncOnWrite: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	// Force several segments.
	for i := 0; i < 30; i++ {
		payload := make([]byte, 20)
		binary.BigEndian.PutUint64(payload, uint64(i))
		w.Append(Record{Type: RecordTypeEntry, Payload: payload})
	}

	statsBefore := w.Stats()
	if statsBefore.SegmentCount < 3 {
		t.Skipf("not enough segments (%d) for truncation test", statsBefore.SegmentCount)
	}

	// Truncate segments before the second-to-last.
	truncateID := w.active.id
	if err := w.TruncateBefore(truncateID); err != nil {
		t.Fatalf("TruncateBefore: %v", err)
	}

	statsAfter := w.Stats()
	if statsAfter.SegmentCount >= statsBefore.SegmentCount {
		t.Errorf("truncation did not reduce segment count: before=%d, after=%d",
			statsBefore.SegmentCount, statsAfter.SegmentCount)
	}

	// Verify truncated segment files are gone.
	ids, _ := listSegmentIDs(dir)
	for _, id := range ids {
		if id < truncateID && id != w.active.id {
			t.Errorf("segment %d should have been removed", id)
		}
	}
}

func TestWAL_ClosedErrors(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	w.Close()

	if err := w.Append(Record{Type: RecordTypeEntry, Payload: []byte("x")}); err == nil {
		t.Fatal("expected error on append after close")
	}
	if err := w.Sync(); err == nil {
		t.Fatal("expected error on sync after close")
	}
}

func TestWAL_ConcurrentAppend(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(Options{Dir: dir, SyncOnWrite: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	const goroutines = 10
	const recordsPer = 50
	done := make(chan error, goroutines)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			for i := 0; i < recordsPer; i++ {
				payload := []byte(string(rune('A'+id)) + "-" + string(rune('0'+i%10)))
				err := w.Append(Record{Type: RecordTypeEntry, Payload: payload})
				if err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}(g)
	}

	for i := 0; i < goroutines; i++ {
		if err := <-done; err != nil {
			t.Errorf("goroutine error: %v", err)
		}
	}

	stats := w.Stats()
	expected := uint64(goroutines * recordsPer)
	if stats.RecordCount != expected {
		t.Errorf("RecordCount: got %d, want %d", stats.RecordCount, expected)
	}
}
