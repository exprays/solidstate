package wal

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	// DefaultSegmentSize is the maximum size of a single WAL segment file (64MB).
	DefaultSegmentSize = 64 * 1024 * 1024

	// segmentPrefix is the filename prefix for WAL segment files.
	segmentPrefix = "wal-"

	// segmentSuffix is the filename extension for WAL segment files.
	segmentSuffix = ".seg"
)

// Segment is a single WAL segment file — an append-only, sequential file of records.
type Segment struct {
	mu     sync.Mutex
	file   *os.File
	path   string
	id     uint64 // monotonic segment identifier
	offset int64  // current write offset within the segment
}

// segmentFilename returns the filename for a segment with the given ID.
func segmentFilename(id uint64) string {
	return fmt.Sprintf("%s%08d%s", segmentPrefix, id, segmentSuffix)
}

// parseSegmentID extracts the segment ID from a filename.
// Returns (0, false) if the filename doesn't match the expected pattern.
func parseSegmentID(name string) (uint64, bool) {
	if !strings.HasPrefix(name, segmentPrefix) || !strings.HasSuffix(name, segmentSuffix) {
		return 0, false
	}
	idStr := strings.TrimPrefix(name, segmentPrefix)
	idStr = strings.TrimSuffix(idStr, segmentSuffix)
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

// createSegment creates a new segment file in dir with the given ID.
func createSegment(dir string, id uint64) (*Segment, error) {
	path := filepath.Join(dir, segmentFilename(id))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("wal: create segment %s: %w", path, err)
	}

	return &Segment{
		file: f,
		path: path,
		id:   id,
	}, nil
}

// openSegment opens an existing segment file for reading and appending.
func openSegment(dir string, id uint64) (*Segment, error) {
	path := filepath.Join(dir, segmentFilename(id))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("wal: open segment %s: %w", path, err)
	}

	// Seek to end to get current offset.
	offset, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("wal: seek segment %s: %w", path, err)
	}

	return &Segment{
		file:   f,
		path:   path,
		id:     id,
		offset: offset,
	}, nil
}

// Append writes a record to the segment. Returns the byte offset where the record was written.
func (s *Segment) Append(rec Record) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	data := MarshalRecord(rec)
	writeOffset := s.offset

	n, err := s.file.Write(data)
	if err != nil {
		return 0, fmt.Errorf("wal: write to segment %d: %w", s.id, err)
	}
	s.offset += int64(n)
	return writeOffset, nil
}

// Sync forces the segment file contents to stable storage.
func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file.Sync()
}

// Size returns the current byte size of the segment.
func (s *Segment) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.offset
}

// Close closes the segment file.
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file.Close()
}

// ReadAll reads all valid records from the segment file.
// Invalid records (bad CRC) are skipped and the first error offset is returned.
// This is the core recovery path.
func (s *Segment) ReadAll() ([]Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Read from start.
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("wal: seek segment %d: %w", s.id, err)
	}

	var records []Record
	headerBuf := make([]byte, HeaderSize)

	for {
		// Read header.
		_, err := io.ReadFull(s.file, headerBuf)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break // end of segment (possibly partial write at the end)
		}
		if err != nil {
			return records, fmt.Errorf("wal: read header in segment %d: %w", s.id, err)
		}

		// Extract payload length.
		payloadLen := binary.BigEndian.Uint32(headerBuf[CRCSize : CRCSize+LengthSize])

		// Read payload.
		payload := make([]byte, payloadLen)
		if payloadLen > 0 {
			_, err := io.ReadFull(s.file, payload)
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break // partial record at end — treat as incomplete write
			}
			if err != nil {
				return records, fmt.Errorf("wal: read payload in segment %d: %w", s.id, err)
			}
		}

		// Reconstruct full record bytes for CRC validation.
		fullRecord := make([]byte, HeaderSize+int(payloadLen))
		copy(fullRecord, headerBuf)
		copy(fullRecord[HeaderSize:], payload)

		if !ValidateCRC(fullRecord) {
			// CRC mismatch — stop reading (following records may be corrupt too).
			return records, fmt.Errorf("wal: CRC mismatch in segment %d at record %d", s.id, len(records))
		}

		rec, err := UnmarshalRecord(fullRecord)
		if err != nil {
			return records, fmt.Errorf("wal: unmarshal record in segment %d: %w", s.id, err)
		}
		records = append(records, rec)
	}

	return records, nil
}

// listSegmentIDs returns the sorted segment IDs found in dir.
func listSegmentIDs(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if id, ok := parseSegmentID(e.Name()); ok {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}
