// Package sst implements Sorted String Table (SST) file I/O for SolidState.
//
// An SST file is the on-disk, immutable, sorted representation of key-value pairs.
// It is produced by flushing a memtable and by LSM-tree compaction.
//
// # File Format
//
//	┌─────────────────────────────────────────┐
//	│ Data Block 0: [ key0|val0, key1|val1..] │
//	│ Data Block 1: [ keyN|valN, ...]         │
//	│ ...                                     │
//	│ Index Block: [ blockKey → offset, ...]  │
//	│ Footer: [ indexOffset(8B) | count(8B)   │
//	│           | magic(4B) ]                 │
//	└─────────────────────────────────────────┘
//
// Each data entry is:
//
//	[ 4B keyLen | 4B valLen | 1B flags | key bytes | val bytes ]
//
// Flags byte:
//
//	bit 0: tombstone (1 = deleted)
package sst

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
)

// Magic bytes at the end of every SST file for format identification.
var sstMagic = [4]byte{'S', 'S', 'T', '1'}

// crcTable for SST block checksums.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

const (
	// entryHeaderSize is the fixed overhead per entry: keyLen(4) + valLen(4) + flags(1) = 9.
	entryHeaderSize = 9

	// footerSize is the fixed size of the SST footer: indexOffset(8) + entryCount(8) + magic(4) = 20.
	footerSize = 20

	// flagTombstone marks a deleted key.
	flagTombstone byte = 0x01
)

// Entry is a single key-value pair in an SST file.
type Entry struct {
	Key       []byte
	Value     []byte
	Tombstone bool
}

// Writer creates a new SST file by appending sorted entries.
type Writer struct {
	file       *os.File
	offset     int64
	count      uint64
	indexKeys  [][]byte  // first key of data blocks (for Phase 2, one big block)
	indexOffs  []int64
	firstKey   []byte
	written    bool
}

// NewWriter creates an SST writer that writes to the given file path.
func NewWriter(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("sst: create %s: %w", path, err)
	}
	return &Writer{file: f}, nil
}

// Add appends an entry to the SST file. Entries MUST be added in sorted key order.
func (w *Writer) Add(e Entry) error {
	if w.written {
		return fmt.Errorf("sst: writer already finalised")
	}

	// Track first key for index.
	if w.count == 0 {
		w.firstKey = copyBytes(e.Key)
		w.indexKeys = append(w.indexKeys, w.firstKey)
		w.indexOffs = append(w.indexOffs, w.offset)
	}

	// Write entry.
	flags := byte(0)
	if e.Tombstone {
		flags |= flagTombstone
	}

	header := make([]byte, entryHeaderSize)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(e.Key)))
	binary.BigEndian.PutUint32(header[4:8], uint32(len(e.Value)))
	header[8] = flags

	if _, err := w.file.Write(header); err != nil {
		return err
	}
	if _, err := w.file.Write(e.Key); err != nil {
		return err
	}
	if _, err := w.file.Write(e.Value); err != nil {
		return err
	}

	w.offset += int64(entryHeaderSize + len(e.Key) + len(e.Value))
	w.count++
	return nil
}

// Close finalises the SST file by writing the index block and footer, then closes it.
func (w *Writer) Close() error {
	if w.written {
		return w.file.Close()
	}
	w.written = true

	// Write index block.
	indexOffset := w.offset
	for i, key := range w.indexKeys {
		// Index entry: [4B keyLen | key bytes | 8B dataOffset]
		buf := make([]byte, 4+len(key)+8)
		binary.BigEndian.PutUint32(buf[0:4], uint32(len(key)))
		copy(buf[4:4+len(key)], key)
		binary.BigEndian.PutUint64(buf[4+len(key):], uint64(w.indexOffs[i]))
		if _, err := w.file.Write(buf); err != nil {
			return err
		}
		w.offset += int64(len(buf))
	}

	// Write footer.
	footer := make([]byte, footerSize)
	binary.BigEndian.PutUint64(footer[0:8], uint64(indexOffset))
	binary.BigEndian.PutUint64(footer[8:16], w.count)
	copy(footer[16:20], sstMagic[:])
	if _, err := w.file.Write(footer); err != nil {
		return err
	}

	if err := w.file.Sync(); err != nil {
		return err
	}
	return w.file.Close()
}

// Reader reads entries from an SST file.
type Reader struct {
	path    string
	entries []Entry // all entries loaded into memory (Phase 2 simplicity)
}

// OpenReader opens an SST file and loads all entries into memory.
func OpenReader(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("sst: open %s: %w", path, err)
	}
	defer f.Close()

	// Read footer.
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if fi.Size() < footerSize {
		return nil, fmt.Errorf("sst: file too small for footer")
	}

	footer := make([]byte, footerSize)
	if _, err := f.ReadAt(footer, fi.Size()-footerSize); err != nil {
		return nil, err
	}

	// Validate magic.
	if footer[16] != sstMagic[0] || footer[17] != sstMagic[1] ||
		footer[18] != sstMagic[2] || footer[19] != sstMagic[3] {
		return nil, fmt.Errorf("sst: invalid magic bytes")
	}

	indexOffset := binary.BigEndian.Uint64(footer[0:8])
	entryCount := binary.BigEndian.Uint64(footer[8:16])

	// Read all data entries (up to indexOffset).
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}

	r := &Reader{path: path}
	r.entries = make([]Entry, 0, entryCount)

	var pos int64
	headerBuf := make([]byte, entryHeaderSize)

	for pos < int64(indexOffset) {
		if _, err := io.ReadFull(f, headerBuf); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("sst: read entry header: %w", err)
		}

		keyLen := binary.BigEndian.Uint32(headerBuf[0:4])
		valLen := binary.BigEndian.Uint32(headerBuf[4:8])
		flags := headerBuf[8]

		key := make([]byte, keyLen)
		if _, err := io.ReadFull(f, key); err != nil {
			return nil, fmt.Errorf("sst: read key: %w", err)
		}

		val := make([]byte, valLen)
		if valLen > 0 {
			if _, err := io.ReadFull(f, val); err != nil {
				return nil, fmt.Errorf("sst: read value: %w", err)
			}
		}

		r.entries = append(r.entries, Entry{
			Key:       key,
			Value:     val,
			Tombstone: flags&flagTombstone != 0,
		})

		pos += int64(entryHeaderSize) + int64(keyLen) + int64(valLen)
	}

	return r, nil
}

// Get looks up key in the SST file using binary search.
// Returns (entry, true) if found, (Entry{}, false) if not.
func (r *Reader) Get(key []byte) (Entry, bool) {
	idx := sort.Search(len(r.entries), func(i int) bool {
		return bytesCompareGE(r.entries[i].Key, key)
	})
	if idx < len(r.entries) && bytesEqual(r.entries[idx].Key, key) {
		return r.entries[idx], true
	}
	return Entry{}, false
}

// Iterator returns all entries in the SST file (already sorted).
func (r *Reader) Iterator() []Entry {
	return r.entries
}

// Count returns the number of entries in the SST file.
func (r *Reader) Count() int {
	return len(r.entries)
}

// ---- helpers ──────────────────────────────────────────────────────────────── //

func copyBytes(b []byte) []byte {
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func bytesCompareGE(a, b []byte) bool {
	minLen := len(a)
	if len(b) < minLen {
		minLen = len(b)
	}
	for i := 0; i < minLen; i++ {
		if a[i] < b[i] {
			return false
		}
		if a[i] > b[i] {
			return true
		}
	}
	return len(a) >= len(b)
}
