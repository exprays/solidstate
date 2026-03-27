package snap

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"

	"github.com/klauspost/compress/zstd"
)

// KVEntry is a single key-value pair decoded from a snapshot.
type KVEntry struct {
	Key   []byte
	Value []byte
}

// Reader decodes a zstd-compressed snapshot file produced by Writer.
type Reader struct {
	file *os.File
	zr   *zstd.Decoder
	// Header fields read on Open.
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
}

// OpenReader opens a snapshot file for reading and validates the header.
func OpenReader(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("snap: open: %w", err)
	}
	hdr := make([]byte, 22)
	if _, err := io.ReadFull(f, hdr); err != nil {
		f.Close()
		return nil, fmt.Errorf("snap: read header: %w", err)
	}
	if [4]byte(hdr[:4]) != snapMagic {
		f.Close()
		return nil, fmt.Errorf("snap: invalid magic")
	}
	ver := binary.BigEndian.Uint16(hdr[4:])
	if ver != snapFormatVersion {
		f.Close()
		return nil, fmt.Errorf("snap: unsupported version %d", ver)
	}
	lastIdx := binary.BigEndian.Uint64(hdr[6:])
	lastTerm := binary.BigEndian.Uint64(hdr[14:])

	zr, err := zstd.NewReader(f)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("snap: zstd reader: %w", err)
	}
	return &Reader{
		file:              f,
		zr:                zr,
		LastIncludedIndex: lastIdx,
		LastIncludedTerm:  lastTerm,
	}, nil
}

// Next reads and returns the next KV entry from the snapshot.
// Returns io.EOF when all entries have been consumed.
func (r *Reader) Next() (KVEntry, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r.zr, lenBuf[:]); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return KVEntry{}, io.EOF
		}
		return KVEntry{}, fmt.Errorf("snap: read key len: %w", err)
	}
	klen := binary.BigEndian.Uint32(lenBuf[:])
	key := make([]byte, klen)
	if _, err := io.ReadFull(r.zr, key); err != nil {
		return KVEntry{}, fmt.Errorf("snap: read key: %w", err)
	}
	if _, err := io.ReadFull(r.zr, lenBuf[:]); err != nil {
		return KVEntry{}, fmt.Errorf("snap: read val len: %w", err)
	}
	vlen := binary.BigEndian.Uint32(lenBuf[:])
	val := make([]byte, vlen)
	if _, err := io.ReadFull(r.zr, val); err != nil {
		return KVEntry{}, fmt.Errorf("snap: read val: %w", err)
	}
	return KVEntry{Key: key, Value: val}, nil
}

// Close releases all resources.
func (r *Reader) Close() error {
	r.zr.Close()
	return r.file.Close()
}
