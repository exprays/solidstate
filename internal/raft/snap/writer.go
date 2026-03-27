package snap

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/klauspost/compress/zstd"
)

// snapMagic is the 4-byte file header for snapshot files.
var snapMagic = [4]byte{'S', 'N', 'A', 'P'}

const snapFormatVersion uint16 = 1

// Writer creates a zstd-compressed snapshot file.
//
// Usage:
//
//	w, err := NewWriter(dir, lastIdx, lastTerm)
//	w.WriteKV(key, value)  // for each KV pair
//	meta, err := w.Finish()
type Writer struct {
	path    string
	tmpPath string
	file    *os.File
	zw      *zstd.Encoder
	count   uint64
	rawSize uint64
}

// NewWriter opens a temporary snapshot file in dir.
func NewWriter(dir string, lastIdx, lastTerm uint64) (*Writer, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("snap: mkdir: %w", err)
	}
	tmpPath := filepath.Join(dir, fmt.Sprintf("%016x-%016x.snap.tmp", lastTerm, lastIdx))
	f, err := os.Create(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("snap: create tmp: %w", err)
	}
	// Write file header: magic(4) + version(2) + lastIdx(8) + lastTerm(8)
	hdr := make([]byte, 22)
	copy(hdr[:4], snapMagic[:])
	binary.BigEndian.PutUint16(hdr[4:], snapFormatVersion)
	binary.BigEndian.PutUint64(hdr[6:], lastIdx)
	binary.BigEndian.PutUint64(hdr[14:], lastTerm)
	if _, err := f.Write(hdr); err != nil {
		f.Close()
		return nil, fmt.Errorf("snap: write header: %w", err)
	}
	zw, err := zstd.NewWriter(f, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("snap: zstd writer: %w", err)
	}
	return &Writer{
		path:    filepath.Join(dir, fmt.Sprintf("%016x-%016x.snap", lastTerm, lastIdx)),
		tmpPath: tmpPath,
		file:    f,
		zw:      zw,
	}, nil
}

// WriteKV writes a single key-value pair into the snapshot.
// Format: [4B keyLen | key | 4B valLen | val]
func (w *Writer) WriteKV(key, val []byte) error {
	klen := len(key)
	vlen := len(val)
	w.rawSize += uint64(klen + vlen + 8)
	buf := make([]byte, 4+klen+4+vlen)
	binary.BigEndian.PutUint32(buf[0:], uint32(klen))
	copy(buf[4:], key)
	binary.BigEndian.PutUint32(buf[4+klen:], uint32(vlen))
	copy(buf[4+klen+4:], val)
	if _, err := w.zw.Write(buf); err != nil {
		return fmt.Errorf("snap: write kv: %w", err)
	}
	w.count++
	return nil
}

// Finish flushes, closes, and renames the file to its final path.
// Returns metadata about the completed snapshot.
func (w *Writer) Finish() (Meta, error) {
	if err := w.zw.Close(); err != nil {
		return Meta{}, fmt.Errorf("snap: zstd close: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return Meta{}, fmt.Errorf("snap: fsync: %w", err)
	}
	info, err := w.file.Stat()
	if err != nil {
		return Meta{}, fmt.Errorf("snap: stat: %w", err)
	}
	compressedSize := uint64(info.Size())
	if err := w.file.Close(); err != nil {
		return Meta{}, fmt.Errorf("snap: close: %w", err)
	}
	if err := os.Rename(w.tmpPath, w.path); err != nil {
		return Meta{}, fmt.Errorf("snap: rename: %w", err)
	}
	return Meta{
		Path:             w.path,
		CompressedSize:   compressedSize,
		UncompressedSize: w.rawSize,
	}, nil
}

// ReadChunks opens a finished snapshot file and calls fn for each
// ChunkSize-sized byte slice.  Used by the transport to stream the snapshot
// to a lagging follower.
func ReadChunks(path string, chunkSize int, fn func(offset uint64, data []byte, done bool) error) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("snap: open for chunks: %w", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("snap: stat for chunks: %w", err)
	}
	total := info.Size()
	buf := make([]byte, chunkSize)
	var offset uint64
	for {
		n, err := io.ReadFull(f, buf)
		if n > 0 {
			done := offset+uint64(n) >= uint64(total)
			if ferr := fn(offset, buf[:n], done); ferr != nil {
				return ferr
			}
			offset += uint64(n)
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return fmt.Errorf("snap: read chunk: %w", err)
		}
	}
	return nil
}
