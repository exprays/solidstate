package rack

import (
	"bufio"
	"encoding/binary"
	"io"
	"math"
)

// Writer encodes RACK Values into the binary wire format.
// It wraps an io.Writer with a bufio.Writer for efficient batched writes.
// A Writer is NOT safe for concurrent use; callers must synchronise externally.
type Writer struct {
	bw *bufio.Writer
}

// NewWriter returns a Writer that buffers output to w.
// bufSize controls the internal buffer; pass 0 to use the default (4096 bytes).
func NewWriter(w io.Writer, bufSize int) *Writer {
	if bufSize <= 0 {
		bufSize = 4096
	}
	return &Writer{bw: bufio.NewWriterSize(w, bufSize)}
}

// Write encodes v to the underlying writer. Returns the first error encountered.
func (w *Writer) Write(v Value) error {
	return w.writeValue(v)
}

// Flush flushes any buffered data to the underlying io.Writer.
func (w *Writer) Flush() error {
	return w.bw.Flush()
}

// WriteAndFlush is a convenience helper that writes v and immediately flushes.
func (w *Writer) WriteAndFlush(v Value) error {
	if err := w.writeValue(v); err != nil {
		return err
	}
	return w.bw.Flush()
}

// ---- internal encoding helpers ------------------------------------------- //

func (w *Writer) writeValue(v Value) error {
	switch v.Type {
	case TypeSimpleString:
		return w.writeSimpleString(v.Str)
	case TypeError:
		return w.writeError(v.Str)
	case TypeInteger:
		return w.writeInteger(v.Integer)
	case TypeBulkString:
		if v.IsNull {
			return w.writeNullBulkString()
		}
		return w.writeBulkString(v.Str)
	case TypeArray:
		return w.writeArray(v.Elems)
	case TypeNull:
		return w.writeNull()
	case TypeBoolean:
		return w.writeBoolean(v.Bool)
	case TypeDouble:
		return w.writeDouble(v.Float)
	case TypeMap:
		return w.writeMap(v.MapEntries)
	case TypePush:
		return w.writePush(v.Elems)
	default:
		return ErrInvalidType
	}
}

// SimpleString: + | 4B len | payload | CRLF
func (w *Writer) writeSimpleString(b []byte) error {
	if err := w.bw.WriteByte(TypeSimpleString); err != nil {
		return err
	}
	if err := w.writeUint32(uint32(len(b))); err != nil {
		return err
	}
	if _, err := w.bw.Write(b); err != nil {
		return err
	}
	_, err := w.bw.Write(CRLF)
	return err
}

// Error: - | 4B len | payload | CRLF
func (w *Writer) writeError(b []byte) error {
	if err := w.bw.WriteByte(TypeError); err != nil {
		return err
	}
	if err := w.writeUint32(uint32(len(b))); err != nil {
		return err
	}
	if _, err := w.bw.Write(b); err != nil {
		return err
	}
	_, err := w.bw.Write(CRLF)
	return err
}

// Integer: : | 8B int64 BE
func (w *Writer) writeInteger(n int64) error {
	if err := w.bw.WriteByte(TypeInteger); err != nil {
		return err
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(n))
	_, err := w.bw.Write(buf[:])
	return err
}

// BulkString: $ | 4B len | payload
func (w *Writer) writeBulkString(b []byte) error {
	if err := w.bw.WriteByte(TypeBulkString); err != nil {
		return err
	}
	if err := w.writeUint32(uint32(len(b))); err != nil {
		return err
	}
	_, err := w.bw.Write(b)
	return err
}

// Null BulkString: $ | 0xFFFFFFFF
func (w *Writer) writeNullBulkString() error {
	if err := w.bw.WriteByte(TypeBulkString); err != nil {
		return err
	}
	return w.writeUint32(NullBulkLength)
}

// Array: * | 4B count | elements...
func (w *Writer) writeArray(elems []Value) error {
	if err := w.bw.WriteByte(TypeArray); err != nil {
		return err
	}
	if err := w.writeUint32(uint32(len(elems))); err != nil {
		return err
	}
	for i := range elems {
		if err := w.writeValue(elems[i]); err != nil {
			return err
		}
	}
	return nil
}

// Null: _
func (w *Writer) writeNull() error {
	return w.bw.WriteByte(TypeNull)
}

// Boolean: # | 0x01 or 0x00
func (w *Writer) writeBoolean(b bool) error {
	if err := w.bw.WriteByte(TypeBoolean); err != nil {
		return err
	}
	v := byte(0x00)
	if b {
		v = 0x01
	}
	return w.bw.WriteByte(v)
}

// Double: % | 8B float64 IEEE 754 BE
func (w *Writer) writeDouble(f float64) error {
	if err := w.bw.WriteByte(TypeDouble); err != nil {
		return err
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], math.Float64bits(f))
	_, err := w.bw.Write(buf[:])
	return err
}

// Map: | | 4B pair-count | key0 val0 key1 val1 ...
func (w *Writer) writeMap(pairs []Value) error {
	if err := w.bw.WriteByte(TypeMap); err != nil {
		return err
	}
	pairCount := uint32(len(pairs) / 2)
	if err := w.writeUint32(pairCount); err != nil {
		return err
	}
	for i := range pairs {
		if err := w.writeValue(pairs[i]); err != nil {
			return err
		}
	}
	return nil
}

// Push: > | 4B count | elements...
func (w *Writer) writePush(elems []Value) error {
	if err := w.bw.WriteByte(TypePush); err != nil {
		return err
	}
	if err := w.writeUint32(uint32(len(elems))); err != nil {
		return err
	}
	for i := range elems {
		if err := w.writeValue(elems[i]); err != nil {
			return err
		}
	}
	return nil
}

// writeUint32 writes a 4-byte big-endian unsigned integer.
func (w *Writer) writeUint32(n uint32) error {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], n)
	_, err := w.bw.Write(buf[:])
	return err
}
