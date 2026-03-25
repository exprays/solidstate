package rack

import (
	"bufio"
	"encoding/binary"
	"io"
	"math"
)

// Reader decodes RACK frames from a buffered stream.
// A Reader is NOT safe for concurrent use; callers must synchronise externally.
type Reader struct {
	br *bufio.Reader
}

// NewReader returns a Reader that reads from r.
// bufSize controls the internal buffer; pass 0 to use the default (4096 bytes).
func NewReader(r io.Reader, bufSize int) *Reader {
	if bufSize <= 0 {
		bufSize = 4096
	}
	return &Reader{br: bufio.NewReaderSize(r, bufSize)}
}

// Read decodes the next RACK Value from the stream.
// Returns ErrUnexpectedEOF if the connection closes before a complete frame arrives.
func (r *Reader) Read() (Value, error) {
	return r.readValue()
}

// ReadCommand is a convenience helper that reads one Value and asserts it is a
// non-empty Array whose first element is a BulkString command name.
// This is the expected shape for all client command frames.
func (r *Reader) ReadCommand() (Value, error) {
	v, err := r.readValue()
	if err != nil {
		return Value{}, err
	}
	if v.Type != TypeArray || len(v.Elems) == 0 {
		return Value{}, Errorf("rack: command must be a non-empty array, got type %c", v.Type)
	}
	if v.Elems[0].Type != TypeBulkString {
		return Value{}, Errorf("rack: command name must be a bulk string, got type %c", v.Elems[0].Type)
	}
	return v, nil
}

// ---- internal decoding helpers ------------------------------------------- //

func (r *Reader) readValue() (Value, error) {
	typeByte, err := r.br.ReadByte()
	if err != nil {
		if err == io.EOF {
			return Value{}, ErrUnexpectedEOF
		}
		return Value{}, err
	}

	switch typeByte {
	case TypeSimpleString:
		return r.readSimpleString()
	case TypeError:
		return r.readError()
	case TypeInteger:
		return r.readInteger()
	case TypeBulkString:
		return r.readBulkString()
	case TypeArray:
		return r.readArray()
	case TypeNull:
		return NullValue(), nil
	case TypeBoolean:
		return r.readBoolean()
	case TypeDouble:
		return r.readDouble()
	case TypeMap:
		return r.readMap()
	case TypePush:
		return r.readPush()
	default:
		return Value{}, ErrInvalidType
	}
}

// SimpleString: already consumed type byte | 4B len | payload | CRLF
func (r *Reader) readSimpleString() (Value, error) {
	length, err := r.readUint32()
	if err != nil {
		return Value{}, err
	}
	if length > MaxBulkStringSize {
		return Value{}, ErrPayloadTooLarge
	}
	buf := make([]byte, length)
	if err := r.readFull(buf); err != nil {
		return Value{}, err
	}
	if err := r.expectCRLF(); err != nil {
		return Value{}, err
	}
	return SimpleStringBytes(buf), nil
}

// Error: already consumed type byte | 4B len | payload | CRLF
func (r *Reader) readError() (Value, error) {
	length, err := r.readUint32()
	if err != nil {
		return Value{}, err
	}
	if length > MaxBulkStringSize {
		return Value{}, ErrPayloadTooLarge
	}
	buf := make([]byte, length)
	if err := r.readFull(buf); err != nil {
		return Value{}, err
	}
	if err := r.expectCRLF(); err != nil {
		return Value{}, err
	}
	return Value{Type: TypeError, Str: buf}, nil
}

// Integer: already consumed type byte | 8B int64 BE
func (r *Reader) readInteger() (Value, error) {
	var buf [8]byte
	if err := r.readFull(buf[:]); err != nil {
		return Value{}, err
	}
	n := int64(binary.BigEndian.Uint64(buf[:]))
	return IntegerValue(n), nil
}

// BulkString: already consumed type byte | 4B len | payload  (or 0xFFFFFFFF for null)
func (r *Reader) readBulkString() (Value, error) {
	length, err := r.readUint32()
	if err != nil {
		return Value{}, err
	}
	if length == NullBulkLength {
		return NullBulkString(), nil
	}
	if length > MaxBulkStringSize {
		return Value{}, ErrPayloadTooLarge
	}
	buf := make([]byte, length)
	if err := r.readFull(buf); err != nil {
		return Value{}, err
	}
	return BulkString(buf), nil
}

// Array: already consumed type byte | 4B count | elements...
func (r *Reader) readArray() (Value, error) {
	count, err := r.readUint32()
	if err != nil {
		return Value{}, err
	}
	if count > MaxArrayCount {
		return Value{}, ErrPayloadTooLarge
	}
	elems := make([]Value, count)
	for i := range elems {
		elems[i], err = r.readValue()
		if err != nil {
			return Value{}, err
		}
	}
	return Value{Type: TypeArray, Elems: elems}, nil
}

// Boolean: already consumed type byte | 0x01 or 0x00
func (r *Reader) readBoolean() (Value, error) {
	b, err := r.br.ReadByte()
	if err != nil {
		return Value{}, wrapEOF(err)
	}
	switch b {
	case 0x01:
		return BooleanValue(true), nil
	case 0x00:
		return BooleanValue(false), nil
	default:
		return Value{}, ErrInvalidBoolByte
	}
}

// Double: already consumed type byte | 8B float64 IEEE 754 BE
func (r *Reader) readDouble() (Value, error) {
	var buf [8]byte
	if err := r.readFull(buf[:]); err != nil {
		return Value{}, err
	}
	f := math.Float64frombits(binary.BigEndian.Uint64(buf[:]))
	return DoubleValue(f), nil
}

// Map: already consumed type byte | 4B pair-count | key0 val0 ...
func (r *Reader) readMap() (Value, error) {
	pairCount, err := r.readUint32()
	if err != nil {
		return Value{}, err
	}
	if pairCount > MaxArrayCount {
		return Value{}, ErrPayloadTooLarge
	}
	entries := make([]Value, pairCount*2)
	for i := range entries {
		entries[i], err = r.readValue()
		if err != nil {
			return Value{}, err
		}
	}
	return Value{Type: TypeMap, MapEntries: entries}, nil
}

// Push: already consumed type byte | 4B count | elements...
func (r *Reader) readPush() (Value, error) {
	count, err := r.readUint32()
	if err != nil {
		return Value{}, err
	}
	if count > MaxArrayCount {
		return Value{}, ErrPayloadTooLarge
	}
	elems := make([]Value, count)
	var readErr error
	for i := range elems {
		elems[i], readErr = r.readValue()
		if readErr != nil {
			return Value{}, readErr
		}
	}
	return Value{Type: TypePush, Elems: elems}, nil
}

// readUint32 reads exactly 4 bytes and decodes a big-endian uint32.
func (r *Reader) readUint32() (uint32, error) {
	var buf [4]byte
	if err := r.readFull(buf[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(buf[:]), nil
}

// readFull reads exactly len(buf) bytes, returning ErrUnexpectedEOF on short reads.
func (r *Reader) readFull(buf []byte) error {
	_, err := io.ReadFull(r.br, buf)
	if err == io.ErrUnexpectedEOF || err == io.EOF {
		return ErrUnexpectedEOF
	}
	return err
}

// expectCRLF reads and validates the two-byte CRLF terminator.
func (r *Reader) expectCRLF() error {
	b0, err := r.br.ReadByte()
	if err != nil {
		return wrapEOF(err)
	}
	b1, err := r.br.ReadByte()
	if err != nil {
		return wrapEOF(err)
	}
	if b0 != '\r' || b1 != '\n' {
		return ErrMissingCRLF
	}
	return nil
}

// wrapEOF normalises io.EOF into ErrUnexpectedEOF.
func wrapEOF(err error) error {
	if err == io.EOF {
		return ErrUnexpectedEOF
	}
	return err
}
