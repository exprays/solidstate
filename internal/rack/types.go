// Package rack implements the RACK (Reliable Async Communication Kit) wire protocol.
//
// RACK is SolidState's native binary serialization protocol, designed for low-latency,
// zero-copy framing over TCP. It replaces Redis RESP with a more expressive, typed format.
//
// # Wire Format
//
// Every RACK frame starts with a 1-byte type marker, followed by type-specific encoding:
//
//	+--------+-------------------+
//	| 1B     | variable          |
//	| Type   | Payload           |
//	+--------+-------------------+
//
// Type encodings:
//
//	SimpleString  (+)  1B type | 4B len (uint32 BE) | len bytes | CRLF
//	Error         (-)  1B type | 4B len (uint32 BE) | len bytes | CRLF
//	Integer       (:)  1B type | 8B int64 (BE signed)
//	BulkString    ($)  1B type | 4B len (uint32 BE) | len bytes  [null: len=0xFFFFFFFF]
//	Array         (*)  1B type | 4B count (uint32 BE) | count frames
//	Null          (_)  1B type  (no payload)
//	Boolean       (#)  1B type | 1B value (0x01=true, 0x00=false)
//	Double        (%%)  1B type | 8B float64 (IEEE 754 BE)
//	Map           (|)  1B type | 4B count | count key-value frame pairs
//	Push          (>)  1B type | 4B count | count frames  (server-push notifications)
package rack

import "errors"

// Type byte markers for the RACK wire protocol.
const (
	TypeSimpleString byte = '+'
	TypeError        byte = '-'
	TypeInteger      byte = ':'
	TypeBulkString   byte = '$'
	TypeArray        byte = '*'
	TypeNull         byte = '_'
	TypeBoolean      byte = '#'
	TypeDouble       byte = '%'
	TypeMap          byte = '|'
	TypePush         byte = '>'
)

// NullBulkLength is the sentinel length value indicating a null bulk string.
const NullBulkLength uint32 = 0xFFFFFFFF

// MaxBulkStringSize is the maximum allowed bulk string payload (512 MiB).
const MaxBulkStringSize = 512 * 1024 * 1024

// MaxArrayCount is the maximum number of elements in a single array or map.
const MaxArrayCount = 1 << 20 // 1 048 576

// CRLF is the two-byte line terminator used after SimpleString and Error payloads.
var CRLF = []byte{'\r', '\n'}

// Protocol-level sentinel errors. These are returned by the reader/writer and
// should NOT be sent directly to clients — use RACKError for that.
var (
	// ErrInvalidType is returned when the type byte is unrecognised.
	ErrInvalidType = errors.New("rack: invalid type byte")

	// ErrPayloadTooLarge is returned when bulk string or array exceeds limits.
	ErrPayloadTooLarge = errors.New("rack: payload exceeds maximum size")

	// ErrNegativeLength is returned when a length field decodes to a negative value.
	ErrNegativeLength = errors.New("rack: negative length field")

	// ErrUnexpectedEOF is returned when the connection closes mid-frame.
	ErrUnexpectedEOF = errors.New("rack: unexpected EOF reading frame")

	// ErrMissingCRLF is returned when a SimpleString or Error frame lacks CRLF.
	ErrMissingCRLF = errors.New("rack: missing CRLF terminator")

	// ErrNilValue is returned when a nil Value is passed where a value is required.
	ErrNilValue = errors.New("rack: nil value")

	// ErrInvalidBoolByte is returned when the boolean payload byte is neither 0 nor 1.
	ErrInvalidBoolByte = errors.New("rack: invalid boolean byte (expected 0x00 or 0x01)")
)

// Value is the in-memory representation of a decoded RACK frame.
// Only one field is set at a time, determined by the Type field.
type Value struct {
	// Type is one of the Type* constants above.
	Type byte

	// Str holds the payload for SimpleString, Error, and BulkString types.
	// For BulkString, nil Str with IsNull==true represents a null bulk string.
	Str []byte

	// Integer holds the payload for the Integer type.
	Integer int64

	// Float holds the payload for the Double type.
	Float float64

	// Bool holds the payload for the Boolean type.
	Bool bool

	// IsNull is set when Type==TypeBulkString and the value is null (length 0xFFFFFFFF).
	IsNull bool

	// Elems holds the child values for Array and Push types.
	Elems []Value

	// MapEntries holds the key-value pairs for Map types.
	// Keys and values alternate: [k0, v0, k1, v1, ...].
	MapEntries []Value
}

// Error implements [error].
func (v Value) Error() string {
	panic("unimplemented")
}

// SimpleString constructs a SimpleString Value.
func SimpleString(s string) Value {
	return Value{Type: TypeSimpleString, Str: []byte(s)}
}

// SimpleStringBytes constructs a SimpleString Value from a byte slice (zero-copy).
func SimpleStringBytes(b []byte) Value {
	return Value{Type: TypeSimpleString, Str: b}
}

// ErrorValue constructs an Error Value with the given message.
func ErrorValue(msg string) Value {
	return Value{Type: TypeError, Str: []byte(msg)}
}

// Errorf constructs an Error Value using fmt.Sprintf-style formatting.
func Errorf(format string, args ...any) Value {
	return Value{Type: TypeError, Str: []byte(sprintf(format, args...))}
}

// IntegerValue constructs an Integer Value.
func IntegerValue(n int64) Value {
	return Value{Type: TypeInteger, Integer: n}
}

// BulkString constructs a non-null BulkString Value.
func BulkString(b []byte) Value {
	return Value{Type: TypeBulkString, Str: b}
}

// BulkStringStr constructs a non-null BulkString Value from a string.
func BulkStringStr(s string) Value {
	return Value{Type: TypeBulkString, Str: []byte(s)}
}

// NullBulkString returns the null bulk string sentinel.
func NullBulkString() Value {
	return Value{Type: TypeBulkString, IsNull: true}
}

// NullValue returns a Null Value.
func NullValue() Value {
	return Value{Type: TypeNull}
}

// BooleanValue constructs a Boolean Value.
func BooleanValue(b bool) Value {
	return Value{Type: TypeBoolean, Bool: b}
}

// DoubleValue constructs a Double Value.
func DoubleValue(f float64) Value {
	return Value{Type: TypeDouble, Float: f}
}

// ArrayValue constructs an Array Value from the given elements.
func ArrayValue(elems ...Value) Value {
	return Value{Type: TypeArray, Elems: elems}
}

// PushValue constructs a Push Value from the given elements.
func PushValue(elems ...Value) Value {
	return Value{Type: TypePush, Elems: elems}
}

// MapValue constructs a Map Value from interleaved key-value pairs.
// Panics if len(pairs) is odd.
func MapValue(pairs ...Value) Value {
	if len(pairs)%2 != 0 {
		panic("rack.MapValue: odd number of key-value arguments")
	}
	return Value{Type: TypeMap, MapEntries: pairs}
}

// IsError returns true if v is an Error-type Value.
func (v Value) IsError() bool { return v.Type == TypeError }

// IsNull returns true if v is a null value (Null type or null BulkString).
func (v Value) IsNullValue() bool {
	return v.Type == TypeNull || (v.Type == TypeBulkString && v.IsNull)
}

// String returns the string representation of a SimpleString, Error, or BulkString value.
// Returns an empty string for other types.
func (v Value) String() string {
	switch v.Type {
	case TypeSimpleString, TypeError, TypeBulkString:
		return string(v.Str)
	}
	return ""
}
