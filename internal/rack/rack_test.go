package rack_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/solidstate-db/solidstate/internal/rack"
)

// roundTrip encodes v using a Writer and decodes it back with a Reader.
// Returns the decoded Value and any error.
func roundTrip(t *testing.T, v rack.Value) rack.Value {
	t.Helper()
	var buf bytes.Buffer
	w := rack.NewWriter(&buf, 0)
	if err := w.WriteAndFlush(v); err != nil {
		t.Fatalf("Write(%v): %v", v, err)
	}
	r := rack.NewReader(&buf, 0)
	got, err := r.Read()
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return got
}

func TestRoundTrip_SimpleString(t *testing.T) {
	v := rack.SimpleString("OK")
	got := roundTrip(t, v)
	if got.Type != rack.TypeSimpleString {
		t.Fatalf("type: got %c, want %c", got.Type, rack.TypeSimpleString)
	}
	if string(got.Str) != "OK" {
		t.Fatalf("str: got %q, want %q", got.Str, "OK")
	}
}

func TestRoundTrip_Error(t *testing.T) {
	v := rack.ErrorValue("ERR something went wrong")
	got := roundTrip(t, v)
	if got.Type != rack.TypeError {
		t.Fatalf("type: got %c, want %c", got.Type, rack.TypeError)
	}
	if string(got.Str) != "ERR something went wrong" {
		t.Fatalf("str: got %q", got.Str)
	}
}

func TestRoundTrip_Integer(t *testing.T) {
	cases := []int64{0, 1, -1, math.MaxInt64, math.MinInt64, 42}
	for _, n := range cases {
		v := rack.IntegerValue(n)
		got := roundTrip(t, v)
		if got.Type != rack.TypeInteger {
			t.Fatalf("type: got %c, want %c", got.Type, rack.TypeInteger)
		}
		if got.Integer != n {
			t.Fatalf("integer: got %d, want %d", got.Integer, n)
		}
	}
}

func TestRoundTrip_BulkString(t *testing.T) {
	payload := []byte("hello world")
	v := rack.BulkString(payload)
	got := roundTrip(t, v)
	if got.Type != rack.TypeBulkString {
		t.Fatalf("type: got %c, want %c", got.Type, rack.TypeBulkString)
	}
	if !bytes.Equal(got.Str, payload) {
		t.Fatalf("str: got %q, want %q", got.Str, payload)
	}
}

func TestRoundTrip_NullBulkString(t *testing.T) {
	v := rack.NullBulkString()
	got := roundTrip(t, v)
	if !got.IsNullValue() {
		t.Fatalf("expected null bulk string, got type %c isNull=%v", got.Type, got.IsNull)
	}
}

func TestRoundTrip_Null(t *testing.T) {
	v := rack.NullValue()
	got := roundTrip(t, v)
	if got.Type != rack.TypeNull {
		t.Fatalf("type: got %c, want %c", got.Type, rack.TypeNull)
	}
}

func TestRoundTrip_Boolean(t *testing.T) {
	for _, b := range []bool{true, false} {
		v := rack.BooleanValue(b)
		got := roundTrip(t, v)
		if got.Type != rack.TypeBoolean {
			t.Fatalf("type: got %c, want %c", got.Type, rack.TypeBoolean)
		}
		if got.Bool != b {
			t.Fatalf("bool: got %v, want %v", got.Bool, b)
		}
	}
}

func TestRoundTrip_Double(t *testing.T) {
	cases := []float64{0.0, 1.1, -3.14, math.MaxFloat64, math.SmallestNonzeroFloat64}
	for _, f := range cases {
		v := rack.DoubleValue(f)
		got := roundTrip(t, v)
		if got.Type != rack.TypeDouble {
			t.Fatalf("type: got %c, want %c", got.Type, rack.TypeDouble)
		}
		if got.Float != f {
			t.Fatalf("float: got %v, want %v", got.Float, f)
		}
	}
}

func TestRoundTrip_Array(t *testing.T) {
	v := rack.ArrayValue(
		rack.BulkStringStr("SET"),
		rack.BulkStringStr("key"),
		rack.BulkStringStr("value"),
	)
	got := roundTrip(t, v)
	if got.Type != rack.TypeArray {
		t.Fatalf("type: got %c, want %c", got.Type, rack.TypeArray)
	}
	if len(got.Elems) != 3 {
		t.Fatalf("elems len: got %d, want 3", len(got.Elems))
	}
	if string(got.Elems[0].Str) != "SET" {
		t.Fatalf("cmd name: got %q, want SET", got.Elems[0].Str)
	}
}

func TestRoundTrip_Map(t *testing.T) {
	v := rack.MapValue(
		rack.BulkStringStr("key1"), rack.IntegerValue(100),
		rack.BulkStringStr("key2"), rack.BooleanValue(true),
	)
	got := roundTrip(t, v)
	if got.Type != rack.TypeMap {
		t.Fatalf("type: got %c, want %c", got.Type, rack.TypeMap)
	}
	if len(got.MapEntries) != 4 {
		t.Fatalf("map entries len: got %d, want 4", len(got.MapEntries))
	}
}

func TestRoundTrip_NestedArray(t *testing.T) {
	inner := rack.ArrayValue(rack.IntegerValue(1), rack.IntegerValue(2))
	outer := rack.ArrayValue(rack.SimpleString("outer"), inner)
	got := roundTrip(t, outer)
	if got.Type != rack.TypeArray || len(got.Elems) != 2 {
		t.Fatalf("outer array malformed: type=%c len=%d", got.Type, len(got.Elems))
	}
	nested := got.Elems[1]
	if nested.Type != rack.TypeArray || len(nested.Elems) != 2 {
		t.Fatalf("inner array malformed: type=%c len=%d", nested.Type, len(nested.Elems))
	}
}

func TestRoundTrip_EmptyBulkString(t *testing.T) {
	v := rack.BulkString([]byte{})
	got := roundTrip(t, v)
	if got.Type != rack.TypeBulkString {
		t.Fatalf("type: got %c, want %c", got.Type, rack.TypeBulkString)
	}
	if len(got.Str) != 0 {
		t.Fatalf("expected empty slice, got len %d", len(got.Str))
	}
}

func TestRoundTrip_Push(t *testing.T) {
	v := rack.PushValue(rack.SimpleString("message"), rack.BulkStringStr("hello"))
	got := roundTrip(t, v)
	if got.Type != rack.TypePush {
		t.Fatalf("type: got %c, want %c", got.Type, rack.TypePush)
	}
	if len(got.Elems) != 2 {
		t.Fatalf("push elems: got %d, want 2", len(got.Elems))
	}
}

func TestReader_InvalidTypeByte(t *testing.T) {
	var buf bytes.Buffer
	buf.WriteByte(0x00) // unrecognised type
	r := rack.NewReader(&buf, 0)
	_, err := r.Read()
	if err == nil {
		t.Fatal("expected error for invalid type byte, got nil")
	}
}

func TestReader_MissingCRLF(t *testing.T) {
	// Manually craft a SimpleString frame with missing CRLF.
	var buf bytes.Buffer
	buf.WriteByte(rack.TypeSimpleString)
	buf.Write([]byte{0, 0, 0, 2}) // len = 2
	buf.Write([]byte("OK"))       // payload, no CRLF after
	r := rack.NewReader(&buf, 0)
	_, err := r.Read()
	if err == nil {
		t.Fatal("expected error for missing CRLF, got nil")
	}
}

func TestMapValue_PanicOnOddArgs(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for odd number of map args")
		}
	}()
	rack.MapValue(rack.SimpleString("key")) // odd — should panic
}
