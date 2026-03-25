package rack

import "fmt"

// ErrorCode is a machine-readable RACK error prefix, inspired by Redis error codes.
// Example: "ERR", "WRONGTYPE", "NOKEY", "NOTLEADER".
type ErrorCode string

const (
	// ErrCodeGeneral is a catch-all error code.
	ErrCodeGeneral ErrorCode = "ERR"

	// ErrCodeWrongType is returned when a command is issued against the wrong value type.
	ErrCodeWrongType ErrorCode = "WRONGTYPE"

	// ErrCodeNoKey is returned when an operation requires a key that does not exist.
	ErrCodeNoKey ErrorCode = "NOKEY"

	// ErrCodeNotLeader is returned when a write is sent to a non-leader node.
	ErrCodeNotLeader ErrorCode = "NOTLEADER"

	// ErrCodeSyntax is returned for malformed command arguments.
	ErrCodeSyntax ErrorCode = "SYNTAX"

	// ErrCodeOutOfRange is returned when a numeric argument is out of bounds.
	ErrCodeOutOfRange ErrorCode = "OUTOFRANGE"

	// ErrCodeExpired is returned when the key has expired.
	ErrCodeExpired ErrorCode = "EXPIRED"
)

// RACKError is a structured error that can be serialised as a RACK Error Value.
type RACKError struct {
	Code    ErrorCode
	Message string
}

// Error implements the error interface.
func (e *RACKError) Error() string {
	return fmt.Sprintf("%s %s", e.Code, e.Message)
}

// ToValue converts e into a RACK Error Value suitable for writing to the wire.
func (e *RACKError) ToValue() Value {
	return ErrorValue(e.Error())
}

// NewError constructs a RACKError with the given code and message.
func NewError(code ErrorCode, message string) *RACKError {
	return &RACKError{Code: code, Message: message}
}

// NewErrorf constructs a RACKError with a formatted message.
func NewErrorf(code ErrorCode, format string, args ...any) *RACKError {
	return &RACKError{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Standard pre-built error values for the most common cases.
var (
	ErrWrongType  = NewError(ErrCodeWrongType, "operation against a key holding the wrong kind of value")
	ErrNoKey      = NewError(ErrCodeNoKey, "no such key")
	ErrNotLeader  = NewError(ErrCodeNotLeader, "this node is not the cluster leader")
	ErrSyntax     = NewError(ErrCodeSyntax, "syntax error")
	ErrOutOfRange = NewError(ErrCodeOutOfRange, "value is not an integer or out of range")
)
