// Package mvcc provides the MVCC key encoding for SolidState's storage engine.
//
// Every write creates a new version of the key tagged with a monotonic revision
// counter. The internal key format sorts by user-key ASC, then revision DESC,
// so a forward scan finds the newest version first.
//
// # Internal Key Encoding
//
//	[ user_key bytes | 0x00 separator | 8-byte big-endian ^revision ]
//
// The XOR flip (^revision) ensures that higher revisions sort first in byte order.
package mvcc

import (
	"encoding/binary"
	"errors"
)

// ErrInvalidKey is returned when an internal key cannot be decoded.
var ErrInvalidKey = errors.New("mvcc: invalid internal key encoding")

// separator byte between user key and revision.
const separator = 0x00

// EncodeKey encodes a user key + revision into the internal key format.
// The resulting key sorts by user-key ASC, then revision DESC.
func EncodeKey(userKey []byte, revision uint64) []byte {
	enc := make([]byte, len(userKey)+1+8)
	copy(enc, userKey)
	enc[len(userKey)] = separator
	// XOR flip: highest revision sorts first in big-endian byte order.
	binary.BigEndian.PutUint64(enc[len(userKey)+1:], ^revision)
	return enc
}

// DecodeKey splits an internal key into its user key and revision components.
func DecodeKey(internalKey []byte) (userKey []byte, revision uint64, err error) {
	if len(internalKey) < 10 { // minimum: 1 byte key + 1 separator + 8 revision
		return nil, 0, ErrInvalidKey
	}

	// Find the separator — scan from the end (separator is at len-9).
	sepIdx := len(internalKey) - 9
	if sepIdx < 0 || internalKey[sepIdx] != separator {
		return nil, 0, ErrInvalidKey
	}

	userKey = make([]byte, sepIdx)
	copy(userKey, internalKey[:sepIdx])

	// Decode revision with XOR flip.
	revision = ^binary.BigEndian.Uint64(internalKey[sepIdx+1:])
	return userKey, revision, nil
}

// CompareUserKey extracts and compares the user key portion of two internal keys.
// Returns -1, 0, or +1.
func CompareUserKey(a, b []byte) int {
	aKey, _, aErr := DecodeKey(a)
	bKey, _, bErr := DecodeKey(b)
	if aErr != nil || bErr != nil {
		// Fallback to raw byte comparison.
		return bytesCompare(a, b)
	}
	return bytesCompare(aKey, bKey)
}

func bytesCompare(a, b []byte) int {
	if len(a) < len(b) {
		return -1
	}
	if len(a) > len(b) {
		return 1
	}
	for i := range a {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}
