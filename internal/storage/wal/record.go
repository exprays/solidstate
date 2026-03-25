// Package wal implements the Write-Ahead Log for SolidState's storage engine.
//
// The WAL is an append-only, segment-based log that provides durability for all
// state mutations. Every record is protected by a CRC32C checksum to detect
// corruption on recovery.
//
// # Record Format
//
//	┌──────────┬──────────┬──────────┬──────────────────────┐
//	│ 4B CRC32C│ 4B Length│ 1B Type  │ Length bytes payload  │
//	└──────────┴──────────┴──────────┴──────────────────────┘
//
// # Segment Files
//
// The WAL is split into fixed-size segment files (default 64MB). When a segment
// fills up, it is closed and a new segment is created. Old segments are retained
// until explicitly truncated after a snapshot.
package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// RecordType identifies the kind of WAL record.
type RecordType byte

const (
	// RecordTypeState stores persistent Raft hard state (currentTerm + votedFor).
	RecordTypeState RecordType = 0x01

	// RecordTypeEntry stores a replicated log entry (term + index + command).
	RecordTypeEntry RecordType = 0x02

	// RecordTypeSnapshot stores a snapshot metadata pointer.
	RecordTypeSnapshot RecordType = 0x03

	// RecordTypeConfig stores a cluster configuration change.
	RecordTypeConfig RecordType = 0x04

	// RecordTypeKVPut stores a KV put operation for the storage WAL.
	RecordTypeKVPut RecordType = 0x10

	// RecordTypeKVDelete stores a KV delete operation for the storage WAL.
	RecordTypeKVDelete RecordType = 0x11

	// RecordTypeCheckpoint is a marker record for consistency checkpoints.
	RecordTypeCheckpoint RecordType = 0xFF
)

// Record header sizes.
const (
	// HeaderSize is the total fixed overhead per record: CRC(4) + Length(4) + Type(1) = 9 bytes.
	HeaderSize = 9

	// CRCSize is the size of the CRC32C checksum field.
	CRCSize = 4

	// LengthSize is the size of the payload length field.
	LengthSize = 4

	// TypeSize is the size of the record type field.
	TypeSize = 1
)

// crcTable is the Castagnoli CRC32C table used for all WAL checksums.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Record is a single WAL record in memory.
type Record struct {
	Type    RecordType
	Payload []byte
}

// MarshalRecord serialises a Record into the WAL wire format:
//
//	[4B CRC32C | 4B payload length | 1B record type | payload bytes]
//
// The CRC covers the type byte + payload bytes (not the CRC or length fields themselves).
func MarshalRecord(rec Record) []byte {
	payloadLen := len(rec.Payload)
	buf := make([]byte, HeaderSize+payloadLen)

	// Write length (4 bytes, big-endian).
	binary.BigEndian.PutUint32(buf[CRCSize:CRCSize+LengthSize], uint32(payloadLen))

	// Write type byte.
	buf[CRCSize+LengthSize] = byte(rec.Type)

	// Write payload.
	copy(buf[HeaderSize:], rec.Payload)

	// Compute CRC32C over [type byte + payload].
	checksum := crc32.Checksum(buf[CRCSize+LengthSize:], crcTable)
	binary.BigEndian.PutUint32(buf[:CRCSize], checksum)

	return buf
}

// UnmarshalRecord deserialises a record from a byte slice that includes the full
// header. Returns the record and any error. Does NOT validate CRC — use ValidateCRC
// for that.
func UnmarshalRecord(data []byte) (Record, error) {
	if len(data) < HeaderSize {
		return Record{}, fmt.Errorf("wal: record too short (%d bytes, need %d)", len(data), HeaderSize)
	}

	payloadLen := binary.BigEndian.Uint32(data[CRCSize : CRCSize+LengthSize])
	if int(payloadLen) > len(data)-HeaderSize {
		return Record{}, fmt.Errorf("wal: payload length %d exceeds available data %d", payloadLen, len(data)-HeaderSize)
	}

	rec := Record{
		Type:    RecordType(data[CRCSize+LengthSize]),
		Payload: make([]byte, payloadLen),
	}
	copy(rec.Payload, data[HeaderSize:HeaderSize+int(payloadLen)])
	return rec, nil
}

// ValidateCRC checks whether the CRC32C stored in the record header matches the
// actual checksum of [type + payload]. Returns true if valid.
func ValidateCRC(data []byte) bool {
	if len(data) < HeaderSize {
		return false
	}

	storedCRC := binary.BigEndian.Uint32(data[:CRCSize])
	payloadLen := binary.BigEndian.Uint32(data[CRCSize : CRCSize+LengthSize])

	end := HeaderSize + int(payloadLen)
	if end > len(data) {
		return false
	}

	actualCRC := crc32.Checksum(data[CRCSize+LengthSize:end], crcTable)
	return storedCRC == actualCRC
}

// RecordSize returns the total on-disk size for a record with the given payload length.
func RecordSize(payloadLen int) int {
	return HeaderSize + payloadLen
}

// String returns a human-readable name for the record type.
func (t RecordType) String() string {
	switch t {
	case RecordTypeState:
		return "STATE"
	case RecordTypeEntry:
		return "ENTRY"
	case RecordTypeSnapshot:
		return "SNAPSHOT"
	case RecordTypeConfig:
		return "CONFIG"
	case RecordTypeKVPut:
		return "KV_PUT"
	case RecordTypeKVDelete:
		return "KV_DELETE"
	case RecordTypeCheckpoint:
		return "CHECKPOINT"
	default:
		return fmt.Sprintf("UNKNOWN(0x%02x)", byte(t))
	}
}
