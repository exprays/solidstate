package raft

import (
	"encoding/binary"
	"fmt"
)

// ─────────────────────────────────────────────────────────────────────────────
// Persistent state encoding / decoding (stored in WAL records)
//
// All numeric fields are big-endian.
// Format versions are included so we can evolve the encoding.
// ─────────────────────────────────────────────────────────────────────────────

const (
	encVersion1 byte = 0x01

	// Fixed sizes for marshalled types.
	hardStateSize = 1 + 8 + 8 + 8 // version(1) + term(8) + votedForLen(8... wait, variable)
)

// ─────────────────────────────────────────────────────────────────────────────
// HardState
// ─────────────────────────────────────────────────────────────────────────────

// MarshalHardState serialises hs to a byte slice.
//
//	[1B version | 8B currentTerm | 8B commitIndex | 2B votedForLen | votedFor bytes]
func MarshalHardState(hs HardState) []byte {
	votedFor := []byte(hs.VotedFor)
	buf := make([]byte, 1+8+8+2+len(votedFor))
	off := 0
	buf[off] = encVersion1
	off++
	binary.BigEndian.PutUint64(buf[off:], uint64(hs.CurrentTerm))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(hs.CommitIndex))
	off += 8
	binary.BigEndian.PutUint16(buf[off:], uint16(len(votedFor)))
	off += 2
	copy(buf[off:], votedFor)
	return buf
}

// UnmarshalHardState deserialises a HardState from buf.
func UnmarshalHardState(buf []byte) (HardState, error) {
	if len(buf) < 1+8+8+2 {
		return HardState{}, fmt.Errorf("raft: hardstate too short (%d bytes)", len(buf))
	}
	off := 0
	if buf[off] != encVersion1 {
		return HardState{}, fmt.Errorf("raft: unknown hardstate version 0x%02x", buf[off])
	}
	off++
	term := Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	commit := Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	vfl := int(binary.BigEndian.Uint16(buf[off:]))
	off += 2
	if len(buf) < off+vfl {
		return HardState{}, fmt.Errorf("raft: hardstate truncated (need %d, have %d)", off+vfl, len(buf))
	}
	return HardState{
		CurrentTerm: term,
		CommitIndex: commit,
		VotedFor:    NodeID(buf[off : off+vfl]),
	}, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// Entry
// ─────────────────────────────────────────────────────────────────────────────

// MarshalEntry serialises a single Entry.
//
//	[1B version | 8B term | 8B index | 1B type | 4B dataLen | data bytes]
func MarshalEntry(e Entry) []byte {
	buf := make([]byte, 1+8+8+1+4+len(e.Data))
	off := 0
	buf[off] = encVersion1
	off++
	binary.BigEndian.PutUint64(buf[off:], uint64(e.Term))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(e.Index))
	off += 8
	buf[off] = byte(e.Type)
	off++
	binary.BigEndian.PutUint32(buf[off:], uint32(len(e.Data)))
	off += 4
	copy(buf[off:], e.Data)
	return buf
}

// UnmarshalEntry deserialises an Entry from buf.
func UnmarshalEntry(buf []byte) (Entry, error) {
	const min = 1 + 8 + 8 + 1 + 4
	if len(buf) < min {
		return Entry{}, fmt.Errorf("raft: entry too short (%d bytes)", len(buf))
	}
	off := 0
	if buf[off] != encVersion1 {
		return Entry{}, fmt.Errorf("raft: unknown entry version 0x%02x", buf[off])
	}
	off++
	term := Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	idx := Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	typ := EntryType(buf[off])
	off++
	dataLen := int(binary.BigEndian.Uint32(buf[off:]))
	off += 4
	if len(buf) < off+dataLen {
		return Entry{}, fmt.Errorf("raft: entry data truncated (need %d, have %d)", off+dataLen, len(buf))
	}
	data := make([]byte, dataLen)
	copy(data, buf[off:off+dataLen])
	return Entry{Term: term, Index: idx, Type: typ, Data: data}, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// ClusterConfig
// ─────────────────────────────────────────────────────────────────────────────

// MarshalConfig serialises a ClusterConfig.
//
//	[1B version | 8B configIndex | 2B voterCount | (ID+addr pairs) |
//	 2B oldVoterCount | (ID+addr pairs) | 2B learnerCount | (ID+addr pairs)]
func MarshalConfig(cfg ClusterConfig) []byte {
	enc := encodeNodeMap(cfg.Voters)
	encOld := encodeNodeMap(cfg.OldVoters)
	encLearners := encodeNodeMap(cfg.Learners)

	total := 1 + 8 + len(enc) + len(encOld) + len(encLearners)
	buf := make([]byte, total)
	off := 0
	buf[off] = encVersion1
	off++
	binary.BigEndian.PutUint64(buf[off:], uint64(cfg.Index))
	off += 8
	copy(buf[off:], enc)
	off += len(enc)
	copy(buf[off:], encOld)
	off += len(encOld)
	copy(buf[off:], encLearners)
	return buf
}

// UnmarshalConfig deserialises a ClusterConfig.
func UnmarshalConfig(buf []byte) (ClusterConfig, error) {
	if len(buf) < 1+8 {
		return ClusterConfig{}, fmt.Errorf("raft: config too short")
	}
	off := 0
	if buf[off] != encVersion1 {
		return ClusterConfig{}, fmt.Errorf("raft: unknown config version 0x%02x", buf[off])
	}
	off++
	idx := Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8

	voters, n, err := decodeNodeMap(buf[off:])
	if err != nil {
		return ClusterConfig{}, fmt.Errorf("raft: config voters: %w", err)
	}
	off += n
	oldVoters, n, err := decodeNodeMap(buf[off:])
	if err != nil {
		return ClusterConfig{}, fmt.Errorf("raft: config old-voters: %w", err)
	}
	off += n
	learners, _, err := decodeNodeMap(buf[off:])
	if err != nil {
		return ClusterConfig{}, fmt.Errorf("raft: config learners: %w", err)
	}

	return ClusterConfig{
		Index:     idx,
		Voters:    voters,
		OldVoters: oldVoters,
		Learners:  learners,
	}, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// SnapshotMeta
// ─────────────────────────────────────────────────────────────────────────────

// MarshalSnapshotMeta serialises SnapshotMeta.
func MarshalSnapshotMeta(s SnapshotMeta) []byte {
	pathBytes := []byte(s.Path)
	buf := make([]byte, 1+8+8+8+4+len(s.ConfigData)+2+len(pathBytes))
	off := 0
	buf[off] = encVersion1
	off++
	binary.BigEndian.PutUint64(buf[off:], uint64(s.LastIncludedIndex))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(s.LastIncludedTerm))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], s.Size)
	off += 8
	binary.BigEndian.PutUint32(buf[off:], uint32(len(s.ConfigData)))
	off += 4
	copy(buf[off:], s.ConfigData)
	off += len(s.ConfigData)
	binary.BigEndian.PutUint16(buf[off:], uint16(len(pathBytes)))
	off += 2
	copy(buf[off:], pathBytes)
	return buf
}

// UnmarshalSnapshotMeta deserialises SnapshotMeta.
func UnmarshalSnapshotMeta(buf []byte) (SnapshotMeta, error) {
	const min = 1 + 8 + 8 + 8 + 4
	if len(buf) < min {
		return SnapshotMeta{}, fmt.Errorf("raft: snapshot meta too short")
	}
	off := 0
	if buf[off] != encVersion1 {
		return SnapshotMeta{}, fmt.Errorf("raft: unknown snapshot version 0x%02x", buf[off])
	}
	off++
	lastIdx := Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	lastTerm := Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	size := binary.BigEndian.Uint64(buf[off:])
	off += 8
	cfgLen := int(binary.BigEndian.Uint32(buf[off:]))
	off += 4
	if len(buf) < off+cfgLen+2 {
		return SnapshotMeta{}, fmt.Errorf("raft: snapshot meta config truncated")
	}
	cfgData := make([]byte, cfgLen)
	copy(cfgData, buf[off:off+cfgLen])
	off += cfgLen
	pathLen := int(binary.BigEndian.Uint16(buf[off:]))
	off += 2
	if len(buf) < off+pathLen {
		return SnapshotMeta{}, fmt.Errorf("raft: snapshot meta path truncated")
	}
	path := string(buf[off : off+pathLen])
	return SnapshotMeta{
		LastIncludedIndex: lastIdx,
		LastIncludedTerm:  lastTerm,
		Size:              size,
		ConfigData:        cfgData,
		Path:              path,
	}, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// node-map helpers
// ─────────────────────────────────────────────────────────────────────────────

// encodeNodeMap encodes a NodeID->address map as:
//
//	[2B count | (2B idLen | id bytes | 2B addrLen | addr bytes) * count]
func encodeNodeMap(m map[NodeID]string) []byte {
	size := 2
	for id, addr := range m {
		size += 2 + len(id) + 2 + len(addr)
	}
	buf := make([]byte, size)
	off := 0
	binary.BigEndian.PutUint16(buf[off:], uint16(len(m)))
	off += 2
	for id, addr := range m {
		binary.BigEndian.PutUint16(buf[off:], uint16(len(id)))
		off += 2
		copy(buf[off:], []byte(id))
		off += len(id)
		binary.BigEndian.PutUint16(buf[off:], uint16(len(addr)))
		off += 2
		copy(buf[off:], []byte(addr))
		off += len(addr)
	}
	return buf
}

// decodeNodeMap decodes a node map from buf, returning the map and bytes consumed.
func decodeNodeMap(buf []byte) (map[NodeID]string, int, error) {
	if len(buf) < 2 {
		return nil, 0, fmt.Errorf("raft: node map too short")
	}
	count := int(binary.BigEndian.Uint16(buf[:2]))
	off := 2
	m := make(map[NodeID]string, count)
	for i := 0; i < count; i++ {
		if len(buf) < off+2 {
			return nil, 0, fmt.Errorf("raft: node map id len truncated")
		}
		idLen := int(binary.BigEndian.Uint16(buf[off:]))
		off += 2
		if len(buf) < off+idLen+2 {
			return nil, 0, fmt.Errorf("raft: node map id truncated")
		}
		id := NodeID(buf[off : off+idLen])
		off += idLen
		addrLen := int(binary.BigEndian.Uint16(buf[off:]))
		off += 2
		if len(buf) < off+addrLen {
			return nil, 0, fmt.Errorf("raft: node map addr truncated")
		}
		addr := string(buf[off : off+addrLen])
		off += addrLen
		m[id] = addr
	}
	if len(m) == 0 {
		return nil, off, nil
	}
	return m, off, nil
}
