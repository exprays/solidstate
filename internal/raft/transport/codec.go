package transport

import (
	"encoding/binary"
	"fmt"

	"github.com/solidstate-db/solidstate/internal/raft"
)

// codec.go — lightweight binary framing for Raft messages over TCP.
//
// Frame format:
//   [4B magic | 1B msgType | 2B nodeIDLen | nodeID | 4B payloadLen | payload]
//
// The payload is the RACK-encoded RPC body (same encoding as raft/encoding.go).

const (
	frameMagic uint32 = 0x52414654 // "RAFT"
)

// EncodeMessage serialises a Raft message to wire bytes.
func EncodeMessage(msg raft.Message) ([]byte, error) {
	to := []byte(msg.To)
	payload, err := marshalMsgPayload(msg)
	if err != nil {
		return nil, err
	}

	frameSize := 4 + 1 + 2 + len(to) + 4 + len(payload)
	buf := make([]byte, frameSize)
	off := 0
	binary.BigEndian.PutUint32(buf[off:], frameMagic)
	off += 4
	buf[off] = byte(msg.Type)
	off++
	binary.BigEndian.PutUint16(buf[off:], uint16(len(to)))
	off += 2
	copy(buf[off:], to)
	off += len(to)
	binary.BigEndian.PutUint32(buf[off:], uint32(len(payload)))
	off += 4
	copy(buf[off:], payload)
	return buf, nil
}

// DecodeMessage deserialises a Raft message from wire bytes.
func DecodeMessage(buf []byte) (raft.Message, error) {
	const minSize = 4 + 1 + 2 + 4
	if len(buf) < minSize {
		return raft.Message{}, fmt.Errorf("transport: frame too short (%d bytes)", len(buf))
	}
	off := 0
	magic := binary.BigEndian.Uint32(buf[off:])
	off += 4
	if magic != frameMagic {
		return raft.Message{}, fmt.Errorf("transport: bad magic 0x%08x", magic)
	}
	msgType := raft.MessageType(buf[off])
	off++
	toLen := int(binary.BigEndian.Uint16(buf[off:]))
	off += 2
	if len(buf) < off+toLen+4 {
		return raft.Message{}, fmt.Errorf("transport: frame truncated at nodeID")
	}
	to := raft.NodeID(buf[off : off+toLen])
	off += toLen
	payloadLen := int(binary.BigEndian.Uint32(buf[off:]))
	off += 4
	if len(buf) < off+payloadLen {
		return raft.Message{}, fmt.Errorf("transport: frame truncated at payload")
	}
	payload := buf[off : off+payloadLen]

	msg, err := unmarshalMsgPayload(msgType, to, payload)
	if err != nil {
		return raft.Message{}, err
	}
	return msg, nil
}

func marshalMsgPayload(msg raft.Message) ([]byte, error) {
	switch msg.Type {
	case raft.MsgAppendEntries, raft.MsgHeartbeat:
		if msg.AppendEntries == nil {
			return nil, fmt.Errorf("transport: nil AppendEntries in %s", msg.Type)
		}
		return marshalAppendEntries(*msg.AppendEntries), nil
	case raft.MsgAppendEntriesResponse, raft.MsgHeartbeatResponse:
		if msg.AppendEntriesResponse == nil {
			return nil, fmt.Errorf("transport: nil AppendEntriesResponse")
		}
		return marshalAppendEntriesResponse(*msg.AppendEntriesResponse), nil
	case raft.MsgRequestVote:
		if msg.RequestVote == nil {
			return nil, fmt.Errorf("transport: nil RequestVote")
		}
		return marshalRequestVote(*msg.RequestVote), nil
	case raft.MsgRequestVoteResponse:
		if msg.RequestVoteResponse == nil {
			return nil, fmt.Errorf("transport: nil RequestVoteResponse")
		}
		return marshalRequestVoteResponse(*msg.RequestVoteResponse), nil
	case raft.MsgInstallSnapshot:
		if msg.InstallSnapshot == nil {
			return nil, fmt.Errorf("transport: nil InstallSnapshot")
		}
		return marshalInstallSnapshot(*msg.InstallSnapshot), nil
	case raft.MsgInstallSnapshotResponse:
		if msg.InstallSnapshotResponse == nil {
			return nil, fmt.Errorf("transport: nil InstallSnapshotResponse")
		}
		return marshalInstallSnapshotResponse(*msg.InstallSnapshotResponse), nil
	default:
		return nil, fmt.Errorf("transport: unhandled message type %s", msg.Type)
	}
}

func unmarshalMsgPayload(msgType raft.MessageType, to raft.NodeID, payload []byte) (raft.Message, error) {
	msg := raft.Message{To: to, Type: msgType}
	var err error
	switch msgType {
	case raft.MsgAppendEntries, raft.MsgHeartbeat:
		ae, e := unmarshalAppendEntries(payload)
		msg.AppendEntries = &ae
		err = e
	case raft.MsgAppendEntriesResponse, raft.MsgHeartbeatResponse:
		aer, e := unmarshalAppendEntriesResponse(payload)
		msg.AppendEntriesResponse = &aer
		err = e
	case raft.MsgRequestVote:
		rv, e := unmarshalRequestVote(payload)
		msg.RequestVote = &rv
		err = e
	case raft.MsgRequestVoteResponse:
		rvr, e := unmarshalRequestVoteResponse(payload)
		msg.RequestVoteResponse = &rvr
		err = e
	case raft.MsgInstallSnapshot:
		is, e := unmarshalInstallSnapshot(payload)
		msg.InstallSnapshot = &is
		err = e
	case raft.MsgInstallSnapshotResponse:
		isr, e := unmarshalInstallSnapshotResponse(payload)
		msg.InstallSnapshotResponse = &isr
		err = e
	default:
		return raft.Message{}, fmt.Errorf("transport: unknown message type %d", msgType)
	}
	return msg, err
}

// ─── per-message marshal helpers ──────────────────────────────────────────────

func marshalAppendEntries(r raft.AppendEntriesRequest) []byte {
	// [8B term | 8B prevIdx | 8B prevTerm | 8B commit | 2B leaderIDLen | leaderID |
	//  4B entryCount | entries...]
	lid := []byte(r.LeaderID)
	base := 8 + 8 + 8 + 8 + 2 + len(lid) + 4
	entryPayloads := make([][]byte, len(r.Entries))
	for i, e := range r.Entries {
		entryPayloads[i] = raft.MarshalEntry(e)
		base += 4 + len(entryPayloads[i])
	}
	buf := make([]byte, base)
	off := 0
	binary.BigEndian.PutUint64(buf[off:], uint64(r.Term))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.PrevLogIndex))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.PrevLogTerm))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.LeaderCommit))
	off += 8
	binary.BigEndian.PutUint16(buf[off:], uint16(len(lid)))
	off += 2
	copy(buf[off:], lid)
	off += len(lid)
	binary.BigEndian.PutUint32(buf[off:], uint32(len(r.Entries)))
	off += 4
	for _, ep := range entryPayloads {
		binary.BigEndian.PutUint32(buf[off:], uint32(len(ep)))
		off += 4
		copy(buf[off:], ep)
		off += len(ep)
	}
	return buf
}

func unmarshalAppendEntries(buf []byte) (raft.AppendEntriesRequest, error) {
	const min = 8 + 8 + 8 + 8 + 2 + 4
	if len(buf) < min {
		return raft.AppendEntriesRequest{}, fmt.Errorf("transport: AppendEntries too short")
	}
	off := 0
	term := raft.Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	prevIdx := raft.Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	prevTerm := raft.Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	commit := raft.Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	lidLen := int(binary.BigEndian.Uint16(buf[off:]))
	off += 2
	if len(buf) < off+lidLen+4 {
		return raft.AppendEntriesRequest{}, fmt.Errorf("transport: AppendEntries truncated")
	}
	lid := raft.NodeID(buf[off : off+lidLen])
	off += lidLen
	count := int(binary.BigEndian.Uint32(buf[off:]))
	off += 4
	entries := make([]raft.Entry, 0, count)
	for i := 0; i < count; i++ {
		if len(buf) < off+4 {
			return raft.AppendEntriesRequest{}, fmt.Errorf("transport: AppendEntries entry %d len truncated", i)
		}
		eLen := int(binary.BigEndian.Uint32(buf[off:]))
		off += 4
		if len(buf) < off+eLen {
			return raft.AppendEntriesRequest{}, fmt.Errorf("transport: AppendEntries entry %d truncated", i)
		}
		e, err := raft.UnmarshalEntry(buf[off : off+eLen])
		off += eLen
		if err != nil {
			return raft.AppendEntriesRequest{}, err
		}
		entries = append(entries, e)
	}
	return raft.AppendEntriesRequest{
		Term: term, PrevLogIndex: prevIdx, PrevLogTerm: prevTerm,
		LeaderCommit: commit, LeaderID: lid, Entries: entries,
	}, nil
}

func marshalAppendEntriesResponse(r raft.AppendEntriesResponse) []byte {
	fid := []byte(r.FollowerID)
	buf := make([]byte, 8+1+8+8+8+2+len(fid))
	off := 0
	binary.BigEndian.PutUint64(buf[off:], uint64(r.Term))
	off += 8
	if r.Success {
		buf[off] = 1
	}
	off++
	binary.BigEndian.PutUint64(buf[off:], uint64(r.MatchIndex))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.ConflictTerm))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.ConflictIndex))
	off += 8
	binary.BigEndian.PutUint16(buf[off:], uint16(len(fid)))
	off += 2
	copy(buf[off:], fid)
	return buf
}

func unmarshalAppendEntriesResponse(buf []byte) (raft.AppendEntriesResponse, error) {
	const min = 8 + 1 + 8 + 8 + 8 + 2
	if len(buf) < min {
		return raft.AppendEntriesResponse{}, fmt.Errorf("transport: AEResponse too short")
	}
	off := 0
	term := raft.Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	success := buf[off] == 1
	off++
	match := raft.Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	cTerm := raft.Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	cIdx := raft.Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	fidLen := int(binary.BigEndian.Uint16(buf[off:]))
	off += 2
	var fid raft.NodeID
	if len(buf) >= off+fidLen {
		fid = raft.NodeID(buf[off : off+fidLen])
	}
	return raft.AppendEntriesResponse{
		Term: term, Success: success, MatchIndex: match,
		ConflictTerm: cTerm, ConflictIndex: cIdx, FollowerID: fid,
	}, nil
}

func marshalRequestVote(r raft.RequestVoteRequest) []byte {
	cid := []byte(r.CandidateID)
	buf := make([]byte, 8+8+8+1+2+len(cid))
	off := 0
	binary.BigEndian.PutUint64(buf[off:], uint64(r.Term))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.LastLogIndex))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.LastLogTerm))
	off += 8
	if r.PreVote {
		buf[off] = 1
	}
	off++
	binary.BigEndian.PutUint16(buf[off:], uint16(len(cid)))
	off += 2
	copy(buf[off:], cid)
	return buf
}

func unmarshalRequestVote(buf []byte) (raft.RequestVoteRequest, error) {
	const min = 8 + 8 + 8 + 1 + 2
	if len(buf) < min {
		return raft.RequestVoteRequest{}, fmt.Errorf("transport: RequestVote too short")
	}
	off := 0
	term := raft.Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	lastIdx := raft.Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	lastTerm := raft.Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	preVote := buf[off] == 1
	off++
	cidLen := int(binary.BigEndian.Uint16(buf[off:]))
	off += 2
	var cid raft.NodeID
	if len(buf) >= off+cidLen {
		cid = raft.NodeID(buf[off : off+cidLen])
	}
	return raft.RequestVoteRequest{
		Term: term, LastLogIndex: lastIdx, LastLogTerm: lastTerm,
		PreVote: preVote, CandidateID: cid,
	}, nil
}

func marshalRequestVoteResponse(r raft.RequestVoteResponse) []byte {
	buf := make([]byte, 8+1+1)
	binary.BigEndian.PutUint64(buf[0:], uint64(r.Term))
	if r.VoteGranted {
		buf[8] = 1
	}
	if r.PreVote {
		buf[9] = 1
	}
	return buf
}

func unmarshalRequestVoteResponse(buf []byte) (raft.RequestVoteResponse, error) {
	if len(buf) < 10 {
		return raft.RequestVoteResponse{}, fmt.Errorf("transport: RVResponse too short")
	}
	return raft.RequestVoteResponse{
		Term:        raft.Term(binary.BigEndian.Uint64(buf[0:])),
		VoteGranted: buf[8] == 1,
		PreVote:     buf[9] == 1,
	}, nil
}

func marshalInstallSnapshot(r raft.InstallSnapshotRequest) []byte {
	lid := []byte(r.LeaderID)
	buf := make([]byte, 8+8+8+8+1+2+len(lid)+4+len(r.Data)+4+len(r.ConfigData))
	off := 0
	binary.BigEndian.PutUint64(buf[off:], uint64(r.Term))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.LastIncludedIndex))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], uint64(r.LastIncludedTerm))
	off += 8
	binary.BigEndian.PutUint64(buf[off:], r.Offset)
	off += 8
	if r.Done {
		buf[off] = 1
	}
	off++
	binary.BigEndian.PutUint16(buf[off:], uint16(len(lid)))
	off += 2
	copy(buf[off:], lid)
	off += len(lid)
	binary.BigEndian.PutUint32(buf[off:], uint32(len(r.Data)))
	off += 4
	copy(buf[off:], r.Data)
	off += len(r.Data)
	binary.BigEndian.PutUint32(buf[off:], uint32(len(r.ConfigData)))
	off += 4
	copy(buf[off:], r.ConfigData)
	return buf
}

func unmarshalInstallSnapshot(buf []byte) (raft.InstallSnapshotRequest, error) {
	const min = 8 + 8 + 8 + 8 + 1 + 2 + 4 + 4
	if len(buf) < min {
		return raft.InstallSnapshotRequest{}, fmt.Errorf("transport: InstallSnapshot too short")
	}
	off := 0
	term := raft.Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	lastIdx := raft.Index(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	lastTerm := raft.Term(binary.BigEndian.Uint64(buf[off:]))
	off += 8
	offset := binary.BigEndian.Uint64(buf[off:])
	off += 8
	done := buf[off] == 1
	off++
	lidLen := int(binary.BigEndian.Uint16(buf[off:]))
	off += 2
	if len(buf) < off+lidLen+4 {
		return raft.InstallSnapshotRequest{}, fmt.Errorf("transport: InstallSnapshot truncated")
	}
	lid := raft.NodeID(buf[off : off+lidLen])
	off += lidLen
	dataLen := int(binary.BigEndian.Uint32(buf[off:]))
	off += 4
	if len(buf) < off+dataLen+4 {
		return raft.InstallSnapshotRequest{}, fmt.Errorf("transport: InstallSnapshot data truncated")
	}
	data := make([]byte, dataLen)
	copy(data, buf[off:off+dataLen])
	off += dataLen
	cfgLen := int(binary.BigEndian.Uint32(buf[off:]))
	off += 4
	var cfgData []byte
	if cfgLen > 0 && len(buf) >= off+cfgLen {
		cfgData = make([]byte, cfgLen)
		copy(cfgData, buf[off:off+cfgLen])
	}
	return raft.InstallSnapshotRequest{
		Term: term, LastIncludedIndex: lastIdx, LastIncludedTerm: lastTerm,
		Offset: offset, Done: done, LeaderID: lid, Data: data, ConfigData: cfgData,
	}, nil
}

func marshalInstallSnapshotResponse(r raft.InstallSnapshotResponse) []byte {
	buf := make([]byte, 8+1+8)
	binary.BigEndian.PutUint64(buf[0:], uint64(r.Term))
	if r.Success {
		buf[8] = 1
	}
	binary.BigEndian.PutUint64(buf[9:], r.BytesStored)
	return buf
}

func unmarshalInstallSnapshotResponse(buf []byte) (raft.InstallSnapshotResponse, error) {
	if len(buf) < 17 {
		return raft.InstallSnapshotResponse{}, fmt.Errorf("transport: ISResponse too short")
	}
	return raft.InstallSnapshotResponse{
		Term:        raft.Term(binary.BigEndian.Uint64(buf[0:])),
		Success:     buf[8] == 1,
		BytesStored: binary.BigEndian.Uint64(buf[9:]),
	}, nil
}
