package protocol

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

const WireHeaderSize = 16
const (
	MsgChecksumPresent uint32 = 1
	MsgMoreToCome      uint32 = 2
	MsgExhaustAllowed  uint32 = 1 << 16
)

var wireCRC = crc32.MakeTable(crc32.Castagnoli)

type WireHeader struct {
	MessageLength int32
	RequestID     int32
	ResponseTo    int32
	OpCode        OpCode
}

// WireDoc holds a single framed BSON document. Its elements are decoded by
// dispatch using the BSON codec. DecodeWire borrows the caller's input bytes.
type WireDoc []byte
type wireDoc = WireDoc
type WireSequence struct {
	Identifier string
	Documents  []WireDoc
}
type WireMsg struct {
	Flags     uint32
	Body      WireDoc
	Sequences []WireSequence
}
type WireQuery struct {
	Flags      uint32
	Collection string
	Skip       int32
	Return     int32
	Query      WireDoc
	Projection WireDoc
}
type WireReply struct {
	Flags        uint32
	CursorID     int64
	StartingFrom int32
	Documents    []WireDoc
}
type WireCompressed struct {
	OriginalOpcode   OpCode
	UncompressedSize int32
	CompressorID     byte
	Body             []byte
}
type WireMessage struct {
	Header     WireHeader
	Msg        *WireMsg
	Query      *WireQuery
	Reply      *WireReply
	Compressed *WireCompressed
}

func PeekOpcode(header [WireHeaderSize]byte) (OpCode, error) {
	opcode := OpCode(int32(binary.LittleEndian.Uint32(header[12:])))
	switch opcode {
	case OpMsg, OpQuery, OpReply, OpCompressed:
		return opcode, nil
	}
	return 0, core.Newf(core.KindUnsupported, "unsupported wire opcode %d", opcode)
}

func readWireHeader(raw []byte) (WireHeader, error) {
	if len(raw) < WireHeaderSize {
		return WireHeader{}, wireInvalid("truncated wire header")
	}
	le := binary.LittleEndian
	size := int32(le.Uint32(raw))
	if err := core.ValidateMessageSize(int(size)); err != nil {
		return WireHeader{}, err
	}
	opcode, err := PeekOpcode([WireHeaderSize]byte(raw[:WireHeaderSize]))
	if err != nil {
		return WireHeader{}, err
	}
	return WireHeader{size, int32(le.Uint32(raw[4:])), int32(le.Uint32(raw[8:])), opcode}, nil
}

func ReadWire(r io.Reader) (WireMessage, error) {
	var raw [WireHeaderSize]byte
	n, err := io.ReadFull(r, raw[:])
	if err != nil {
		if n == 0 && err == io.EOF {
			return WireMessage{}, io.EOF
		}
		return WireMessage{}, core.Wrap(core.KindCorrupt, err, "reading wire header")
	}
	h, err := readWireHeader(raw[:])
	if err != nil {
		return WireMessage{}, err
	}
	total := int(h.MessageLength)
	// Small/medium messages (the common case) get a single exact allocation.
	// Larger frames are grown in bounded pooled chunks so a bogus large length
	// followed by EOF never reserves the declared length up front.
	if total <= 64<<10 {
		frame := make([]byte, total)
		copy(frame, raw[:])
		if total > WireHeaderSize {
			if _, err = io.ReadFull(r, frame[WireHeaderSize:]); err != nil {
				return WireMessage{}, core.Wrap(core.KindCorrupt, err, "reading wire body")
			}
		}
		return DecodeWire(frame)
	}
	frame := make([]byte, WireHeaderSize, min(total, 64<<10))
	copy(frame, raw[:])
	bufp := wireReadChunkPool.Get().(*[32 << 10]byte)
	defer wireReadChunkPool.Put(bufp)
	for len(frame) < total {
		size := min(len(bufp), total-len(frame))
		if _, err = io.ReadFull(r, bufp[:size]); err != nil {
			return WireMessage{}, core.Wrap(core.KindCorrupt, err, "reading wire body")
		}
		frame = append(frame, bufp[:size]...)
	}
	return DecodeWire(frame)
}

var wireReadChunkPool = sync.Pool{New: func() any { return new([32 << 10]byte) }}

func wireInvalid(message string) error { return core.Newf(core.KindCorrupt, "%s", message) }

type wireReader struct{ b []byte }

func (r *wireReader) take(n int) ([]byte, error) {
	if n < 0 || n > len(r.b) {
		return nil, wireInvalid("truncated wire section")
	}
	b := r.b[:n:n]
	r.b = r.b[n:]
	return b, nil
}
func (r *wireReader) u32() (uint32, error) {
	b, e := r.take(4)
	if e != nil {
		return 0, e
	}
	return binary.LittleEndian.Uint32(b), nil
}
func (r *wireReader) cstring() (string, error) {
	n := bytes.IndexByte(r.b, 0)
	if n <= 0 || n > core.MaxFieldNameBytes {
		return "", wireInvalid("invalid wire cstring")
	}
	b, _ := r.take(n + 1)
	return string(b[:n]), nil
}
func (r *wireReader) doc() (WireDoc, error) {
	if len(r.b) < 4 {
		return nil, wireInvalid("truncated BSON length")
	}
	n := int(int32(binary.LittleEndian.Uint32(r.b)))
	if n < 5 || n > len(r.b) {
		return nil, wireInvalid("invalid BSON length")
	}
	if err := core.ValidateDocumentSize(n); err != nil {
		return nil, err
	}
	b, _ := r.take(n)
	if b[n-1] != 0 {
		return nil, wireInvalid("missing BSON terminator")
	}
	return b, nil
}

func DecodeWire(raw []byte) (WireMessage, error) {
	h, err := readWireHeader(raw)
	if err != nil {
		return WireMessage{}, err
	}
	if int(h.MessageLength) != len(raw) {
		return WireMessage{}, wireInvalid("wire message length mismatch")
	}
	r := wireReader{raw[WireHeaderSize:]}
	m := WireMessage{Header: h}
	switch h.OpCode {
	case OpMsg:
		flags, e := r.u32()
		if e != nil {
			return WireMessage{}, e
		}
		if e = validateMsgFlags(flags); e != nil {
			return WireMessage{}, e
		}
		if flags&MsgChecksumPresent != 0 {
			if len(r.b) < 4 {
				return WireMessage{}, wireInvalid("truncated OP_MSG checksum")
			}
			end := len(raw) - 4
			if binary.LittleEndian.Uint32(raw[end:]) != crc32.Checksum(raw[:end], wireCRC) {
				return WireMessage{}, wireInvalid("OP_MSG checksum mismatch")
			}
			r.b = r.b[:len(r.b)-4]
		}
		msg := &WireMsg{Flags: flags}
		seen := make(map[string]bool)
		totalDocs := 0
		for len(r.b) > 0 {
			kind, _ := r.take(1)
			switch kind[0] {
			case 0:
				if msg.Body != nil {
					return WireMessage{}, wireInvalid("duplicate OP_MSG body")
				}
				msg.Body, e = r.doc()
				if e != nil {
					return WireMessage{}, e
				}
			case 1:
				size, e := r.u32()
				if e != nil {
					return WireMessage{}, e
				}
				if size < 6 || uint64(size)-4 > uint64(len(r.b)) {
					return WireMessage{}, wireInvalid("invalid document sequence size")
				}
				data, _ := r.take(int(size) - 4)
				seqReader := wireReader{data}
				name, e := seqReader.cstring()
				if e != nil {
					return WireMessage{}, e
				}
				if seen[name] || len(seen) >= core.MaxWriteBatchSize {
					return WireMessage{}, wireInvalid("duplicate or excessive document sequences")
				}
				seen[name] = true
				seq := WireSequence{Identifier: name}
				for len(seqReader.b) > 0 {
					if totalDocs >= core.MaxWriteBatchSize {
						return WireMessage{}, wireInvalid("too many OP_MSG documents")
					}
					doc, e := seqReader.doc()
					if e != nil {
						return WireMessage{}, e
					}
					seq.Documents = append(seq.Documents, doc)
					totalDocs++
				}
				msg.Sequences = append(msg.Sequences, seq)
			default:
				return WireMessage{}, wireInvalid("unknown OP_MSG section")
			}
		}
		if msg.Body == nil {
			return WireMessage{}, wireInvalid("missing OP_MSG body")
		}
		m.Msg = msg
	case OpQuery:
		flags, e := r.u32()
		if e != nil {
			return WireMessage{}, e
		}
		name, e := r.cstring()
		if e != nil {
			return WireMessage{}, e
		}
		skip, e := r.u32()
		if e != nil {
			return WireMessage{}, e
		}
		count, e := r.u32()
		if e != nil {
			return WireMessage{}, e
		}
		q := &WireQuery{Flags: flags, Collection: name, Skip: int32(skip), Return: int32(count)}
		q.Query, e = r.doc()
		if e != nil {
			return WireMessage{}, e
		}
		if len(r.b) > 0 {
			q.Projection, e = r.doc()
			if e != nil {
				return WireMessage{}, e
			}
		}
		m.Query = q
	case OpReply:
		b, e := r.take(20)
		if e != nil {
			return WireMessage{}, e
		}
		le := binary.LittleEndian
		count := le.Uint32(b[16:])
		if count > core.MaxWriteBatchSize || uint64(count)*5 > uint64(len(r.b)) {
			return WireMessage{}, wireInvalid("invalid OP_REPLY return count")
		}
		reply := &WireReply{Flags: le.Uint32(b), CursorID: int64(le.Uint64(b[4:])), StartingFrom: int32(le.Uint32(b[12:]))}
		for range count {
			doc, e := r.doc()
			if e != nil {
				return WireMessage{}, e
			}
			reply.Documents = append(reply.Documents, doc)
		}
		m.Reply = reply
	case OpCompressed:
		b, e := r.take(9)
		if e != nil {
			return WireMessage{}, e
		}
		c := &WireCompressed{OpCode(int32(binary.LittleEndian.Uint32(b))), int32(binary.LittleEndian.Uint32(b[4:])), b[8], r.b}
		if e = validateCompressed(c); e != nil {
			return WireMessage{}, e
		}
		m.Compressed = c
		r.b = nil
	}
	if len(r.b) != 0 {
		return WireMessage{}, wireInvalid("trailing wire bytes")
	}
	return m, nil
}

// Reject unknown required (low 16 bits) flags. MongoDB reserves optional
// high bits for forward-compatible extensions.
func validateMsgFlags(flags uint32) error {
	if flags&0xffff & ^uint32(MsgChecksumPresent|MsgMoreToCome) != 0 {
		return core.Newf(core.KindUnsupported, "unsupported required OP_MSG flags %#x", flags)
	}
	return nil
}

func validateCompressed(c *WireCompressed) error {
	switch c.OriginalOpcode {
	case OpMsg, OpQuery, OpReply:
	default:
		return wireInvalid("invalid compressed opcode")
	}
	if c.UncompressedSize <= 0 || c.UncompressedSize > core.MaxMessageSizeBytes-WireHeaderSize || c.CompressorID > 3 || len(c.Body) == 0 {
		return wireInvalid("invalid OP_COMPRESSED metadata")
	}
	if c.CompressorID == 0 && len(c.Body) != int(c.UncompressedSize) {
		return wireInvalid("invalid uncompressed passthrough length")
	}
	return nil
}

type wireWriter struct {
	b   []byte
	err error
}

func (w *wireWriter) put(b []byte) {
	if w.err != nil {
		return
	}
	if len(b) > core.MaxMessageSizeBytes-len(w.b) {
		w.err = core.Newf(core.KindValidation, "wire message exceeds maximum")
		return
	}
	w.b = append(w.b, b...)
}
func (w *wireWriter) num(n uint32) {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], n)
	w.put(b[:])
}
func (w *wireWriter) name(s string) {
	if len(s) == 0 || len(s) > core.MaxFieldNameBytes || strings.IndexByte(s, 0) >= 0 {
		w.err = wireInvalid("invalid wire cstring")
		return
	}
	w.put([]byte(s))
	w.put([]byte{0})
}
func (w *wireWriter) doc(b WireDoc) {
	r := wireReader{b}
	_, e := r.doc()
	if e != nil {
		w.err = e
		return
	}
	if len(r.b) != 0 {
		w.err = wireInvalid("trailing BSON bytes")
		return
	}
	w.put(b)
}

func EncodeWire(m WireMessage) ([]byte, error) {
	w := wireWriter{b: make([]byte, WireHeaderSize)}
	checksum := false
	switch m.Header.OpCode {
	case OpMsg:
		v := m.Msg
		if v == nil {
			return nil, wireInvalid("missing OP_MSG")
		}
		if err := validateMsgFlags(v.Flags); err != nil {
			return nil, err
		}
		if len(v.Sequences) > core.MaxWriteBatchSize {
			return nil, wireInvalid("too many document sequences")
		}
		w.num(v.Flags)
		w.put([]byte{0})
		w.doc(v.Body)
		seen := make(map[string]bool)
		total := 0
		for _, seq := range v.Sequences {
			if seen[seq.Identifier] || len(seq.Documents) > core.MaxWriteBatchSize-total {
				return nil, wireInvalid("duplicate sequence or excessive documents")
			}
			seen[seq.Identifier] = true
			total += len(seq.Documents)
			w.put([]byte{1})
			start := len(w.b)
			w.num(0)
			w.name(seq.Identifier)
			for _, doc := range seq.Documents {
				w.doc(doc)
			}
			if w.err != nil {
				return nil, w.err
			}
			binary.LittleEndian.PutUint32(w.b[start:], uint32(len(w.b)-start))
		}
		checksum = v.Flags&MsgChecksumPresent != 0
	case OpQuery:
		v := m.Query
		if v == nil {
			return nil, wireInvalid("missing OP_QUERY")
		}
		w.num(v.Flags)
		w.name(v.Collection)
		w.num(uint32(v.Skip))
		w.num(uint32(v.Return))
		w.doc(v.Query)
		if v.Projection != nil {
			w.doc(v.Projection)
		}
	case OpReply:
		v := m.Reply
		if v == nil || len(v.Documents) > core.MaxWriteBatchSize {
			return nil, wireInvalid("invalid OP_REPLY")
		}
		w.num(v.Flags)
		w.num(uint32(v.CursorID))
		w.num(uint32(uint64(v.CursorID) >> 32))
		w.num(uint32(v.StartingFrom))
		w.num(uint32(len(v.Documents)))
		for _, doc := range v.Documents {
			w.doc(doc)
		}
	case OpCompressed:
		v := m.Compressed
		if v == nil {
			return nil, wireInvalid("missing OP_COMPRESSED")
		}
		if err := validateCompressed(v); err != nil {
			return nil, err
		}
		w.num(uint32(v.OriginalOpcode))
		w.num(uint32(v.UncompressedSize))
		w.put([]byte{v.CompressorID})
		w.put(v.Body)
	default:
		return nil, core.Newf(core.KindUnsupported, "unsupported wire opcode %d", m.Header.OpCode)
	}
	if checksum {
		w.num(0)
	}
	if w.err != nil {
		return nil, w.err
	}
	le := binary.LittleEndian
	le.PutUint32(w.b, uint32(len(w.b)))
	le.PutUint32(w.b[4:], uint32(m.Header.RequestID))
	le.PutUint32(w.b[8:], uint32(m.Header.ResponseTo))
	le.PutUint32(w.b[12:], uint32(m.Header.OpCode))
	if checksum {
		end := len(w.b) - 4
		le.PutUint32(w.b[end:], crc32.Checksum(w.b[:end], wireCRC))
	}
	return w.b, nil
}
