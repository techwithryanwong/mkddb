package wal

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// RecordType enumerates WAL record kinds.
type RecordType uint8

const (
	RecInsert RecordType = iota
	RecUpdate
	RecDelete
	RecTxBegin
	RecTxCommit
	RecTxAbort
	RecIndexOp
	RecDDL
	RecCheckpoint
)

// Record is one WAL record.
//
// Frame layout (v1):
//
//	| len:u32 | lsn:u64 | crc32c:u32 | payload[len] |
//
// payload starts with a fixed 18-byte common header:
//
//	| type:u8 | flags:u8 | txnID:u64 | collectionID:u64 | body[...]
//
// flags bit0 = HasTxn. crc32c covers lsn||payload. Max payload is 64 MiB.
// Record.Payload holds the type-specific body (the bytes after the common
// header); the typed payload helpers below encode/decode those bodies.
type Record struct {
	LSN   core.LSN
	TxnID core.TxnID
	// CollectionID scopes this record to a collection in the node-level WAL
	// (D27; records from multiple collections may share one transaction batch).
	CollectionID core.CollectionID
	HasTxn       bool
	Type         RecordType
	Payload      []byte
}

const (
	// MaxFramePayload is the maximum payload (common header + body) size.
	MaxFramePayload = 64 << 20
	// FrameHeaderSize is len(4) + lsn(8) + crc32c(4).
	FrameHeaderSize = 16
	// recordCommonHeaderSize is type(1)+flags(1)+txnID(8)+collectionID(8).
	recordCommonHeaderSize = 18
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func checksumPayload(lsn core.LSN, payload []byte) uint32 {
	var lsnb [8]byte
	binary.LittleEndian.PutUint64(lsnb[:], uint64(lsn))
	c := crc32.Update(0, castagnoli, lsnb[:])
	return crc32.Update(c, castagnoli, payload)
}

// EncodeFrame encodes the record as a length-prefixed, CRC32C-protected frame.
// It returns nil if the record type is unknown or the payload would exceed
// MaxFramePayload.
func (r *Record) EncodeFrame() []byte {
	if r == nil || r.Type > RecCheckpoint || len(r.Payload) > MaxFramePayload-recordCommonHeaderSize {
		return nil
	}
	total := recordCommonHeaderSize + len(r.Payload)
	frame := make([]byte, FrameHeaderSize+total)
	binary.LittleEndian.PutUint32(frame[0:4], uint32(total))
	binary.LittleEndian.PutUint64(frame[4:12], uint64(r.LSN))
	payload := frame[FrameHeaderSize:]
	payload[0] = byte(r.Type)
	var flags byte
	if r.HasTxn {
		flags = 1
	}
	payload[1] = flags
	binary.LittleEndian.PutUint64(payload[2:10], uint64(r.TxnID))
	binary.LittleEndian.PutUint64(payload[10:18], uint64(r.CollectionID))
	copy(payload[18:], r.Payload)
	binary.LittleEndian.PutUint32(frame[12:16], checksumPayload(r.LSN, payload))
	return frame
}

// DecodeFrame decodes one frame from the start of b.
// Returns (nil, nil) for a truncated tail at end-of-buffer; returns a KindCorrupt
// error on checksum/shape/type/length errors.
func DecodeFrame(b []byte) (*Record, error) {
	if len(b) < FrameHeaderSize {
		if len(b) < 4 {
			return nil, nil
		}
		// If the length prefix is clearly invalid we can report corruption even
		// on a prefix; otherwise it is a torn tail.
		plen := binary.LittleEndian.Uint32(b[0:4])
		if plen > MaxFramePayload || plen < recordCommonHeaderSize {
			return nil, core.Newf(core.KindCorrupt, "invalid WAL frame payload length %d", plen)
		}
		return nil, nil
	}
	plen := binary.LittleEndian.Uint32(b[0:4])
	if plen > MaxFramePayload {
		return nil, core.Newf(core.KindCorrupt, "WAL frame payload length %d exceeds maximum %d", plen, MaxFramePayload)
	}
	if plen < recordCommonHeaderSize {
		return nil, core.Newf(core.KindCorrupt, "WAL frame payload length %d is smaller than common header", plen)
	}
	total := int(plen) + FrameHeaderSize
	if total > len(b) {
		return nil, nil
	}
	lsn := core.LSN(binary.LittleEndian.Uint64(b[4:12]))
	wantCRC := binary.LittleEndian.Uint32(b[12:16])
	payload := b[FrameHeaderSize:total]
	gotCRC := checksumPayload(lsn, payload)
	if gotCRC != wantCRC {
		return nil, &core.Error{Kind: core.KindCorrupt, Msg: "WAL frame checksum mismatch", Details: map[string]string{
			"lsn":      uitoa64(uint64(lsn)),
			"expected": utoa32(wantCRC),
			"actual":   utoa32(gotCRC),
		}}
	}
	typ := RecordType(payload[0])
	if typ > RecCheckpoint {
		return nil, core.Newf(core.KindCorrupt, "unknown WAL record type %d", payload[0])
	}
	flags := payload[1]
	if flags&^1 != 0 {
		return nil, core.Newf(core.KindCorrupt, "unknown WAL record flags 0x%02x", flags)
	}
	body := make([]byte, len(payload)-recordCommonHeaderSize)
	copy(body, payload[recordCommonHeaderSize:])
	return &Record{
		LSN:          lsn,
		TxnID:        core.TxnID(binary.LittleEndian.Uint64(payload[2:10])),
		CollectionID: core.CollectionID(binary.LittleEndian.Uint64(payload[10:18])),
		HasTxn:       flags&1 != 0,
		Type:         typ,
		Payload:      body,
	}, nil
}

// FrameTotalSize returns the total byte length of the frame at the start of b,
// or (0, nil) if b holds an incomplete/truncated frame.
func FrameTotalSize(b []byte) (int, error) {
	if len(b) < 4 {
		return 0, nil
	}
	plen := binary.LittleEndian.Uint32(b[0:4])
	if plen > MaxFramePayload || plen < recordCommonHeaderSize {
		return 0, core.Newf(core.KindCorrupt, "invalid WAL frame payload length %d", plen)
	}
	total := int(plen) + FrameHeaderSize
	if total > len(b) {
		return 0, nil
	}
	return total, nil
}

// --- typed payload bodies ---

// LocatorRef is the WAL encoding of storage.Locator.
type LocatorRef struct {
	Tier       uint8
	ClassBytes uint16
	Slot       uint64
}

// InsertPayload is the body of RecInsert.
type InsertPayload struct {
	DocID   core.DocID
	Version uint64
	Locator LocatorRef
	Data    []byte
}

// UpdatePayload is the body of RecUpdate. OldLocator/NewLocator record
// relocation (HasOldLocator/HasNewLocator gate their presence).
type UpdatePayload struct {
	DocID         core.DocID
	Version       uint64
	OldLocator    LocatorRef
	NewLocator    LocatorRef
	HasOldLocator bool
	HasNewLocator bool
	PreImage      []byte
	PostImage     []byte
}

// DeletePayload is the body of RecDelete.
type DeletePayload struct {
	DocID   core.DocID
	Version uint64
}

// TxPayload is the body of transaction control records (empty body; txn id is
// in the common record header).
type TxPayload struct{}

// CheckpointPayload is the body of RecCheckpoint.
type CheckpointPayload struct {
	CheckpointLSN core.LSN
}

// IndexOpPayload is the body of RecIndexOp.
type IndexOpPayload struct {
	IndexID uint32
	Op      uint8
	DocID   core.DocID
	Version uint64
	Key     []byte
}

// DDLPayload is the body of RecDDL.
type DDLPayload struct {
	Action uint16
	Name   string
	Body   []byte
}

// Payload is implemented by the typed WAL payload structs.
type Payload interface {
	RecordType() RecordType
	EncodePayload() []byte
}

func (InsertPayload) RecordType() RecordType      { return RecInsert }
func (p InsertPayload) EncodePayload() []byte     { return EncodeInsertPayload(p) }
func (UpdatePayload) RecordType() RecordType      { return RecUpdate }
func (p UpdatePayload) EncodePayload() []byte     { return EncodeUpdatePayload(p) }
func (DeletePayload) RecordType() RecordType      { return RecDelete }
func (p DeletePayload) EncodePayload() []byte     { return EncodeDeletePayload(p) }
func (TxPayload) RecordType() RecordType          { return RecTxCommit }
func (p TxPayload) EncodePayload() []byte         { return EncodeTxPayload(p) }
func (CheckpointPayload) RecordType() RecordType  { return RecCheckpoint }
func (p CheckpointPayload) EncodePayload() []byte { return EncodeCheckpointPayload(p) }
func (IndexOpPayload) RecordType() RecordType     { return RecIndexOp }
func (p IndexOpPayload) EncodePayload() []byte    { return EncodeIndexOpPayload(p) }
func (DDLPayload) RecordType() RecordType         { return RecDDL }
func (p DDLPayload) EncodePayload() []byte        { return EncodeDDLPayload(p) }

type payloadWriter struct{ b []byte }

func (w *payloadWriter) u8(v uint8) { w.b = append(w.b, v) }
func (w *payloadWriter) u16(v uint16) {
	var x [2]byte
	binary.LittleEndian.PutUint16(x[:], v)
	w.b = append(w.b, x[:]...)
}
func (w *payloadWriter) u32(v uint32) {
	var x [4]byte
	binary.LittleEndian.PutUint32(x[:], v)
	w.b = append(w.b, x[:]...)
}
func (w *payloadWriter) u64(v uint64) {
	var x [8]byte
	binary.LittleEndian.PutUint64(x[:], v)
	w.b = append(w.b, x[:]...)
}
func (w *payloadWriter) bytes(p []byte) {
	w.u32(uint32(len(p)))
	w.b = append(w.b, p...)
}
func (w *payloadWriter) str(s string) {
	w.u32(uint32(len(s)))
	w.b = append(w.b, s...)
}
func (w *payloadWriter) locator(l LocatorRef) {
	w.u8(l.Tier)
	w.u16(l.ClassBytes)
	w.u64(l.Slot)
}

type payloadReader struct {
	b []byte
	i int
}

func (r *payloadReader) need(n int) error {
	if n < 0 || r.i+n > len(r.b) {
		return core.Newf(core.KindCorrupt, "truncated WAL payload: need %d bytes at offset %d of %d", n, r.i, len(r.b))
	}
	return nil
}
func (r *payloadReader) u8() (uint8, error) {
	if err := r.need(1); err != nil {
		return 0, err
	}
	v := r.b[r.i]
	r.i++
	return v, nil
}
func (r *payloadReader) u16() (uint16, error) {
	if err := r.need(2); err != nil {
		return 0, err
	}
	v := binary.LittleEndian.Uint16(r.b[r.i:])
	r.i += 2
	return v, nil
}
func (r *payloadReader) u32() (uint32, error) {
	if err := r.need(4); err != nil {
		return 0, err
	}
	v := binary.LittleEndian.Uint32(r.b[r.i:])
	r.i += 4
	return v, nil
}
func (r *payloadReader) u64() (uint64, error) {
	if err := r.need(8); err != nil {
		return 0, err
	}
	v := binary.LittleEndian.Uint64(r.b[r.i:])
	r.i += 8
	return v, nil
}
func (r *payloadReader) bytes(max int) ([]byte, error) {
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	if n > uint32(max) {
		return nil, core.Newf(core.KindCorrupt, "WAL payload field length %d exceeds max %d", n, max)
	}
	if err := r.need(int(n)); err != nil {
		return nil, err
	}
	out := make([]byte, n)
	copy(out, r.b[r.i:r.i+int(n)])
	r.i += int(n)
	return out, nil
}
func (r *payloadReader) str(max int) (string, error) {
	b, err := r.bytes(max)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
func (r *payloadReader) locator() (LocatorRef, error) {
	tier, err := r.u8()
	if err != nil {
		return LocatorRef{}, err
	}
	class, err := r.u16()
	if err != nil {
		return LocatorRef{}, err
	}
	slot, err := r.u64()
	if err != nil {
		return LocatorRef{}, err
	}
	return LocatorRef{Tier: tier, ClassBytes: class, Slot: slot}, nil
}
func (r *payloadReader) done() error {
	if r.i != len(r.b) {
		return core.Newf(core.KindCorrupt, "trailing %d bytes in WAL payload", len(r.b)-r.i)
	}
	return nil
}

// EncodeInsertPayload encodes an InsertPayload body.
func EncodeInsertPayload(p InsertPayload) []byte {
	w := payloadWriter{}
	w.u64(uint64(p.DocID))
	w.u64(p.Version)
	w.locator(p.Locator)
	w.bytes(p.Data)
	return w.b
}

// DecodeInsertPayload decodes an InsertPayload body.
func DecodeInsertPayload(b []byte) (InsertPayload, error) {
	r := payloadReader{b: b}
	docID, err := r.u64()
	if err != nil {
		return InsertPayload{}, err
	}
	version, err := r.u64()
	if err != nil {
		return InsertPayload{}, err
	}
	loc, err := r.locator()
	if err != nil {
		return InsertPayload{}, err
	}
	data, err := r.bytes(MaxFramePayload)
	if err != nil {
		return InsertPayload{}, err
	}
	if err := r.done(); err != nil {
		return InsertPayload{}, err
	}
	return InsertPayload{DocID: core.DocID(docID), Version: version, Locator: loc, Data: data}, nil
}

// EncodeUpdatePayload encodes an UpdatePayload body.
func EncodeUpdatePayload(p UpdatePayload) []byte {
	w := payloadWriter{}
	w.u64(uint64(p.DocID))
	w.u64(p.Version)
	var flags uint8
	if p.HasOldLocator {
		flags |= 1
	}
	if p.HasNewLocator {
		flags |= 2
	}
	if p.PreImage != nil {
		flags |= 4
	}
	if p.PostImage != nil {
		flags |= 8
	}
	w.u8(flags)
	if p.HasOldLocator {
		w.locator(p.OldLocator)
	}
	if p.HasNewLocator {
		w.locator(p.NewLocator)
	}
	w.bytes(p.PreImage)
	w.bytes(p.PostImage)
	return w.b
}

// DecodeUpdatePayload decodes an UpdatePayload body.
func DecodeUpdatePayload(b []byte) (UpdatePayload, error) {
	r := payloadReader{b: b}
	docID, err := r.u64()
	if err != nil {
		return UpdatePayload{}, err
	}
	version, err := r.u64()
	if err != nil {
		return UpdatePayload{}, err
	}
	flags, err := r.u8()
	if err != nil {
		return UpdatePayload{}, err
	}
	if flags&^15 != 0 {
		return UpdatePayload{}, core.Newf(core.KindCorrupt, "unknown update payload flags 0x%02x", flags)
	}
	var p UpdatePayload
	p.DocID = core.DocID(docID)
	p.Version = version
	p.HasOldLocator = flags&1 != 0
	p.HasNewLocator = flags&2 != 0
	if p.HasOldLocator {
		p.OldLocator, err = r.locator()
		if err != nil {
			return UpdatePayload{}, err
		}
	}
	if p.HasNewLocator {
		p.NewLocator, err = r.locator()
		if err != nil {
			return UpdatePayload{}, err
		}
	}
	p.PreImage, err = r.bytes(MaxFramePayload)
	if err != nil {
		return UpdatePayload{}, err
	}
	if flags&4 == 0 {
		p.PreImage = nil
	}
	p.PostImage, err = r.bytes(MaxFramePayload)
	if err != nil {
		return UpdatePayload{}, err
	}
	if flags&8 == 0 {
		p.PostImage = nil
	}
	if err := r.done(); err != nil {
		return UpdatePayload{}, err
	}
	return p, nil
}

// EncodeDeletePayload encodes a DeletePayload body.
func EncodeDeletePayload(p DeletePayload) []byte {
	w := payloadWriter{}
	w.u64(uint64(p.DocID))
	w.u64(p.Version)
	return w.b
}

// DecodeDeletePayload decodes a DeletePayload body.
func DecodeDeletePayload(b []byte) (DeletePayload, error) {
	r := payloadReader{b: b}
	docID, err := r.u64()
	if err != nil {
		return DeletePayload{}, err
	}
	version, err := r.u64()
	if err != nil {
		return DeletePayload{}, err
	}
	if err := r.done(); err != nil {
		return DeletePayload{}, err
	}
	return DeletePayload{DocID: core.DocID(docID), Version: version}, nil
}

// EncodeTxPayload encodes a transaction-control record body (empty).
func EncodeTxPayload(TxPayload) []byte { return nil }

// DecodeTxPayload decodes a transaction-control body (must be empty).
func DecodeTxPayload(b []byte) (TxPayload, error) {
	if len(b) != 0 {
		return TxPayload{}, core.Newf(core.KindCorrupt, "transaction payload must be empty, got %d bytes", len(b))
	}
	return TxPayload{}, nil
}

// EncodeCheckpointPayload encodes a CheckpointPayload body.
func EncodeCheckpointPayload(p CheckpointPayload) []byte {
	w := payloadWriter{}
	w.u64(uint64(p.CheckpointLSN))
	return w.b
}

// DecodeCheckpointPayload decodes a CheckpointPayload body.
func DecodeCheckpointPayload(b []byte) (CheckpointPayload, error) {
	r := payloadReader{b: b}
	lsn, err := r.u64()
	if err != nil {
		return CheckpointPayload{}, err
	}
	if err := r.done(); err != nil {
		return CheckpointPayload{}, err
	}
	return CheckpointPayload{CheckpointLSN: core.LSN(lsn)}, nil
}

// EncodeIndexOpPayload encodes an IndexOpPayload body.
func EncodeIndexOpPayload(p IndexOpPayload) []byte {
	w := payloadWriter{}
	w.u32(p.IndexID)
	w.u8(p.Op)
	w.u64(uint64(p.DocID))
	w.u64(p.Version)
	w.bytes(p.Key)
	return w.b
}

// DecodeIndexOpPayload decodes an IndexOpPayload body.
func DecodeIndexOpPayload(b []byte) (IndexOpPayload, error) {
	r := payloadReader{b: b}
	var p IndexOpPayload
	var err error
	if p.IndexID, err = r.u32(); err != nil {
		return IndexOpPayload{}, err
	}
	if p.Op, err = r.u8(); err != nil {
		return IndexOpPayload{}, err
	}
	docID, err := r.u64()
	if err != nil {
		return IndexOpPayload{}, err
	}
	p.DocID = core.DocID(docID)
	if p.Version, err = r.u64(); err != nil {
		return IndexOpPayload{}, err
	}
	if p.Key, err = r.bytes(MaxFramePayload); err != nil {
		return IndexOpPayload{}, err
	}
	if err := r.done(); err != nil {
		return IndexOpPayload{}, err
	}
	return p, nil
}

// EncodeDDLPayload encodes a DDLPayload body.
func EncodeDDLPayload(p DDLPayload) []byte {
	w := payloadWriter{}
	w.u16(p.Action)
	w.str(p.Name)
	w.bytes(p.Body)
	return w.b
}

// DecodeDDLPayload decodes a DDLPayload body.
func DecodeDDLPayload(b []byte) (DDLPayload, error) {
	r := payloadReader{b: b}
	action, err := r.u16()
	if err != nil {
		return DDLPayload{}, err
	}
	name, err := r.str(1 << 20)
	if err != nil {
		return DDLPayload{}, err
	}
	body, err := r.bytes(MaxFramePayload)
	if err != nil {
		return DDLPayload{}, err
	}
	if err := r.done(); err != nil {
		return DDLPayload{}, err
	}
	return DDLPayload{Action: action, Name: name, Body: body}, nil
}

// DecodePayload decodes the type-specific body for r.Type.
func (r *Record) DecodePayload() (any, error) {
	if r == nil {
		return nil, core.Newf(core.KindCorrupt, "nil record")
	}
	switch r.Type {
	case RecInsert:
		return DecodeInsertPayload(r.Payload)
	case RecUpdate:
		return DecodeUpdatePayload(r.Payload)
	case RecDelete:
		return DecodeDeletePayload(r.Payload)
	case RecTxBegin, RecTxCommit, RecTxAbort:
		return DecodeTxPayload(r.Payload)
	case RecCheckpoint:
		return DecodeCheckpointPayload(r.Payload)
	case RecIndexOp:
		return DecodeIndexOpPayload(r.Payload)
	case RecDDL:
		return DecodeDDLPayload(r.Payload)
	default:
		return nil, core.Newf(core.KindCorrupt, "unknown WAL record type %d", r.Type)
	}
}

// NewRecord builds a Record from a logical payload.
func NewRecord(lsn core.LSN, txnID core.TxnID, collectionID core.CollectionID, hasTxn bool, typ RecordType, body []byte) *Record {
	return &Record{LSN: lsn, TxnID: txnID, CollectionID: collectionID, HasTxn: hasTxn, Type: typ, Payload: append([]byte(nil), body...)}
}

func uitoa64(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

func utoa32(v uint32) string { return uitoa64(uint64(v)) }
