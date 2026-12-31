package wal

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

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
// Payload starts with RecordType:u8 followed by type-specific fields (little-endian).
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

// EncodeFrame encodes the record as a length-prefixed, CRC32C-protected frame.
// TODO(M1): implement (binary.LittleEndian + crc32.Checksum with Castagnoli table).
func (r *Record) EncodeFrame() []byte {
	panic("TODO(M1): WAL frame encoding")
}

// DecodeFrame decodes one frame from the start of b.
// Returns (nil, nil) for a truncated tail at EOF; returns a KindCorrupt error on
// a checksum mismatch (the caller decides whether that is a torn tail or mid-log
// corruption).
// TODO(M1): implement with a max-frame-size check and offset-aware error messages.
func DecodeFrame(b []byte) (*Record, error) {
	panic("TODO(M1): WAL frame decoding")
}
