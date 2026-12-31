package repl

// OplogOp is an oplog operation kind.
type OplogOp uint8

const (
	OplogInsert OplogOp = iota
	OplogUpdate
	OplogDelete
	OplogCommand
	OplogNoop
)

// OplogEntry is one structured change log entry.
//
// Fields: seq (cluster time with op index), op, namespace, document key,
// post-image or update diff, pre-image (for fullDocumentBeforeChange / rollback).
//
// Notes:
//   - For replica-set compatibility, expose entries as a capped collection
//     `local.oplog.rs` and support getMore tailable cursors.
//   - Resume token = (clusterTime, opIndex) encoded (hex) for clients.
//   - Must be written in the SAME transaction/WAL batch as the data mutation
//     (transactional outbox guarantee).
//
// TODO(M8): implement entry encoding/decoding, retention (capped size/time),
// resume-token validation (reject too-old with a clear error -> initial sync
// needed), materialized-view internal subscribers (M10 continuous aggregates).
type OplogEntry struct {
	// Seq is a monotonic sequence number (cluster time; low bits = op index).
	Seq         uint64
	Op          OplogOp
	Namespace   string
	DocumentKey []byte
	PostImage   []byte
	PreImage    []byte
}

// ResumeToken is an opaque change-stream resume token.
type ResumeToken struct {
	Bytes []byte
}

// EncodeResumeToken encodes a sequence number as a resume token.
// TODO(M8): version + cluster time + op index + checksum.
func EncodeResumeToken(seq uint64) ResumeToken { panic("TODO(M8): resume token encode") }

// DecodeResumeToken validates the format/range and returns the sequence number.
// TODO(M8): return a clear error when the token is older than oplog history
// (client must resync).
func DecodeResumeToken(token ResumeToken) (uint64, error) { panic("TODO(M8): resume token decode") }
