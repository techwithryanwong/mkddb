package repl

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// OplogOp is an oplog operation kind.
type OplogOp uint8

const (
	OplogInsert OplogOp = iota
	OplogUpdate
	OplogDelete
	OplogCommand
	OplogNoop
)

// OplogEntry is one structured change-log entry.
//
// The same log feeds change streams, replica apply, CDC, and offline sync
// (docs/OFFLINE_SYNC.md): sync pulls project these entries for a scope and
// derive scope-exit events when a document stops matching a scope predicate
// (scope exit is a derived event, not a separate oplog op).
//
// Ordering: Seq is globally ordered in a replica set (cluster time + op index).
// In a sharded cluster each shard writes its log, and the sync/repl layer orders
// entries across shards by (ClusterTime.WallMs, ClusterTime.Logical, ShardID,
// op index) — see OFFLINE_SYNC.md §9.4.
//
// Retention: the oplog is retained for at least Sync.OplogRetentionSecs (default
// 30 days) and at least Sync.TombstoneRetentionSecs; compaction prunes entries
// below the minimum checkpoint watermark only after tombstone/idempotency windows
// hold (docs/OFFLINE_SYNC.md §9.1, D26). It must be written in the SAME
// transaction/WAL batch as the data mutation (transactional outbox guarantee).
//
// TODO(M8): implement entry encoding/decoding, retention (capped size/time),
// resume-token validation (reject too-old with a clear error -> initial sync
// needed), materialized-view internal subscribers (M10 continuous aggregates).
// TODO(M11): expose scope/change projections used by internal/edge sync.
type OplogEntry struct {
	// Seq is a monotonic sequence number within the log (cluster time; low bits = op index).
	Seq         uint64
	ClusterTime core.HLC // cluster timestamp; global ordering component
	ShardID     core.ShardID
	TxnID       core.TxnID
	HasTxn      bool
	Op          OplogOp
	Namespace   string
	DocID       uint64 // stable logical id (internal)
	DocumentKey []byte // user-facing _id encoding
	Version     uint64 // new document version (opaque to clients, monotonic per doc)
	BaseVersion uint64 // previous version for update/replace/delete
	PostImage   []byte // full doc (insert/replace) or encoded fields
	PreImage    []byte // pre-image for fullDocumentBeforeChange / conflict recovery
	// Delta fields for updates (mirrors OFFLINE_SYNC Change; PostImage may also be set).
	UpdatedFields []byte
	RemovedFields []string
	Tombstone     bool
	SchemaVersion uint32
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
