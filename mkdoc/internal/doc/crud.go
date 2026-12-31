package doc

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// FindOptions configures a find/cursor.
type FindOptions struct {
	Projection   string // serialized projection spec
	Sort         string // encoded sort spec, e.g. `{"age": -1}`
	Skip         uint64
	Limit        uint64
	BatchSize    uint32
	SingleBatch  bool
	AllowDiskUse bool
	MaxTimeMS    uint64
}

// WriteResult reports the outcome of a write operation.
type WriteResult struct {
	MatchedCount  uint64
	ModifiedCount uint64
	UpsertedID    *core.Value
	InsertedIDs   []core.Value
	DeletedCount  uint64
}

// CollectionHandle executes CRUD against a collection. All operations are
// expected to take a session/transaction context (from internal/txn) and to
// begin+commit a single-doc transaction automatically for autocommit ops.
//
// Identity path: `_id` -> PrimaryIndex -> stable DocID -> LocatorTable ->
// {tier, class, slot}. Physical relocation (size-class growth, warm-tier
// promotion, compaction) only updates the LocatorTable, never indexes or DocID.
//
// TODO(M2): implement all ops with:
//   - insert: `_id` validation/generation (ObjectID when missing), duplicate key
//     -> core.KindDuplicateKey, validator check, index maintenance (batched per
//     statement, bounded delta overlay + background merge)
//   - find: compiled filter + index choice (planner in internal/query for generic
//     queries; direct PK/index fast paths here), projection, sort, skip/limit,
//     cursor batches with backpressure
//   - update: filter re-evaluated on OCC retry; operators applied to matched docs;
//     unique index conflicts on update; upsert insert-on-miss; multi flag
//   - delete: filter + index selection
//   - findAndModify: atomic single-doc read-modify-write under row lock / OCC
//   - bulkWrite: ordered/unordered with per-op error reporting
//   - countDocuments / estimatedDocumentCount (stats/metadata fast path)
//   - distinct (uses index when possible)
//   - retryable writes: session id + txn number dedup (see internal/protocol)
type CollectionHandle struct{}

// InsertOne inserts a single document and returns its `_id`.
func (h *CollectionHandle) InsertOne(coll *Collection, doc core.Document) (core.Value, error) {
	panic("TODO(M2): insertOne")
}

// Find executes a find with cursor batching.
func (h *CollectionHandle) Find(coll *Collection, filter *Filter, opts FindOptions) ([]core.Document, error) {
	panic("TODO(M2): find with cursor batching")
}
