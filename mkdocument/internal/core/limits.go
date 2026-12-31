package core

import (
	"strings"
	"time"
)

// Hard limits from docs/OPERATIONS.md §2 consolidated for enforcement points
// (task M2-18, audit G14). Values are byte counts unless noted.
const (
	MaxDocumentBytes         = 16 * 1024 * 1024 // maxBsonObjectSize / DocMaxBytes default
	MaxBSONNestingDepth      = 100
	MaxFieldNameBytes        = 1024
	MaxIndexKeyBytes         = 1024 // per index key (compound keys are concatenated)
	MaxAggregationStages     = 1000
	MaxFacetSubPipelines     = 16
	MaxWriteBatchSize        = 100000
	MaxMessageSizeBytes      = 48 * 1024 * 1024
	MaxFilterDepth           = 20
	MaxCollectionNameBytes   = 255
	MaxDatabaseNameBytes     = 63
	MaxArrayElements         = 1_000_000
	MaxCompoundIndexFields   = 32
	MaxIndexesPerCollection  = 64
	MaxConflictSiblings      = 10
	MaxOCCRetries            = 8
	Max2PCGroupOps           = 100
	MaxProjectionFields      = 64
	MaxPullChanges           = 1000
	MaxPullBytes             = 2 * 1024 * 1024
	MaxPushOps               = 256
	MaxPushBytes             = 1024 * 1024
	MaxTxnGroupOps           = 100
	MaxBucketPoints          = 1000
	MaxBucketBytes           = 50 * 1024
	MaxConnections           = 1024
	MaxScopesPerClient       = 32
	MaxCollectionsPerScope   = 16
	DefaultHotMaxBytes       = 16 * 1024
	DefaultQueryTimeout      = 30 * time.Second
	DefaultQueryMemory       = 64 * 1024 * 1024
	DefaultLockWaitTimeout   = 10 * time.Second
	DefaultTxnMaxTime        = 60 * time.Second
	DefaultCursorBatchSize   = 101
	DefaultCursorIdleMS      = 600_000
	MaxOpenCursorsPerConn    = 4096
	DefaultRaftHeartbeatMS   = 50
	DefaultElectionMinMS     = 150
	DefaultElectionMaxMS     = 300
	RaftSnapshotChunkBytes   = 1 << 20
	MaxInflightAppendEntries = 512
	ShardChunkBytes          = 128 << 20
)

// Enforcement points:
//   - document sizes/field names/array sizes: codec (M2-01), doc validator,
//     protocol insert/update handlers (M5-07)
//   - nesting/filter depth: codec BSON decoder, doc filter parser (M2-04)
//   - index key size/compound field count: index key encoder (M3-01) and index
//     manager (M3-05)
//   - aggregation stages/$facet sub-pipelines: pipeline parser (M4-02)
//   - write batch/message size: protocol wire decoder (M5-02) and dispatch
//   - cursor/wire/sync/txn limits: protocol/cursor (M5-05), sync (M11),
//     txn manager (M1-21), server config (M5-13).
const (
	// MinMessageSize is the smallest valid Mongo wire message (16-byte header).
	MinMessageSize = 16
)

func validationLimitErr(name string, got, max int) error {
	return Newf(KindValidation, "%s %d exceeds limit %d", name, got, max)
}

// ValidateDocumentSize checks a document payload byte length.
func ValidateDocumentSize(n int) error {
	if n < 0 {
		return Newf(KindValidation, "document size must not be negative")
	}
	if n > MaxDocumentBytes {
		return validationLimitErr("document size", n, MaxDocumentBytes)
	}
	return nil
}

// ValidateBSONNestingDepth checks BSON document/array nesting depth (0 = flat).
func ValidateBSONNestingDepth(depth int) error {
	if depth < 0 {
		return Newf(KindValidation, "BSON nesting depth must not be negative")
	}
	if depth > MaxBSONNestingDepth {
		return validationLimitErr("BSON nesting depth", depth, MaxBSONNestingDepth)
	}
	return nil
}

// ValidateFieldName checks a BSON/document field name.
func ValidateFieldName(name string) error {
	if strings.IndexByte(name, 0) >= 0 {
		return Newf(KindValidation, "field name must not contain NUL")
	}
	if len(name) > MaxFieldNameBytes {
		return validationLimitErr("field name length", len(name), MaxFieldNameBytes)
	}
	return nil
}

// ValidateArrayElements checks the number of elements in an array.
func ValidateArrayElements(n int) error {
	if n < 0 {
		return Newf(KindValidation, "array element count must not be negative")
	}
	if n > MaxArrayElements {
		return validationLimitErr("array elements", n, MaxArrayElements)
	}
	return nil
}

// ValidateIndexKeySize checks the encoded index key byte length.
func ValidateIndexKeySize(n int) error {
	if n < 0 {
		return Newf(KindValidation, "index key size must not be negative")
	}
	if n > MaxIndexKeyBytes {
		return validationLimitErr("index key size", n, MaxIndexKeyBytes)
	}
	return nil
}

// ValidateCompoundIndexFields checks the number of fields in a compound index.
func ValidateCompoundIndexFields(n int) error {
	if n <= 0 {
		return Newf(KindValidation, "compound index must contain at least one field")
	}
	if n > MaxCompoundIndexFields {
		return validationLimitErr("compound index fields", n, MaxCompoundIndexFields)
	}
	return nil
}

// ValidateAggregationPipeline checks the number of stages in a pipeline.
func ValidateAggregationPipeline(stages int) error {
	if stages < 0 {
		return Newf(KindValidation, "aggregation pipeline stage count must not be negative")
	}
	if stages > MaxAggregationStages {
		return validationLimitErr("aggregation stages", stages, MaxAggregationStages)
	}
	return nil
}

// ValidateFacetSubPipelines checks $facet sub-pipeline count.
func ValidateFacetSubPipelines(n int) error {
	if n <= 0 {
		return Newf(KindValidation, "$facet requires at least one sub-pipeline")
	}
	if n > MaxFacetSubPipelines {
		return validationLimitErr("$facet sub-pipelines", n, MaxFacetSubPipelines)
	}
	return nil
}

// ValidateWriteBatchSize checks a write batch's operation count.
func ValidateWriteBatchSize(n int) error {
	if n < 0 {
		return Newf(KindValidation, "write batch size must not be negative")
	}
	if n > MaxWriteBatchSize {
		return validationLimitErr("write batch size", n, MaxWriteBatchSize)
	}
	return nil
}

// ValidateMessageSize checks a wire message byte length.
func ValidateMessageSize(n int) error {
	if n < MinMessageSize {
		return Newf(KindValidation, "message size %d is below minimum %d", n, MinMessageSize)
	}
	if n > MaxMessageSizeBytes {
		return validationLimitErr("message size", n, MaxMessageSizeBytes)
	}
	return nil
}

// ValidateFilterDepth checks logical filter nesting depth.
func ValidateFilterDepth(depth int) error {
	if depth < 0 {
		return Newf(KindValidation, "filter depth must not be negative")
	}
	if depth > MaxFilterDepth {
		return validationLimitErr("filter depth", depth, MaxFilterDepth)
	}
	return nil
}

// ValidateProjectionFields checks projection field count.
func ValidateProjectionFields(n int) error {
	if n < 0 {
		return Newf(KindValidation, "projection field count must not be negative")
	}
	if n > MaxProjectionFields {
		return validationLimitErr("projection fields", n, MaxProjectionFields)
	}
	return nil
}

// ValidateSyncPush checks offline sync push batch limits.
func ValidateSyncPush(ops, bytes int) error {
	if ops < 0 || bytes < 0 {
		return Newf(KindValidation, "sync push limits must not be negative")
	}
	if ops > MaxPushOps {
		return validationLimitErr("sync push ops", ops, MaxPushOps)
	}
	if bytes > MaxPushBytes {
		return validationLimitErr("sync push bytes", bytes, MaxPushBytes)
	}
	return nil
}

// ValidateSyncPull checks offline sync pull batch limits.
func ValidateSyncPull(changes, bytes int) error {
	if changes < 0 || bytes < 0 {
		return Newf(KindValidation, "sync pull limits must not be negative")
	}
	if changes > MaxPullChanges {
		return validationLimitErr("sync pull changes", changes, MaxPullChanges)
	}
	if bytes > MaxPullBytes {
		return validationLimitErr("sync pull bytes", bytes, MaxPullBytes)
	}
	return nil
}

// ValidateTxnGroupOps checks offline atomic group operation count.
func ValidateTxnGroupOps(n int) error {
	if n < 0 {
		return Newf(KindValidation, "transaction group ops must not be negative")
	}
	if n > MaxTxnGroupOps {
		return validationLimitErr("transaction group ops", n, MaxTxnGroupOps)
	}
	return nil
}

// ValidateBucketLimits checks time-series bucket point count / byte size.
func ValidateBucketLimits(points, bytes int) error {
	if points < 0 || bytes < 0 {
		return Newf(KindValidation, "bucket limits must not be negative")
	}
	if points > MaxBucketPoints {
		return validationLimitErr("bucket points", points, MaxBucketPoints)
	}
	if bytes > MaxBucketBytes {
		return validationLimitErr("bucket bytes", bytes, MaxBucketBytes)
	}
	return nil
}

// Common alias names for enforcement call sites in later milestones.
func ValidateDocumentBytes(n int) error        { return ValidateDocumentSize(n) }
func ValidateBSONDepth(depth int) error        { return ValidateBSONNestingDepth(depth) }
func ValidateFieldNameBytes(name string) error { return ValidateFieldName(name) }
func ValidateIndexKeyBytes(n int) error        { return ValidateIndexKeySize(n) }
func ValidateAggregationStages(n int) error    { return ValidateAggregationPipeline(n) }

// Additional OPERATIONS §2 limit checks.
func ValidateIndexesPerCollection(n int) error {
	if n < 0 {
		return Newf(KindValidation, "index count must not be negative")
	}
	if n > MaxIndexesPerCollection {
		return validationLimitErr("indexes per collection", n, MaxIndexesPerCollection)
	}
	return nil
}

func ValidateConflictSiblings(n int) error {
	if n < 0 {
		return Newf(KindValidation, "conflict siblings must not be negative")
	}
	if n > MaxConflictSiblings {
		return validationLimitErr("conflict siblings", n, MaxConflictSiblings)
	}
	return nil
}

func ValidateOCCRetries(n int) error {
	if n < 0 {
		return Newf(KindValidation, "OCC retries must not be negative")
	}
	if n > MaxOCCRetries {
		return validationLimitErr("OCC retries", n, MaxOCCRetries)
	}
	return nil
}

func Validate2PCGroupOps(n int) error {
	if n < 0 {
		return Newf(KindValidation, "2PC group ops must not be negative")
	}
	if n > Max2PCGroupOps {
		return validationLimitErr("2PC group ops", n, Max2PCGroupOps)
	}
	return nil
}

func ValidateScopesPerClient(n int) error {
	if n < 0 {
		return Newf(KindValidation, "scopes per client must not be negative")
	}
	if n > MaxScopesPerClient {
		return validationLimitErr("scopes per client", n, MaxScopesPerClient)
	}
	return nil
}

func ValidateCollectionsPerScope(n int) error {
	if n < 0 {
		return Newf(KindValidation, "collections per scope must not be negative")
	}
	if n > MaxCollectionsPerScope {
		return validationLimitErr("collections per scope", n, MaxCollectionsPerScope)
	}
	return nil
}

func ValidateOpenCursors(n int) error {
	if n < 0 {
		return Newf(KindValidation, "open cursors must not be negative")
	}
	if n > MaxOpenCursorsPerConn {
		return validationLimitErr("open cursors", n, MaxOpenCursorsPerConn)
	}
	return nil
}
