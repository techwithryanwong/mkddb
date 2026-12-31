package core

import (
	"strings"
	"testing"
)

func TestLimitsCatalogBoundaries(t *testing.T) {
	cases := []struct {
		name string
		ok   func() error
		bad  func() error
	}{
		{
			"document size",
			func() error { return ValidateDocumentSize(MaxDocumentBytes) },
			func() error { return ValidateDocumentSize(MaxDocumentBytes + 1) },
		},
		{
			"bson depth",
			func() error { return ValidateBSONNestingDepth(MaxBSONNestingDepth) },
			func() error { return ValidateBSONNestingDepth(MaxBSONNestingDepth + 1) },
		},
		{
			"field name",
			func() error { return ValidateFieldName(strings.Repeat("f", MaxFieldNameBytes)) },
			func() error { return ValidateFieldName(strings.Repeat("f", MaxFieldNameBytes+1)) },
		},
		{
			"array elements",
			func() error { return ValidateArrayElements(MaxArrayElements) },
			func() error { return ValidateArrayElements(MaxArrayElements + 1) },
		},
		{
			"index key",
			func() error { return ValidateIndexKeySize(MaxIndexKeyBytes) },
			func() error { return ValidateIndexKeySize(MaxIndexKeyBytes + 1) },
		},
		{
			"compound index fields",
			func() error { return ValidateCompoundIndexFields(MaxCompoundIndexFields) },
			func() error { return ValidateCompoundIndexFields(MaxCompoundIndexFields + 1) },
		},
		{
			"aggregation stages",
			func() error { return ValidateAggregationPipeline(MaxAggregationStages) },
			func() error { return ValidateAggregationPipeline(MaxAggregationStages + 1) },
		},
		{
			"facet sub-pipelines",
			func() error { return ValidateFacetSubPipelines(MaxFacetSubPipelines) },
			func() error { return ValidateFacetSubPipelines(MaxFacetSubPipelines + 1) },
		},
		{
			"write batch",
			func() error { return ValidateWriteBatchSize(MaxWriteBatchSize) },
			func() error { return ValidateWriteBatchSize(MaxWriteBatchSize + 1) },
		},
		{
			"message size",
			func() error { return ValidateMessageSize(MaxMessageSizeBytes) },
			func() error { return ValidateMessageSize(MaxMessageSizeBytes + 1) },
		},
		{
			"filter depth",
			func() error { return ValidateFilterDepth(MaxFilterDepth) },
			func() error { return ValidateFilterDepth(MaxFilterDepth + 1) },
		},
		{
			"projection fields",
			func() error { return ValidateProjectionFields(MaxProjectionFields) },
			func() error { return ValidateProjectionFields(MaxProjectionFields + 1) },
		},
		{
			"sync push ops",
			func() error { return ValidateSyncPush(MaxPushOps, 0) },
			func() error { return ValidateSyncPush(MaxPushOps+1, 0) },
		},
		{
			"sync push bytes",
			func() error { return ValidateSyncPush(0, MaxPushBytes) },
			func() error { return ValidateSyncPush(0, MaxPushBytes+1) },
		},
		{
			"sync pull changes",
			func() error { return ValidateSyncPull(MaxPullChanges, 0) },
			func() error { return ValidateSyncPull(MaxPullChanges+1, 0) },
		},
		{
			"sync pull bytes",
			func() error { return ValidateSyncPull(0, MaxPullBytes) },
			func() error { return ValidateSyncPull(0, MaxPullBytes+1) },
		},
		{
			"txn group ops",
			func() error { return ValidateTxnGroupOps(MaxTxnGroupOps) },
			func() error { return ValidateTxnGroupOps(MaxTxnGroupOps + 1) },
		},
		{
			"bucket points",
			func() error { return ValidateBucketLimits(MaxBucketPoints, 0) },
			func() error { return ValidateBucketLimits(MaxBucketPoints+1, 0) },
		},
		{
			"bucket bytes",
			func() error { return ValidateBucketLimits(0, MaxBucketBytes) },
			func() error { return ValidateBucketLimits(0, MaxBucketBytes+1) },
		},
		{
			"indexes per collection",
			func() error { return ValidateIndexesPerCollection(MaxIndexesPerCollection) },
			func() error { return ValidateIndexesPerCollection(MaxIndexesPerCollection + 1) },
		},
		{
			"conflict siblings",
			func() error { return ValidateConflictSiblings(MaxConflictSiblings) },
			func() error { return ValidateConflictSiblings(MaxConflictSiblings + 1) },
		},
		{
			"OCC retries",
			func() error { return ValidateOCCRetries(MaxOCCRetries) },
			func() error { return ValidateOCCRetries(MaxOCCRetries + 1) },
		},
		{
			"2PC group ops",
			func() error { return Validate2PCGroupOps(Max2PCGroupOps) },
			func() error { return Validate2PCGroupOps(Max2PCGroupOps + 1) },
		},
		{
			"scopes per client",
			func() error { return ValidateScopesPerClient(MaxScopesPerClient) },
			func() error { return ValidateScopesPerClient(MaxScopesPerClient + 1) },
		},
		{
			"collections per scope",
			func() error { return ValidateCollectionsPerScope(MaxCollectionsPerScope) },
			func() error { return ValidateCollectionsPerScope(MaxCollectionsPerScope + 1) },
		},
		{
			"open cursors",
			func() error { return ValidateOpenCursors(MaxOpenCursorsPerConn) },
			func() error { return ValidateOpenCursors(MaxOpenCursorsPerConn + 1) },
		},
	}
	for _, tc := range cases {
		if err := tc.ok(); err != nil {
			t.Errorf("%s at limit rejected: %v", tc.name, err)
		}
		err := tc.bad()
		if !IsKind(err, KindValidation) {
			t.Errorf("%s above limit err=%v, want KindValidation", tc.name, err)
		}
	}
}

func TestLimitHelperErrorsDeterministic(t *testing.T) {
	e1 := ValidateDocumentSize(MaxDocumentBytes + 5)
	e2 := ValidateDocumentSize(MaxDocumentBytes + 5)
	if e1 == nil || e2 == nil || e1.Error() != e2.Error() {
		t.Fatalf("non-deterministic error: %v vs %v", e1, e2)
	}
	if !IsKind(ValidateMessageSize(3), KindValidation) {
		t.Fatal("below-min message size should be validation error")
	}
	if !IsKind(ValidateCompoundIndexFields(0), KindValidation) {
		t.Fatal("zero compound fields should be validation error")
	}
	if !IsKind(ValidateFacetSubPipelines(0), KindValidation) {
		t.Fatal("zero facet sub-pipelines should be validation error")
	}
	if !IsKind(ValidateFieldName("a\x00b"), KindValidation) {
		t.Fatal("NUL field name should be rejected")
	}
	if !IsKind(ValidateAggregationPipeline(-1), KindValidation) {
		t.Fatal("negative stage count should be rejected")
	}
	if len(ReservedSystemCollections) == 0 || MaxCollectionNameBytes <= 0 || MaxDatabaseNameBytes <= 0 {
		t.Fatal("limits constants not initialized")
	}
}

func TestOperationDefaultsCatalog(t *testing.T) {
	checks := []struct {
		name string
		got  int64
		want int64
	}{
		{"hot max", int64(DefaultHotMaxBytes), 16 * 1024},
		{"query timeout ms", DefaultQueryTimeout.Milliseconds(), 30_000},
		{"query memory", int64(DefaultQueryMemory), 64 << 20},
		{"lock wait ms", DefaultLockWaitTimeout.Milliseconds(), 10_000},
		{"txn max ms", DefaultTxnMaxTime.Milliseconds(), 60_000},
		{"cursor batch", int64(DefaultCursorBatchSize), 101},
		{"cursor idle", int64(DefaultCursorIdleMS), 600_000},
		{"raft heartbeat", int64(DefaultRaftHeartbeatMS), 50},
		{"raft election min", int64(DefaultElectionMinMS), 150},
		{"raft election max", int64(DefaultElectionMaxMS), 300},
		{"raft snapshot chunk", int64(RaftSnapshotChunkBytes), 1 << 20},
		{"max inflight append", int64(MaxInflightAppendEntries), 512},
		{"shard chunk", int64(ShardChunkBytes), 128 << 20},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %d want %d", c.name, c.got, c.want)
		}
	}
	if MaxInflightAppendEntries != 512 || RaftSnapshotChunkBytes != 1<<20 {
		t.Fatal("raft limits mismatch")
	}
}
