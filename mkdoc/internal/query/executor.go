package query

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// ExecutionConfig configures query execution.
type ExecutionConfig struct {
	MaxBatchRows      int
	MemoryBudgetBytes int64
	AllowDiskUse      bool
	Parallel          bool
	DefaultTimeoutMS  int64
}

// DefaultExecutionConfig returns sensible execution defaults.
func DefaultExecutionConfig() ExecutionConfig {
	return ExecutionConfig{MaxBatchRows: 4096, MemoryBudgetBytes: 64 * 1024 * 1024, AllowDiskUse: true}
}

// Batch is a columnar batch placeholder. Real columns: int64/float64/bool/
// bytes/null-bitmap, ~1024-8192 rows.
type Batch struct {
	NumRows int
}

// Operator is the iterator interface over batches.
type Operator interface {
	NextBatch(maxRows int) (*Batch, error)
}

// Executor executes physical plans.
//
// Design:
//   - Batch: columnar batch of fixed-width / byte-vector columns, double-buffered
//     between operators (a pipeline of Operators with pull/push)
//   - Fast paths: raw fixed-slot filtering before decode; projection pruning;
//     late materialization (evaluate predicates/join keys on narrow columns,
//     fetch payload only for survivors)
//   - Operators: Scan, IndexScan, Filter, Project, HashAggregate, Sort/TopK/Heap,
//     HashJoin, IndexNestedLoopJoin, Lookup, Unwind, Window (partition/order),
//     Union, Distinct, Limit/Skip, VectorSearch, TextSearch, GeoSearch, Traverse
//   - Streaming with backpressure: bounded channel between stages; a slow client
//     stalls the pipeline without unbounded buffering
//   - Memory budget per query: hash tables/sorts spill to temporary files when
//     over budget (allowDiskUse) via SpillManager (spill.go; task M4-10:
//     quotas, crash GC, encryption hook, allowDiskUse:false enforcement);
//     accounting via a per-query arena
//   - Cancellation: context.Context deadline/cancel checked at batch boundaries
//     and inside long loops; returns core.KindTimeout; disconnect cancels
//   - Parallelism: intra-query parallelism for scans/aggregates/joins on large
//     collections (morsel-driven workers over shard readers; goroutines)
//
// TODO(M4): implement; start with a scalar pull-based prototype, then vectorize
// hot operators with correctness tests vs a reference evaluator.
type Executor struct {
	Config ExecutionConfig
}

// Execute builds an operator pipeline from a logical plan.
func (e *Executor) Execute(plan *LogicalPlan) (Operator, error) {
	panic("TODO(M4): build operator pipeline from plan")
}

var _ = core.KindTimeout // referenced in TODO docs above
