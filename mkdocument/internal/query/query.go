// Package query is the query engine:
//
//   - ir.go: logical plan + expression IR (protocol-agnostic)
//   - frontendmql.go: Mongo query language / aggregation pipeline -> IR
//   - frontendsql.go: SQL-for-documents (`SELECT ... WHERE doc->>'field'`) -> IR
//   - optimizer.go: rule rewrites + cost-based access path/join selection, hints,
//     plan stability pinning, adaptive re-plan hooks
//   - stats.go: collection/field statistics (NDV, histograms, MCV, sampling)
//   - executor.go: vectorized batch-at-a-time operators, late materialization,
//     streaming with backpressure, memory budgets, cancellation
//   - aggregate.go: aggregation pipeline operators/expressions
//   - vectorsearch.go / graph.go: $vectorSearch/hybrid, $lookup/TRAVERSE
//   - explain.go: text/JSON/tree explain + optimizer trace
//   - cache.go: plan cache + dependency-invalidated result cache (semantic cache M12)
//
// Planned deps: encoding/json (MQL parsing), regexp, maybe golang.org/x/text.
package query

import (
	"context"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func Execute(ctx context.Context, executor *Executor, plan *LogicalPlan, snapshot storage.SnapshotTS) (*QueryCursor, error) {
	return executor.ExecuteContext(ctx, plan, snapshot)
}
