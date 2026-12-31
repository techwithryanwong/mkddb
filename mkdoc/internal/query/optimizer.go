package query

// OptimizerConfig tunes optimizer passes.
type OptimizerConfig struct {
	EnableIndexIntersection bool
	EnableAdaptive          bool
	MaxJoinReorderRelations int
}

// Optimizer performs rule-based rewrites + cost-based plan selection.
//
// Rule passes (M4):
//  1. predicate pushdown (into index bounds / join build side / lookup)
//  2. projection pruning (drop unused fields from upstream plans)
//  3. limit/top-K pushdown (into sort, scan early stop, join)
//  4. constant folding / expression simplification
//  5. `$match` before `$group`/`$sort` (pipeline reordering where sem-safe)
//  6. index selection per predicate: match prefix, equality bounds, range bounds,
//     sort order satisfaction, covering; choose the cheapest access path
//  7. join strategy: index nested-loop vs hash join based on selectivity/size;
//     join order search (greedy + exhaustive for <= 8 relations)
//  8. index intersection / union when multiple selective indexes apply
//  9. runtime filters (bloom/min-max from build side) pushed to the probe scan
//  10. adaptive re-plan: after scanning a fraction, if observed cardinality is
//     off by > Nx, swap join sides / switch access path (M4+)
//
// Cost model inputs: collection count, field NDV/histograms, doc size stats,
// index height/entries, per-op CPU constants calibrated against benchmarks.
//
// TODO(M4): implement; include plan stability (hints) and optimizer trace
// records for EXPLAIN.
type Optimizer struct{}

// Optimize runs rule passes then cost-based selection.
func (o *Optimizer) Optimize(plan LogicalPlan, stats StatsCatalog, cfg OptimizerConfig) (LogicalPlan, error) {
	panic("TODO(M4): optimizer")
}
