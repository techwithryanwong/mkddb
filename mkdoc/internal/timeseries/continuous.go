package timeseries

// ContinuousAggregate is an incremental materialized view over a source
// collection (great for dashboards: minute/hour rollups refreshed as new data
// arrives).
//
// TODO(M10):
//   - definition: source collection + aggregation pipeline (must be
//     incrementalizable: $group with additive/distributive accumulators, optional
//     $match filter, time window bucket)
//   - refresh 1: subscribe to change stream/oplog; apply deltas incrementally into
//     a target view collection (handles inserts; updates/deletes re-aggregate
//     affected groups)
//   - refresh 2: periodic merge: scan source time-window buckets in columnar form
//     and upsert into the view (idempotent)
//   - watermarks for late events + configurable lateness; full refresh command
//   - query rewrite: match a query against known views (time range + same
//     pipeline) -> answer from the view (planner integration)
//   - backfill from historical buckets
type ContinuousAggregate struct {
	Name              string
	Source            string
	Target            string
	Pipeline          string
	RefreshIntervalMS uint64
}

// Refresh runs one incremental refresh step, returning rows updated.
func (c *ContinuousAggregate) Refresh() (uint64, error) {
	panic("TODO(M10): continuous aggregate refresh")
}
