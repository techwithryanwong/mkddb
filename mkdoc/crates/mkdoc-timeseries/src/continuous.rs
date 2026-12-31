//! Continuous aggregates: incremental materialized views over a source collection
//! (great for dashboards: minute/hour rollups refreshed as new data arrives).
//!
//! TODO(M10):
//! - definition: source collection + aggregation pipeline (must be incrementalizable:
//!   $group with additive/distributive/percentile accumulators, optional $match
//!   filter, time window bucket)
//! - refresh strategy 1: subscribe to change stream/oplog; apply deltas incrementally
//!   into a target view collection (handles inserts; updates/deletes re-aggregate
//!   affected groups)
//! - refresh strategy 2: periodic merge: scan source time-window buckets in
//!   columnar form and upsert into view (idempotent)
//! - watermarks for late events + configurable lateness; full refresh command
//! - query rewrite: match query against known view (time range + same pipeline) ->
//!   answer from view (planner integration)
//! - backfill from historical buckets

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct ContinuousAggregate {
    pub name: String,
    pub source: String,
    pub target: String,
    pub pipeline: String,
    pub refresh_interval_ms: u64,
}

impl ContinuousAggregate {
    /// TODO(M10): incremental refresh step (returns rows updated).
    pub fn refresh(&mut self) -> Result<u64> {
        todo!("M10: continuous aggregate refresh")
    }
}
