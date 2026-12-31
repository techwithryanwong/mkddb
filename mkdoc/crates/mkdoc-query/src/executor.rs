//! Vectorized, streaming execution engine.
//!
//! Design:
//! - `Batch`: columnar batch of fixed-width / byte-vector columns, ~1024–8192 rows,
//!   double-buffered between operators (pipeline of `Operator`s with pull/push).
//! - Fast paths: raw fixed-slot filtering before decode; projection pruning;
//!   late materialization (evaluate predicate/join keys on narrow columns, fetch
//!   payload only for survivors).
//! - Operators: Scan, IndexScan, Filter, Project, HashAggregate, Sort/TopK/Heap,
//!   HashJoin, IndexNestedLoopJoin, Lookup, Unwind, Window (partition/order),
//!   Union, Distinct, Limit/Skip, VectorSearch, TextSearch, GeoSearch, Traverse.
//! - Streaming with backpressure: bounded channel between stages; a slow client
//!   stalls the pipeline without unbounded buffering.
//! - Memory budget per query: hash tables/sorts spill to temporary files when over
//!   budget (`allowDiskUse`); accounting via a per-query arena.
//! - Cancellation: deadline/atomic flag checked at batch boundaries and inside
//!   long loops; returns `Error::Timeout`; disconnect cancels.
//! - Parallelism: intra-query parallelism for scans/aggregates/joins on large
//!   collections (morsel-driven, work-stealing over shard readers).
//!
//! TODO(M4): implement; start with scalar pull-based prototype, then vectorize
//! hot operators with correctness tests vs reference evaluator.

use mkdoc_core::Result;

#[derive(Debug, Clone, Default)]
pub struct ExecutionConfig {
    pub max_batch_rows: usize,
    pub memory_budget_bytes: usize,
    pub allow_disk_use: bool,
    pub parallel: bool,
}

/// Columnar batch placeholder. Real columns: i64/f64/bool/bytes/null-bitmap.
#[derive(Debug, Clone, Default)]
pub struct Batch {
    pub num_rows: usize,
}

/// Operator interface (iterator over batches).
pub trait Operator: Send {
    fn next_batch(&mut self, max_rows: usize) -> Result<Option<Batch>>;
}

pub struct Executor {
    pub config: ExecutionConfig,
}

impl Executor {
    /// TODO(M4): execute a physical plan, yielding batches to the caller.
    pub fn execute(&self, _plan: &crate::ir::LogicalPlan) -> Result<Box<dyn Operator>> {
        todo!("M4: build operator pipeline from plan")
    }
}
