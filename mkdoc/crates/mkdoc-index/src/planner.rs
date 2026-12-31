//! Index selection helpers for the query planner: determine which indexes can
//! answer a given predicate set and produce candidate plans (index scan bounds,
//! index intersection, covering check, sort order satisfaction, selectivity
//! estimate from stats / zone maps / histograms).
//!
//! TODO(M4): implement; pure functions over `QueryPredicate` (from mkdoc-query,
//! avoid dependency cycle by defining a small trait or moving this into query).

use crate::spec::IndexSpec;

#[derive(Debug, Clone)]
pub struct IndexCandidate {
    pub index_name: String,
    pub estimated_cost: f64,
    /// Whether the query projection can be answered from the index keys alone.
    pub covering: bool,
    /// Whether the index provides the requested sort order.
    pub provides_sort: bool,
}

/// TODO(M4): enumerate indexes for a collection and score candidates.
pub fn candidates(_indexes: &[IndexSpec]) -> Vec<IndexCandidate> {
    todo!("M4: index candidate enumeration + costing")
}
