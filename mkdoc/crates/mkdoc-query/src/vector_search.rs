//! `$vectorSearch` and hybrid search execution.
//!
//! M6 responsibilities:
//! - parse stage: `queryVector`, `path` (auto-indexed field), `limit` (k),
//!   `numCandidates` (HNSW ef override), `filter` (metadata predicate)
//! - index selection: find vector index on `path` (and optional filter fields);
//!   planner estimates filter selectivity from stats -> choose pre-filter vs
//!   post-filter; pre-filter builds allowed-slot set (bitmap from bitmap/btree index)
//! - hybrid: run vector search + BM25 text search, fuse with RRF (k=60 default,
//!   configurable weights) when `$search` stage is also present / `scoreDetails`
//! - rerank hook (optional cross-encoder UDF later)
//! - returns `score` metadata field; `$meta`/projection access like Mongo

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct VectorSearchSpec {
    pub index: String,
    pub query: Vec<f32>,
    pub k: usize,
    pub num_candidates: usize,
    /// Encoded MQL filter predicate (applied pre/post filter by plan).
    pub filter: Option<String>,
}

/// TODO(M6): execute a vector search stage against a snapshot.
pub fn execute(_spec: &VectorSearchSpec) -> Result<Vec<mkdoc_index::vector::VectorHit>> {
    todo!("M6: vector search execution with filter pushdown")
}
