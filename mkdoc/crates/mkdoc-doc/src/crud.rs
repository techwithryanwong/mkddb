//! CRUD operations at the document layer.
//!
//! Every op takes a session/transaction context (from `mkdoc-txn`). Autocommit ops
//! begin+commit a single-doc transaction automatically. `_id` is the clustered PK:
//! point lookups go straight to the id index (hash/B-tree mapped to slot).
//!
//! TODO(M2): implement all ops with:
//! - insert: `_id` validation/generation (ObjectId if missing), duplicate key ->
//!   `Error::DuplicateKey`, validator check, index maintenance (batched per statement)
//! - find: compiled filter + index choice (planner in mkdoc-query for generic queries;
//!   direct PK/index fast paths here), projection, sort, skip/limit, cursor batches
//! - update: filter re-evaluated on OCC retry; operators applied to the matched
//!   docs; unique index conflicts on update; `upsert` insert-on-miss; `multi` flag
//! - delete: filter + index selection; cascade? (collections have no FKs; graph
//!   edges are explicit docs)
//! - findAndModify: atomic single-doc read-modify-write under row lock / OCC
//! - bulkWrite: ordered/unordered with per-op error reporting
//! - countDocuments / estimatedDocumentCount (metadata/stats fast path)
//! - distinct (uses index when possible)
//! - retryable writes: session id + txn number dedup table (see mkdoc-protocol)
//!
//! Index maintenance: collect index deltas per statement and apply them in one
//! batched pass (one lock acquisition per index), bounded delta overlay then
//! background merge — same discipline as a fixed-row engine.

use mkdoc_core::{Result, Value};

#[derive(Debug, Clone, Default)]
pub struct FindOptions {
    pub projection: Option<String>,
    /// Encoded sort spec, e.g. `{"age": -1}`.
    pub sort: Option<String>,
    pub skip: u64,
    pub limit: u64,
    pub batch_size: u32,
    pub single_batch: bool,
    pub allow_disk_use: bool,
    pub max_time_ms: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct WriteResult {
    pub matched_count: u64,
    pub modified_count: u64,
    pub upserted_id: Option<Value>,
    pub inserted_ids: Vec<Value>,
    pub deleted_count: u64,
}

/// Placeholder for a parsed MQL filter (real type in `filters.rs`/`mkdoc-query`).
#[derive(Debug, Clone)]
pub struct FilterExpr(pub String);

pub struct CollectionHandle;

impl CollectionHandle {
    /// TODO(M2): implement insert/update/delete/find entry points.
    pub fn insert_one(&self, _doc: crate::collection::Collection, _new_doc: &str) -> Result<Value> {
        todo!("M2: insertOne")
    }

    pub fn find(&self, _opts: &FindOptions) -> Result<Vec<String>> {
        todo!("M2: find with cursor batching")
    }
}
