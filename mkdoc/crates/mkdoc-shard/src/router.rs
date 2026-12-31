//! Router: the client-facing sharded-cluster entry point (Mongo `mongos`-like).
//!
//! TODO(M9):
//! - namespace -> shard collection metadata (cached, versioned; invalidate on
//!   config epoch bump)
//! - target parsing: extract shard key values from find/insert/update/delete/
//!   aggregate; if present + equality/range -> prune shards (targeted)
//!   else scatter-gather to all shards
//! - merge: sorted/ordered cursors via k-way merge (skip/limit across shards),
//!   group/aggregate merge where possible (combine partial aggregates), or
//!   scatter then re-aggregate at router
//! - transactions: anchor shard chosen from first operation; coordinator forwards
//!   startTransaction/commit/abort; cross-shard 2PC via mkdoc-txn
//! - retry on `StaleConfig`/`ChunkNotFound` with metadata refresh and backoff
//! - change streams across shards: merged ordered stream using cluster time
//! - cursor management: expose cursors backed by per-shard sub-cursors
//! - write concern/replies merging (count, n, upserted, writeErrors)

use mkdoc_core::Result;

pub struct Router;

impl Router {
    /// TODO(M9): route a command to the relevant shard(s) and merge replies.
    pub fn dispatch(&self, _namespace: &str, _command: &str) -> Result<Vec<u8>> {
        todo!("M9: shard routing + reply merge")
    }
}
