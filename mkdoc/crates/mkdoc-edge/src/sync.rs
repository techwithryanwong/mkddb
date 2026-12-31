//! Sync protocol between edge clients and server.
//!
//! Design:
//! - scopes: collection + optional filter/query defining what a client syncs
//! - client -> server: `push` batch (mutations with client ids, versions,
//!   idempotency keys) since `last_checkpoint`; server applies with conflict
//!   resolution and returns accepted/rejected/resolved mutations + new checkpoint
//! - server -> client: `pull` from server change log since `checkpoint` (oplog
//!   entries compressed, paginated); client applies with same resolver
//! - checkpoints: opaque tokens (server HLC + offset); resume safe/idempotent
//! - auth: per-scope token with read/write permissions; tenant isolation
//! - batching and backpressure; max batch bytes; conflict stats/metrics
//!
//! TODO(M11): implement message encoding (CBOR/BSON/JSON choose in M11), server
//! handler in mkdoc-server, client in SDK; test: two offline clients converge.

use mkdoc_core::Result;

#[derive(Debug, Clone, Default)]
pub struct SyncScope {
    pub collections: Vec<String>,
    /// Optional filter predicate.
    pub filter: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct SyncBatch {
    pub checkpoint: Vec<u8>,
    pub mutations: Vec<Vec<u8>>,
}

pub struct SyncSession;

impl SyncSession {
    /// TODO(M11): process a push batch, return ack + new checkpoint.
    pub fn push(&mut self, _batch: SyncBatch) -> Result<SyncBatch> {
        todo!("M11: sync push")
    }

    /// TODO(M11): pull changes after `checkpoint` (up to max_bytes / max_ops).
    pub fn pull(&mut self, _checkpoint: &[u8], _max_bytes: usize) -> Result<SyncBatch> {
        todo!("M11: sync pull")
    }
}
