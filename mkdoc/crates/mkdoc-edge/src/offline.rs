//! Offline mutation queue and reconnect logic for edge clients.
//!
//! TODO(M11):
//! - append-only local queue of pending mutations (`{client_id, op_id, op, doc,
//!   base_version, retries, created_at}`) persisted in a system collection
//! - idempotency: server dedups by (client_id, op_id)
//! - sync loop: push batches in order; on conflict resolve locally (rebase) or
//!   surface to app callback for custom resolution
//! - exponential backoff with jitter; network detection via sync errors; bounded
//!   queue size with app notification / compacting strategy (e.g. keep latest
//!   update per doc when safe)
//! - causal ordering: a client's subsequent reads see its pending writes (local
//!   overlay over synced state)

#[derive(Debug, Clone)]
pub struct PendingOp {
    pub client_id: u64,
    pub op_id: u64,
    pub payload: Vec<u8>,
    pub retries: u32,
}

pub struct OfflineQueue {
    pub ops: Vec<PendingOp>,
}

impl OfflineQueue {
    /// TODO(M11): enqueue and persist.
    pub fn enqueue(&mut self, _op: PendingOp) {
        todo!("M11: offline queue enqueue")
    }
}
