//! Group commit: concurrent commits queue behind a leader that writes and fsyncs
//! once per batch, then wakes all waiters.
//!
//! TODO(M1):
//! - `CommitRequest { payload, durability, completion: oneshot }`
//! - leader/follower election with a mutex + condvar (or atomic queue)
//! - batching: drain up to `max_batch` or wait up to `max_delay` (tier dependent)
//! - Strict tier: batch of 1 with fsync per commit
//! - Fast tier: background sync thread every ~10ms; commits ack after write, not sync
//! - Ephemeral: no fsync at all
//! - metrics: batch size histogram, fsync latency, queue depth, commit latency
//! - durability barrier ordering must match commit assignment order (commit sequencer)
//!
//! Planned tests: c=1 vs c=64 throughput scaling, fsync-count assertion
//! (≤ batches, not per commit), latency p99 under load.

use mkdoc_core::{DurabilityLevel, Lsn, Result};
use std::time::Duration;

pub struct BatchConfig {
    pub max_batch_records: usize,
    pub max_delay: Duration,
}

impl Default for BatchConfig {
    fn default() -> Self {
        BatchConfig {
            max_batch_records: 256,
            max_delay: Duration::from_millis(2),
        }
    }
}

pub struct GroupCommitter {
    pub config: BatchConfig,
    // TODO(M1): queue, leader state, background sync thread, shutdown flag
}

impl GroupCommitter {
    /// TODO(M1): enqueue a commit payload and wait until it is durable per `level`.
    pub fn commit(&self, _payload: Vec<u8>, _level: DurabilityLevel) -> Result<Lsn> {
        todo!("M1: group commit submit")
    }
}
