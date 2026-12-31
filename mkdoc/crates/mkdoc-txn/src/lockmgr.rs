//! Row/slot lock manager with wait-for graph deadlock detection.
//!
//! TODO(M1):
//! - lock table: (collection_id, slot) -> holders + waiters queue
//! - modes: shared / exclusive; upgrade rules
//! - wait-for edges (waiter -> holder), cycle detection on each wait -> abort victim
//!   with `Error::Deadlock`; timeout -> `Error::LockTimeout`
//! - lock release on commit/abort; lock lifetime tied to transaction
//! - avoid global lock in the hot path: shard the lock table by hash(slot)
//! - MVCC reads generally do not lock; only write-write conflicts use locks

use mkdoc_core::Result;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
    Shared,
    Exclusive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LockKey {
    pub collection: u64,
    pub slot: u64,
}

pub struct LockManager;

impl LockManager {
    /// TODO(M1): acquire (blocking with timeout + deadlock detection).
    pub fn acquire(
        &self,
        _txn: mkdoc_core::TxnId,
        _key: LockKey,
        _mode: LockMode,
        _timeout: Duration,
    ) -> Result<()> {
        todo!("M1: lock acquisition")
    }

    /// TODO(M1): release all locks held by `txn`.
    pub fn release_all(&self, _txn: mkdoc_core::TxnId) {
        todo!("M1: release locks")
    }
}
