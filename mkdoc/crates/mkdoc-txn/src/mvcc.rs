//! Multi-version concurrency control.
//!
//! TODO(M1): design the version chain representation:
//! - Option A: per-slot inline history array in `.hist` (pre-images) + version index
//! - Option B: in-memory version map guarded per shard
//! Pick based on memory overhead for 1M docs × versions; document in code.
//!
//! Invariants:
//! - A reader with snapshot `read_ts` sees the newest version with `commit_ts <= read_ts`.
//! - A commit assigns `commit_ts` from the commit sequencer (monotonic) and makes
//!   versions visible atomically.
//! - GC can drop versions whose `commit_ts` < oldest active snapshot and that are
//!   not the latest.

use mkdoc_core::{Result, TxnId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct CommitTs(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Snapshot {
    pub read_ts: CommitTs,
    /// TODO: track active txn list for serializable/SSI conflict validation.
    pub txn_id: Option<TxnId>,
}

#[derive(Debug, Clone)]
pub struct Version {
    pub commit_ts: CommitTs,
    pub txn_id: TxnId,
    /// Slot this version belongs to (in storage).
    pub slot: u64,
    /// Pre-image for rollback/older-snapshot reads; None when compacted.
    pub pre_image: Option<Vec<u8>>,
    /// The row was deleted by this version.
    pub deleted: bool,
}

/// Registry of active reader snapshots; drives GC safety.
pub struct SnapshotRegistry;

impl SnapshotRegistry {
    /// TODO(M1): register snapshot -> RAII guard that unregisters on drop; track
    /// oldest active read_ts; expose `safe_gc_ts()`.
    pub fn register_current() -> Result<Snapshot> {
        todo!("M1: snapshot registration")
    }

    pub fn safe_gc_ts(&self) -> CommitTs {
        todo!("M1: oldest active snapshot")
    }
}

/// Visibility check: is `version_commit_ts` visible to snapshot `read_ts`?
pub fn visible(_version_commit_ts: CommitTs, _snapshot: Snapshot) -> bool {
    todo!("M1: MVCC visibility")
}
