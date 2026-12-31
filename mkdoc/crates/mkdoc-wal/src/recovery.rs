//! WAL recovery: scan segments from the last checkpoint LSN, decode frames until
//! the first torn/corrupt tail, stop there (truncate tail), build the committed
//! transaction set + undo info, and hand replay actions to storage.
//!
//! TODO(M1):
//! - `RecoveryReport { replayed_records, replayed_txns, truncated_tail_bytes,
//!    first_lsn, last_lsn }`
//! - distinguish: torn tail (truncate silently) vs mid-log corruption (surface
//!    `Corrupt`, never silently skip)
//! - two-pass for tx atomicity if needed (or buffer pending tx until commit marker)
//! - parallel replay across WAL streams
//! - property test: for every prefix of a WAL write sequence, recovery yields the
//!   same committed state as re-running the committed prefix.

use mkdoc_core::Result;

#[derive(Debug, Default, Clone)]
pub struct RecoveryReport {
    pub replayed_records: u64,
    pub replayed_txns: u64,
    pub truncated_tail_bytes: u64,
}

/// TODO(M1): scan + decode + dispatch to a target implementing `WalTarget`.
pub fn recover(_wal_dir: &std::path::Path, _since_lsn: mkdoc_core::Lsn) -> Result<RecoveryReport> {
    todo!("M1: WAL recovery")
}
