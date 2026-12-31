//! Checkpoint coordination between storage and WAL.
//!
//! TODO(M1):
//! - Trigger periodically (time / WAL size / dirty page threshold)
//! - Quiesce? No: capture a consistent LSN; flush all pages dirty up to LSN
//! - Persist manifest with checkpoint LSN (atomic: tmp + fsync + rename)
//! - Only then allow WAL segments below LSN to be deleted
//! - Crash between flush and manifest write: replay from previous checkpoint (safe)
//! - Metrics: checkpoint duration, WAL bytes, dirty page count

use mkdoc_core::{Lsn, Result};

#[derive(Debug, Clone, Copy, Default)]
pub struct Checkpoint {
    pub lsn: Lsn,
}

pub trait Checkpointable: Send + Sync {
    /// Flush all state up to `lsn` to stable storage.
    fn flush_up_to(&self, lsn: Lsn) -> Result<()>;
    /// Current persisted checkpoint.
    fn last_checkpoint(&self) -> Checkpoint;
}

pub struct CheckpointCoordinator;

impl CheckpointCoordinator {
    /// TODO(M1): run one checkpoint cycle.
    pub fn run_once(_storage: &dyn Checkpointable, _target: Lsn) -> Result<Checkpoint> {
        todo!("M1: checkpoint cycle")
    }
}
