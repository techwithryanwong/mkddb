//! Background maintenance: tombstone vacuum, hot file compaction (pack live docs),
//! warm block rewrites, LSM compaction (optional storage mode), index compaction.
//!
//! TODO(M1): vacuum/compact for hot tier, coordinated with MVCC GC (respect oldest
//! active snapshot) and index remapping (slot moves require index rebuild/update).
//! TODO(M10): LSM mode: memtable -> SSTable flush, leveled/tiered compaction.
//! All jobs: throttled I/O, resumable after restart, metrics, yield points.

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenanceJob {
    VacuumTombstones,
    CompactHot,
    CompactWarm,
    CompactIndexes,
    LsmCompaction,
}

pub struct MaintenanceScheduler;

impl MaintenanceScheduler {
    /// TODO(M1): run due jobs with I/O throttling and snapshot awareness.
    pub fn run_due(&mut self) -> Result<Vec<MaintenanceJob>> {
        todo!("M1: maintenance scheduler")
    }
}
