//! Cross-region async replication and global tables with per-field conflict
//! resolution strategies: LWW (default), max/min, merge, custom resolver (WASM in
//! M11), CRDT types (counters, OR-set, LWW-map), causal consistency tokens.
//!
//! TODO(M8/M11):
//! - region topology: local primary + remote replicas, async apply with lag tracking
//! - conflict detection: version vectors / HLC + origin region on each write
//! - per-collection policy config; deterministic tie-break for LWW
//! - causal consistency: client carries a token (map region->clock); reads wait
//!   until region has applied at least that clock
//! - anti-entropy/repair: merkle/hash ranges to detect divergence and repair

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConflictPolicy {
    #[default]
    Lww,
    Max,
    Min,
    MergeMap,
    Custom,
}

pub struct GlobalTable;

impl GlobalTable {
    /// TODO(M8): resolve a conflict between local and remote versions.
    pub fn resolve(_policy: ConflictPolicy, _local: &[u8], _remote: &[u8]) -> Result<Vec<u8>> {
        todo!("M8: conflict resolution")
    }
}
