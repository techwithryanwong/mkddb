//! Heat-based tiering between hot / warm / cold.
//!
//! TODO(M10):
//! - per-doc heat score updated on read/write: decayed access count + recency
//!   (exponentially weighted, no per-access allocation; maybe a small sketch)
//! - placement policy: hot if size <= hot_max && heat >= promote_threshold;
//!   warm if size > hot_max || heat in mid band; cold if cold_after / size > warm_max
//! - background job batch-migrates docs: read from source tier, write to dest,
//!   atomically flip `MovedToWarm`/location pointer, update indexes, schedule
//!   source space reclamation
//! - hysteresis to avoid thrashing; pin docs being read by active snapshots
//! - metrics: docs per tier, bytes per tier, migration rate

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct TierPolicy {
    pub hot_max_bytes: usize,
    pub promote_heat: f64,
    pub demote_heat: f64,
    pub cold_after_reads: u64,
}

impl Default for TierPolicy {
    fn default() -> Self {
        TierPolicy {
            hot_max_bytes: 16 * 1024,
            promote_heat: 0.7,
            demote_heat: 0.2,
            cold_after_reads: 0,
        }
    }
}

pub struct TieringJob;

impl TieringJob {
    /// TODO(M10): run one bounded batch of re-tiering decisions.
    pub fn run_batch(&mut self) -> Result<()> {
        todo!("M10: tiering batch")
    }
}
