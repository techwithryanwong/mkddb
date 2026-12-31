//! Retention policies and downsampling rollups.
//!
//! TODO(M10):
//! - retention: `{ expireAfterSeconds }` or per-granularity expiry; drop whole
//!   bucket docs whose max_time < now - retention (cheap metadata delete, no
//!   per-point delete); background job with jitter
//! - downsampling: materialized rollup collections (e.g. avg/sum/min/max/percentile
//!   over 1m/1h/1d windows) built incrementally as buckets seal; query rewriter can
//!   pick a rollup matching the requested range + granularity
//! - late data handling for rollups (recompute affected window)

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct RetentionPolicy {
    pub expire_after_secs: u64,
    pub bucket_granularity: String,
}

pub struct RetentionJob;

impl RetentionJob {
    /// TODO(M10): drop expired buckets; returns buckets dropped.
    pub fn run(&mut self, _now_ms: i64) -> Result<u64> {
        todo!("M10: retention drop")
    }
}
