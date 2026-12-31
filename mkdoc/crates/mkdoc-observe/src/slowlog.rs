//! Slow query log + query profiler.
//!
//! TODO(M12):
//! - ring buffer of recent slow queries: shape hash, remote, namespace, duration,
//!   rows examined, keys examined, plan summary, error, timestamp
//! - configurable threshold (`slowms`) and sample rate (`sampleRate`), per-DB
//! - profiler levels (off/slow/all) with capped collection `system.profile`
//! - aggregation of query shapes: total count, mean/p99 latency, rows examined
//!   per returned row (index advisor input)

use mkdoc_core::Result;

#[derive(Debug, Clone, Default)]
pub struct SlowQueryEntry {
    pub shape_hash: u64,
    pub namespace: String,
    pub duration_ms: u64,
    pub rows_examined: u64,
    pub rows_returned: u64,
    pub plan_summary: String,
}

pub struct SlowLog;

impl SlowLog {
    /// TODO(M12): record if above threshold / sampled.
    pub fn record(&mut self, _entry: SlowQueryEntry) {}
}
