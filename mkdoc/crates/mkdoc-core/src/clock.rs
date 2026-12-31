//! Clocks: wall-clock abstraction for testability, and a Hybrid Logical Clock (HLC)
//! for multi-region ordering / change-stream resume tokens.
//!
//! TODO: real HLC implementation (wall_ms, logical, max_drift_ms), update on
//! send/receive, persist last-seen on disk to avoid clock regression.
//! TODO: in tests use `ManualClock` to drive time (MVCC GC, TTL, timeouts).

use std::time::{SystemTime, UNIX_EPOCH};

pub trait Clock: Send + Sync {
    /// Milliseconds since Unix epoch.
    fn now_ms(&self) -> i64;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }
}

/// Hybrid logical clock. Ordering across regions = (wall_ms, logical).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct Hlc {
    pub wall_ms: u64,
    pub logical: u32,
}

impl Hlc {
    pub fn new(wall_ms: u64, logical: u32) -> Self {
        Hlc { wall_ms, logical }
    }
    /// TODO: tick against local clock; `update(remote)` to merge on receive.
    pub fn tick(&mut self, _now_ms: u64) -> Hlc {
        todo!("M8: HLC tick/update")
    }
}
