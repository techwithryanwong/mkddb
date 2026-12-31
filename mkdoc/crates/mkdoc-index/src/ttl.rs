//! TTL index sweeper: delete documents `expireAfterSeconds` after a date field.
//!
//! TODO(M3): periodic task (e.g. every 60s, configurable) scans TTL index range
//! (expiry <= now), batch-deletes expired docs via the normal delete path (so
//! change streams/oplog/indexes stay consistent); distributed coordination (only
//! primary sweeps / shard owner sweeps); metrics (expired docs, sweep duration);
//! restrictions (compound indexes cannot be TTL; field must be date).

use mkdoc_core::Result;

pub struct TtlSweeper {
    /// Sweep interval and batch size.
    pub interval_ms: u64,
    pub batch_size: usize,
}

impl TtlSweeper {
    /// TODO(M3): run one sweep against the collection TTL index at `now_ms`.
    pub fn sweep(&mut self, _now_ms: i64) -> Result<u64> {
        todo!("M3: TTL sweep, returns deleted count")
    }
}
