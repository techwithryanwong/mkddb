//! Per-collection durability levels.
//!
//! `Balanced` is the default. Tiers map to WAL fsync strategy in `mkdoc-wal`.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DurabilityLevel {
    /// Fsync on every commit (strictest, slowest).
    Strict,
    /// Group commit batching (shared fsync per batch), ~1ms latency. Default.
    #[default]
    Balanced,
    /// Background fsync every ~10ms (Redis everysec-style), bounded loss window.
    Fast,
    /// No fsync: cache/ephemeral collections only.
    Ephemeral,
}

impl DurabilityLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            DurabilityLevel::Strict => "strict",
            DurabilityLevel::Balanced => "balanced",
            DurabilityLevel::Fast => "fast",
            DurabilityLevel::Ephemeral => "ephemeral",
        }
    }
}
