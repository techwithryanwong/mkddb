//! Statistics catalog: per-collection and per-field stats used by the optimizer.
//!
//! Collected by `analyze(collection)`:
//! - doc count, avg doc size, size histogram by tier
//! - per indexed field: NDV (distinct values), null/missing counts, MCV (most common
//!   values + frequencies), equi-depth histogram (bounds + counts), min/max
//! - sampled for large collections (deterministic sampling for reproducibility)
//! - persisted in `stats.json` per collection; invalidated/refreshed after
//!   configurable write delta (lazy auto-analyze on query, bounded)
//!
//! TODO(M4): implement `analyze` (bounded-memory sampling, exact for small
//! collections), `selectivity(field, predicate) -> f64`, `estimate_group_card`.

use mkdoc_core::Result;

#[derive(Debug, Clone, Default)]
pub struct FieldStats {
    pub ndv: u64,
    pub null_count: u64,
    pub min: Option<Vec<u8>>,
    pub max: Option<Vec<u8>>,
    pub mcv: Vec<(Vec<u8>, f64)>,
    pub histogram_bounds: Vec<Vec<u8>>,
    pub histogram_counts: Vec<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct CollectionStats {
    pub doc_count: u64,
    pub avg_doc_size: f64,
    pub fields: Vec<(String, FieldStats)>,
}

pub trait StatsCatalog: Send + Sync {
    fn collection_stats(&self, collection: &str) -> Option<CollectionStats>;
}

/// TODO(M4): implement sampling + persistence.
pub struct StatsStore;

impl StatsStore {
    pub fn analyze(&mut self, _collection: &str, _sample_size: usize) -> Result<CollectionStats> {
        todo!("M4: ANALYZE with bounded-memory sampling")
    }
}
