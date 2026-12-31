//! Approximate structures: per-block bloom filters (skip blocks without a key),
//! zone maps / min-max summaries, and hash-based membership sketches.
//!
//! TODO(M6): bloom (sizing from expected entries/false-positive rate),
//! zone map per block per column, serialization; used by warm-tier scans and
//! index block pruning.

#[derive(Debug, Clone)]
pub struct ZoneMap {
    pub min: Vec<u8>,
    pub max: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct BloomFilter {
    pub bits: Vec<u64>,
    pub k: u8,
}

impl BloomFilter {
    pub fn new(_expected_items: usize, _fp_rate: f64) -> Self {
        todo!("M6: bloom sizing")
    }
    pub fn insert(&mut self, _key: &[u8]) {
        todo!("M6: bloom insert")
    }
    pub fn might_contain(&self, _key: &[u8]) -> bool {
        todo!("M6: bloom query")
    }
}
