//! Page cache / buffer pool: bounded LRU/CLOCK eviction with pinning, plus hints
//! for direct I/O (bypass cache for large sequential scans to avoid pollution).
//!
//! TODO(M1): implement a sharded cache (per-core shards, no global lock) keyed by
//! (collection_id, page_no); pin/unpin for readers; dirty page tracking for
//! checkpoints; hit/miss/eviction metrics; tests for eviction correctness and
//! concurrency (no deadlocks).

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageKey {
    pub collection: u64,
    pub page_no: u64,
}

pub struct PageCache {
    pub capacity_bytes: usize,
}

impl PageCache {
    pub fn new(capacity_bytes: usize) -> Self {
        PageCache { capacity_bytes }
    }

    /// TODO(M1): fetch a page or load via closure; returns pinned handle.
    pub fn get_or_load(
        &self,
        _key: PageKey,
        _load: &dyn Fn() -> Result<Vec<u8>>,
    ) -> Result<Vec<u8>> {
        todo!("M1: page cache get/insert")
    }

    pub fn insert(&self, _key: PageKey, _page: Vec<u8>) {
        todo!("M1: page cache insert + eviction")
    }
}
