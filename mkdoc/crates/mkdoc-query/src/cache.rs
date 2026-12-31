//! Plan cache + dependency-invalidated result cache (+ semantic result cache M12).
//!
//! TODO(M4):
//! - `PlanCache`: key = normalized command shape + collection epoch + stats version
//!   + session settings (collation, timezone); bounded LRU; invalidation on DDL/
//!   ANALYZE/option change.
//! - `ResultCache`: only cache heavy shapes (aggregations, top-K, joins, vector/text
//!   search); key includes query + snapshot compatibility; dependency set = touched
//!   collections + epochs; invalidate when any dependency's epoch advances; deep-copy
//!   results on hit; byte budget + eviction; skip when result > 2048 rows.
//! - M12: `SemanticCache`: embedding of query text -> cached results by similarity
//!   threshold with tenant/collection isolation and explicit invalidation.

use mkdoc_core::Result;

#[derive(Debug, Default)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

pub struct ResultCache;

impl ResultCache {
    /// TODO(M4): lookup with dependency validation.
    pub fn get(&self, _key: &str) -> Result<Option<Vec<u8>>> {
        todo!("M4: result cache get")
    }

    /// TODO(M4): insert with dependencies + size accounting.
    pub fn insert(&mut self, _key: String, _value: Vec<u8>, _deps: Vec<(String, u64)>) {
        todo!("M4: result cache insert")
    }
}
