//! Multi-key index: indexes each element of an array field (Mongo-style).
//!
//! Semantics:
//! - For doc `{tags: ["a","b","a"]}` index entries for "a","b" only (dedup per doc).
//! - Scalar field values index as a single entry (same as normal path index).
//! - Nested arrays/objects: `items.sku` fans out over items.
//! - Bounds: queries like `{tags: {$in: [...]}}` or `$elemMatch` become index unions;
//!   sorted queries mixing array fields need care (Mongo limits compound multikey).
//! TODO(M3): key extraction from doc -> Vec<IndexKey>; bounds classification for
//! `$elemMatch`/`$in` (planner in mkdoc-query); dedup via small set per doc.

use mkdoc_core::Result;

use crate::key::IndexKey;
use crate::spec::IndexSpec;
use crate::{Index, IndexStats, SlotRef};

pub struct MultiKeyIndex {
    pub spec: IndexSpec,
    /// Backing ordered structure (usually a B+tree). TODO(M3): make generic concrete.
    pub inner: crate::btree::BTreeIndex,
}

impl Index for MultiKeyIndex {
    fn spec(&self) -> &IndexSpec {
        &self.spec
    }
    fn insert(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M3: multikey insert (one entry per array elem, dedup)")
    }
    fn remove(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M3: multikey remove")
    }
    fn lookup_eq(&self, _key: &IndexKey) -> Result<Vec<SlotRef>> {
        todo!("M3: multikey equality lookup")
    }
    fn lookup_range(
        &self,
        _lo: std::ops::Bound<&IndexKey>,
        _hi: std::ops::Bound<&IndexKey>,
    ) -> Result<Vec<SlotRef>> {
        todo!("M3: multikey range lookup")
    }
    fn stats(&self) -> IndexStats {
        IndexStats::default()
    }
}
