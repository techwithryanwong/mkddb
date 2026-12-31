//! Hash index for O(1) equality + unique enforcement.
//!
//! TODO(M3): open-addressing or chained hash table persisted as fixed-size pages;
//! key hash = stable 64-bit hash (e.g. xxhash/blake3 truncated — pick in M3);
//! store full key for collision resolution; unique check on insert (with
//! pre-image-aware MVCC semantics); concurrent readers lock-free; growth by
//! incremental rehash or split-ordered buckets; tests for collision handling.

use mkdoc_core::Result;

use crate::key::IndexKey;
use crate::spec::IndexSpec;
use crate::{Index, IndexStats, SlotRef};

pub struct HashIndex {
    pub spec: IndexSpec,
}

impl Index for HashIndex {
    fn spec(&self) -> &IndexSpec {
        &self.spec
    }
    fn insert(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M3: hash insert (unique check)")
    }
    fn remove(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M3: hash remove")
    }
    fn lookup_eq(&self, _key: &IndexKey) -> Result<Vec<SlotRef>> {
        todo!("M3: hash lookup")
    }
    fn lookup_range(
        &self,
        _lo: std::ops::Bound<&IndexKey>,
        _hi: std::ops::Bound<&IndexKey>,
    ) -> Result<Vec<SlotRef>> {
        Err(mkdoc_core::Error::Unsupported(
            "range scan on hash index".into(),
        ))
    }
    fn stats(&self) -> IndexStats {
        IndexStats::default()
    }
}
