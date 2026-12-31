//! Persistent B+tree index (ordered path index, compound, covering, reverse scans).
//!
//! TODO(M3): implement on-disk B+tree:
//! - 4 KiB pages, fanout tuned for key size; page checksums
//! - keys = encoded tuple (see `key.rs`); values = slot ref list (or inline when small)
//! - split/merge/rebalance; bulk-load for index builds (sorted input)
//! - prefix compression (optional), prefix scans for compound indexes
//! - covering scans: return key fields directly without fetching the document
//! - reverse scan for DESC order
//! - page cache integration; pinned pages; latch-free reads via copy-on-write pages
//! - persisted header with root page, height, key schema version
//! - online updates via the index delta overlay in `mkdoc-doc` (bounded overlay
//!   merges into this tree in the background)
//!
//! Planned tests: B+tree invariant checker on random insert/delete sequences,
//! differential scan order vs sorted vec, crash-recovery after page rewrite.

use mkdoc_core::Result;

use crate::key::IndexKey;
use crate::spec::IndexSpec;
use crate::{Index, IndexStats, SlotRef};

pub struct BTreeIndex {
    pub spec: IndexSpec,
    // TODO(M3): root page, height, page store handle, etc.
}

impl BTreeIndex {
    /// TODO(M3): open or create the tree file.
    pub fn open(_spec: IndexSpec, _path: &std::path::Path) -> Result<Self> {
        todo!("M3: BTreeIndex::open")
    }
}

impl Index for BTreeIndex {
    fn spec(&self) -> &IndexSpec {
        &self.spec
    }
    fn insert(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M3: btree insert")
    }
    fn remove(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M3: btree remove")
    }
    fn lookup_eq(&self, _key: &IndexKey) -> Result<Vec<SlotRef>> {
        todo!("M3: btree point lookup")
    }
    fn lookup_range(
        &self,
        _lo: std::ops::Bound<&IndexKey>,
        _hi: std::ops::Bound<&IndexKey>,
    ) -> Result<Vec<SlotRef>> {
        todo!("M3: btree range scan")
    }
    fn stats(&self) -> IndexStats {
        IndexStats::default()
    }
}
