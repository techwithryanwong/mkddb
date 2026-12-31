//! Bitmap index for low-cardinality fields (status, type, tenant, bool).
//!
//! TODO(M6): roaring bitmap per distinct value; bitmap AND/OR for multi-predicate
//! filters; fast cardinality and range-of-values merging; memory accounting;
//! compaction after deletes; integration with planner for equality + `$in`.

use mkdoc_core::Result;

use crate::spec::IndexSpec;
use crate::{Index, IndexKey, IndexStats, SlotRef};

pub struct BitmapIndex {
    pub spec: IndexSpec,
}

impl Index for BitmapIndex {
    fn spec(&self) -> &IndexSpec {
        &self.spec
    }
    fn insert(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M6: bitmap insert")
    }
    fn remove(&mut self, _key: &IndexKey, _doc: SlotRef) -> Result<()> {
        todo!("M6: bitmap remove")
    }
    fn lookup_eq(&self, _key: &IndexKey) -> Result<Vec<SlotRef>> {
        todo!("M6: bitmap lookup")
    }
    fn lookup_range(
        &self,
        _lo: std::ops::Bound<&IndexKey>,
        _hi: std::ops::Bound<&IndexKey>,
    ) -> Result<Vec<SlotRef>> {
        todo!("M6: bitmap range")
    }
    fn stats(&self) -> IndexStats {
        IndexStats::default()
    }
}
