//! Optimistic concurrency control validation for single-doc / txn commits.
//!
//! TODO(M1): `_ver` per slot; update path reads version, computes new doc, commit
//! succeeds iff version unchanged AND slot not locked by another writer. On conflict
//! return `Error::Conflict` (client retry for findAndModify/update with filter is
//! handled in `mkdoc-doc` by re-evaluating the filter on retry).

use mkdoc_core::Result;

#[derive(Debug, Default, Clone)]
pub struct ReadSet {
    /// (collection_id, slot) -> version observed.
    pub observed: Vec<((u64, u64), u64)>,
}

#[derive(Debug, Default, Clone)]
pub struct WriteSet {
    /// (collection_id, slot) -> new version.
    pub writes: Vec<((u64, u64), u64)>,
}

pub struct OccValidator;

impl OccValidator {
    /// TODO(M1): validate read set versions unchanged and write set version-free.
    pub fn validate(_reads: &ReadSet, _writes: &WriteSet) -> Result<()> {
        todo!("M1: OCC validation")
    }
}
