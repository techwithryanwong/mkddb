//! Sort specifications: direction per path, collation, array sort semantics,
//! and mapping to index-provided order / top-K heap.
//!
//! TODO(M2/M4): parse sort doc `{"a": 1, "b": -1}` into `Vec<(Path, SortDir)>`;
//! comparator using BSON order + collation; multiple keys on array fields error
//! like Mongo; planner detects when an index satisfies the sort (prefix/direction)
//! and avoids a blocking sort; top-K heap when `limit` is present.

use mkdoc_core::Result;

#[derive(Debug, Clone, Default)]
pub struct SortSpec {
    pub raw: Option<String>,
}

impl SortSpec {
    /// TODO(M2): parse sort spec.
    pub fn parse(_raw: &str) -> Result<SortSpec> {
        todo!("M2: parse sort spec")
    }
}
