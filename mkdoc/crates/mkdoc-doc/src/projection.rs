//! Projection: include/exclude, `_id` special-casing, `$slice`, `$elemMatch`,
//! and (M4) aggregation-expression computed fields.
//!
//! Rules (Mongo-compatible):
//! - inclusion vs exclusion cannot be mixed except `_id: 0` with inclusions
//! - empty projection = full document
//! - positional `$` projection (later)
//! - `$slice` on arrays (positive/negative/take-skip)
//!
//! TODO(M2): implement projection tree + apply; covered-index projection pushdown
//! in the planner (projection served from index keys without fetching doc).

use mkdoc_core::Result;

use mkdoc_codec::Document;

#[derive(Debug, Clone, Default)]
pub struct Projection {
    /// Serialized projection spec.
    pub raw: Option<String>,
}

impl Projection {
    pub fn apply(&self, _doc: &Document) -> Result<Document> {
        todo!("M2: projection apply")
    }
}
