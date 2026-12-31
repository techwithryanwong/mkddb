//! `Document`: ordered field map with cached encoded size and optional field index.
//!
//! Design notes:
//! - Order matters for BSON round-trip; use an insertion-ordered map.
//! - Store a lazily built `field -> index` map for O(1) top-level lookups on
//!   documents with many fields; small docs (<= 8 fields) linear scan is faster.
//! - Cache encoded BSON size so `hot` size-class selection does not re-encode.
//!
//! TODO(M2): implement using a small-vec / indexmap (zero external deps for stub;
//! add dep in M2). Implement:
//!   - insert/get/get_mut/remove with path support (`Path`)
//!   - `encoded_size()` and `is_valid_id()` helpers
//!   - canonical field order option (for deterministic hashing / `$jsonSchema`)
//!   - deep clone (copy-on-write `Arc` for pre-images could avoid copies in MVCC)

use mkdoc_core::Value;

/// Ordered document. `fields` preserves insertion order.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Document {
    pub fields: Vec<(String, Value)>,
}

impl Document {
    pub fn new() -> Self {
        Document { fields: Vec::new() }
    }

    pub fn from_pairs(fields: Vec<(String, Value)>) -> Self {
        Document { fields }
    }

    /// TODO(M2): implement (linear or indexed).
    pub fn get(&self, _path: &str) -> Option<&Value> {
        todo!("M2: Document::get with dotted path + array index")
    }

    /// TODO(M2): implement nested set creating intermediate docs/arrays.
    pub fn set(&mut self, _path: &str, _value: Value) {
        todo!("M2: Document::set")
    }

    /// TODO(M2): implement nested unset, returning whether removed.
    pub fn unset(&mut self, _path: &str) -> bool {
        todo!("M2: Document::unset")
    }

    /// TODO(M2): encoded BSON size cache; must be invalidated on mutation.
    pub fn encoded_size(&self) -> usize {
        todo!("M2: cached BSON size")
    }
}
