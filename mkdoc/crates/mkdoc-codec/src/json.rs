//! JSON <-> Document mapping: relaxed and extended JSON (`$oid`, `$date`,
//! `$numberLong`, `$numberDecimal`, `$binary`, `$regularExpression`).
//!
//! TODO(M2): implement with `serde_json` (preserve field order via
//! `serde_json::value::RawValue` or custom parser). Used by CLI, import/export,
//! REST API, and `_doc` storage canonicalization if JSON is chosen as the stored form.
//!
//! NOTE: decide the canonical stored form of `_doc` in M2: BSON bytes (smaller,
//! faster, full type fidelity) vs canonical JSON text. Recommendation: BSON bytes;
//! JSON only at API boundaries.

use mkdoc_core::Result;

use crate::doc::Document;

pub fn to_relaxed_json(_doc: &Document) -> Result<String> {
    todo!("M2: Document -> relaxed JSON")
}

pub fn to_extended_json(_doc: &Document) -> Result<String> {
    todo!("M2: Document -> extended JSON")
}

pub fn from_json(_text: &str) -> Result<Document> {
    todo!("M2: JSON -> Document (relaxed extended parsing)")
}
