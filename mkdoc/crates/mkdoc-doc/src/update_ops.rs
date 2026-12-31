//! Update operators.
//!
//! Supported operators:
//! `$set`, `$unset`, `$inc`, `$mul`, `$min`, `$max`, `$rename`, `$setOnInsert`,
//! `$currentDate`, `$bit`, `$push` (with `$each`,`$slice`,`$sort`,`$position`),
//! `$pop`, `$pull`, `$pullAll`, `$addToSet` (`$each`).
//! Pipeline updates (aggregation pipeline as update) — M4.
//!
//! TODO(M2): implement path-based mutation with full Mongo semantics:
//! - errors: field conflict (two operators on same path), cannot create field in
//!   scalar, `$` positional operator (later), array index out of range grows array
//! - `$inc` numeric promotion rules (int overflow -> long/double as Mongo does)
//! - `$currentDate` `{ $type: "timestamp"|"date" }`
//! - `$push` modifiers order of application (position, sort, slice)
//! - returns `(new_doc, modified: bool)`; dirty-path list for incremental index
//!   maintenance (only touch indexes whose paths intersect dirty fields)
//!
//! Planned tests: table-driven operator semantics vs Mongo reference outputs;
//! nested path fuzzing.

use mkdoc_core::Result;

use mkdoc_codec::Document;

#[derive(Debug, Clone)]
pub struct UpdateSpec {
    /// Serialized update document or pipeline. Real representation parsed in M2.
    pub raw: String,
}

impl UpdateSpec {
    /// TODO(M2): apply to `doc`, returning whether anything changed.
    pub fn apply(&self, _doc: &mut Document) -> Result<bool> {
        todo!("M2: apply update operators")
    }
}
