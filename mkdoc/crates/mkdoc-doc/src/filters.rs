//! MQL filter parsing and evaluation.
//!
//! Supported operators (M2/M4):
//! - comparison: `$eq $ne $gt $gte $lt $lte $in $nin`
//! - logical: `$and $or $nor $not`
//! - element: `$exists $type`
//! - evaluation: `$regex` (options i/m/s/x), `$mod`, `$expr` (aggregation expression)
//! - array: `$all $elemMatch $size`
//! - bitwise: `$bitsAllSet $bitsAnySet $bitsAllClear $bitsAnyClear` (later)
//! - `$text` (M6), `$near`/`$geoWithin`/`$geoIntersects` (M6), `$where` (not supported)
//!
//! Semantics to get right (differential-tested against Mongo):
//! - array field matches if any element matches a scalar predicate
//! - `$ne`/`$nin` on arrays must check no element matches
//! - missing vs null distinctions for `$exists`, `$eq: null`, `$type`
//! - dotted paths through arrays (fan-out), numeric indexes
//! - BSON type comparison order, numeric cross-type equality (1 == 1.0 == 1L)
//! - collation-aware string comparisons when index/collection has collation
//!
//! The evaluator is compiled into a closure tree (or bytecode VM) once per query;
//! a raw-BSON fast path avoids full decode for simple predicates.

use mkdoc_core::Result;

/// TODO(M2): replace with a parsed filter tree; this is a placeholder.
#[derive(Debug, Clone)]
pub struct Filter;

impl Filter {
    pub fn parse(_mql: &str) -> Result<Filter> {
        todo!("M2: parse MQL filter (use a JSON parser + operator validation)")
    }

    /// TODO(M2): evaluate against a decoded document.
    pub fn matches(&self, _doc: &mkdoc_codec::Document) -> Result<bool> {
        todo!("M2: filter evaluation")
    }
}
