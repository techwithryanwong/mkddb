//! MQL -> LogicalPlan frontend.
//!
//! Parses Mongo-style filter documents, projection, sort, and aggregation pipeline
//! JSON into `LogicalPlan`. This module only translates; it never touches storage.
//!
//! TODO(M4): implement:
//! - filter doc -> Plan predicate with operator validation and error messages
//! - `find` command: filter/projection/sort/skip/limit/batchSize/singleBatch/
//!   maxTimeMS/allowDiskUse/hint/collation/comment
//! - `aggregate` pipeline: stage-by-stage lowering (`$match,$project,$group,...`)
//! - expression language: `$field` paths, literals, `$cond,$ifNull,$switch`, math,
//!   string, date, array, type conversion, accumulators, window accumulators
//! - `$lookup` (`from, localField, foreignField, as`, pipeline form), `$unwind`
//! - `$facet`, `$bucket`, `$sortByCount`, `$replaceRoot`, `$sample`
//! - M6: `$search`, `$vectorSearch` (with filter, limit, numCandidates)
//! - `$changeStream` for change streams
//! Planned dep: `serde_json` for parse (with size/depth limits to prevent DoS).

use mkdoc_core::Result;

use crate::ir::LogicalPlan;

/// Parse a `find` command (already JSON-decoded into a string for the skeleton).
pub fn parse_find(_command_json: &str) -> Result<LogicalPlan> {
    todo!("M4: MQL find -> LogicalPlan")
}

/// Parse an `aggregate` command with pipeline stages.
pub fn parse_aggregate(_command_json: &str) -> Result<LogicalPlan> {
    todo!("M4: MQL aggregate pipeline -> LogicalPlan")
}
