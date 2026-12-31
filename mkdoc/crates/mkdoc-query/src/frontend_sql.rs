//! SQL-for-documents frontend (DuckDB-style): lower SQL to the same IR.
//!
//! Example syntax:
//!   SELECT doc->>'name' AS name, doc->'$.age' FROM users
//!   WHERE doc->>'age'::int > 30 ORDER BY name LIMIT 10;
//!
//! TODO(M4, after MQL): parser (hand-rolled or `sqlparser` crate) supporting
//! SELECT/FROM/WHERE/GROUP BY/ORDER BY/LIMIT/JOIN on collections, JSON path
//! operators `->`, `->>`, casts, and basic functions; then lower to LogicalPlan.
//! Optional pgwire/MySQL wire frontend in M5/M12.

use mkdoc_core::Result;

use crate::ir::LogicalPlan;

pub fn parse_sql(_sql: &str) -> Result<LogicalPlan> {
    todo!("M4: SQL frontend -> LogicalPlan")
}
