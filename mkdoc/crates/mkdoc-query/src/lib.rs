//! # mkdoc-query
//!
//! Query engine:
//! - `ir`: logical plan + expression IR (protocol-agnostic)
//! - `frontend_mql`: Mongo query language / aggregation pipeline -> IR
//! - `frontend_sql`: SQL-for-documents (`SELECT ... WHERE doc->>'field'`) -> IR
//! - `optimizer`: rule rewrites + cost-based access path/join selection, hints,
//!   plan stability pinning; adaptive re-plan hooks
//! - `stats`: collection/field statistics (NDV, histograms, MCV, sampling)
//! - `executor`: vectorized batch-at-a-time operators, late materialization,
//!   streaming with backpressure, memory budgets, cancellation
//! - `aggregate`: aggregation pipeline operators/expressions
//! - `vector_search`, `graph`: `$vectorSearch`/hybrid, `$lookup`/TRAVERSE
//! - `explain`: text/JSON/tree explain + optimizer trace
//! - `cache`: plan cache + dependency-invalidated result cache (semantic cache M12)
//!
//! Planned deps: `serde_json` (MQL parsing), `unicode-normalization`, `regex`.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod aggregate;
pub mod cache;
pub mod executor;
pub mod explain;
pub mod frontend_mql;
pub mod frontend_sql;
pub mod graph;
pub mod ir;
pub mod optimizer;
pub mod stats;
pub mod vector_search;

pub use ir::{LogicalPlan, PlanExpr};
