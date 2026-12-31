//! # mkdoc-doc
//!
//! The document layer sitting on storage + txn + index:
//! - Collections: catalog entry + options + indexes; create/drop/rename/collMod.
//! - CRUD: insert/find/update/delete, upsert, findAndModify, bulkWrite, count,
//!   distinct; `_id` generation; retry handling for OCC conflicts.
//! - Update operators: `$set,$unset,$inc,$mul,$min,$max,$rename,$push($each,$slice,
//!   $sort,$position),$pop,$pull,$pullAll,$addToSet,$currentDate,$bit`.
//! - Filters: MQL predicate evaluation (compiled) — the reference evaluator and
//!   the raw-bytes fast path.
//! - Projection, sort (collation-aware), JSON-Schema validation, schema evolution
//!   (version + read-time upcast + background backfill).
//! - Index maintenance hook: per-statement batched delta overlay.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod collection;
pub mod crud;
pub mod filters;
pub mod projection;
pub mod schema_evolution;
pub mod sort;
pub mod update_ops;
pub mod validate;

pub use collection::{Collection, CollectionOptions};
pub use crud::{FindOptions, WriteResult};
