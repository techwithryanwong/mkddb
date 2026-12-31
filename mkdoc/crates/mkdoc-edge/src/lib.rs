//! # mkdoc-edge
//!
//! Edge / embedded / offline-first capabilities with the SAME engine:
//! - `embedded`: open a local data directory in-process (no server); single-file
//!   snapshot mode; in-memory mode; WASM target scaffolding for browser/edge
//! - `crdt`: conflict-free replicated data types (LWW-register, G/PN-counter,
//!   OR-set, LWW-map, RGA text) for deterministic merges
//! - `sync`: bidirectional sync protocol (scopes, change feed, delta batches,
//!   checkpoints/resume, compression, auth) with server reconciliation
//! - `offline`: offline mutation queue, idempotency keys, retry/backoff, resume
//! - `wasm`: WASM UDF/trigger/validator runtime (wasmtime; wasmi for edge build),
//!   sandbox, fuel/memory limits, host functions, hot reload
//!
//! Recommended M11 order: embedded API + sync (LWW) -> CRDT types -> WASM UDFs.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod crdt;
pub mod embedded;
pub mod offline;
pub mod sync;
pub mod wasm;

pub use embedded::EmbeddedDb;
