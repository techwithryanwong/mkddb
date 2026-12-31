//! Schema evolution as data: versioned schemas per collection, lazy upcast on
//! read, background backfill with progress, rollback.
//!
//! Model:
//! - `schema_version` on the collection manifest (monotonic).
//! - Optional per-document `_sv` (or inferred from existence of fields).
//! - Each version registers an upcast function (WASM UDF in M11, or built-in
//!   rename/default/transform rules).
//! - On read: if doc version < current, apply upcasts in memory (read-only).
//! - Backfill job: scan old-version docs, upcast, write back (idempotent, resumable);
//!   tracked with a cursor + stats; can be paused/rolled back.
//! - Writes always produce the current version.
//!
//! TODO(M2): ship v1 with explicit migration rules (rename field, add default,
//! drop field, set default) + backfill job; add WASM upcasts in M11.

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct Migration {
    pub from_version: u32,
    pub to_version: u32,
    /// Name of the transform rule/registered UDF.
    pub transform: String,
}

#[derive(Debug, Clone, Default)]
pub struct BackfillState {
    pub scanned: u64,
    pub migrated: u64,
    pub done: bool,
}

impl BackfillState {
    /// TODO(M2): run a bounded step of backfill.
    pub fn step(&mut self) -> Result<()> {
        todo!("M2: schema backfill step")
    }
}
