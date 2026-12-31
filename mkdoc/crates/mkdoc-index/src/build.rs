//! Online, resumable index builds.
//!
//! Algorithm (M3):
//! 1. Capture consistent snapshot ts T for the collection.
//! 2. Scan docs at T, extract keys, bulk-load (sorted) into a new index file.
//! 3. Concurrently capture writes since T (from WAL/change capture) and apply
//!    them to the building index (idempotent, keyed by doc version).
//! 4. When scan + catch-up done, take a brief commit point (quiesce index
//!    registration), verify catch-up, atomically register the index in manifest,
//!    advance collection epoch.
//! 5. On restart mid-build: resume from saved progress (snapshot ts + scan cursor)
//!    or discard and restart (configurable); never leave a half-registered index.
//! 6. Replication (M8): commit quorum — index is "ready" only after acks.
//!
//! TODO(M3): implement with progress reporting, cancellation, resumable state file,
//! and memory bounds (bulk-load in chunks).

use mkdoc_core::Result;

use crate::spec::IndexSpec;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildState {
    Scanning { done_docs: u64 },
    CatchingUp,
    Ready,
    Failed(String),
}

pub struct IndexBuilder {
    pub spec: IndexSpec,
    pub state: BuildState,
}

impl IndexBuilder {
    /// TODO(M3): advance the build; returns progress.
    pub fn step(&mut self) -> Result<BuildState> {
        todo!("M3: index build step")
    }
}
