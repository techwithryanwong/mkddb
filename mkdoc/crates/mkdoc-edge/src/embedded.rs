//! Embedded mode: the database as a library (SQLite-style).
//!
//! TODO(M11):
//! - `EmbeddedDb::open(path)` -> opens data dir in-process with the same engine
//! - `open_in_memory()` for tests/ephemeral
//! - single-file snapshot format: a `.mkdoc` file = manifest + hot/warm data +
//!   indexes (checkpointed) for easy copy/backup; runtime still uses sidecar WAL
//! - feature flags: `embedded` (default), `wasm-target` (browser: in-memory +
//!   IndexedDB/OPFS persistence adapter)
//! - tiny footprint build: disable server/protocol/tls crates via features
//! - graceful close / checkpoint on drop
//!
//! Public API sketch (Rust):
//! ```ignore
//! let db = EmbeddedDb::open("./app.db")?;
//! let users = db.collection("users");
//! users.insert_one(doc!({ "name": "ada", "age": 36 }))?;
//! let found = users.find(doc!({ "age": { "$gt": 30 } }))?;
//! ```

use mkdoc_core::Result;

pub struct EmbeddedDb {
    pub path: std::path::PathBuf,
}

impl EmbeddedDb {
    /// TODO(M11): open/create local database (in-process, no network).
    pub fn open(_path: impl AsRef<std::path::Path>) -> Result<Self> {
        todo!("M11: EmbeddedDb::open")
    }

    /// TODO(M11): open ephemeral in-memory database.
    pub fn open_in_memory() -> Result<Self> {
        todo!("M11: EmbeddedDb::open_in_memory")
    }

    /// TODO(M11): checkpoint + close cleanly.
    pub fn close(self) -> Result<()> {
        todo!("M11: EmbeddedDb::close")
    }
}
