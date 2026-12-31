//! Node bootstrap: mode selection and startup wiring.
//!
//! TODO(M5):
//! - parse config (file + env + flags) into `mkdoc_core::config::Config`
//! - acquire exclusive lock on data dir (flock) — error if another process owns it
//! - open storage (WAL recovery first), open catalog, start background workers
//!   (checkpoint, MVCC GC, vacuum/compaction, TTL sweeper, tiering)
//! - mode dispatch: `--mode standalone | replset | shard | router`; default standalone
//! - start listeners; log "waiting for connections"; install signal handlers
//! - clean shutdown: stop accepting, drain in-flight, checkpoint, release lock

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeMode {
    Standalone,
    ReplicaSet,
    Shard,
    Router,
}

pub fn bootstrap(_mode: NodeMode, _config: mkdoc_core::config::Config) -> Result<()> {
    todo!("M5: node bootstrap")
}
