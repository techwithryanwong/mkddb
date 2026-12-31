//! Runtime: thread-per-core worker pool + listener accept loops.
//!
//! TODO(M5):
//! - worker per core (configurable count), each with its own shard set of
//!   collections (later: partition assignment from core count); accept loops with
//!   SO_REUSEPORT bind per worker; connection handoff to worker queue
//! - per-connection state: protocol decoder, session, cursor registry, buffers
//! - graceful shutdown: stop accept, wait for in-flight ops (with timeout), close
//! - backpressure: per-connection output buffer high-water mark; pause reads
//! - metrics: connections, bytes, requests/sec, queue depth

use mkdoc_core::Result;

pub struct RuntimeConfig {
    pub workers: usize,
    pub max_connections: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        RuntimeConfig {
            workers: 1,
            max_connections: 1024,
        }
    }
}

pub fn run(_config: RuntimeConfig) -> Result<()> {
    todo!("M5: runtime accept/connection loop")
}
