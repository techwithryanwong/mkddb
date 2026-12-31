//! Server-side cursor management: create cursors from query execution (streaming
//! batches with backpressure), `getMore` with batchSize, tailable cursors for
//! change streams, timeout/cleanup, `killCursors`, `maxTimeMS`.
//!
//! TODO(M5):
//! - cursor id = random u64, registry per connection (and per session for
//!   transactions); cursor owns an `Operator`/executor stream handle
//! - batch memory cap; backpressure: only prefetch one batch ahead
//! - idle timeout (default 10 minutes like Mongo, configurable); sweep task
//! - tailable/awaitData cursors for change streams (await new oplog entries)
//! - kill on connection close / session end

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CursorId(pub u64);

#[derive(Debug, Clone, Default)]
pub struct CursorConfig {
    pub default_batch_size: u32,
    pub idle_timeout_ms: u64,
    pub max_open_cursors: usize,
}

pub struct CursorRegistry {
    pub config: CursorConfig,
}

impl CursorRegistry {
    /// TODO(M5): register a new cursor; returns id.
    pub fn open(&self) -> Result<CursorId> {
        todo!("M5: open cursor")
    }

    /// TODO(M5): fetch next batch (bounded) or mark exhausted.
    pub fn get_more(&self, _id: CursorId, _batch_size: u32) -> Result<Vec<Vec<u8>>> {
        todo!("M5: getMore batch")
    }

    pub fn kill(&self, _id: CursorId) -> Result<()> {
        todo!("M5: kill cursor")
    }
}
