//! Chunk metadata, splitting, migration, balancing.
//!
//! Chunk: `{ ns, min: bound, max: bound, shard, epoch, last_modified }`,
//! covering `[min, max)`. Config collection `config.chunks` is Raft-replicated.
//!
//! TODO(M9):
//! - split: when a chunk exceeds `chunk_size` (default 128 MiB), pick split points
//!   from sampled shard-key values (or midpoint for hashed), atomically update
//!   metadata (epoch++) under a collection lock on the primary shard
//! - migrate: donor snapshot + change capture -> recipient catch-up -> cutover
//!   (metadata update with `StaleChunk` rejection: donor must not accept writes
//!   for keys in chunk after cutover; routers refresh on StaleConfig)
//! - balancer: periodically move chunks to equalize per-shard chunk count/data size,
//!   respecting zones and throttles; one migration per collection at a time
//! - forward: shard receiving a write for a key it no longer owns returns
//!   StaleConfig + current metadata; router retries
//! - draining: mark shard draining, move chunks out, remove from config
//! - metrics: chunks per shard, data size skew, migration rate/errors

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct Chunk {
    pub min: Vec<u8>,
    pub max: Vec<u8>,
    pub shard: ShardId,
    pub epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ShardId(pub u32);

/// TODO(M9): metadata operations (split/move/cutover/balance plan).
pub struct ChunkManager;

impl ChunkManager {
    pub fn split(&mut self, _chunk: Chunk, _split_key: Vec<u8>) -> Result<()> {
        todo!("M9: chunk split")
    }

    pub fn begin_migration(&mut self, _chunk: Chunk, _to: ShardId) -> Result<()> {
        todo!("M9: chunk migration")
    }
}
