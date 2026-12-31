package shard

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Chunk is a shard-key range [Min, Max) owned by one shard.
//
// Chunk metadata `config.chunks` is Raft-replicated.
//
// TODO(M9):
//   - split: when a chunk exceeds chunk_size (default 128 MiB), pick split points
//     from sampled shard-key values (or midpoint for hashed), atomically update
//     metadata (epoch++) under a collection lock on the primary shard
//   - migrate: donor snapshot + change capture -> recipient catch-up -> cutover
//     (metadata update with StaleChunk rejection: the donor must not accept writes
//     for keys in the chunk after cutover; routers refresh on StaleConfig)
//   - balancer: periodically move chunks to equalize per-shard chunk count/data
//     size, respecting zones and throttles; one migration per collection at a time
//   - forward: a shard receiving a write for a key it no longer owns returns
//     StaleConfig + current metadata; the router retries
//   - draining: mark shard draining, move chunks out, remove from config
//   - metrics: chunks per shard, data size skew, migration rate/errors
type Chunk struct {
	Min   []byte
	Max   []byte
	Shard core.ShardID
	Epoch uint64
}

// ChunkManager performs metadata operations (split/move/cutover/balance plan).
type ChunkManager struct{}

// Split splits a chunk at splitKey.
func (m *ChunkManager) Split(chunk Chunk, splitKey []byte) error { panic("TODO(M9): chunk split") }

// BeginMigration starts moving chunk to the target shard.
func (m *ChunkManager) BeginMigration(chunk Chunk, to core.ShardID) error {
	panic("TODO(M9): chunk migration")
}
