// Package wal implements the write-ahead log:
//
//   - framed records with CRC32C and LSNs (record.go)
//   - segmented node-level files `wal.NNNNNN` in <data_dir>/wal with rotation
//     (segment.go; D27 — records carry CollectionID so multi-collection
//     transactions commit atomically in one batch)
//   - group commit with leader/follower batching and durability tiers (groupcommit.go)
//   - checkpoint coordination with storage (checkpoint.go)
//   - crash recovery: truncate torn tails, idempotent replay (recovery.go)
//
// Invariants:
//  1. A record is durable (visible after crash) iff its frame is fully written
//     and its batch reached the required fsync level.
//  2. Recovery applies committed transactions only; uncommitted transactions are
//     rolled back using undo/pre-image information.
//  3. Checkpoint order: flush data pages -> fsync data -> advance checkpoint LSN
//     -> rotate/delete WAL segments below it.
//
// Note (D15): this is the storage WAL only. Raft keeps its own log with
// (index, term) entries and conflict-suffix truncation in internal/repl.
// Sharded deployments have one data dir/WAL per shard node.
//
// Planned deps (stdlib only in skeleton): hash/crc32 (Castagnoli) for CRC32C.
package wal
