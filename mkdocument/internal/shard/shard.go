// Package shard implements sharding and routing:
//
//   - router.go: mongos-like router — route by shard key, prune shards,
//     scatter-gather, merge results, manage cursors
//   - shardkey.go: hashed/range/compound shard keys; validation; extraction from
//     query predicates; uniqueness rules
//   - chunks.go: chunk metadata ([min,max) ranges per shard), split points,
//     chunk migration (snapshot + change capture + cutover), balancer
//   - reshard.go: online resharding (dual-write, backfill, cutover)
//   - zone.go: zone/tag sharding for data locality
//
// Metadata (shards, collections, chunks, zones, epochs) lives in a Raft-replicated
// config collection (config.*) and routers watch it for version changes.
//
// Planned deps: stdlib only for the skeleton; later the replay/shard transport.
package shard
