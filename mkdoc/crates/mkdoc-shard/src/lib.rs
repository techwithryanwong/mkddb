//! # mkdoc-shard
//!
//! Sharding & routing:
//! - `router`: mongos-like router — route by shard key, prune shards, scatter-gather,
//!   merge results, manage cursors (Mongo `mongos` protocol behaviors)
//! - `shard_key`: hashed/range/compound shard keys; validation; extraction from
//!   query predicates; uniqueness rules
//! - `chunks`: chunk metadata (`[min,max)` ranges per shard), split points, chunk
//!   migration (snapshot + change capture + cutover), balancer
//! - `reshard`: online resharding (dual-write, backfill, cutover)
//! - `zone`: zone/tag sharding for data locality
//!
//! Metadata (shards, collections, chunks, zones, epochs) lives in a Raft-replicated
//! config collection (`config.*`) and routers watch it for version changes.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod chunks;
pub mod reshard;
pub mod router;
pub mod shard_key;
pub mod zone;

pub use router::Router;
