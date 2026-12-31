//! # mkdoc-repl
//!
//! Replication and high availability:
//! - `raft`: Raft consensus core (terms, election, log replication, commit/apply,
//!   leader lease + read index, snapshots, membership changes, PreVote)
//! - `multiraft`: one Raft group per shard; metadata group; routing by shard id
//! - `transport`: framed binary RPC over TCP/TLS, batching, backpressure
//! - `oplog`: structured change log + resume tokens (HLC + op index)
//! - `change_stream`: tailable change-stream cursors with `$changeStream` pipeline
//! - `replica_set`: replica set membership, roles, read preference, failover/stepdown
//! - `cross_region`: async replication, global tables, per-field conflict resolution
//!
//! Design: log entries are the same WAL records as single-node writes, so there is
//! one ordering in WAL and replication; a snapshot = storage checkpoint + manifest.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod change_stream;
pub mod cross_region;
pub mod multiraft;
pub mod oplog;
pub mod raft;
pub mod replica_set;
pub mod transport;

pub use raft::{RaftNode, Role};
