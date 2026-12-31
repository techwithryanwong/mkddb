//! # mkdoc-wal
//!
//! Write-ahead log: framed records with CRC32C and LSNs, segmented files,
//! group commit with leader/follower batching, durability tiers, checkpoint
//! coordination, and crash recovery (truncate torn tails, idempotent replay).
//!
//! Key invariants:
//! 1. A record is durable (visible after crash) iff its frame is fully written and
//!    its batch reached the required fsync level.
//! 2. Recovery applies committed transactions only; any uncommitted tx is rolled
//!    back using undo/pre-image information.
//! 3. Checkpoint order: flush data pages -> fsync data -> advance checkpoint LSN ->
//!    rotate/truncate WAL segments.
//!
//! TODO(M1): implement; planned deps: `crc32c` (or hand-rolled table), `parking_lot`.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod checkpoint;
pub mod group_commit;
pub mod record;
pub mod recovery;
pub mod segment;

pub use record::{RecordType, WalRecord};
