//! # mkdoc-storage
//!
//! Hybrid storage engine:
//! - **hot**: fixed-width inline slots in size classes (64B..16KB); O(1) address,
//!   in-place updates (zero-padded; no record moves), free-list backfill, tombstones.
//! - **warm**: columnar ZSTD blocks for large/cold documents (4KB..1MB+), with
//!   dictionary/RLE/delta encodings, per-block zone maps and bloom filters.
//! - **cold**: object storage (S3/GCS/local FS) with local block cache.
//! - **tiering**: heat score + background re-tier jobs.
//! - **page cache / allocator / encoding / manifest / compaction**.
//!
//! Invariants:
//! 1. Hot slot addressing is `4096 + slot * width` within a size-class file.
//! 2. A hot update writes the same slot; size-class changes promote the doc.
//! 3. Every persisted page/header is checksummed; torn writes are detected.
//! 4. Derived files (used bitmap, indexes) are rebuildable from data + WAL.
//!
//! Planned deps: `zstd`, `crc32c`, `memmap2`, `parking_lot`, `roaring`, `rayon`.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod alloc;
pub mod cold;
pub mod compaction;
pub mod encoding;
pub mod engine;
pub mod hot;
pub mod manifest;
pub mod pagecache;
pub mod tiering;
pub mod warm;

pub use engine::{CollectionOptions, EngineStats, StorageEngine};
