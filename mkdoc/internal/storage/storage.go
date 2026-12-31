// Package storage implements mkdoc's hybrid storage engine:
//
//   - hot tier: fixed-width inline slots in size classes (64B..16KB); O(1)
//     addressing, in-place updates (zero-padded tail, no record moves), free-list
//     backfill, tombstones, page checksums.
//   - warm tier: columnar ZSTD blocks for large/cold documents (4KB..1MB+), with
//     dictionary/RLE/delta encodings and per-block zone maps + bloom filters.
//   - cold tier: object storage (S3/GCS/local FS) with a local block cache.
//   - tiering: heat score + background re-tier jobs.
//   - page cache, arenas/buffer pools, encodings, manifest, compaction.
//
// Invariants:
//  1. Hot slot addressing is 4096 + slot*width inside a size-class file.
//  2. A hot update writes the same slot; size-class changes promote the doc.
//  3. Every persisted page/header is checksummed; torn writes are detected.
//  4. Derived files (used bitmap, indexes) are rebuildable from data + WAL.
//
// Planned deps: github.com/klauspost/compress/zstd, hash/crc32 (Castagnoli),
// golang.org/x/sys/unix (mmap/flock), maybe a roaring bitmap library.
package storage
