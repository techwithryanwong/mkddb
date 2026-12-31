// Package storage implements mkdocument's hybrid storage engine:
//
//   - hot tier: fixed-width inline slots in size classes (64B..16KB); O(1)
//     addressing, in-place updates (zero-padded tail, no record moves), free-list
//     backfill, tombstones, page checksums.
//   - warm tier: columnar ZSTD blocks for large/cold documents (4KB..1MB+), with
//     dictionary/RLE/delta encodings and per-block zone maps + bloom filters.
//   - cold tier: object storage (S3/GCS/local FS) with a local block cache.
//   - tiering: heat score + background re-tier jobs.
//   - stable DocID -> Locator table, MVCC history log, bounded page cache,
//     arenas/buffer pools, encodings, manifest, compaction.
//
// Storage formats:
//   - Hot tier is fixed-width slots (see hot.go for the normative slot header).
//   - Warm tier is a compressed BLOCK store (ZSTD) of encoded documents with a
//     per-block offset index + zone maps. True columnar layout is used only for
//     time-series buckets and collections that declare a typed schema/paths;
//     arbitrary schemaless documents are not shredded into columns in v1.
//   - I/O model: pread/pwrite + a bounded, worker-sharded PageCache (no mmap by
//     default; D18). Read-only mmap may be added later behind a flag.
//
// Invariants:
//  1. Hot slot addressing is 4096 + slot*width inside a size-class file.
//  2. An update that fits the slot overwrites it in place after appending the
//     pre-image to history.dat; a document that outgrows its class is relocated
//     and only the LocatorTable entry changes (DocID is stable).
//  3. Every persisted page/header is checksummed; torn writes are detected.
//  4. Derived files (used bitmap, indexes) are rebuildable from data + WAL.
//
// Planned deps: github.com/klauspost/compress/zstd, hash/crc32 (Castagnoli),
// golang.org/x/sys/unix (pread/pwrite/flock), maybe a roaring bitmap library.
package storage
