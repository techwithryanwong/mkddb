//! Warm tier: columnar compressed blocks for large or cold documents.
//!
//! Block format sketch:
//! ```text
//! block header: magic, block_id, doc_count, encoding ids, compressed_len, crc32c
//! columns:
//!   - doc_id / slot delta-encoded
//!   - payload offsets (varint)
//!   - payload bytes (ZSTD, optional dictionary)
//!   - per-column zone map (min/max) + bloom filter (for scalar fields if columnar
//!     schema is known; for opaque documents keep a payload-level bloom of hashed
//!     field names for cheap projection pruning)
//! ```
//! TODO(M10): implement with `zstd`; block target size 1–4 MiB; doc-level offset index
//! for point lookups; dedup dictionary for JSON keys/common strings.

use mkdoc_core::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnEncoding {
    Plain,
    Dictionary,
    Rle,
    Delta,
    Zstd,
}

#[derive(Debug, Clone)]
pub struct WarmBlockMeta {
    pub block_id: u64,
    pub doc_count: u32,
    pub compressed_len: u32,
    pub raw_len: u32,
    pub min_doc_id: u64,
    pub max_doc_id: u64,
}

pub struct WarmTier;

impl WarmTier {
    /// TODO(M10): write a new block; returns its id.
    pub fn write_block(&mut self, _docs: &[(u64, Vec<u8>)]) -> Result<WarmBlockMeta> {
        todo!("M10: warm-tier block write")
    }

    /// TODO(M10): read one document by slot/doc id (offset index).
    pub fn read_doc(&self, _doc_id: u64) -> Result<Option<Vec<u8>>> {
        todo!("M10: warm-tier point read")
    }
}
