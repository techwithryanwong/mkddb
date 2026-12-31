//! WAL segment files (`wal.NNNNNN`) and rotation.
//!
//! TODO(M1):
//! - segment header: magic, format version, segment_id, base_lsn
//! - append with single `write_all`; preallocate to avoid fragmentation
//! - rotation at `Config::wal_segment_bytes`; maintain `wal.index` listing segments
//! - multi-stream support: each core shard owns a stream of segments
//! - fsync coordination with group commit
//! - safe deletion only after checkpoint LSN passes all records in segment

use mkdoc_core::{Lsn, Result};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SegmentId(pub u64);

pub struct SegmentWriter {
    pub id: SegmentId,
    // TODO(M1): file handle, base_lsn, next_lsn, bytes_written
}

impl SegmentWriter {
    pub fn open(_dir: &Path, _id: SegmentId, _base_lsn: Lsn) -> Result<Self> {
        todo!("M1: open/create WAL segment")
    }

    pub fn append(&mut self, _record: &super::record::WalRecord) -> Result<Lsn> {
        todo!("M1: append frame, return assigned LSN")
    }
}
