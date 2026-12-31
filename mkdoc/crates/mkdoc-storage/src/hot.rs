//! Hot tier: fixed-width inline slots in size-classed files.
//!
//! Layout per size-class file `hot-<class>.dat`:
//! ```text
//! 4096-byte header: magic "MKDHOT01", class bytes, slot_count, free_cursor,
//!                   epoch, header_crc32c
//! slot s at 4096 + s * width:
//!   [status:1][ver:8][ts:8][len:2][payload: width-19]
//!   status: 0=empty 1=live 2=tombstone 3=moved_to_warm
//! ```
//! TODO(M1): finalize record header (pre-image pointer for MVCC, txn id, checksum
//! strategy). Every 4 KiB page carries a CRC32C in a sidecar or inline page header
//! — decide and document.
//!
//! TODO(M1): implement:
//! - size class selection (`SizeClass::for_len`)
//! - slot allocation via free list / persisted backfill cursor
//! - in-place update (zero-pad tail; no relocation while size fits)
//! - deletion -> tombstone, deferred reuse until MVCC GC allows
//! - used bitmap maintenance (rebuildable)
//! - `VACUUM` (rewrite tombstones to empty) and `COMPACT` (pack live docs)
//! - checksum verification on read; repair from WAL on mismatch
//! - power-of-two virtual growth so extending the file does not remap per insert

use mkdoc_core::Result;

/// Hot tier size classes (bytes). Document must fit `width - SLOT_HEADER_BYTES`.
pub const SIZE_CLASSES: [usize; 5] = [64, 256, 1024, 4096, 16 * 1024];

pub const SLOT_HEADER_BYTES: usize = 19;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SizeClass {
    /// Total slot width in bytes (one of SIZE_CLASSES).
    pub width: usize,
}

impl SizeClass {
    /// Smallest class that fits `len` payload bytes, or None if > hot_max_bytes.
    pub fn for_len(len: usize) -> Option<SizeClass> {
        let need = len + SLOT_HEADER_BYTES;
        SIZE_CLASSES
            .iter()
            .copied()
            .find(|w| need <= *w)
            .map(|width| SizeClass { width })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotStatus {
    Empty = 0,
    Live = 1,
    Tombstone = 2,
    MovedToWarm = 3,
}

/// Byte offset of a slot inside its size-class data file.
pub fn slot_offset(slot: u64, class: SizeClass) -> u64 {
    4096 + slot * class.width as u64
}

/// TODO(M1): the actual hot-tier file handle/reader/writer.
pub struct HotTier;

impl HotTier {
    pub fn open(_path: &std::path::Path, _class: SizeClass) -> Result<Self> {
        todo!("M1: open hot tier file")
    }

    pub fn read_slot(&self, _slot: u64) -> Result<Option<Vec<u8>>> {
        todo!("M1: read slot (verify page checksum, decode header)")
    }

    pub fn write_slot(&mut self, _slot: Option<u64>, _bytes: &[u8]) -> Result<u64> {
        todo!("M1: write slot in place (or allocate/backfill)")
    }

    pub fn delete_slot(&mut self, _slot: u64) -> Result<bool> {
        todo!("M1: mark tombstone")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn size_class_selection_picks_smallest_fit() {
        assert_eq!(SizeClass::for_len(1).unwrap().width, 64);
        assert_eq!(SizeClass::for_len(45).unwrap().width, 64);
        // 45 + 19 = 64 fits 64; 46 + 19 = 65 -> 256
        assert_eq!(SizeClass::for_len(46).unwrap().width, 256);
        assert!(SizeClass::for_len(16 * 1024).is_none());
    }

    #[test]
    fn slot_address_is_cheap_math() {
        let c = SizeClass { width: 256 };
        assert_eq!(slot_offset(0, c), 4096);
        assert_eq!(slot_offset(3, c), 4096 + 768);
    }
}
