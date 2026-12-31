//! Low-level encodings: varint, bitpacking, dictionary, RLE, delta, ZSTD wrapper,
//! and checksums.
//!
//! TODO(M1): CRC32C (table-driven or hardware-accelerated via `crc32c` crate).
//! TODO(M10): columnar encodings + ZSTD binding (feature-gated so the skeleton
//! stays dependency-free).

use mkdoc_core::Result;

/// Placeholder CRC checksum (TODO: CRC32C).
pub fn checksum(_bytes: &[u8]) -> u32 {
    todo!("M1: CRC32C checksum")
}

/// TODO(M10): compress/decompress with zstd (feature `zstd`).
pub fn compress(_bytes: &[u8]) -> Result<Vec<u8>> {
    todo!("M10: zstd compress")
}

pub fn decompress(_bytes: &[u8], _raw_len: usize) -> Result<Vec<u8>> {
    todo!("M10: zstd decompress")
}

/// Unsigned LEB128 varint.
pub fn write_varint(_out: &mut Vec<u8>, _v: u64) {
    todo!("M10: varint encode")
}

pub fn read_varint(_bytes: &[u8]) -> Result<(u64, usize)> {
    todo!("M10: varint decode")
}
