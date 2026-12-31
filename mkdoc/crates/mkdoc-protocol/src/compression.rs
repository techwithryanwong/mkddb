//! Wire compression: zstd / snappy / zlib frames (Mongo OP_COMPRESSED).
//! Negotiated in `hello` via `compression: [...]`.
//!
//! TODO(M5): zstd (default), snappy (for driver parity), zlib; compressor id
//! mapping (0 noop, 1 snappy, 2 zlib, 3 zstd); frame size limits; decompress with
//! bounded allocation (untrusted input).

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compressor {
    Noop = 0,
    Snappy = 1,
    Zlib = 2,
    Zstd = 3,
}

pub fn compress(_algo: Compressor, _bytes: &[u8]) -> mkdoc_core::Result<Vec<u8>> {
    todo!("M5: wire compression")
}

pub fn decompress(
    _algo: Compressor,
    _bytes: &[u8],
    _max_out: usize,
) -> mkdoc_core::Result<Vec<u8>> {
    todo!("M5: wire decompression (bounded)")
}
