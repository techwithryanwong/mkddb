//! Time-series compression: delta-of-delta for timestamps, Gorilla XOR / Chimp
//! for floating-point values, delta + zigzag varint for integers, RLE for
//! constant columns. Columnar, chunked (128-value blocks) for random access.
//!
//! TODO(M10): implement codecs + tests: round-trip exactness for all f64 bit
//! patterns (including NaN/inf/-0.0), compression ratio targets (>= 5x typical
//! metrics data), random-access decode within a block.

pub fn encode_timestamps(_ts: &[i64], _out: &mut Vec<u8>) {
    todo!("M10: delta-of-delta timestamp encoding")
}

pub fn decode_timestamps(_bytes: &[u8], _count: usize) -> Vec<i64> {
    todo!("M10: timestamp decoding")
}
