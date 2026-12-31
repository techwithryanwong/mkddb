//! Order-preserving key encoding for index tuples.
//!
//! Encoding must preserve BSON comparison order for range scans:
//! - numeric values normalized across Int32/Int64/Double/Decimal128 (exact order)
//! - strings encoded with collation sort keys (or raw UTF-8 for simple collation)
//! - type tags: 0x01 MinKey ... 0xFF MaxKey per BSON order
//! - composite tuples: field0 bytes + 0x00 separator + field1 bytes ...
//! - descending directions: invert bytes (or store `SortDir` and scan backwards)
//!
//! TODO(M3): implement `encode_key(values: &[Value], dirs: &[SortDir]) -> IndexKey`,
//! `decode_key`, and property tests: for any a, b: encode(a) < encode(b) iff
//! bson_cmp(a, b) == Less.

use mkdoc_core::Value;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexKey(pub Vec<u8>);

impl IndexKey {
    /// TODO(M3): placeholder — real encoding of a tuple.
    pub fn encode(_values: &[Value]) -> mkdoc_core::Result<IndexKey> {
        todo!("M3: order-preserving key encoding")
    }
}
