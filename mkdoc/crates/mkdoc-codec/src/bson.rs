//! BSON wire/file codec.
//!
//! TODO(M2): implement the full BSON spec: element types (double 0x01, string 0x02,
//! document 0x03, array 0x04, binary 0x05, objectid 0x07, bool 0x08, datetime 0x09,
//! null 0x0A, regex 0x0B, int32 0x10, timestamp 0x11, int64 0x12, decimal128 0x13,
//! minkey/maxkey) with:
//!   - size cap check before allocation (untrusted client input!)
//!   - zero-copy decode where possible (`&[u8]` slices for strings/binary)
//!   - decode-into-pooled buffers for the hot read path
//!   - canonical re-encoding for uniqueness/size checks
//!   - fuzz target: any bytes -> no panic, bounded allocations
//!
//! Planned dep: `bson` crate is an option, but a hand-rolled decoder is preferred for
//! zero-copy and strict allocation limits; decide in M2.

use mkdoc_core::Result;

use crate::doc::Document;

/// Encode a document to BSON bytes.
pub fn encode(_doc: &Document) -> Result<Vec<u8>> {
    todo!("M2: BSON encode")
}

/// Decode BSON bytes into a document.
pub fn decode(_bytes: &[u8]) -> Result<Document> {
    todo!("M2: BSON decode")
}

/// Maximum BSON document size (16 MiB per spec; engine cap may be lower).
pub const MAX_BSON_BYTES: usize = 16 * 1024 * 1024;
