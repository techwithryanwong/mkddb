//! Identifier types used across the engine.
//!
//! TODO: replace placeholder process bytes in `ObjectId::new` with real random
//! process-unique bytes (rand crate, 5 bytes at startup) per the ObjectId spec.
//! TODO: ObjectId::parse_hex and Display/FromStr; bulk generation without atomics
//! per core (counter sharded per thread).

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// BSON ObjectId: 4B unix timestamp (big-endian) + 5B process random + 3B counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectId([u8; 12]);

static OID_COUNTER: AtomicU32 = AtomicU32::new(0x00A5_0000);

impl ObjectId {
    pub fn new() -> Self {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as u32)
            .unwrap_or(0);
        let c = OID_COUNTER.fetch_add(1, Ordering::Relaxed) & 0x00FF_FFFF;
        let mut b = [0u8; 12];
        b[0..4].copy_from_slice(&secs.to_be_bytes());
        // TODO: random per-process 5 bytes instead of the ASCII "mkdoc" placeholder.
        b[4..9].copy_from_slice(&[0x6d, 0x6b, 0x64, 0x6f, 0x63]);
        b[9] = ((c >> 16) & 0xff) as u8;
        b[10] = ((c >> 8) & 0xff) as u8;
        b[11] = (c & 0xff) as u8;
        ObjectId(b)
    }

    pub fn from_bytes(b: [u8; 12]) -> Self {
        ObjectId(b)
    }

    pub fn as_bytes(&self) -> &[u8; 12] {
        &self.0
    }

    /// Lowercase 24-char hex.
    pub fn to_hex(&self) -> String {
        let mut s = String::with_capacity(24);
        for byte in self.0 {
            s.push_str(&format!("{byte:02x}"));
        }
        s
    }

    /// TODO: return Result, validate length/hex, add Display/FromStr impls.
    pub fn parse_hex(_s: &str) -> Option<Self> {
        todo!("M2: parse 24-char hex ObjectId")
    }
}

impl Default for ObjectId {
    fn default() -> Self {
        Self::new()
    }
}

/// Log sequence number (monotonic per WAL stream; globally ordered by commit sequencer).
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Default)]
pub struct Lsn(pub u64);

/// Transaction identifier.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Default)]
pub struct TxnId(pub u64);

/// Stable collection identifier (monotonic per database; survives renames).
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Default)]
pub struct CollectionId(pub u64);

/// Shard / Raft-group identifier.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Default)]
pub struct ShardId(pub u32);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_id_hex_is_24_chars_and_unique() {
        let a = ObjectId::new();
        let b = ObjectId::new();
        assert_eq!(a.to_hex().len(), 24);
        assert_ne!(a, b);
    }
}
