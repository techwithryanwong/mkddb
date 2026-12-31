//! WAL record format and frame encoding.
//!
//! Frame layout (v1):
//! ```text
//! | len:u32 | lsn:u64 | crc32c:u32 | payload[len] |
//! ```
//! Payload = `RecordType:u8` + type-specific fields (little-endian).
//!
//! TODO(M1): implement encode/decode; record types:
//!   Insert{collection, slot, doc_bytes}
//!   Update{collection, slot, pre_image: Option<Box<[u8]>>, post_image}
//!   Delete{collection, slot, pre_image}
//!   TxBegin{tx_id, snapshot_ts}
//!   TxCommit{tx_id, commit_ts}
//!   TxAbort{tx_id}
//!   IndexOp{index_id, key, slot, delete: bool}
//!   Ddl{catalog_epoch, op_bytes}
//!   Checkpoint{lsn}
//! TODO: frame size cap, CRC32C verification, corruption reporting with offset.

use mkdoc_core::{Lsn, TxnId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordType {
    Insert,
    Update,
    Delete,
    TxBegin,
    TxCommit,
    TxAbort,
    IndexOp,
    Ddl,
    Checkpoint,
}

#[derive(Debug, Clone)]
pub struct WalRecord {
    pub lsn: Lsn,
    pub tx_id: Option<TxnId>,
    pub kind: RecordType,
    /// Opaque encoded payload (codec decided by caller layer).
    pub payload: Vec<u8>,
}

impl WalRecord {
    /// TODO(M1): encode frame with length prefix + CRC32C.
    pub fn encode_frame(&self) -> Vec<u8> {
        todo!("M1: WAL frame encoding")
    }

    /// TODO(M1): decode one frame; return None for truncated tail at EOF;
    /// return Corrupt error for checksum mismatch (after recovery decision).
    pub fn decode_frame(_bytes: &[u8]) -> mkdoc_core::Result<Option<WalRecord>> {
        todo!("M1: WAL frame decoding")
    }
}
