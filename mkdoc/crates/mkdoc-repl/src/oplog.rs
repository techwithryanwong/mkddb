//! Oplog: structured change log for change streams and replica apply.
//!
//! Entry fields: ts (HLC / cluster time), term, index, op (`i`,`u`,`d`,`c`,`n` for
//! inserts/updates/deletes/commands/noop), ns (db.collection), docKey (`_id`),
//! o (post-image or diff), o2 (pre-image for updates), txnNumber/lsid, wall,
//! version, hash (integrity).
//!
//! Notes:
//! - For replica-set compatibility, expose entries as a capped collection
//!   `local.oplog.rs` and support `getMore` tailable cursors.
//! - Resume token = (clusterTime, opIndex) encoded (hex) for clients.
//! - Must be written in the SAME transaction/WAL batch as the data mutation
//!   (transactional outbox guarantee).
//!
//! TODO(M8): implement entry encoding/decoding, retention (capped size/time),
//! resume-token validation (reject too-old with clear error -> initial sync needed),
//! materialized-view internal subscribers (M10 continuous aggregates).

use mkdoc_core::Result;

#[derive(Debug, Clone)]
pub struct OplogEntry {
    /// Monotonic sequence number (cluster time, low bits = op index).
    pub seq: u64,
    pub op: OplogOp,
    pub namespace: String,
    pub document_key: Vec<u8>,
    /// Post-image or update diff (opaque encoded doc).
    pub post_image: Option<Vec<u8>>,
    /// Pre-image (needed for `fullDocumentBeforeChange` / rollback).
    pub pre_image: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OplogOp {
    Insert,
    Update,
    Delete,
    Command,
    Noop,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResumeToken(pub Vec<u8>);

impl ResumeToken {
    /// TODO(M8): encode/decode with version + cluster time + op index + checksum.
    pub fn encode(_seq: u64) -> Self {
        todo!("M8: resume token encode")
    }

    /// TODO(M8): validate format + range; return error if token is older than
    /// oplog history (must resync).
    pub fn decode_seq(&self) -> Result<u64> {
        todo!("M8: resume token decode")
    }
}
