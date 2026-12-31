//! MongoDB wire protocol frontend.
//!
//! Wire messages:
//! - `OP_MSG` (2013): sections kind 0 (body) / kind 1 (document sequence);
//!   flags: checksumPresent, moreToCome, exhaustAllowed
//! - `OP_QUERY` (2004) legacy: used by handshake/find/getMore/killCursors on old
//!   drivers; `OP_REPLY` (1) response; `OP_COMPRESSED` (2012) wrapper
//! - header: messageLength, requestID, responseTo, opCode
//!
//! Handshake: `hello` / legacy `isMaster` / `ismaster` — reply with
//! `helloOk: true`, `maxBsonObjectSize`, `maxMessageSizeBytes`, `maxWriteBatchSize`,
//! `logicalSessionTimeoutMinutes`, `minWireVersion/maxWireVersion`, topology info
//! (standalone vs replica set `setName/me/primary/secondaries/hosts`), `saslSupportedMechs`.
//!
//! Commands to wire (M5): find, insert, update, delete, findAndModify, getMore,
//! killCursors, count, distinct, aggregate, createIndexes, dropIndexes, listIndexes,
//! listCollections, listDatabases, drop, create, collMod, renameCollection,
//! bulkWrite, hello, ping, buildInfo, serverStatus (subset), endSessions,
//! refreshSessions, startTransaction/commitTransaction/abortTransaction.
//!
//! Sessions/retryable writes: logical session id (lsid) + txnNumber dedup stored
//! in a system collection for 30 minutes; retry `TransientTransactionError` errors
//! once for retryable writes.
//!
//! TODO(M5): implement framing, dispatch, cursors, sessions, error mapping; fuzz the
//! decoder (arbitrary bytes -> no panic, bounded memory); driver smoke tests.

use mkdoc_core::Result;

/// Mongo wire opcodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum OpCode {
    Reply = 1,
    Query = 2004,
    Compressed = 2012,
    Msg = 2013,
}

/// Minimum/maximum wire versions advertised in `hello`.
pub const MIN_WIRE_VERSION: i32 = 0;
pub const MAX_WIRE_VERSION: i32 = 25; // tune for target server version compatibility

/// Decode the opcode from a raw header (16-byte header, opcode at offset 12).
pub fn peek_opcode(_header: &[u8; 16]) -> Result<OpCode> {
    todo!("M5: decode wire opcode")
}

/// TODO(M5): handle one connection: read messages, dispatch commands, write replies.
pub fn serve_connection(_stream: &mut dyn crate::transport::Stream) -> Result<()> {
    todo!("M5: Mongo wire connection loop")
}
