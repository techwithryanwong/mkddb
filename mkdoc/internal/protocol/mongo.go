package protocol

// MongoDB wire protocol frontend.
//
// Wire messages:
//   - OP_MSG (2013): sections kind 0 (body) / kind 1 (document sequence);
//     flags: checksumPresent, moreToCome, exhaustAllowed
//   - OP_QUERY (2004) legacy: used by handshake/find/getMore/killCursors on old
//     drivers; OP_REPLY (1) response; OP_COMPRESSED (2012) wrapper
//   - header: messageLength, requestID, responseTo, opCode
//
// Handshake: `hello` / legacy `isMaster` / `ismaster` — reply with
// `helloOk: true`, `maxBsonObjectSize`, `maxMessageSizeBytes`,
// `maxWriteBatchSize`, `logicalSessionTimeoutMinutes`, `minWireVersion/
// maxWireVersion`, topology info (standalone vs replica set setName/me/primary/
// secondaries/hosts), `saslSupportedMechs`.
//
// Modern driver requirements (audit G15; M5-02/M5-07/M5-10/M5-14):
// awaitable `hello` with `topologyVersion` + `maxAwaitTimeMS` (reply with
// moreToCome after timeout/wakeup), exhaust cursors, speculative
// `speculativeAuthenticate` in `hello`, and `getParameter` keys drivers query.
//
// Commands to wire (M5): find, insert, update, delete, findAndModify, getMore,
// killCursors, count, distinct, aggregate, createIndexes, dropIndexes,
// listIndexes, listCollections, listDatabases, drop, create, collMod,
// renameCollection, bulkWrite, hello, ping, buildInfo, serverStatus (subset),
// endSessions, refreshSessions, startTransaction/commitTransaction/
// abortTransaction.
//
// Sessions/retryable writes: logical session id (lsid) + txnNumber dedup stored
// in a system collection for 30 minutes; retry TransientTransactionError errors
// once for retryable writes.
//
// TODO(M5): implement framing, dispatch, cursors, sessions, error mapping; fuzz
// the decoder (arbitrary bytes -> no panic, bounded memory); driver smoke tests.

// OpCode is a Mongo wire opcode.
type OpCode int32

const (
	OpReply      OpCode = 1
	OpQuery      OpCode = 2004
	OpCompressed OpCode = 2012
	OpMsg        OpCode = 2013
)

// Wire protocol versions advertised in hello. Target: MongoDB 8.0 wire surface
// (maxWireVersion 25) for the command subset documented in docs/COMPATIBILITY.md.
// Drivers negotiate the handshake; unsupported commands return Mongo error 59
// (CommandNotFound) with a clear message, never a crash or silent no-op.
const (
	MinWireVersion int32 = 0
	MaxWireVersion int32 = 25
)

// PeekOpcode decodes the opcode from a raw 16-byte header (opcode at offset 12).
func PeekOpcode(header [16]byte) (OpCode, error) { panic("TODO(M5): decode wire opcode") }

// ServeConnection handles one Mongo-wire connection: read messages, dispatch
// commands, write replies.
func ServeConnection(stream Stream) error { panic("TODO(M5): Mongo wire connection loop") }
