package protocol

// Optional Redis RESP2/RESP3 compatibility shim over the KV/doc layer for
// cache/session workloads (SET/GET/TTL/HASH/LIST/ZSET/EVAL...).
//
// TODO(M12, optional): implement only if users need a Redis drop-in; reuse the
// document/KV storage. Keep out of the critical path.

// ServeRESPConnection handles one Redis RESP connection.
func ServeRESPConnection(stream Stream) error { panic("TODO(M12): Redis RESP shim") }
