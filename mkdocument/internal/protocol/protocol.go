// Package protocol contains the network frontends over the query/doc layer:
//
//   - mongo.go: MongoDB wire protocol (OP_MSG, OP_QUERY, OP_REPLY, OP_COMPRESSED,
//     hello/isMaster, SCRAM-SHA-256 / x.509 auth, sessions, retryable writes,
//     cursors/getMore, transactions, CRUD + aggregation + index commands)
//   - auth.go: SCRAM-SHA-256 implementation, auth plugin registry
//   - cursor.go: server-side cursors (batch streaming, timeouts, killCursors)
//   - errorcodes.go: Mongo error code/label mapping
//   - transport.go: listeners (TCP/Unix, SO_REUSEPORT, worker accept loops),
//     TLS hooks, connection limits, graceful shutdown
//   - compression.go: zstd/snappy/zlib framed compression
//   - sql.go / rest.go / redis.go: SQL wire, HTTP/REST+gRPC, RESP compat
//
// Planned deps: crypto/sha256+hmac (SCRAM), golang.org/x/crypto/pbkdf2,
// github.com/klauspost/compress/zstd, github.com/golang/snappy, compress/zlib.
package protocol
