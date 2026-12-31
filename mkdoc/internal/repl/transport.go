package repl

// Raft transport: framed binary RPCs over TCP (+TLS), connection pooling per
// peer, batching of AppendEntries, backpressure, timeouts, reconnect/backoff.
//
// TODO(M8): message format (u32 len | u16 version | u8 msg_type | payload),
// handshake with cluster/node ids, heartbeat coalescing, metrics (rpc latency,
// inflight, dropped), fault injection hooks for tests.

// RaftTransport sends Raft messages to peers.
type RaftTransport interface {
	Send(to NodeID, message []byte) error
}
