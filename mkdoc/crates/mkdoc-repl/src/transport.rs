//! Raft transport: framed binary RPCs over TCP (+TLS), connection pooling per
//! peer, batching of AppendEntries, backpressure, timeouts, reconnect/backoff.
//!
//! TODO(M8): message format (`u32 len | u16 version | u8 msg_type | payload`),
//! handshake with cluster/node ids, heartbeat coalescing, metrics (rpc latency,
//! inflight, dropped), fault injection hooks for tests.

use mkdoc_core::Result;

pub trait RaftTransport: Send + Sync {
    fn send(&self, _to: crate::raft::NodeId, _message: Vec<u8>) -> Result<()>;
}
