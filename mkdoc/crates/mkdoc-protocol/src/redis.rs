//! Optional Redis RESP2/RESP3 compatibility shim over the KV/doc layer for
//! cache/session workloads (SET/GET/TTL/HASH/LIST/ZSET/EVAL...).
//!
//! TODO(M12, optional): implement only if users need Redis drop-in; reuse the
//! document/KV storage. Keep out of critical path.

use mkdoc_core::Result;

pub fn serve_resp_connection(_stream: &mut dyn crate::transport::Stream) -> Result<()> {
    todo!("M12: Redis RESP shim")
}
