//! HTTP/REST + gRPC gateway.
//!
//! REST (M12):
//! - `POST /v1/db/{db}/collections/{coll}/documents` (query/filters/sort/limit)
//! - `POST/GET/PATCH/DELETE /v1/.../documents/{id}`
//! - `POST /v1/.../aggregate`
//! - `GET /v1/.../changes` (SSE/WebSocket change stream)
//! - admin endpoints (see mkdoc-observe::admin_api)
//! - JSON relaxed/extended mapping via mkdoc-codec
//! gRPC (later): protobuf service mirroring the command set for typed clients.
//!
//! TODO(M12): implement with `hyper`/`axum` or a minimal HTTP/1.1 parser; auth via
//! bearer tokens/API keys integrated with mkdoc-security RBAC.

use mkdoc_core::Result;

pub fn serve_rest_connection(_stream: &mut dyn crate::transport::Stream) -> Result<()> {
    todo!("M12: REST frontend")
}
