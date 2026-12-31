//! Admin HTTP API (consumed by `mkdoc/admin-ui`).
//!
//! Endpoints (planned):
//! - `GET  /api/v1/collections` / `GET /api/v1/collections/{c}/documents`
//! - `POST /api/v1/collections/{c}/documents` (insert/update/delete/query)
//! - `GET/POST/DELETE /api/v1/collections/{c}/indexes`
//! - `POST /api/v1/collections/{c}/aggregate` / `explain`
//! - `GET  /api/v1/metrics` (Prometheus) / `GET /api/v1/stats`
//! - `GET  /api/v1/cluster` (replica set/shard status), `POST /api/v1/cluster/*`
//! - `GET  /api/v1/changes` (SSE/WebSocket change stream)
//! - `POST /api/v1/backup` / `restore`
//! - `GET  /api/v1/advisor` / `POST /api/v1/advisor/apply`
//! - `GET  /api/v1/audit` (search/verify)
//! - `GET  /api/v1/profile` (slow queries)
//! All authenticated via bearer token/session (mkdoc-security), RBAC enforced.
//!
//! TODO(M12): implement HTTP router (small hand-rolled or axum), JSON responses,
//! pagination, CSRF/CORS policy for the admin UI, streaming/SSE change events.

use mkdoc_core::Result;

pub fn handle_request(_method: &str, _path: &str, _body: &[u8]) -> Result<Vec<u8>> {
    todo!("M12: admin API routing")
}
