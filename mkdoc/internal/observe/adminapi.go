package observe

// Admin HTTP API (consumed by the admin UI). Full contract: docs/OPERATIONS.md §5.
//
// Endpoints (planned):
//   - GET  /api/v1/collections, GET /api/v1/collections/{c}/documents
//   - POST /api/v1/collections/{c}/documents (insert/update/delete/query)
//   - GET/POST/DELETE /api/v1/collections/{c}/indexes
//   - POST /api/v1/collections/{c}/aggregate, /explain
//   - GET  /api/v1/metrics (Prometheus), GET /api/v1/stats
//   - GET  /api/v1/cluster (replica set/shard status), POST /api/v1/cluster/*
//   - GET  /api/v1/changes (SSE/WebSocket change stream)
//   - POST /api/v1/backup, /restore
//   - GET  /api/v1/advisor, POST /api/v1/advisor/apply
//   - GET  /api/v1/audit (search/verify)
//   - GET  /api/v1/profile (slow queries)
//
// All authenticated via bearer token/session (internal/security), RBAC enforced.
//
// TODO(M12): implement HTTP router (net/http ServeMux with method+path patterns),
// JSON responses, pagination, CSRF/CORS policy for the admin UI, SSE streaming.

// HandleRequest routes one admin API request and returns the response body.
func HandleRequest(method, path string, body []byte) ([]byte, error) {
	panic("TODO(M12): admin API routing")
}
