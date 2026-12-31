package protocol

// HTTP/REST + gRPC gateway. Full planned REST spec: docs/REST_API.md.
//
// REST (M12):
//   - POST /v1/db/{db}/collections/{coll}/documents (query/filters/sort/limit)
//   - POST/GET/PATCH/DELETE /v1/.../documents/{id}
//   - POST /v1/.../aggregate
//   - GET  /v1/.../changes (SSE/WebSocket change stream)
//   - admin endpoints (see internal/observe admin API)
//   - JSON relaxed/extended mapping via internal/codec
//   - gRPC (later): protobuf service mirroring the command set for typed clients
//
// TODO(M12): implement with net/http (Go 1.22+ ServeMux patterns) or a small
// router; auth via bearer tokens/API keys integrated with internal/security RBAC.

// ServeRESTConnection handles one REST connection (HTTP keep-alive).
func ServeRESTConnection(stream Stream) error { panic("TODO(M12): REST frontend") }
