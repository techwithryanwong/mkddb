# mkdocument — REST / HTTP API (planned, M12)

Secondary frontend over the same query/doc engine for simple integrations,
serverless functions, browser `fetch`, and the admin UI. The **primary** online
client interface remains the MongoDB wire protocol (official drivers, `mongosh`,
ODMs — see [COMPATIBILITY.md](COMPATIBILITY.md)). The offline sync endpoints live
separately under `/sync/v1/*` ([OFFLINE_SYNC.md](OFFLINE_SYNC.md)); the admin API
lives under `/api/v1/*` ([OPERATIONS.md](OPERATIONS.md) §5).

Status: designed (M12); implementation stub is `internal/protocol/rest.go`.
Bind a dedicated listener/port (e.g. `127.0.0.1:27080`); non-loopback requires
TLS + auth (D22).

## 1. Conventions

- **Base path:** `/v1` for data API. Database and collection names are path
  segments URL-escaped.
- **Auth:** `Authorization: Bearer <token>` (short-lived API token) or admin
  session cookie for the UI. RBAC + document-level policies are enforced exactly
  as online queries (same principals as wire auth). CORS is opt-in per allowed
  origin list.
- **Content type:** `application/json` using relaxed/extended JSON from
  `internal/codec` (`$oid`, `$date`, `$numberLong`, `$binary`, `$decimal128`);
  responses include `schemaVersion`/`apiVersion`. Optional
  `Accept-Encoding: zstd`.
- **Errors:** JSON `{"error":{"code":"...","message":"...","details":...}}` with
  HTTP status. Codes map from `core.Kind` (`duplicate_key`, `validation`,
  `not_found`, `conflict`, `timeout`, `overloaded`, `unsupported`, `internal`) plus
  REST-specific `bad_request`, `unauthorized`, `forbidden`, `payload_too_large`,
  `rate_limited`.
- **Idempotency:** mutating requests accept `Idempotency-Key: <uuid>`; retries with
  the same key return the original result (REST equivalent of sync `opId`).
- **Optimistic concurrency:** document responses carry `ETag: "<version>"`; updates
  accept `If-Match: "<version>"` and return `409 conflict` with the current doc on
  mismatch (or apply the collection's `reject`/policy — REST defaults to reject).
- **Pagination:** query bodies use `limit` (default 100, max 1000) and cursor-based
  paging (`nextCursor`); no offset-based paging for large result sets.

## 2. Data endpoints

Base: `/v1/db/{db}/collections/{coll}`

| Method & path | Body / params | Response |
|---|---|---|
| `POST .../documents/query` | `{ "filter": {..}, "projection": {..}, "sort": {..}, "limit": 100, "cursor": null }` | `{ "documents": [...], "nextCursor": "..." }` |
| `POST .../documents` | one document or `{ "documents": [...] }`; header `Idempotency-Key` optional | `{ "insertedIds": [...], "ids": [...] }` (201) |
| `GET .../documents/{id}` | query `projection`; optional `?readConcern=local\|majority` | `{ "document": {...} }` + `ETag` |
| `PATCH .../documents/{id}` | `{ "update": { "$set": {...}, "$inc": {...} } }`; optional `If-Match` | `{ "document": {...}, "modified": true }` + `ETag` |
| `PUT .../documents/{id}` | full document (replace; `upsert=true` query option) | 200/201 + `ETag` |
| `DELETE .../documents/{id}` | optional `If-Match` | 204 or `{ "deletedCount": 1 }` |
| `POST .../aggregate` | `{ "pipeline": [ {"$match": {...}}, ... ] }` | `{ "documents": [...] }` |
| `GET .../changes?since=<token>` | optional `filter`/pipeline subset; SSE (`text/event-stream`) | stream of change events (same shape as pull changes) |
| `GET .../indexes` / `POST .../indexes` / `DELETE .../indexes/{name}` | index spec `{keys, name, unique, sparse, partialFilterExpression, expireAfterSeconds, ...}` | list/created/204 |
| `GET .../stats` | — | count, size, index stats, schemaVersion |

Database/collection management:

| Method & path | Purpose |
|---|---|
| `GET /v1/db/{db}/collections` | list collections |
| `POST /v1/db/{db}/collections` | create collection (`name`, `validator`, `schemaVersion`, caps) |
| `DELETE /v1/db/{db}/collections/{coll}` | drop collection |
| `GET /v1/db/{db}/collections/{coll}/schema` | collection options/validators/index specs |

Query parameters common to reads: `readConcern=local|majority|snapshot`
(`afterClusterTime` for causal reads, M7). Writes: `writeConcern=w:1|majority`,
`journal=true|false` (map to DurabilityLevel, M7). `maxTimeMS` supported on query
and aggregate.

## 3. Status codes

| Status | When |
|---|---|
| 200/201/204 | success |
| 400 `bad_request` | malformed JSON/query/options |
| 401/403 | unauthenticated / not permitted |
| 404 | collection/document/cursor not found |
| 409 `conflict` | duplicate `_id`/unique key, `If-Match` version mismatch, write conflict |
| 413 `payload_too_large` | exceeds batch/body/document limits |
| 422 `validation` | schema validation failed |
| 429 `rate_limited` | rate/tenant limit (honor `Retry-After`) |
| 500/503 | internal/overloaded (transient, retry with backoff) |

## 4. Semantics & mapping

- The REST layer decodes JSON → `core.Document`, runs the same MQL filter/update/
  aggregation parser and optimizer as the wire protocol, and returns results; no
  engine logic is duplicated. Document-level security filters are ANDed as usual.
- Cursors: `nextCursor` is an opaque paginated cursor backed by the same server
  cursor registry; idle expiry 10 min; killed by `DELETE /v1/cursors/{cursor}`.
- Change streams (SSE) reuse the oplog/change-stream implementation (M8) with
  resume tokens; `Last-Event-ID` acts as `since`.
- The admin API (`/api/v1`) is separate, uses admin tokens/cookies/CSRF policy,
  and is documented in [OPERATIONS.md](OPERATIONS.md) §5.
- Errors never include stack traces or internal paths; logs carry the request id
  (`X-Request-Id` propagated through traces).

## 5. Non-goals (v1)

- No GraphQL/gRPC gateway in v1 (gRPC can be added later mirroring the same
  command set).
- No HTTP/2 push, no server-rendered UI; the admin UI is a static SPA consuming
  `/api/v1`.
- No schema-per-table API; collections are schemaless documents with optional
  `$jsonSchema` validation.
