# mkdocument — Compatibility (Mongo wire & query surface)

This document is the source of truth for **what mkdocument claims to be compatible
with**, and what it explicitly does not support.

## 1. Target

- **Wire protocol:** MongoDB wire protocol, `OP_MSG` (primary) + legacy
  `OP_QUERY`/`OP_REPLY`/`OP_GET_MORE`/`OP_KILL_CURSORS` handshake support,
  `OP_COMPRESSED` (zstd/snappy/zlib). Advertised `minWireVersion = 0`,
  `maxWireVersion = 25` (MongoDB 8.0 surface).
- **Ecosystem target:** `mongosh` and official drivers (Go `mongo-driver`,
  Node `mongodb`, PyMongo) for the supported command subset.
- **Non-goal:** byte-identical `explain()` output, message text, or every
  deprecated/enterprise feature. Error **codes and labels** for the mapped cases
  are compatible; message bodies may differ.

### 1.1 Client strategy (D24)

- **Online clients (primary): MongoDB clients.** Official MongoDB drivers (Go,
  Node.js, Python, Java, C#, …), `mongosh`, ODMs (Mongoose, Prisma, …), Compass
  and MongoDB-compatible BI tooling connect via the wire protocol. mkdocument
  implements the server side; there is **no general-purpose client library to
  write or maintain**.
- **Offline sync, native/embedded:** use the mkdocument embedded engine (Go library or
  WASM) plus the small sync loop (durable outbox + pull/push + checkpoints) from
  [OFFLINE_SYNC.md](OFFLINE_SYNC.md). Sync endpoints are plain HTTPS JSON/SSE
  (`/sync/v1/*`), callable from any language.
- **Offline sync, web/JS (optional, M11b):** implement the **CouchDB Replication
  Protocol** subset so **PouchDB** (and other CouchDB-compatible clients) can sync
  with mkdocument unchanged — reuse a proven offline-first client instead of writing a
  new JS SDK.
- **Other frontends (planned):** REST/HTTP for simple integrations, SQL wire
  frontend, and a Redis/RESP compatibility shim for cache workloads. None replaces
  the primary MongoDB client story.

## 2. Command support matrix

| Command | Status | Milestone |
|---|---|---|
| `hello` / `isMaster` / `ping` / `buildInfo` | supported | M5 |
| `find`, `insert`, `update`, `delete`, `findAndModify` | supported | M5 |
| `getMore`, `killCursors`, `count`, `distinct` | supported | M5 |
| `aggregate` (stages in §4) | supported subset | M4/M5 |
| `createIndexes`, `dropIndexes`, `listIndexes`, `listCollections`, `listDatabases` | supported | M5 |
| `drop`, `create`, `collMod`, `renameCollection`, `bulkWrite` | supported | M5 |
| `endSessions`, `refreshSessions` | supported | M5 |
| `startTransaction`, `commitTransaction`, `abortTransaction` (sessions) | supported | M7 |
| `saslStart`, `saslContinue` (SCRAM-SHA-256), x.509 | supported | M5 |
| `replSetInitiate`, `replSetGetStatus`, `replSetReconfig`, `replSetStepDown`, `hello` replica-set fields | supported | M8 |
| `createUser`, `updateUser`, `dropUser`, `usersInfo` | minimal (credentials) M5; full RBAC M12 | M5/M12 |
| `getParameter`, `setParameter`, `serverStatus` | subset | M5/M12 |
| `explain` | supported (shape may differ; see §6) | M4 |
| `$where`, map-reduce, `eval` | **not supported** (returns 59 CommandNotFound / validation error) | — |
| `collMod` index hide/unhide, TTL changes | supported | M3/M12 |
| `shardCollection`, `moveChunk`, `reshardCollection` | supported | M9 |
| GridFS | works as normal collections via drivers (no server special-casing) | M5 |

Unknown commands return Mongo error **59 `CommandNotFound`** with a clear message.
Unsupported options on a supported command return `BadValue` (2) /
`Unsupported` with the option name. mkdocument never silently ignores an option.

## 3. BSON & document types

- Supported: Null, Bool, Int32, Int64, Double, Decimal128, String, ObjectId,
  DateTime (ms), Binary, Regex, Array, Embedded Document, UUID (binary subtype 4),
  Timestamp (internal), MinKey/MaxKey (ordering only).
- Canonical stored form: BSON bytes. Trailing zero padding in fixed-width slots
  is not part of the payload (length-prefixed decode).
- Max document size: `maxBsonObjectSize` = min(16 MiB, collection `DocMaxBytes`).
- **Zero-copy rule:** public decode APIs copy strings/binary into owned memory.
  Zero-copy aliasing (`unsafe.String` over a pinned buffer) is internal-only for
  batch scans whose buffer stays pinned for the scan lifetime; pooled buffers are
  never returned aliased to callers.
- Field order is preserved. Numeric comparison is cross-type (Int32/Int64/Double/
  Decimal128) matching BSON order; `$eq` numeric equality `1 == 1.0 == 1L`.

## 4. Aggregation stages & expressions

| Stage | Status | Milestone |
|---|---|---|
| `$match`, `$project`, `$addFields`, `$set`, `$unset`, `$group`, `$sort`, `$limit`, `$skip`, `$unwind`, `$count`, `$replaceRoot`, `$replaceWith`, `$sortByCount`, `$sample`, `$bucket`, `$bucketAuto` | supported | M4 |
| `$lookup` (localField/foreignField form + pipeline form) | supported | M4 |
| `$unionWith`, `$facet`, `$out`, `$merge` | supported | M4 |
| `$vectorSearch` (with filter, limit, numCandidates) | supported | M6 |
| `$search` (text/compound/phrase/prefix/fuzzy) | supported subset | M6 |
| `$geoNear`, `$geoWithin`, `$geoIntersects` | supported | M6 |
| `$changeStream` (+ `fullDocument`, `fullDocumentBeforeChange`, resume tokens) | supported | M8 |
| `$graphLookup` | supported | M6 |
| `$where`, `$function` (JS) | not supported; `$function` can call a sandboxed WASM UDF (M11) | — |
| `$setWindowFields`, window accumulators | subset (ROW_NUMBER/RANK + basic aggregates) | M4 |

Expressions: field paths, literals, `$cond`, `$switch`, `$ifNull`, `$let`,
arithmetic, comparison, boolean, string, array, date, set, type conversion, and
the standard accumulators (`$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`,
`$push`, `$addToSet`, `$stdDevPop`, `$percentile`). Unsupported operators return a
clear validation error naming the operator.

## 5. `$regex` — RE2 subset (NOT PCRE)

Go's `regexp` package (RE2) is used; it is linear-time (safe from catastrophic
backtracking) but lacks PCRE features. Supported: literals, `.`, character classes,
`\d \w \s` and Unicode classes, quantifiers (`* + ? {m,n}`), alternation,
capturing/non-capturing/named groups, anchors `^ $ \b \B`, inline flags `(?i)`,
and options `i`, `m`, `s`, `x`.

**Rejected with a validation error** (documented, tested): lookahead `(?=...)`
`(?!...)`, lookbehind `(?<=...)` `(?<!...)`, backreferences `\1`, conditionals,
atomic groups `(?>...)`, recursion, possessive quantifiers. If demand emerges, a
PCRE2 engine can be added behind a build tag (opt-in, with a backtracking budget).

## 6. Known behavioural differences

- `explain()` returns a JSON/text plan with the same high-level fields where
  possible, but the plan shapes, stage names, and cost numbers are mkdocument's own.
- Error messages differ; error codes/labels follow the mapped catalog
  (`internal/protocol/errorcodes.go`).
- Collation: UTF-8 simple binary and a documented subset of ICU-style collations
  (case/accent/pad levels) — full ICU parity is not claimed.
- `readConcern`/`writeConcern`: `local`, `majority`, `snapshot`, `linearizable`
  (M7/M8) and `w:0/1/majority`, `j`, `wtimeout`; other combos return a clear error.
- Change stream resume tokens are opaque to clients and validated; a token older
  than the retained oplog returns a clear `ChangeStreamHistoryLost` error.
- Transaction limits: snapshot isolation by default, optional SSI (M7); no
  cross-shard transactions without sharding enabled (M9); `maxTransactionLock`-like
  limits are documented per release.

## 7. Driver test matrix (CI, M5+)

| Driver | Version tested | Coverage |
|---|---|---|
| `mongosh` | latest stable | connect, handshake, CRUD, cursors, indexes, basic aggregation, transactions |
| Go `mongo-driver` | pinned latest | CRUD, cursors, aggregation, sessions/transactions, change streams (M8) |
| Node `mongodb` | pinned latest | CRUD, cursors, aggregation, sessions |
| PyMongo | pinned latest | CRUD, cursors, aggregation, sessions |
| PouchDB (optional, M11b) | pinned latest | bidirectional sync via CouchDB replication endpoint: `_changes`, `_revs_diff`, `_bulk_docs` (`new_edits=false`), `_local` checkpoints, 409 conflict handling |

Each driver smoke test runs against the container build on every PR; failures
block merge. New commands/options must update this matrix and the tests in the
same change.

## 8. Offline sync & optional CouchDB replication protocol

The native offline sync protocol (scopes, checkpoints, durable outbox, idempotent
push/pull, conflict policies) is specified in [OFFLINE_SYNC.md](OFFLINE_SYNC.md).
It is a separate HTTP/SSE API (`/sync/v1/*`), not a MongoDB wire command.

Optional M11b adds a CouchDB-compatible HTTP subset used by PouchDB replication:

| CouchDB API | Purpose |
|---|---|
| `GET /` | server welcome/version (clients probe it before replication) |
| `GET/POST/DELETE /_session` + HTTP Basic / cookie `AuthSession` | authentication for CouchDB clients (same principals/RBAC as native auth) |
| `HEAD/GET/PUT /{db}` | database info / create (maps to a mkdocument collection or scope view) |
| `GET /{db}/_changes` (`since`, `limit`, `feed=normal\|longpoll\|continuous`) | change feed backed by the oplog/scope sequence |
| `POST /{db}/_revs_diff` | find revisions the target is missing |
| `GET /{db}/{docid}?revs=true&open_revs=[...]` | fetch leaf revisions / conflict siblings |
| `POST /{db}/_bulk_docs` (`new_edits=false`) | idempotent bulk push preserving `_rev` ancestry |
| `POST /{db}/_bulk_get` (optional) | batch fetch used by some PouchDB versions; implemented if observed by integration tests |
| `PUT /{db}/{docid}?new_edits=false` | single-document push (attachments optional) |
| `POST /{db}/_ensure_full_commit` | durability barrier |
| `GET/PUT /{db}/_local/{id}` | replication checkpoints per replication ID |

Mapping notes: `_rev` = `<gen>-<hash>` where `gen` is the document version
counter (monotonic lineage generation) and `hash` is the lower-hex first 32 chars
of SHA-256 over canonical encoded document bytes + parent rev hash (deterministic,
opaque to clients); ancestry is retained up to a configurable depth (default 1000)
for `_revisions`/`_revs_diff`/`open_revs`. Conflicting leaf revisions are stored
as bounded sibling records (CouchDB/PouchDB conflict semantics, retained for
`ConflictSiblingRetentionSecs` and capped per document, default 10 — exceeding the
cap returns a clear conflict error, never silent loss). `_id` maps to the primary
index; `_deleted: true` tombstones follow the sync window; attachments use inline
base64 first (PouchDB default), `multipart/related` later. Auth uses
`_session` + Basic/cookie (`HttpOnly; Secure; SameSite=Strict`) with the same
RBAC/scope enforcement; non-loopback requires TLS. HTTP errors use the CouchDB
`error`/`reason` JSON shape with 401/403/404/409/412/500. This optional frontend
is delivered after the native sync protocol (M11b, stretch).
