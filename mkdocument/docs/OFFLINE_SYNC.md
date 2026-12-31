# mkdocument — Offline Sync Specification & Best Practices

Status: normative spec for **M11** (and the optional CouchDB/PouchDB compatibility
layer). Design decisions: [DECISIONS.md](DECISIONS.md) D24/D25. Architecture
overview: [ARCHITECTURE.md](ARCHITECTURE.md).

mkdocument's offline story is **local-first**: the app reads and writes its local
embedded mkdocument database immediately (no spinners, no network dependency), and a
sync engine reconciles changes with the server when connectivity allows. This
document specifies the client model, the protocol, conflict handling, and the
best practices we adopt from proven systems.

---

## 1. Goals & non-negotiables

1. **Reads and writes work offline**, against the full local database (queries,
   indexes, transactions) — not just a flat cache.
2. **No data loss on the client:** every local mutation is durably recorded
   before it is acknowledged to the app, then retried until the server confirms it.
3. **Resumable sync:** interrupted pulls, pushes, and initial bootstraps resume
   from a persisted checkpoint; nothing is re-sent from zero.
4. **Server is the authority** for authorization, schema validation, unique
   constraints, and final ordering, while conflict resolution policies are
   explicit and configurable per collection/field.
5. **Scoped sync:** each client syncs only the data it is allowed to see (scopes
   compiled with server-side security policies), never a full database by default.
6. **Bounded resources:** limited memory/disk/bandwidth; works on low-end mobile
   and web clients as well as 1 vCPU / 1 GiB servers (see BENCHMARKS.md).
7. **Simple, documented, versioned protocol** that reuses the existing change log
   (oplog) and can be spoken by a small SDK, REST/WebSocket clients, and — in an
   optional compatibility mode — PouchDB/CouchDB replication clients.

---

## 2. What best practice looks like (design principles)

These are the principles we adopt from production offline-sync systems:

- **Local-first UI, background sync.** User actions commit locally first and the
  sync engine runs in the background; UI shows per-record sync state
  (`synced` / `pending` / `conflict` / `failed`).
- **Durable outbox (mutation log).** A persisted, append-only queue of pending
  operations with client-generated idempotency keys and causal ordering; the
  outbox survives crashes/restarts and is only trimmed after durable server ack.
- **Checkpointed change feed.** Pull changes from a monotonically ordered change
  log (`since` token) using opaque, resumable checkpoints stored client-side
  (CouchDB's replication protocol uses `_local` checkpoint docs; our token is
  client-persisted and optionally mirrored server-side).
- **Snapshot + delta bootstrap.** Initial sync is a resumable, paginated snapshot
  at a known change-log position followed by incremental deltas — never a naive
  "download everything then watch changes".
- **Explicit conflict model.** Detect conflicts with base versions, and resolve
  them by declared policy: optimistically reject + rebase (default), per-field
  LWW with HLC timestamps, delta/merge operations, or CRDT types for genuinely
  collaborative data. Preserve the loser where useful (CouchDB-style conflict
  siblings) or return it to the client for user resolution.
- **Idempotent, at-least-once delivery.** Every push is idempotent by operation
  ID; retries are safe; duplicate or out-of-order deliveries converge.
- **Tombstones with a retention window.** Deletes replicate as tombstones that
  live longer than the maximum supported offline period; clients behind the
  window are told to resync from a fresh snapshot.
- **Versioned protocol and schema.** Capability/version negotiation on connect,
  per-collection schema versions, and backward-compatible upcasting rules.
- **Security is server-enforced per scope.** A client can never receive or write
  data outside its scope; tokens are per-device and revocable.
- **Observability.** Sync lag, conflict rate, bytes, retries, queue depth,
  resyncs and per-scope health are first-class metrics.

---

## 3. Architecture

```
┌──────────────────────────── client (device / browser / app) ────────────────────────────┐
│ App                                                                                      │
│  │ local reads/writes (offline-capable)                                                  │
│  ▼                                                                                       │
│ Embedded mkdocument engine (Go lib / WASM)  ──► local query indexes, transactions             │
│  │ write + outbox append (durable, atomic with local apply)                             │
│  ▼                                                                                       │
│ SyncEngine:  Outbox (mutation log)  ◄──►  SyncState (pull checkpoint, ack watermark)      │
│      │  push batches                          │  pull batches / live stream               │
└──────┼────────────────────────────────────────┼──────────────────────────────────────────┘
       │ HTTPS (REST/WS), JSON/BSON + zstd      │
       ▼                                        ▼
┌──────────────────────────── server: internal/edge sync service ──────────────────────────┐
│ AuthN/AuthZ ──► Scope resolver (collection + filter + fields, doc-level policy)          │
│   │                                                                                      │
│   ├─ Pull: ChangeLog (oplog) query by scope + since-token → ChangeBatch + checkpoint      │
│   ├─ Push: validate schema/authz → conflict policy → transaction → new versions + oplog   │
│   ├─ Bootstrap: snapshot at checkpoint → chunked pages (resumable token)                  │
│   ├─ Live: change stream (SSE / WebSocket) tailing the oplog after checkpoint            │
│   └─ Idempotency store: (clientId, opId) → result, retained for retry window             │
│                                                                                          │
│ internal/query · internal/doc · internal/txn · internal/index · internal/repl (oplog)     │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

The server-side change log is the existing oplog/change log from M8: every commit
already writes a structured `ChangeEvent` in the same transaction as the data
(transactional outbox guarantee). Sync is therefore a **read of the change log +
validated pushes through the normal transaction/index path** — no separate
replication mechanism.

---

## 4. Identifiers, versions, checkpoints

- **Client identity:** `clientId` = stable random UUID per install (persisted),
  with a separate human-friendly `deviceName`; credentials are per device and
  revocable. Multiple app instances (tabs/processes) on one device share a
  `clientId` only if they coordinate a single sync lock; otherwise each has its
  own `clientId`.
- **Operation identity:** `opId` = UUID generated once when the mutation is
  queued; retries reuse it. `(clientId, opId)` is the idempotency key.
- **Server versions:** every document version is identified by an opaque
  `version` (the `DocID` version / cluster-time + commit sequence from M1/M8).
  Clients never compute versions; they store the last server `version` they saw
  (`baseVersion`) and send it with mutations.
- **HLC:** clients attach a hybrid logical clock reading (`hlc`) to operations
  for tie-breaking in LWW policies. The server clamps/validates clock skew
  (default max drift 5 minutes) and assigns the authoritative cluster time.
  Wall-clock-only ordering is never trusted.
- **Scope checkpoint:** opaque token containing
  `{protocolVersion, scopeId, scopeHash, oplogPosition, collectionEpoch,
  authzEpoch, clusterId, incarnation}`. `clusterId` is the stable cluster UUID;
  `incarnation` increments on restore/PITR or a new data directory; `authzEpoch`
  increments on any RBAC/ABAC/document-policy change. A token with a mismatched
  `scopeHash`/`collectionEpoch`/`clusterId`/`incarnation`, an older `authzEpoch`,
  or one older than the oplog/tombstone retention window returns
  `resyncRequired: true` with a reason (`scope_changed`, `server_restored`,
  `authz_changed`, `tombstone_gap`); the client discards the scope cache and
  re-bootstraps (authz changes force revalidation).
- **Chained local edits:** a client may edit the same document several times while
  offline. The first pending op carries `baseVersion` (the last server version it
  saw); each later pending op on that document carries `prevOpId` = the previous
  pending op's `opId` and the same original `baseVersion`. An op with `prevOpId`
  is applied on top of the version produced by that previous op — the previous op
  must belong to the same `clientId` and be applied (in this batch or within
  idempotency retention). If the parent failed/conflicted, dependents return
  `conflict.type = "dependency_failed"` and the client rebases the whole chain
  together. Consecutive ops for the same `(clientId, document)` in one push batch
  are also auto-chained in request order (no explicit `prevOpId` needed).
- **Offline atomic multi-document groups:** `PushRequest.txnGroupID` +
  `atomic: true` groups ops (same scope; ≤ `MaxTxnGroupOps`, default 100) into one
  server transaction — all apply or none do; the group is recorded as a single
  oplog transaction with a shared `txnId`; the response carries per-op results and
  `groupStatus` (`applied|conflict|rejected`). On failure the client rebases and
  retries the whole group, preserving cross-document business invariants offline.
- **Schema version:** each collection has a schema version; responses include it
  so older clients can upcast or ask the user to update.

---

## 5. Scopes & authorization

A **scope** is the unit of replication: a set of collections, an optional MQL
filter, and optional field projection. Examples:

```json
{ "scopeId": "orders:region=eu", "collections": { "orders": { "filter": {"region": "eu"}, "fields": ["_id","status","total","updatedAt"] } } }
```

- Scopes are **validated and compiled server-side**; a client cannot widen a
  scope beyond its principal's RBAC/ABAC and document-level policies. Filters
  are combined with the security predicate (never replaced by it).
- Dynamic security changes (e.g. a document leaves a scope) are represented as
  **scope-exit events** (effectively a delete for that client's scope) so local
  cached data cannot outlive access.
- Changes outside the scope are never sent. Large scopes should be split into
  smaller scopes (by tenant, region, user, project) to bound bootstrap time and
  privacy exposure.
- Scope definitions are versioned: changing a scope's filter/fields changes
  `scopeHash`, forcing a clean re-bootstrap for affected clients.

### 5.1 Scope limits, evaluation and exit events

- **Limits** (`core.SyncConfig`): max scopes per client (default 32), max
  collections per scope (16), max filter depth (20), max projection fields (64).
  Exceeding a limit returns `bad_request` with a clear message; clients should
  split into smaller scopes (tenant, region, user, project).
- **Definition storage:** scopes are persisted server-side in the `_sync_scopes`
  system collection (`scopeId, ownerPrincipal, collections, filter, fields,
  scopeHash, createdAt, updatedAt, authzEpoch`), compiled once per definition into
  a normalized predicate + referenced collections/paths list.
- **Evaluation cost:** the sync service keeps an in-memory registry of compiled
  scope predicates. For each oplog entry only scopes whose collections include
  the entry's namespace are evaluated (pure predicate over old/new document, same
  semantics as online filters). Predicates should reference indexed/hot fields;
  evaluation work is bounded by the filter-depth/projection caps, and metrics
  record scope evaluations/sec so over-budget scopes can be rejected or split.
- **Scope-exit events:** on update/replace the server evaluates the old and new
  documents against the scope predicate. When the old document matched and the
  new one no longer matches (for example a field moved out of the filter, a
  projection removed the doc, or authorization no longer permits it), the server
  emits a derived `scope_exit` change for that scope (`op: "scope_exit"`, new
  version, no full doc). The client deletes the document from its local scope
  cache — the collection document itself is untouched. A real delete emits a
  normal `delete` tombstone.
- **Authorization changes:** RBAC/ABAC/document-policy changes bump `authzEpoch`
  (and per-principal policy version). Clients with an older `authzEpoch` receive
  `resyncRequired(authz_changed)` on their next pull/push/stream and re-bootstrap
  with the new security predicate; scope-exit events cover incremental removals.

---

## 6. Sync protocol v1

Transport: HTTPS, JSON bodies (relaxed/extended JSON mapping from `internal/codec`),
optional `Content-Encoding: zstd`. Live updates: Server-Sent Events (SSE) or
WebSocket; long-poll fallback. Endpoints are served by `internal/edge` sync
service (REST listener in `internal/protocol`).

### 6.1 Handshake

`POST /sync/v1/handshake` (or via the first request's headers)

Request:
```json
{ "protocolVersion": 1, "clientId": "6f1c...", "appVersion": "2.4.0",
  "capabilities": ["zstd", "sse", "crdt", "bson"] }
```
Response:
```json
{ "protocolVersion": 1, "minSupportedClientProtocol": 1, "serverTime": 1735600000000,
  "clusterId": "c-9f2a...", "incarnation": 7, "authzEpoch": 3,
  "maxPushOps": 256, "maxPushBytes": 1048576, "maxPullChanges": 1000,
  "maxPullBytes": 2097152, "maxScopesPerClient": 32, "maxTxnGroupOps": 100,
  "tombstoneRetentionSecs": 2592000, "oplogRetentionSecs": 2592000,
  "idempotencyRetentionSecs": 2592000, "conflictSiblingRetentionSecs": 2592000 }
```
Clients persist `clusterId`, `incarnation`, `authzEpoch` and include them in
their checkpoint tokens (opaque on the wire, checked by the server).

### 6.2 Bootstrap (initial sync for a scope)

`POST /sync/v1/scopes/{scopeId}/bootstrap`

Request: `{ "collections": ["orders"], "pageSize": 500, "pageToken": null }`

- Page 1 returns documents ordered by stable `_id` (DocID order) at a **frozen
  checkpoint** (oplog position P), plus a `pageToken` and `hasMore`.
- Subsequent pages pass the returned `pageToken`; the server resumes from the
  cursor encoded in that token at the same snapshot checkpoint. Large scopes are
  chunked (bytes/row limits).
- When `hasMore` is false, the client stores checkpoint P and switches to
  incremental pulls (`since = P`), then opens the live stream.
- Bootstrap is resumable after disconnects: the client persists `pageToken` and
  checkpoint; progress is reported (`docsDone/docsTotal/bytes`).

### 6.3 Pull

`POST /sync/v1/scopes/{scopeId}/pull`
```json
{ "since": "<checkpoint token>", "limit": 1000, "maxBytes": 2097152 }
```
Response:
```json
{
  "changes": [
    { "seq": "0000A1F2-0011", "op": "insert", "ns": "shop.orders", "id": "ord-1001",
      "version": "v17", "doc": { "_id": "ord-1001", "status": "paid", "total": 4200 } },
    { "seq": "0000A1F2-0012", "op": "update", "ns": "shop.orders", "id": "ord-1002",
      "version": "v9", "baseVersion": "v8",
      "updatedFields": { "status": "shipped" }, "removedFields": [] },
    { "seq": "0000A1F2-0013", "op": "delete", "ns": "shop.orders", "id": "ord-1003",
      "version": "v4", "tombstone": true }
  ],
  "checkpoint": "<opaque token after last change>",
  "hasMore": false,
  "resyncRequired": false
}
```
Rules:
- `seq` is strictly increasing within a scope; changes are delivered at least once,
  in order. Applying the same change twice is idempotent (idempotent by `id` +
  `version`).
- Full `doc` on insert/replace/updateLookup; for updates a delta (`updatedFields` /
  `removedFields`) is sent when the client's `baseVersion` matches; otherwise the
  full document is sent (self-healing).
- After the batch, the client persists `checkpoint` atomically with the applied
  changes (same local transaction where possible) so a crash cannot skip changes.
- `resyncRequired: true` with a reason (`tombstone_gap`, `scope_changed`,
  `authz_changed`, `server_restored`) means the client discards its scope cache
  and bootstraps again (and revalidates identity/scope).
- `scope_exit` changes remove the document from the local scope cache (derived
  event; the collection document is not deleted). Changes that belong to one
  atomic server transaction share `txnId` and arrive adjacent; the client applies
  them atomically in the local transaction.
- Each change carries `schemaVersion`; an incompatible client gets
  `schema_outdated` and must update.

### 6.4 Push

`POST /sync/v1/scopes/{scopeId}/push`

```json
{
  "txnGroupID": null,
  "atomic": false,
  "ops": [
    { "opId": "0b51...", "op": "update", "ns": "shop.orders", "id": "ord-1002",
      "baseVersion": "v9", "hlc": 1735600123456,
      "updatedFields": { "status": "packed" }, "removedFields": [] },
    { "opId": "7e22...", "op": "update", "ns": "shop.orders", "id": "ord-1002",
      "baseVersion": "v9", "prevOpId": "0b51...", "hlc": 1735600123999,
      "updatedFields": { "status": "delivered" }, "removedFields": [] },
    { "opId": "3c9a...", "op": "insert", "ns": "shop.orders", "id": "ord-1004",
      "doc": { "_id": "ord-1004", "status": "new", "total": 1500 } }
  ]
}
```
For an offline atomic multi-document transaction:
`{ "txnGroupID": "tg-8a1...", "atomic": true, "ops": [ ... ] }`.

Response (one status per op, in request order):
```json
{
  "results": [
    { "opId": "0b51...", "status": "applied", "version": "v10" },
    { "opId": "7e22...", "status": "applied", "version": "v11" },
    { "opId": "3c9a...", "status": "conflict", "reason": "duplicate_key",
      "conflict": { "type": "duplicate_key", "serverVersion": "v1",
                    "serverDoc": { "_id": "ord-1004", "status": "new", "total": 1600 } } }
  ],
  "groupStatus": "",
  "checkpoint": "<current server checkpoint for this scope>"
}
```
Statuses: `applied`, `applied_merged` (a merge/LWW policy accepted after
reconciliation), `conflict` (rebase/retry or surface to user), `rejected`
(validation/authz/permanent error — do not retry), `duplicate` (idempotent replay
of an already-applied op, returns the stored result). Conflict types:
`version_mismatch`, `duplicate_key`, `deleted`, `schema_outdated`,
`dependency_failed`.

- **Idempotency:** the server keeps `(clientId, opId) -> result` for at least
  `idempotencyRetentionSecs` (default 30 days, equal to the tombstone/offline
  window — never shorter than the longest supported offline/retry period, see
  §9.1). Replays return the original result as `duplicate` without re-applying.
  For deployments supporting very long offline periods, per-document applied-op
  IDs can extend dedup beyond the window. Ops are applied via normal
  transactions; by default a push batch is processed per-op so one conflict does
  not fail unrelated ops.
- **Chained edits:** an op with `prevOpId` chains onto that parent's resulting
  version (same `clientId`); if the parent failed, the dependent returns
  `conflict` with `type: "dependency_failed"` and the client rebases the whole
  chain. Consecutive ops for the same `(clientId, document)` in one push batch
  auto-chain in request order. Max chain depth per push is `maxTxnGroupOps`.
- **Atomic groups:** when `txnGroupID` is non-empty and `atomic` is true, all ops
  in the group (same scope, ≤ `maxTxnGroupOps`, default 100) apply in one server
  transaction or none apply. The response carries per-op results plus
  `groupStatus` (`applied|conflict|rejected`); the oplog contains one transaction
  record with a shared `txnId`. A conflict/rejection rolls the whole group back;
  the client rebases and retries the entire group (preserving business
  invariants offline).
- **Ordering:** ops are applied in request order; the client preserves per-doc
  causal order (`prevOpId`/FIFO for ops touching the same document) and may send
  independent docs in parallel.
- **Base version:** every update/delete carries the client's `baseVersion`
  (the last server version before the first pending local op). If it does not
  match the server's current version (and the op is not chained via `prevOpId` on
  an applied same-client parent), the conflict policy for the collection/field
  decides the outcome (§7). Missing `baseVersion` is only valid for `insert`.
- **Limits:** max ops/bytes/batch and max group ops (`core.SyncConfig` defaults:
  256 ops, 1 MiB, 100 group ops); oversize payloads are rejected with a clear
  error. The client splits/coalesces to fit.

### 6.5 Live stream

`GET /sync/v1/scopes/{scopeId}/stream?since=<checkpoint>` (SSE, or WebSocket)

- Server tails the oplog from the checkpoint and emits change events as SSE
  `event: change` (same shape as pull changes) with `id: <seq>`.
- Heartbeats every 20 s keep intermediaries alive; clients reconnect with the
  last `seq` as their checkpoint. The stream is an optimization: correctness never
  depends on it, since the client can always resume pull by checkpoint.
- Backpressure: per-connection bounded queues; slow consumers are disconnected and
  resume by checkpoint.

### 6.6 Error model

- `401/403` auth/authz — refresh credentials or stop; never retried blindly.
- `409` conflict — structured conflict payload; client resolves/rebase.
- `413/422` payload/schema validation — permanent, do not retry.
- `429/503/5xx/timeouts` — transient, retry with exponential backoff + jitter
  (base 1 s, ×2, cap 5 min, ±20% jitter); respect `Retry-After`.
- `resync_required` — drop scope cache and bootstrap again (with reason).
- Other stable codes: `schema_outdated`, `device_revoked` (stop and wipe local
  cache), `payload_too_large`, `rate_limited`, `overloaded`, `bad_request`,
  `internal`.

---

## 7. Conflict resolution — the best-practice policy set

Conflicts are normal in distributed systems, not errors. mkdocument makes the policy
explicit per collection/field (default: **optimistic reject + rebase**). The
server is always the authority on the final state.

| Policy | How it works | Best for |
|---|---|---|
| `reject` (default) | `baseVersion` mismatch → `conflict` result with `serverDoc`; client rebases (re-applies the user's intent as a delta) and retries, or surfaces to the user | Business records with invariants; safest default |
| `lww` (per-field) | Field-level last-writer-wins using server-authoritative HLC (client hlc is clamped); tie-break by `clientId`; untouched fields remain unchanged | Independent scalar fields (profile settings, status labels) |
| `merge_ops` | Replay the operation as a delta on top of current state (`$set`, `$unset`, `$inc`, `$push`, `$pull`, `$addToSet`) instead of overwriting the whole doc | Counters, queues, arrays of independent items |
| `crdt` | Per-field CRDT types: LWW-register, PN-counter, OR-set, LWW-map, RGA/Fugue text | Collaborative/shared fields (likes, checklists, shared notes) |
| `custom` | Server-side resolver (WASM UDF in M11, or app callback) | Domain-specific merge rules |

Best-practice rules:

1. **Prefer operations over whole-document replacement.** Send field-level deltas
   (`$set`, `$inc`, `$push`) so unrelated concurrent edits don't conflict.
   PouchDB's upsert pattern is the same idea: re-run a delta function on retry
   instead of replaying a stale full document.
2. **Default to detect-and-resolve, not silent LWW.** For anything with
   invariants (balances, inventory, state machines) use `reject` + rebase or
   `merge_ops`; LWW per-field is for values where the latest write genuinely
   wins. Firestore's model — queued writes with last-write-wins per document — is
   simple and works well for single-writer fields, but silent document-level LWW
   loses concurrent edits to different fields; mkdocument defaults to field-level
   merging plus explicit conflict results.
3. **Keep the loser visible.** For `reject`/conflict responses the server returns
   `serverDoc`; the client can keep the local pending version and show a conflict
   UI (like CouchDB/PouchDB conflict revisions, which preserve losing leaf
   revisions and let the app resolve them). Server-side conflict records are
   optional/bounded by retention for audit.
4. **Counters are CRDTs / deltas, never LWW.** Use `$inc`/PN-counter so concurrent
   increments sum correctly.
5. **Deletes participate in conflict detection.** A delete carries `baseVersion`;
   updating a tombstoned doc or deleting an already-changed doc is a conflict.
   Tombstones prevent resurrection and are retained ≥ tombstone retention.
6. **Unique constraints are server-authoritative.** An offline insert/update that
   violates a unique index returns `rejected`/`conflict` (`duplicate_key`),
   never a silent merge. The client rebases (e.g. picks a new local id) or queues
   for user action.
7. **Deterministic tie-breaks.** HLC with server clamp + `clientId` lexicographic
   tie-break gives all replicas the same winner (CouchDB does the same with a
   deterministic revision winner).
8. **Idempotent merges imply convergence.** Every policy must be idempotent and
   commutative under duplicate/reordered delivery; test with random delivery
   schedules.
9. **Never trust client clocks.** Client HLC is advisory input; server cluster
   time stamps the committed version and bounds drift (default 5 min).
10. **Schema-aware conflicts.** If the client's schema version is older, the
    server returns the upcast view or a `schema_outdated` error rather than
    applying an ambiguous update.
11. **Chains resolve as a unit.** If an op with `prevOpId` conflicts at the head
    of its chain, every dependent fails with `dependency_failed`; the client
    rebases and retries the whole chain together — never apply a child ahead of
    its parent.
12. **Atomic groups are transaction boundaries.** Ops in one atomic group apply
    together or not at all; on conflict the client rebases the entire group so
    cross-document invariants made offline remain consistent online.

---

## 8. Client mutation queue & sync loop (best practices)

- **Durable outbox.** On every local write, atomically append the operation to
  the outbox (persisted in the local embedded engine) and apply it to the local
  store; only then return success to the app. The outbox entry contains:
  `opId, clientId, scopeId, ns, id, op, baseVersion, prevOpId, txnGroupID, hlc,
  payload/updatedFields/removedFields, createdAt, retries, state
  (pending|inflight|done|conflict|failed)`.
- **Read-your-writes.** Local reads see applied local mutations immediately;
  documents touched by pending ops are marked `_pending` in metadata (not in
  user data) so the UI can show a sync indicator.
- **One sync loop per scope** (serialized), with states:
  `offline → pulling → (rebase pending on pull if needed) → pushing → pulling
  again if needed → live streaming`. Stock pattern: **pull first, rebase pending
  local ops on top, push, apply per-op results, advance checkpoint**, then open
  the live stream. This mirrors CouchDB's pull-then-push replication loop and
  avoids pushing against stale state.
- **Rebase on conflict:** when a pushed op returns `conflict`, apply the server
  doc locally, re-run the user's *intent* as a delta on the new state (upsert
  pattern), and retry with a new `opId`-safe operation (same opId may be reused
  only for exact retries; rebased ops get a new opId and `baseVersion`). If the
  intent cannot be replayed, mark the record `conflict` and notify the app/UI.
- **Ack & trim:** remove an op from the outbox only after its durable server ack
  (`results` received and checkpoint applied); duplicate/retry after a lost ack is
  safe because of idempotency.
- **Coalescing (safe only):** multiple consecutive `$set` ops on the same field of
  the same doc with no intervening dependency may collapse to the latest value;
  never coalesce counters, array ops, or ops with dependency chains.
- **Chained edits:** when appending an offline op for a document that already has
  pending ops, set `prevOpId` to the last pending op's `opId` and keep the
  document's original server `baseVersion`; after a push, update the local doc's
  version to the server-returned version for the chain head.
- **Offline transactions:** local multi-document edits that must be atomic share
  a `txnGroupID` and are pushed as one `atomic: true` group; queue order and
  rebase operate on the whole group as one unit.
- **Ordering:** per-document FIFO (chains); independent documents may batch
  together; atomic groups keep group order.
- **Retry:** exponential backoff + jitter for transient errors; pause on
  permanent errors (4xx) and surface them; honor `Retry-After`; cap in-flight
  bytes; do not busy-loop when offline.
- **Connectivity:** listen to OS/browser network events and a periodic heartbeat;
  `disableNetwork()`-style API for tests and user control; when offline, keep
  serving local reads and queue writes.
- **Multiple tabs/instances:** use a single-writer lock (Web Locks API on the
  web, file lock on native) or one sync owner; otherwise last-closed-tab loses
  queue updates. Share the local database between tabs with a leader per scope.
- **Storage limits:** configurable local cache/queue byte cap (Firestore-like
  cache size cap default ~100 MB is a good reference); LRU-evict only synced,
  clean documents; never evict pending outbox entries.
- **Hidden/background operation:** sync when the app resumes/connects; debounce
  local writes (e.g. 100–500 ms) to batch pushes; never block local UI on network.
- **Progress & diagnostics:** expose queue depth, last sync time, per-doc state,
  bytes, and conflict count for UI/diagnostics.

---

## 9. Tombstones, retention, resync, sharded ordering & schema evolution

### 9.1 Retention matrix (normative; D26)

All four sync windows default to **30 days** and are exposed in
`core.Config.Sync`; `Config.Validate` enforces the relationships below. Lowering
a window below the oldest issued checkpoint or the operator's offline policy is
unsafe; the server refuses invalid configuration at startup.

| Setting | Default | Relationship / rule |
|---|---|---|
| `Sync.OplogRetentionSecs` | 30 d | ≥ `TombstoneRetentionSecs`; every delete/tombstone must remain visible in pull for as long as clients may resume. Also bounded below by an oplog minimum size. |
| `Sync.TombstoneRetentionSecs` | 30 d | ≥ the longest supported client offline window; ≤ `OplogRetentionSecs`. Prevents resurrection when stale clients push deletes/updates. |
| `Sync.IdempotencyRetentionSecs` | 30 d | ≥ the longest supported offline/retry window; `(clientId, opId)` retries stay deduplicated across long disconnects (lost-ack replays after weeks are safe). Optional per-document applied-op IDs extend dedup beyond the window. |
| `Sync.ConflictSiblingRetentionSecs` | 30 d | Retains losing conflict revisions for audit/CouchDB compat; bounded per document (default max 10 siblings). |
| `Config.SnapshotLease` | 5 min | MVCC read-snapshot lifetime (not a sync window); expired snapshots abort with `KindTimeout` so GC/compaction are never starved. |
| MVCC `history.dat` GC | derived | Pruned below `min(oldest active snapshot, oldest oplog position needed by change streams/sync pre-images)`; `fullDocumentBeforeChange`/conflict pre-images require oplog retention alignment. |
| Backup/PITR retention (M13) | operator policy | Separate; purges propagate to backups via the purge log (§9.3). |

- **Tombstone retention** (`tombstoneRetentionSecs`) is the offline window for
  deletes; checkpoints older than the oplog/tombstone window get
  `resyncRequired: true` (`tombstone_gap`) and the client bootstraps fresh.
- **Compaction/pruning** of the change log keeps checkpoints only within the
  retention window; per-scope change history is bounded.
- **Scope changes** bump `scopeHash`/`collectionEpoch`, forcing re-bootstrap.

### 9.2 Server incarnation, restore and authz epoch

- Every checkpoint carries `clusterId`, `incarnation` and `authzEpoch`.
  `incarnation` increments whenever the data directory is restored from backup or
  PITR (or a new cluster is initialized); `authzEpoch` increments on any
  RBAC/ABAC/document-policy change.
- On mismatch the server responds `resyncRequired` with reason `server_restored`
  or `authz_changed`; clients drop their scope cache and revalidate/re-bootstrap.
  This prevents stale cached data from surviving a restore that moved the change
  log backwards, or an access revocation that reduced a principal's visibility.
- Scope definition changes keep using `scopeHash`/`collectionEpoch`
  (`scope_changed`).

### 9.3 Purge / right-to-be-forgotten propagation

- Admin `purge(collection, ids)` writes a durable **purge record** (in a system
  collection + purge log retained at least as long as the longest backup/PITR
  retention) and removes the document, its MVCC history pre-images and tombstone
  immediately. Audit the purge (who/when/why) without storing the purged payload.
- Sync emits `scope_exit`/`purge` events for affected scopes so online clients
  delete their cached copies on the next pull/stream; clients offline past the
  purge-log window get `resyncRequired` (`tombstone_gap`) on reconnect.
- Backup/PITR restore replays purge records after restoring so a restore cannot
  resurrect purged data; backup rotation must drop backups that still contain
  purged data within the configured backup retention. Legal-hold exceptions are
  an operator policy recorded with the purge request.

### 9.4 Sharded-cluster scope ordering

- In a replica set the oplog `Seq` (cluster time + op index) is globally ordered.
  In a sharded cluster every oplog entry carries `ClusterTime` (HLC, made
  monotonic through the Raft/config group and the anchor shard leader), `ShardID`
  and op index; the total order for a scope is
  `(ClusterTime.wallMs, ClusterTime.logical, ShardID, opIndex)`.
- A scope spanning multiple shards is served by the router/sync coordinator: it
  fans the pull out to the shards holding scope data, merges their change batches
  in that total order (k-way merge with dedup by `(shardID, seq)`), and returns
  one strictly increasing per-scope `seq` stream plus a checkpoint token carrying
  the `ClusterTime` watermark (and per-shard resumption cursors) so resume is
  exact. Per-shard state is tiny and can be encoded server-side into the opaque
  token; checkpoints remain client-held.
- Atomic cross-shard transactions (M7/M9) emit per-shard changes sharing
  `TxnID`/`ClusterTime`; the coordinator delivers them contiguously and the client
  applies the group atomically locally. Cross-shard scope-exit events are derived
  at the source shard (using the same predicate) and merged like other changes.
- If any shard's log has compacted past the checkpoint watermark, the pull returns
  `resyncRequired` (`tombstone_gap`) and the client re-bootstraps the scope.

### 9.5 Schema evolution & migration

- **Schema evolution:** every collection response includes `schemaVersion`. Client
  read-time upcast handles older data; a client with an incompatible schema gets
  `schema_outdated` and must update. New optional fields are ignored safely by
  older clients. Protocol version negotiation rejects clients older than
  `minSupportedClientProtocol` with a clear error.
- **Migration:** client local DB migrations run at app startup before sync begins;
  never migrate while a push is in flight (finish/abort then migrate).

---

## 10. Security & privacy

- **Per-device credentials** (short-lived access token + refresh, or mTLS);
  revocable from the admin API. `clientId` is not an identity.
- **Scope enforcement server-side** using the same RBAC/ABAC + document-level
  policies as online queries; filters are ANDed with security predicates.
  Authorization changes immediately affect pull/stream (scope-exit events).
- **Field-level encryption:** encrypted fields sync as ciphertext; randomized
  fields cannot be filtered server-side; deterministic/OPE fields follow the
  leakage model in [SECURITY.md](SECURITY.md).
- **No cross-tenant leakage:** scope-exit events, per-scope change logs, auth on
  every endpoint (including SSE/WebSocket), and tests for every access path.
- **Abuse limits:** rate limits, max batch/bytes, max scope size, concurrent
  stream limits, max checkout/checkpoint attempts; audit sync sessions and
  conflict/rejection events.
- **Local offline cache at rest:** the embedded local database and outbox are
  encrypted at rest with a key from the OS keystore/keychain (mobile/desktop);
  in browsers, WebCrypto-derived keys protect IndexedDB/OPFS data. Device keys
  never sync to the server; sensitive fields can additionally use client-side
  field-level encryption (randomized; deterministic/OPE only with the documented
  leakage model).
- **Remote wipe / logout:** revoking a device credential returns `device_revoked`
  and bumps `authzEpoch`; the client stops syncing and wipes local cache + outbox
  on next contact (app logout also wipes). Tokens are short-lived with rotation;
  optional push-based wipe trigger.
- **Purge / right-to-be-forgotten:** see §9.3 — purges reach offline clients as
  scope-exit/delete events or force resync past the purge window, and are replayed
  across backup/PITR restores.
- **TLS required** for non-loopback sync endpoints (secure defaults; D22).

---

## 11. Low-hardware performance budget

- Bound memory on both sides: pull pages default 1,000 changes / 2 MiB; push
  batches 256 ops / 1 MiB; zstd compression; delta updates; no full-collection
  scans for change detection (oplog index by scope).
- Server sync work is indexed by `(scopeHash, seq)`; change batches are streamed
  from the oplog and projected to scope fields; checkpoints avoid re-scanning.
- Server keeps per-scope change history bounded by retention and prunes old
  tombstones with the oplog; sync state uses negligible memory per client
  (checkpoints are client-held; idempotency entries are bounded/LRU).
- Clients run the same compact embedded engine as the server (fixed-width hot
  slots, warm blocks) so offline query performance is predictable on low-end
  phones and cheap browsers (WASM + OPFS/IndexedDB adapter).
- Every sync request/response has O(batch) memory; never materialize a full scope
  in memory.
- Numeric sync targets (batch p95, bootstrap throughput, live delivery, per-
  connection memory) live in [BENCHMARKS.md](BENCHMARKS.md) §2.1 (single source
  of truth, D23).

---

## 12. Observability & SLOs

Metrics (per scope and globally): sync lag (server time − client checkpoint
time), pull/push latency, batch sizes, bytes in/out, conflicts by policy and
collection, rejections, retry/backoff counts, outbox depth, resync count,
bootstrap duration, live-stream connections. Trace IDs propagate through
`schema`/`requestId` headers. Slow-sync diagnostics are available via admin API.

---

## 13. Prior art & what we adopt

We studied production offline-sync systems and adopted the proven parts (all
credit to them; see links below):

| Source | What we adopt |
|---|---|
| **CouchDB Replication Protocol / PouchDB** | Checkpointed change feed (`_changes` + `since`), stored checkpoints, pull → push loop, `_revs_diff`-style missing-revision negotiation, bulk idempotent uploads with `new_edits=false`, deterministic conflict winners and keeping losing conflict revisions for resolution, upsert/retry for immediate 409 conflicts |
| **Cloud Firestore offline persistence** | Persistent local cache with configurable size cap, pending-write queue while offline, queries against local cache, `fromCache` metadata, explicit enable/disable network, automatic local indexes |
| **Electric Sync** | Scoped **shapes** (what gets synced), read-path sync over HTTP, permission-aware scopes, writes routed through the API |
| **Automerge / Yjs (CRDTs)** | Per-field CRDTs (LWW-register, counters, OR-sets, maps, RGA/Fugue text) for collaborative data; convergence under arbitrary delivery order |
| **PouchDB conflict guidance** | Conflicts are normal; handle 409s always; prefer delta/upsert over full-document replay; "every doc is a delta" for ledgers |

Best-practice synthesis for mkdocument:

1. **Default** = server-authoritative scoped sync with durable client outbox,
   checkpointed pull/push, OCC base-version checks, `reject` + rebase conflicts.
2. **Choose per-field policies** for fields that genuinely need LWW/merge/CRDT —
   this avoids silent lost updates while keeping the simple path simple.
3. **Keep the change log as the single source of truth** (oplog from M8) so
   change streams, replication, CDC, and offline sync all share one ordering.
4. **Make sync resumable, idempotent, and bounded** — checkpoints, op IDs, batch
   limits, retention windows, and metrics are mandatory, not features.
5. **Reuse client code where it exists** — see §14.

---

## 14. Client strategy: reuse existing clients

- **Online clients (primary): MongoDB wire protocol.** Official MongoDB drivers
  (Go, Node, Python, Java, C#, …), `mongosh`, ODMs (Mongoose, Prisma),
  Compass and BI tooling connect directly. We implement the server side; no
  general-purpose client library is written. See
  [COMPATIBILITY.md](COMPATIBILITY.md) for the supported command set and driver
  matrix.
- **Offline sync, native/embedded:** the mkdocument embedded engine (Go library;
  WASM for browsers/edge) plus the small sync loop described in §8 — the engine is
  already part of the product, so the sync client is a thin package (outbox +
  pull/push + checkpoint), not a new database client.
- **Offline sync, web/JS without a new SDK — optional CouchDB replication
  compatibility:** implement the CouchDB Replication Protocol subset on the
  server so **PouchDB** (and other CouchDB-compatible clients) can sync a local
  IndexedDB database with mkdocument unchanged. This gives us a battle-tested
  offline-first JS client for free. Required endpoints (all existing CouchDB
  public REST API per the protocol spec): `GET /` (server welcome/version),
  `GET/POST/DELETE /_session` plus HTTP Basic/cookie auth, `HEAD/GET/PUT /{db}`,
  `GET /{db}/_changes` (normal/longpoll/continuous), `POST /{db}/_revs_diff`,
  `GET /{db}/{docid}?revs=true&open_revs=[...]`, `POST /{db}/_bulk_docs` with
  `new_edits=false`, `PUT /{db}/{docid}?new_edits=false`,
  `POST /{db}/_ensure_full_commit`, `GET/PUT /{db}/_local/{id}` checkpoints, and
  `POST /{db}/_bulk_get` if the pinned PouchDB version uses it for batches
  (verified by integration tests).
  Mapping: `_rev` = `<gen>-<hash>` where gen is the document version counter
  (monotonic lineage generation) and hash = lower-hex first 32 chars of SHA-256
  over canonical encoded doc bytes + parent rev hash (deterministic, opaque to
  clients). Ancestry is retained up to a configurable depth (default 1000) for
  `_revisions`/`_revs_diff`/`open_revs`; conflicting leaf revisions are stored as
  bounded sibling records (CouchDB/PouchDB conflict semantics, retained for
  `ConflictSiblingRetentionSecs` and capped per document, default 10 — exceeding
  the cap returns a clear conflict error, never silent loss); `_id` maps to our
  primary index; deletions are `_deleted` tombstones retained for the sync
  window. Attachments: inline base64 first (PouchDB default), multipart/related
  later. This is a separate optional frontend (`internal/protocol/couchdb.go`),
  delivered after the native sync protocol.
- **Other environments:** generic HTTPS sync endpoints (`/sync/v1/*`), plus the
  planned REST/HTTP API, SQL wire frontend later, and Redis/RESP compatibility
  for cache-style clients. No custom binary client is required anywhere.

---

## 15. Testing & acceptance criteria

- **Deterministic simulation harness:** fake clock, virtual network with
  partitions, message loss, duplication, reordering, and variable latency; each
  scenario runs the full client (embedded + sync loop) against a real server.
- **Scenarios:** offline edit → reconnect → converge; chained offline edits on
  one doc (`prevOpId` + `dependency_failed` rebase); offline atomic
  multi-document group (commit all / roll back all); two clients editing the same
  doc (reject/rebase, per-field LWW, CRDT); three-way conflicts; delete vs update;
  duplicate push replay (idempotency, including replay after the retention
  window/long offline); crash during pull/push/bootstrap; tombstone-expiry resync;
  scope change → scope_exit on filter field change; ACL change → authzEpoch
  resync; server restore/PITR → incarnation resync; purge reaches an offline
  client; local cache encryption + remote wipe on device_revoked; sharded
  multi-shard scope ordering (k-way merge, cross-shard txn adjacency, compaction
  → resync); schema/version upgrade; token revocation; unique-index conflict;
  outbox overflow/backpressure; multiple tabs.
- **Property tests:** CRDT convergence under random permutation/duplication;
  sync convergence ("eventually all replicas equal to server snapshot") under
  random fault schedules; outbox ops never lost while pending.
- **Performance:** push/pull of 1,000-change batch p95 within the low-hardware
  budget; 100k-doc bootstrap resumable; sync adds bounded memory (no full-scope
  materialization).
- **Acceptance for M11:** two clients with local writes converge after arbitrary
  offline/reconnect cycles with zero data loss and explicit conflict outcomes;
  chained edits and atomic offline groups apply correctly or rebase as a unit;
  bootstrap resumes mid-page; a push retried after a lost response (even after a
  long offline period within retention) is applied exactly once; restore and
  authz changes force resync; purge deletes cached copies on reconnect;
  local-cache encryption/wipe verified; sync performance targets in
  BENCHMARKS.md §2.1 are met; PouchDB (optional M11b) completes a bidirectional
  sync against mkdocument's CouchDB-compatible endpoint using `new_edits=false`,
  `_local` checkpoints and `_session`/Basic auth.

---

## 16. References

- CouchDB Replication Protocol — <https://docs.couchdb.org/en/stable/replication/protocol.html>
- PouchDB Conflicts guide — <https://pouchdb.com/guides/conflicts.html>
- Cloud Firestore offline persistence — <https://firebase.google.com/docs/firestore/manage-data/enable-offline>
- Electric Sync docs (shapes, auth, HTTP API) — <https://electric-sql.com/docs/intro>
- Automerge — <https://automerge.org/> · Yjs — <https://yjs.dev/>
- PouchDB — <https://pouchdb.com/>
