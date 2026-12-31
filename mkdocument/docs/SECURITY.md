# mkdocument — Security model & defaults

This document is the source of truth for mkdocument's security posture, defaults, and
cryptographic caveats. Implementation tasks are in `IMPLEMENTATION_PLAN.md`
(M5 for authentication, M12 for the full suite).

## 1. Secure defaults (D22)

- **Network:** listeners bind `127.0.0.1` by default. A non-loopback bind
  **refuses to start** unless auth **and** TLS are configured. Overriding this
  requires an explicit `--insecure-allow-remote` flag, logs a warning on every
  start, and is recorded in the audit log.
- **No default credentials.** No accept-any auth on non-loopback addresses. The
  embedded library mode has no network listener. The admin UI/API requires
  authentication when bound to a non-loopback address (HTTP loopback-only mode
  prints a one-time launch token, as with local desktop tools).
- **At-rest encryption:** opt-in in M12 (AES-256-GCM per 4 KiB page/block, key id
  in the page header, master-key → DEK hierarchy, `KMS` interface, key rotation).
  Documented recommendation for regulated data; no silent "encrypted" claim.
- **AI features (NL query, semantic cache):** OFF by default; require explicit
  opt-in + configured provider. Schema context is sampled/redacted, secrets and
  field-encrypted fields are excluded, prompts/responses are audited, and the
  provider/data-residency policy is part of config. Never auto-execute writes.
- **Admin/CLI:** backup restore, config changes, and user management require admin
  privileges and are audited. Admin API tokens are short-lived, hashed at rest and
  revocable; cookies are `HttpOnly; Secure; SameSite=Strict` when the web UI is
  used.
- **Cluster inter-node auth:** Raft/shard transport uses mutual TLS (node identity
  certs) plus a cluster join secret; only nodes presenting a valid cluster
  credential may join or exchange RPCs. Node certificates rotate; a removed node's
  credential is rejected and its client tokens can be revoked separately.
- **Offline clients:** local cache/outbox are encrypted at rest with an OS-
  keystore/WebCrypto key; device credentials are per-install, short-lived and
  revocable; revocation returns `device_revoked` and wipes local data (see §10).

## 2. Authentication

- **Mongo wire:** SCRAM-SHA-256 (PBKDF2-HMAC-SHA256, default 15 000 iterations,
  per-user salt), x.509 client certificates (mTLS), PLAIN only over TLS/loopback.
  A minimal user/credential store (`createUser`, `updateUser`, `dropUser`,
  `usersInfo`) ships in **M5** so the wire is usable before M12.
- **Storage of secrets:** SCRAM stored keys (`StoredKey`/`ServerKey`) are not
  passwords; Argon2id is used for non-wire secrets. API keys are stored hashed
  (SHA-256) with a lookup prefix. Session tokens: 256-bit random, stored hashed,
  with expiry and revocation. Passwords/secrets are never logged.
- **Brute force:** per-user/IP throttling with backoff and lockout. Audit of
  successful/failed auth.

## 3. Authorization

- RBAC: roles are sets of privileges (`resource` × `actions`) with inheritance;
  built-ins: `root`, `readWriteAnyDatabase`, `readAnyDatabase`, `dbAdmin`, `read`,
  `readWrite`.
- ABAC + document-level security: policies compile to an implicit filter ANDed
  with every read/update/delete (`{tenantId: principal.tenant}`). Every access
  path must enforce it: find, aggregate, `$lookup`, `$unionWith`, `$out`/`$merge`,
  change streams, `count`, `distinct`, index-only/covering scans, and admin UI.
  Writes validate the policy on the resulting document.
- **Tests are mandatory** for bypass attempts on every path above (M12).

## 4. Encryption

- **At rest (M12):** AES-256-GCM per page/block; random 96-bit nonce, never
  reused; ciphertext includes the key id; tag verified on read. Master key from
  KMS/env/file (0600) wraps per-collection/per-segment DEKs. Rotation rewraps DEKs
  and re-encrypts data in the background with crash-safe progress tracking. WAL
  records and backups are encrypted with the same scheme. Secure erase on drop.
- **Client-side field-level encryption (CSFLE-like):** clients encrypt/decrypt
  fields; randomized fields are unreadable by the server (no server-side queries);
  deterministic fields are queryable via §5. The server stores key metadata and
  validates schema.
- **Zero-copy memory hygiene:** session/credential buffers are zeroized where
  practical (`crypto/subtle`, explicit clearing) and never included in error
  strings or logs.

## 5. Searchable encryption — leakage model (important)

mkdocument supports *application-level searchable encryption* for queryable encrypted
fields. It is **not** full confidentiality against a malicious server. Explicit
leakage:

| Construction | Leaks | Use |
|---|---|---|
| Deterministic equality tokens (AES-SIV / RFC 5297 or HMAC-SHA256 SIV + AES-CTR — **never plain deterministic AES-GCM**) | equality patterns, frequency, approximate value length | exact-match lookups on low-sensitivity fields |
| Bucketed order-preserving encoding (fixed-precision OPE over buckets, optional padding/false-positive buckets) | approximate order, bucket membership, distribution | range queries where bucketing is acceptable |
| Randomized encryption (no server querying) | only ciphertext length | highest sensitivity; client-side filter |

Threats considered: frequency analysis, inference/auxiliary-information attacks,
chosen-range attacks on OPE, pattern leakage across queries. Mitigations:
bucketed OPE with padding, key rotation (tokens carry algorithm + key-version
tags), query-pattern limiting/rate limits, and documenting that for the strongest
privacy the field must remain randomized and be filtered client-side. Security
docs and product claims must always include this limitation.

## 6. Audit

Append-only, hash-chained log: `hash = SHA-256(prev_hash || canonical(entry))`.
Records auth successes/failures, DDL/DCL, admin/backup/restore, config changes,
and DML metadata (not full documents by default). `auditVerify` recomputes the
chain; the head hash is anchored externally (file/object storage) to detect
truncation. Retention/archival and `auditSearch` included.

## 7. Resource governance & DoS

- Per-connection/IP/user/tenant token-bucket rate limits (ops/s, bytes in/out).
- Query cost limits (docs scanned, index probes, memory) and per-tenant budgets
  (concurrent queries, memory bytes, I/O bandwidth) with admission control;
  overload returns `Overloaded`/`Timeout` rather than thrashing.
- Memory budgets + `GOMEMLIMIT` prevent Go runtime OOM (see ARCHITECTURE §3.5).
- Max BSON/document size, max query depth/size, bounded parser allocations, and
  decompression output limits for untrusted wire input.

## 8. Supply chain

- Dependencies are pinned in `go.mod`/`go.sum`; new dependencies require license
  compatibility with Apache-2.0 and a recorded rationale.
- CI runs `govulncheck ./...`, `go vet ./...`, `go test -race ./...`, fuzzing of
  protocol/BSON decoders, and produces an SBOM for releases.
- No cgo in the core build (`CGO_ENABLED=0`), shrinking the native attack surface.

## 9. Offline clients, purge, and CouchDB-compatible auth

- **Local cache encryption at rest:** the embedded local database and the
  outbox are encrypted with a device key stored in the OS keystore/keychain
  (mobile/desktop) or derived via WebCrypto (browser IndexedDB/OPFS). The key is
  never synced. App logout or `device_revoked` wipes local cache + outbox; a push
  notification can trigger the same on next contact. Optional client-side
  field-level encryption keeps sensitive fields unreadable by the server.
- **Scope security applies to sync:** every pull, push, stream and bootstrap
  request enforces the same RBAC/ABAC + document-level policy as online queries;
  scopes are ANDed with the security predicate. `authzEpoch` increments on policy
  changes and forces `authz_changed` resync; documents leaving a scope/ACL emit
  `scope_exit` events (OFFLINE_SYNC.md §5.1). Per-device sync sessions are
  audited; limits on scopes/filters/batches prevent sync-based DoS.
- **Purge / right-to-be-forgotten:** admin purge removes the document, MVCC
  history and tombstone, writes a durable purge record retained at least as long
  as backups/PITR, and propagates to offline clients as `scope_exit`/delete events
  (offline past the purge window → resync). Backup/PITR restores replay purge
  records so purged data cannot resurrect; backup rotation drops backups still
  containing purged data within the configured backup retention. Legal hold is an
  explicit operator policy recorded with the purge (OFFLINE_SYNC.md §9.3).
- **CouchDB/PouchDB compatibility auth (M11b):** `GET /`, `GET/POST/DELETE
  /_session` and HTTP Basic/cookie auth must enforce the same principals/RBAC and
  scope policies as the native endpoints; cookies are `HttpOnly; Secure;
  SameSite=Strict`, TLS is required for non-loopback, and CouchDB error JSON
  (`{"error","reason"}`) is returned without leaking internal state. PouchDB
  clients are covered by the same audit/rate-limit rules.

## 10. Out of scope (documented threat model)

- Physical attackers with access to the machine/hypervisor, malicious root
  administrators, CPU side channels, and traffic analysis are out of scope.
- Memory safety of Go + `unsafe` usage is limited to audited zero-copy/assembly
  helpers behind tests; `unsafe` is banned elsewhere by review guidelines.
