# mkdoc — Operations, Configuration, Limits & Admin API

This document is the reference for running mkdoc: configuration, hard limits
and defaults, error codes, CLI commands, the admin API, backup/PITR/upgrade/purge
procedures, and runbooks. Normative design: [ARCHITECTURE.md](ARCHITECTURE.md);
targets: [BENCHMARKS.md](BENCHMARKS.md); security: [SECURITY.md](SECURITY.md).

---

## 1. Configuration

**Precedence:** CLI flags > environment variables (`MKDDOC_*`) > config file
(`mkdoc.toml`, or `mkdoc.json`) > built-in defaults (`core.DefaultConfig()`).
Required/restart-only vs hot-reloadable is marked per option. `Config.Validate`
runs at startup and refuses inconsistent values (for example `hot_max_bytes >
doc_max_bytes`, broken retention relationships, `snapshot_lease <= 0`, or a
non-loopback listener without auth + TLS).

| Option (`config` / env / flag) | Default | Notes |
|---|---|---|
| `data_dir` / `MKDDOC_DATA_DIR` / `--data-dir` | `./mkdoc-data` | One directory per node; `flock`-locked (restart required). |
| `listen` / `MKDDOC_LISTEN` / `--bind` | `127.0.0.1:27017` | Mongo wire listener; non-loopback requires auth + TLS (secure defaults, D22). |
| `mode` / `--mode` | `standalone` | `standalone`, `replset`, `shard`, `router`. |
| `durability` | `balanced` | Default per-collection durability: `strict`, `balanced`, `fast`, `ephemeral` (D7). |
| `hot_max_bytes` | `16384` (16 KiB payload) | Max document payload kept in the hot fixed-width tier; larger payloads go to the warm block store (or fail if disabled). |
| `doc_max_bytes` | `16777216` (16 MiB) | Absolute payload cap (also `maxBsonObjectSize`); must be ≥ `hot_max_bytes`. |
| `wal_segment_bytes` | `67108864` (64 MiB) | WAL segment rotation size. |
| `max_connections` | `1024` | Wire connection cap; excess rejected with a clear busy error. |
| `memory_budget_bytes` | `536870912` (512 MiB) | Engine-owned memory cap (page cache + warm cache + result caches + per-query budgets). Server sets `GOMEMLIMIT` to ~85% of the cgroup/container limit. |
| `query_timeout` | `30s` | Default `maxTimeMS` for reads; `0` disables. Writes are not timed out. |
| `snapshot_lease` | `5m` | MVCC snapshot lifetime; expired snapshots abort with `KindTimeout` (M1; D14/D26). |
| `background_maintenance` | `true` | Checkpoint, MVCC GC, vacuum/compaction, TTL sweeper, tiering. |
| `sync.tombstone_retention_secs` | `2592000` (30 d) | Must be ≤ `oplog_retention_secs` and ≥ the longest supported offline window. |
| `sync.oplog_retention_secs` | `2592000` | ≥ `tombstone_retention_secs`; also has an oplog minimum-size bound. |
| `sync.idempotency_retention_secs` | `2592000` | ≥ offline/retry window; dedup results for `(clientId, opId)`. |
| `sync.conflict_sibling_retention_secs` | `2592000` | Losing conflict revisions (bounded per doc, default max 10). |
| `sync.max_scopes_per_client` | `32` | Scope cap per client. |
| `sync.max_collections_per_scope` | `16` | Collections per scope. |
| `sync.max_filter_depth` | `20` | Complexity cap for scope filters. |
| `sync.max_projection_fields` | `64` | Projection fields per scope. |
| `sync.max_push_ops` / `max_push_bytes` | `256` / `1 MiB` | Push batch limits. |
| `sync.max_pull_changes` / `max_pull_bytes` | `1000` / `2 MiB` | Pull page limits. |
| `sync.max_txn_group_ops` | `100` | Offline atomic group limit. |

These fields are represented in Go by `internal/core/config.go` (`Config`,
`SyncConfig`). Config file schema and env/flag loaders land in M1/M5; the tables
here are the canonical names/defaults.

Example `mkdoc.toml`:

```toml
data_dir = "./data"
listen = ["127.0.0.1:27017"]
durability = "balanced"
hot_max_bytes = 16384
doc_max_bytes = 16777216
memory_budget_bytes = 536870912
query_timeout = "30s"
snapshot_lease = "5m"

[sync]
tombstone_retention_secs = 2592000
oplog_retention_secs = 2592000
idempotency_retention_secs = 2592000
max_scopes_per_client = 32
max_push_ops = 256
max_push_bytes = 1048576
max_txn_group_ops = 100
```

---

## 2. Hard limits & defaults catalog

Limits are per-collection/per-request defaults and are enforced with clear errors
(`KindValidation` → Mongo 121, `KindUnsupported` → 59, etc.). They are collected
here so clients can plan; values marked "configurable" will be exposed as
options when their milestone lands.

| Area | Limit / default |
|---|---|
| Document | `hot_max_bytes` 16 KiB payload in the hot tier; `doc_max_bytes` / `maxBsonObjectSize` 16 MiB absolute; BSON nesting depth ≤ 100 (validate); field name length ≤ 1 KiB. |
| Hot slot classes | Total widths 64/256/1024/4096/16384/32768 bytes; 24-byte slot header; payload capacity = width − 24. |
| Primary key | `_id` immutable after insert; unique; any BSON scalar (ObjectID auto-generated when omitted). |
| Collections | Default soft cap 10,000 collections/database (configurable); collection name ≤ 255 bytes; no `$` prefix except system namespaces. |
| Indexes | Default max 64 indexes per collection; max index key 4 KiB; compound ≤ 32 fields; TTL only on a single-field date index; max 10 conflict siblings per doc (CouchDB compat mode). |
| Read queries | `query_timeout` 30 s default; per-query memory budget 64 MiB default (`MemoryBudgetBytes` cap); `allowDiskUse` spill for sorts/groups over budget; `max_result_rows` default unlimited (configurable). |
| Cursors | Default batch 101; idle timeout 10 min; max 4096 open cursors per connection (configurable). |
| Aggregation | Pipeline stage limit 1000; pipeline size/depth limits enforced at parse; `$facet` sub-pipelines ≤ 16. |
| Transactions | Default `maxTimeMS` 60 s; OCC retry attempts ≤ 8 (bounded backoff); lock wait timeout 10 s; 2PC group ≤ 100 ops by default. |
| Offline sync | Scopes: 32/client, 16 collections/scope, filter depth 20, projection 64 fields; push 256 ops / 1 MiB; pull 1,000 changes / 2 MiB; atomic group 100 ops; retention windows default 30 days (see §1). |
| Bulk / wire | `maxWriteBatchSize` 100,000; `maxMessageSizeBytes` 48 MB; `maxBsonObjectSize` per collection cap; zstd/snappy/zlib compression negotiated. |
| Replication / Raft | Raft heartbeat 50 ms; election timeout 150–300 ms; snapshot chunk 1 MiB; max in-flight AppendEntries 512 entries. |
| Sharding | Chunk default size 128 MiB; max chunks/shard soft target configurable; zone ranges must be non-overlapping per namespace. |
| Time-series | Bucket target ≤ 1000 points or ~50 KiB; granularity seconds/minutes/hours; retention drop whole buckets. |
| Server | `max_connections` 1024; per-listener accept workers default `GOMAXPROCS`; stream connection limit per scope default 8. |

---

## 3. Error code catalog

### 3.1 Internal error kinds → Mongo wire codes (M5)
| `core.Kind` | Code | Name / labels |
|---|---|---|
| `KindDuplicateKey` | 11000 | DuplicateKey |
| `KindValidation` | 121 | DocumentValidationFailure |
| `KindNotFound` | 26 | NamespaceNotFound |
| `KindConflict` | 112 | WriteConflict; label `TransientTransactionError` |
| `KindDeadlock` | 112 | WriteConflict; label `TransientTransactionError` |
| `KindTimeout` | 50 | MaxTimeMSExpired |
| `KindUnsupported` | 59 | CommandNotFound (unknown/unsupported command or feature) |
| `KindIO` / `KindCorrupt` / `KindStorageFull` / `KindOverloaded` / `KindInternal` | 1105 | Location1105 (mapped to more specific codes in M12) |

Unknown commands and unsupported options always return a stable code with a clear
message naming the option/command — never a silent no-op. The full catalog lives
in `internal/protocol/errorcodes.go` and is extended in M5/M12; SQLSTATE mapping
for the future pgwire frontend is documented with `internal/protocol/sql.go`.

### 3.2 Sync API error codes (`internal/edge/sync.go`)
`unauthorized` (401), `forbidden` (403), `conflict` (409, structured payload),
`payload_too_large` (413), `schema_outdated` (409/422), `resync_required`
(409/410, with reason `tombstone_gap`, `scope_changed`, `authz_changed`,
`server_restored`), `device_revoked` (401 → client wipes local data),
`rate_limited` / `overloaded` (429/503 with `Retry-After`), `bad_request` (400),
`internal` (500). See [OFFLINE_SYNC.md](OFFLINE_SYNC.md) §6.6.

---

## 4. CLI reference (`mkdoc`, M2+)

Global flags: `--config PATH`, `--data-dir DIR`, `--format table|json|extjson`,
`--uri mongodb://...` (for remote commands), `--quiet`.

| Command | Purpose | Milestone |
|---|---|---|
| `mkdoc init [--data-dir DIR]` | Create a data directory with default manifest/config. | M2 |
| `mkdoc shell [--data-dir DIR \| --uri ...]` | Interactive MQL REPL (collections, find/insert/update/aggregate, show dbs/collections, use). | M2 |
| `mkdoc exec "<mql>" [--json]` | One-shot command (embedded or remote). | M2 |
| `mkdoc import` / `mkdoc export` | JSON / CSV / BSON (extended JSON; MongoDB `mongoexport`/`mongodump` BSON compatible for migration). | M2 |
| `mkdoc explain "<mql>"` | Run EXPLAIN (text/JSON/tree). | M4 |
| `mkdoc stats [--collection C]` | Collection/engine/WAL/index statistics. | M2 |
| `mkdoc doctor` | Health/corruption checks + recommended recovery. | M2/M13 |
| `mkdoc index list\|create\|drop` | Index management (`--name --field --unique --ttl ...`). | M3 |
| `mkdoc backup --out DIR [--include-indexes]` / `mkdoc restore --from DIR --to DIR [--verify]` | Consistent backup / verified restore. | M13 |
| `mkdoc pitr --from BACKUP --to DIR --target <clusterTime>` | Point-in-time recovery to a target cluster time. | M13 |
| `mkdoc purge --collection C --ids ... --reason "..."` | Right-to-be-forgotten purge (records purge log; propagates to sync clients/backups). | M13 |
| `mkdoc bench` | Built-in microbench (see `bench/` for the full suite). | M1 |
| `mkdoc admin ...` | Cluster/replica-set/shard admin (and `mkdoc user add/remove/list`). | M8/M9/M12 |
| `mkdoc serve ...` / `mkdocd ...` | Start the server daemon (flags follow §1). | M5 |

---

## 5. Admin API (`/api/v1`, profile `admin`)

Authentication: bearer token (short-lived, hashed at rest, revocable) or admin
session cookie (`HttpOnly; Secure; SameSite=Strict`); RBAC + tenant checks enforced
per endpoint; TLS required for non-loopback; CSRF/CORS policy for the web UI;
rate limits. Every mutating call is audited. Errors use
`{"error":{"code":"...","message":"..."}}`.

| Method & path | Purpose | Milestone |
|---|---|---|
| `GET /api/v1/collections` | List collections + stats. | M12 |
| `GET /api/v1/collections/{c}/documents` | Query documents (filter, projection, sort, limit, cursor). | M12 |
| `POST /api/v1/collections/{c}/documents` | Insert/bulk insert (and `_query`/`_update`/`_delete` actions; or per-op routes). | M12 |
| `GET/POST/DELETE /api/v1/collections/{c}/indexes` | List/create/drop indexes. | M12 |
| `POST /api/v1/collections/{c}/aggregate` | Run aggregation pipeline. | M12 |
| `POST /api/v1/collections/{c}/explain` | EXPLAIN text/JSON/tree. | M12 |
| `GET /api/v1/stats` / `GET /api/v1/metrics` | Stats; Prometheus exposition (metrics endpoint may be on a separate port). | M12 |
| `GET /api/v1/cluster`, `POST /api/v1/cluster/{action}` | Replica set/shard status and admin actions (initiate, reconfig, stepdown, reshard). | M8/M9 |
| `GET /api/v1/changes` | Change stream (SSE/WebSocket), same auth. | M12 |
| `POST /api/v1/backup`, `POST /api/v1/restore` | Backup / restore / PITR jobs + status. | M13 |
| `GET /api/v1/advisor`, `POST /api/v1/advisor/apply` | Index advisor recommendations and apply. | M12 |
| `GET /api/v1/profile` | Slow queries/profiler samples. | M12 |
| `GET /api/v1/audit`, `POST /api/v1/audit/verify` | Audit search; chain verification. | M12 |
| `GET/POST /api/v1/users`, `GET /api/v1/devices`, `POST /api/v1/devices/{id}/revoke` | Users/roles; sync devices + remote wipe/revocation. | M5/M12 |
| `GET /api/v1/sync/scopes` | Inspect active sync scopes/metrics (debugging). | M11 |

Pagination: `?limit=&cursor=`; responses include `nextCursor`. The admin web UI
(`admin-ui/`) consumes these endpoints only.

---

## 6. Backup, PITR, upgrades & purge procedures

- **Full backup (M13):** `mkdoc backup --out DIR` takes a consistent MVCC snapshot;
  writes `manifest.json` (format version, backup id, cluster time, checkpoint
  LSN, per-file SHA-256) and optional index files. For a sharded cluster, a
  cluster-wide backup captures a global cluster time + per-shard checkpoints and
  Raft config/membership/snapshot metadata.
- **Restore (M13):** restores into a fresh directory (refuses to overwrite a
  non-empty dir unless forced), verifies every file checksum, optionally rebuilds
  indexes. Restore increments the data-directory `incarnation`, so sync clients
  receive `resyncRequired(server_restored)` and re-bootstrap safely.
- **PITR (M13):** replay WAL/oplog from the backup checkpoint to a target cluster
  time (inclusive); idempotent; clear error for out-of-range targets; purge
  records are replayed after restore and backup rotation drops backups still
  containing purged data within retention.
- **Rolling upgrade:** formats accept current and N-1 (`manifest.format_version`,
  backup format); all nodes must understand N-1 before enabling N features; test
  N→N+1→rollback. Upgrades are restart-only for storage nodes; protocol feature
  gates negotiated per connection.
- **Purge (`mkdoc purge` / admin API):** removes document + MVCC history +
  tombstone, writes a durable purge record and purge log (retained ≥ backup/PITR
  retention), emits `scope_exit`/purge events to sync clients, and is replayed on
  backup/PITR restore. Legal hold is recorded as an explicit policy. Audit entry
  records who/when/why without the purged payload.
- **Device revocation / remote wipe:** revoke the device credential in admin
  (`POST /api/v1/devices/{id}/revoke`); the next sync gets `device_revoked` and the
  client wipes its encrypted local cache + outbox. App logout also wipes local data.

---

## 7. Runbooks (quick reference)

| Symptom | First checks / action |
|---|---|
| Writes fail `storage_full` | Check disk (`df`), free space; WAL has reserved headroom; background jobs pause automatically; add capacity or restore to a larger disk. |
| Process OOM-killed | Check `MemoryBudgetBytes` vs container limit; `GOMEMLIMIT` ~85% of cgroup; reduce cache/query budgets; verify memory accounting metrics in `/api/v1/metrics`. |
| `KindCorrupt` on open/read | Run `mkdoc doctor`; replay WAL from last checkpoint; if WAL compacted past corruption, restore latest backup + PITR; never ignore corruption. |
| Replica set leader flapping | Check network/partition between members, heartbeat RPC latency, node CPU; Raft minority rejects writes by design; verify quorum (3 nodes, majority 2). |
| Client stuck resyncing | Inspect `/api/v1/sync/scopes` and logs: `tombstone_gap`/`scope_changed`/`authz_changed`/`server_restored`; check retention vs offline window, recent restore (incarnation), policy changes (`authzEpoch`), or scope edits. |
| PouchDB/JS client auth failures | Check `_session`/Basic/cookie config, TLS, principals/RBAC, cookie flags; verify non-loopback TLS requirement. |
| Slow queries / regressions | Check slow log/`/api/v1/profile`, EXPLAIN plan, index advisor; verify stats freshness; compare to BENCHMARKS regression gate. |
| Lost offline device | Revoke device token → `device_revoked` + wipe on next contact; rotate affected secrets. |
| Restore / cluster recovery | Restore snapshot + PITR; verify `mkdoc doctor`; clients auto-resync on `incarnation` bump; check backup/PITR retention and purge-log replay. |

---

## 8. Observability & SLOs

- **Metrics (Prometheus text + OTel):** QPS/latency by operation, WAL group-commit
  batch size/fsync latency/queue depth, checkpoint/compaction duration, page/warm
  cache hit rate, query memory/spill, slow-query count, replication lag,
  group-replication health, index build progress, sync lag/bytes/conflicts/resyncs
  /scope-eval rate, process RSS vs kernel page cache, runtime (GC pause, goroutines,
  `GOMEMLIMIT`).
- **Logs/traces:** structured JSON (`log/slog`) with trace/request ids; OTel spans
  around queries, storage ops, RPCs. Slow query threshold configurable (`slowms`),
  profiler levels off/slow/all.
- **pprof:** `net/http/pprof` behind admin auth only.
- **Suggested SLOs:** read/write p99 vs BENCHMARKS container targets, WAL recovery
  time, replication lag < 1 s p95, sync push/pull p95 vs BENCHMARKS §2.1, zero
  silent data loss (all conflicts explicit), backup restore verification pass rate
  100%.
