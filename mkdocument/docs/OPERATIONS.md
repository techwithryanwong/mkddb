# mkdocument — Operations, Configuration, Limits & Admin API

This document is the reference for running mkdocument: configuration, hard limits
and defaults, error codes, CLI commands, the admin API, backup/PITR/upgrade/purge
procedures, runbooks, deployment, capacity tuning, and SLOs. Normative design:
[ARCHITECTURE.md](ARCHITECTURE.md); targets: [BENCHMARKS.md](BENCHMARKS.md);
security: [SECURITY.md](SECURITY.md); MongoDB migration: [MIGRATION.md](MIGRATION.md);
doc index: [README.md](README.md).

---

## 1. Configuration

**Precedence:** CLI flags > environment variables (`MKDOCUMENT_*`) > config file
(`mkdocument.json`) > built-in defaults (`core.DefaultConfig()`).
Required/restart-only vs hot-reloadable is marked per option. `Config.Validate`
runs at startup and refuses inconsistent values (for example `hot_max_bytes >
doc_max_bytes`, broken retention relationships, `snapshot_lease <= 0`, or a
non-loopback listener without auth + TLS).

| Option (`config` / env / flag) | Default | Notes |
|---|---|---|
| `data_dir` / `MKDOCUMENT_DATA_DIR` / `--data-dir` | `./mkdocument-data` | One directory per node; `flock`-locked (restart required). |
| `listen` / `MKDOCUMENT_LISTEN` / `--bind` | `127.0.0.1:27017` | Mongo wire listener; non-loopback requires auth + TLS (secure defaults, D22). |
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
`SyncConfig`), and the JSON config/env/flag loaders are implemented; the tables
here are the canonical names/defaults.

Example `mkdocument.json`:

```json
{
  "data_dir": "./data",
  "listen": ["127.0.0.1:27017"],
  "durability": "balanced",
  "hot_max_bytes": 16384,
  "doc_max_bytes": 16777216,
  "memory_budget_bytes": 536870912,
  "query_timeout": "30s",
  "snapshot_lease": "5m",
  "sync": {
    "tombstone_retention_secs": 2592000,
    "oplog_retention_secs": 2592000,
    "idempotency_retention_secs": 2592000,
    "max_scopes_per_client": 32,
    "max_push_ops": 256,
    "max_push_bytes": 1048576,
    "max_txn_group_ops": 100
  }
}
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

## 4. CLI reference (`mkdocument`, M2+)

Global flags: `--config PATH`, `--data-dir DIR`, `--format table|json|extjson`,
`--uri mongodb://...` (for remote commands), `--quiet`.

| Command | Purpose | Milestone |
|---|---|---|
| `mkdocument init [--data-dir DIR]` | Create a data directory with default manifest/config. | M2 |
| `mkdocument shell [--data-dir DIR \| --uri ...]` | Interactive MQL REPL (collections, find/insert/update/aggregate, show dbs/collections, use). | M2 |
| `mkdocument exec "<mql>" [--json]` | One-shot command (embedded or remote). | M2 |
| `mkdocument import --file FILE [--collection C] [--db DB] [--type json\|csv\|bson\|auto] [--drop]` | JSON / CSV / BSON import (`mongoexport` / `mongodump` compatible). | M2 |
| `mkdocument export` | JSON / CSV / BSON export. | M2 |
| `mkdocument migrate --from-mongodump DIR [--to DIR]` | Import a `mongodump` directory, including metadata indexes and `$jsonSchema` validators. See [MIGRATION.md](MIGRATION.md). | M13 |
| `mkdocument explain "<mql>"` | Run EXPLAIN (text/JSON/tree). | M4 |
| `mkdocument stats [--collection C]` | Collection/engine/WAL/index statistics. | M2 |
| `mkdocument doctor` | Health/corruption checks + recommended recovery. | M2/M13 |
| `mkdocument index list\|create\|drop` | Index management (`--name --field --unique --ttl ...`). | M3 |
| `mkdocument backup --out DIR [--include-indexes] [--incremental --base DIR]` | Consistent full or incremental backup. | M13 |
| `mkdocument restore --from DIR --to DIR [--verify] [--force] [--rebuild-indexes]` | Verified restore into a data directory. | M13 |
| `mkdocument pitr --from BACKUP --to DIR --target <clusterTime>` | Point-in-time recovery to a target cluster time. | M13 |
| `mkdocument bench` | Built-in microbench (see `bench/` for the full suite). | M1 |

`mkdocument --help` is the command list. Flags above match that help text. Purge is
performed through the backup purge log (`purge.log`) and restore/PITR replay;
see §6 and §13.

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

- **Full backup:** `mkdocument backup --out DIR [--include-indexes]` takes a consistent
  MVCC snapshot and writes `manifest.json` (format version, backup id, cluster
  time, checkpoint LSN, per-file SHA-256). Incremental backups use
  `mkdocument backup --out DIR --incremental --base BASEDIR`. For a sharded cluster, a
  cluster-wide backup captures a global cluster time + per-shard checkpoints and
  Raft config/membership/snapshot metadata.
- **Restore:** `mkdocument restore --from DIR --to DIR [--verify] [--force] [--rebuild-indexes]`
  restores into a fresh directory (refuses to overwrite a non-empty dir unless
  `--force`), verifies every file checksum, and optionally rebuilds indexes.
  Restore increments the data-directory `incarnation` (`incarnation.json`), so
  sync clients receive `resyncRequired(server_restored)` and re-bootstrap safely.
- **PITR:** `mkdocument pitr --from BACKUP --to DIR --target <clusterTime>` replays
  WAL/oplog from the backup checkpoint to a target cluster time (inclusive);
  idempotent; clear error for out-of-range targets; purge records are replayed
  after restore.
- **Rolling upgrade:** formats accept current and N-1 (`manifest.format_version`,
  backup format); all nodes must understand N-1 before enabling N features.
  Follow §12 for N→N+1→rollback. Upgrades are restart-only for storage nodes.
- **Purge:** removes document + MVCC history + tombstone, writes a durable purge
  record to `purge.log` (retained ≥ backup/PITR retention), and is replayed on
  backup/PITR restore so purged documents cannot resurrect. Legal hold is
  recorded on the backup manifest. See §13.
- **Device revocation / remote wipe:** revoke the device credential in admin
  (`POST /api/v1/devices/{id}/revoke`); the next sync gets `device_revoked` and the
  client wipes its encrypted local cache + outbox. App logout also wipes local data.

---

## 7. Runbooks (quick reference)

| Symptom | First checks / action |
|---|---|
| Writes fail `storage_full` | Check disk (`df`), free space; WAL has reserved headroom; background jobs pause automatically; add capacity or restore to a larger disk. |
| Process OOM-killed | Check `MemoryBudgetBytes` vs container limit; `GOMEMLIMIT` ~85% of cgroup; reduce cache/query budgets; verify memory accounting metrics in `/api/v1/metrics`. |
| `KindCorrupt` on open/read | Run `mkdocument doctor`; replay WAL from last checkpoint; if WAL compacted past corruption, restore latest backup + PITR; never ignore corruption. |
| Replica set leader flapping | Check network/partition between members, heartbeat RPC latency, node CPU; Raft minority rejects writes by design; verify quorum (3 nodes, majority 2). |
| Client stuck resyncing | Inspect `/api/v1/sync/scopes` and logs: `tombstone_gap`/`scope_changed`/`authz_changed`/`server_restored`; check retention vs offline window, recent restore (incarnation), policy changes (`authzEpoch`), or scope edits. |
| PouchDB/JS client auth failures | Check `_session`/Basic/cookie config, TLS, principals/RBAC, cookie flags; verify non-loopback TLS requirement. |
| Slow queries / regressions | Check slow log/`/api/v1/profile`, EXPLAIN plan, index advisor; verify stats freshness; compare to BENCHMARKS regression gate. |
| Lost offline device | Revoke device token → `device_revoked` + wipe on next contact; rotate affected secrets. |
| Restore / cluster recovery | Restore snapshot + PITR; verify `mkdocument doctor`; clients auto-resync on `incarnation` bump; check backup/PITR retention and purge-log replay. |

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
- **Suggested SLOs:** read/write p99 vs [BENCHMARKS.md](BENCHMARKS.md) container
  targets, WAL recovery time, replication lag < 1 s p95, sync push/pull p95 vs
  BENCHMARKS §2.1, zero silent data loss (all conflicts explicit), backup restore
  verification pass rate 100%. See §11 for dashboard panels.

---

## 9. Deployment guide

1. Build from `mkdocument/`: `go build -o mkdocument ./cmd/mkdocument` (and `./cmd/mkdocumentd` when
   the daemon bootstrap is enabled).
2. Create a data directory: `mkdocument init --data-dir /var/lib/mkdocument`.
3. Write `mkdocument.json` using the names in §1. Keep `listen` on
   loopback until auth + TLS are configured ([SECURITY.md](SECURITY.md)).
4. Size memory with §10 before exposing the process to production traffic.
5. Start the node with `./mkdocumentd --config /etc/mkdocument/mkdocument.json --data-dir /var/lib/mkdocument`.
   One process owns a data directory (`flock`).
6. Confirm health: `mkdocument doctor --data-dir /var/lib/mkdocument` and
   `mkdocument stats --data-dir /var/lib/mkdocument`.
7. Take a first backup: `mkdocument backup --out /var/backups/mkdocument/full-001 --include-indexes --data-dir /var/lib/mkdocument`.
8. For replica sets and shards, deploy an odd number of voters (3 or 5) and keep
   backup/PITR archives on storage that survives a node loss.

Embedded / local-first deployments use the same data directory layout. Offline
clients follow [OFFLINE_SYNC.md](OFFLINE_SYNC.md). MongoDB cutover follows
[MIGRATION.md](MIGRATION.md).

Upgrade and rollback: §12. Backup and purge retention: §13.

---

## 10. Capacity and memory tuning

Engine-owned memory is capped by `memory_budget_bytes` (`MemoryBudgetBytes`,
default 512 MiB). The disk engine sizes the warm page cache at
`MemoryBudgetBytes/4` and the locator cache at `MemoryBudgetBytes/16` (with a
floor so locator records still fit). Per-query execution defaults to a 64 MiB
budget unless overridden.

On a container or cgroup:

| Setting | Guidance |
|---|---|
| `GOMEMLIMIT` | ~85% of the cgroup/container memory limit. Leave the remainder for the kernel page cache, thread stacks, and allocator slack. |
| `memory_budget_bytes` | ≤ ~60–70% of `GOMEMLIMIT` on a 1 GiB box. Default 512 MiB is for larger hosts; on 1 GiB set 256–384 MiB and remeasure RSS. |
| `GOGC` | Leave default unless a profile shows GC dominating; record it in bench runs. |
| Query budget | Keep the per-query cap well below `memory_budget_bytes` so one aggregation cannot exhaust the process. Enable `allowDiskUse` spill for large sorts/groups. |
| Connections | `max_connections` 1024 default; lower it on 1 vCPU / 1 GiB. |
| Disk | Keep `reserved_disk_bytes` (default 128 MiB) free for WAL/checkpoint recovery. Writes fail with `storage_full` before that headroom is consumed. |

Example for the 1 vCPU / 1 GiB reference container (`mkdocument.json`):

```json
{
  "memory_budget_bytes": 268435456,
  "max_connections": 128,
  "reserved_disk_bytes": 134217728
}
```

```bash
export GOMEMLIMIT=870MiB   # ~85% of 1 GiB
```

Watch process RSS vs `GOMEMLIMIT` and cache hit rates on `/api/v1/metrics`. If
the kernel OOM-killer fires, lower `memory_budget_bytes` first, then connection
and query budgets. Details: [ARCHITECTURE.md](ARCHITECTURE.md) memory section
and [BENCHMARKS.md](BENCHMARKS.md) §1.

---

## 11. Runbooks

### 11.1 Disk full (`storage_full`)

1. `df -h` on the data directory, WAL directory, and spill directory.
2. Confirm `reserved_disk_bytes` is still free; background checkpoint/compaction
   pause when headroom is low.
3. Drop expired backups per §13, compact, or move the data directory to a larger
   volume (`mkdocument backup` → `mkdocument restore --to NEWDIR`).
4. Do not delete WAL segments by hand. After space is restored, run
   `mkdocument doctor`.

### 11.2 Process OOM-killed

1. Compare container limit, `GOMEMLIMIT`, and `memory_budget_bytes` (§10).
2. Inspect `/api/v1/metrics` for RSS, cache size, and query spill.
3. Lower `memory_budget_bytes`, `max_connections`, and per-query budgets.
4. Restart with the new limits; run `mkdocument doctor` before returning traffic.

### 11.3 Corruption (`KindCorrupt`)

1. Stop writers. Run `mkdocument doctor --data-dir DIR`.
2. Follow the printed recommendation: rebuild indexes, replay WAL from the last
   checkpoint, or restore the latest verified backup.
3. If WAL was compacted past the corruption:
   `mkdocument restore --from BACKUP --to NEWDIR --verify` then
   `mkdocument pitr --from BACKUP --to NEWDIR --target <clusterTime>` when newer WAL
   or oplog archives exist.
4. Never ignore corruption or start the node on a half-repaired directory.

### 11.4 Replica-set failover

1. Confirm a majority of voters can reach each other (3 nodes → majority 2).
2. Check heartbeat latency, disk fsync, and CPU. A minority rejects writes by
   design.
3. After a leader election, confirm `mkdocument stats` and replication lag.
4. If a member's data directory is corrupt, restore that member from backup
   rather than copying a live directory from a peer without verification.

### 11.5 Restore and PITR

1. `mkdocument restore --from BACKUP --to NEWDIR --verify` (add `--force` only when
   replacing a directory you intend to discard).
2. Optional: `mkdocument pitr --from BACKUP --to NEWDIR --target <clusterTime> --force`.
3. `mkdocument doctor --data-dir NEWDIR`.
4. Point the process at `NEWDIR`. Restore bumps `incarnation.json`; sync clients
   resync with reason `server_restored`.
5. Confirm purge-log replay if the backup retained purged ids (§13).

### 11.6 Dashboards

Suggested panels (Prometheus text from `/api/v1/metrics`):

- QPS and p99 latency by operation vs [BENCHMARKS.md](BENCHMARKS.md)
- WAL group-commit fsync latency and queue depth
- Page/warm cache hit rate and process RSS vs `GOMEMLIMIT`
- Replication lag and Raft leader changes
- Sync pull/push p95, resync count (`server_restored`, `tombstone_gap`)
- Backup verify failures and restore duration
- Disk free bytes vs `reserved_disk_bytes`

---

## 12. Upgrade and rollback

Readers accept the current format and N-1 for collection manifests, backup
manifests, index files, and the on-disk WAL/page layout.

1. Backup: `mkdocument backup --out BACKUP --include-indexes --data-dir DIR`.
2. Confirm every node can read N-1 (`mkdocument doctor`).
3. Roll nodes one at a time (restart-only for storage). Do not enable N-only
   features until every node reports the new format minimum.
4. If a node fails after writing N+1 files, old binaries reject the newer
   format with a clear error. Roll that node back to the previous binary only
   after restoring N-format files from backup, or complete the upgrade.
5. Rollback of an in-progress upgrade uses the upgrade marker: leave the marker
   in the upgrading phase, restore previous format versions, then clear the
   marker. A committed upgrade rolls back by restoring the pre-upgrade backup.
6. After the fleet is on N, take a fresh backup. Keep the pre-upgrade backup
   until the rollback window closes.

---

## 13. Backup and purge retention

1. Keep a full backup plus the WAL/oplog archives needed for the PITR window.
2. Incremental backups (`--incremental --base DIR`) are restoreable only with
   their base chain; retain the base until every dependent incremental expires.
3. Rotation drops backups by count, age, or purge retention. A backup with
   legal hold is never deleted.
4. Purge records live in `purge.log` and are copied into backups. Restore and
   PITR replay the log after applying WAL so purged documents stay deleted.
5. Set purge-log retention ≥ backup retention and ≥ the PITR window. Dropping
   backups that still contain purged payloads is required before that window
   ends, unless a legal hold is recorded.
6. Verify every retained backup (`manifest.json` checksums) on a schedule.
   A failed verify means the backup is not restoreable.
