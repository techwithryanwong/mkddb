# mkdocument — Detailed Implementation Plan (pure Go)

Working plan for building `mkdocument`, a greenfield NoSQL database written entirely in
**Go**, designed to offer standout performance, a rich built-in feature set and
efficient operation on **low hardware** (1 vCPU / 1 GiB) alongside MongoDB /
Couchbase / DynamoDB / Cassandra-class systems.

This file is the task plan. Normative design: [ARCHITECTURE.md](ARCHITECTURE.md).
Numeric targets: [BENCHMARKS.md](BENCHMARKS.md) (single source of truth).
Compatibility: [COMPATIBILITY.md](COMPATIBILITY.md). Security: [SECURITY.md](SECURITY.md).
Offline sync: [OFFLINE_SYNC.md](OFFLINE_SYNC.md) (normative for M11/M11b).
Decisions: [DECISIONS.md](DECISIONS.md). Operations: [OPERATIONS.md](OPERATIONS.md).
Migration: [MIGRATION.md](MIGRATION.md). Doc index: [README.md](README.md).

Legend: `[ ]` todo · `[~]` in progress · `[x]` done. Priority: **P0** critical path,
**P1** required for v1 scope, **P2** stretch/optional, **P3** defer past v1.

Packages are under `internal/`; binaries are `cmd/mkdocumentd` and `cmd/mkdocument`.
Run Go commands from `mkdocument/` (it is a nested module; the repo root's
`go test ./...` does not include it).

---

## 0. How an AI agent executes this plan

The original milestone bullets were **epics**. They did not say which files to own,
which interfaces to freeze, what test proves completion, or what can run in
parallel. Every milestone below is now decomposed into **tasks** with the same
contract. A task is ready for an AI agent when its dependencies are `[x]`.

### Task contract (read before editing anything)

Every task entry has:

- **Owns** — the exact files the agent may edit/create. Nothing else. Files are
  grouped into *lanes* (§1.1); two active tasks must never share a lane.
- **Depends on** — task IDs that must be `[x]` first.
- **Do** — normative behaviour/signatures to implement. Where it references
  `ARCHITECTURE.md` / `OFFLINE_SYNC.md` / `COMPATIBILITY.md`, the doc is normative.
- **Accept** — concrete tests that must exist and pass. "Tests" means Go tests in
  the owned `*_test.go` files (or the listed test file); no test-only shortcuts in
  production code.

### Definition of Done (DoD)

1. Every symbol stubbed with `panic("TODO(Mx)...")` in the owned files is
   implemented or returns a typed `core.Newf(core.KindUnsupported, ...)` error
   only where this plan explicitly allows deferral. **No `panic` in non-test code.**
2. `go test ./internal/<owned packages> -race -count=1` passes, including every
   `Accept` test listed for the task, plus `go test -fuzz` seed corpus where asked.
3. `gofmt -l` reports nothing and `go vet ./...` passes from `mkdocument/`.
4. `./scripts/check.sh` passes before handoff (it runs gofmt, vet, build, race tests).
5. The task checkbox in this file is flipped to `[x]` with a one-line evidence
   note, e.g. `— tests: TestHotTierCRUD, TestHotTierReopen`.
6. New decisions that contradict `ARCHITECTURE.md`/`DECISIONS.md` are recorded in
   `docs/` (`docs` lane) instead of being silently baked into code.
7. Keep changes consistent with surrounding naming/style and the Guiding rules
   below. Error values are `*core.Error` (or wrap one) so protocol mapping and
   tests can use `core.KindOf`.

### Agent rules

- **Stay in your lane.** Own only the files listed in the task. If you need a
  change elsewhere, do not edit it: record the needed edit in the PR/handoff and
  leave the task `[~]` if blocked.
- **Freeze shared contracts.** Do not change a signature named in "Frozen
  contracts" below unless a new task explicitly owns that file. Downstream lanes
  code against those signatures in parallel.
- **No new dependencies** except via a `build` lane task (`go.mod`/`go.sum` are
  owned by the build lane). Prefer Go stdlib. `os.File.ReadAt/WriteAt` are
  already pread/pwrite on Unix; use `syscall.Flock` behind build tags instead of
  adding `x/sys` for M1. Allowed external modules are pre-approved per task
  (`klauspost/compress`, `golang/snappy`, `go.mongodb.org/mongo-driver/v2`,
  `tetratelabs/wazero`, `golang.org/x/crypto` where listed).
- **Tests are mandatory.** Add the specific tests named in `Accept`; keep new
  test files distinct from other tasks' test files (each task owns its filename).
- **No cgo** on core paths (`CGO_ENABLED=0` must build). No `unsafe` except where
  a task explicitly allows it (`codec` zero-copy internal API).
- **Don't mark `[x]` until `./scripts/check.sh` passes** and the evidence line is added.

### Frozen contracts (normative for parallel work)

These are the signatures all lanes build against. Units: timestamps/versions are
`uint64` milliseconds/HLC or monotonic commit timestamps; LSN is `core.LSN`.

- **Storage (`internal/storage`, frozen by M1-20; additive changes require a task
  in the `storage-engine` lane):**
  ```go
  type DocRecord struct { DocID core.DocID; Version uint64; Bytes []byte; Deleted bool }
  type DocStore interface {
      GetDoc(coll string, id core.DocID, snapshot SnapshotTS) (DocRecord, bool, error)
      PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error)
      DeleteDoc(coll string, id core.DocID, version uint64) (bool, error)
      DocLocator(coll string, id core.DocID) (Locator, bool, error)
      MoveDoc(coll string, id core.DocID, loc Locator) error
      ScanDocs(coll string, snapshot SnapshotTS, fn func(DocRecord) error) error
  }
  type Committer interface { Commit(payload []byte, level core.DurabilityLevel) (core.LSN, error) }
  ```
  Storage `SnapshotTS` and `txn.CommitTS` are both `uint64`; the same commit
  sequence feeds MVCC version and snapshot reads.
- **WAL (`internal/wal`, frozen by M1-11..M1-15; node-level per D27):**
  ```go
  type LogWriter interface { Append(frame []byte) error; Sync() error; Size() int64 }
  // Record has LSN, TxnID, CollectionID, HasTxn, Type, Payload (node-level WAL;
  // CollectionID scopes each record in multi-collection transaction batches).
  // GroupCommitter has: Commit(payload []byte, level core.DurabilityLevel) (core.LSN, error); Close() error
  // Recover(walDir string, sinceLSN core.LSN, apply func(*Record) error) (RecoveryReport, error)
  ```
- **Txn (`internal/txn`, frozen by M1-21):**
  ```go
  type Store interface {
      GetDoc(coll string, id core.DocID, snapshot uint64) (storage.DocRecord, bool, error)
      PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error)
      DeleteDoc(coll string, id core.DocID, version uint64) (bool, error)
      ScanDocs(coll string, snapshot uint64, fn func(storage.DocRecord) error) error
      CommitWAL(payload []byte, level core.DurabilityLevel) (core.LSN, error)
  }
  type CommitHook interface { OnCommit(tx *Transaction) error } // index/oplog/policy hooks
  ```
  `TxnManager` is constructed with `Store`, `SnapshotRegistry`, `LockManager`,
  `OCCValidator`, and `[]CommitHook`; it exposes `Begin`, `Get`, `Put`, `Delete`,
  `Commit`, `Abort`, and `Autocommit(ctx, fn) error`.
- **Doc hooks (`internal/doc`, frozen by M2-10):**
  ```go
  type IndexHook interface {
      OnInsert(coll string, docID core.DocID, doc core.Document) error
      OnUpdate(coll string, docID core.DocID, oldDoc, newDoc core.Document) error
      OnDelete(coll string, docID core.DocID, oldDoc core.Document) error
  }
  type OplogHook interface { OnCommit(events []ChangeEvent) error }
  type PolicyHook interface {
      Filter(principal Principal, coll string) (*Filter, error)
      ValidateWrite(principal Principal, coll string, doc core.Document) error
  }
  type Cursor interface {
      Next(ctx context.Context) (core.Document, bool, error)
      Close() error
  }
  ```
  `CollectionHandle` takes a `Hooks` struct (index, oplog, policy, validator,
  schema upcast) so later milestones plug in without editing `crud.go`.
- **Protocol Engine seam (`internal/protocol`, frozen by M5-07):** command
  handlers depend on an interface implemented by `internal/server`, not on
  storage/txn directly:
  ```go
  type Engine interface {
      RunCommand(ctx context.Context, session *Session, db, cmd string, args wireDoc) (wireDoc, error)
  }
  ```
  Protocol framing types live in `internal/protocol/wire.go` (frozen by M5-02).

### Decisions pinned by this plan update (previously ambiguous)

1. **Hot-tier CRC placement (M1):** each `hot-<width>.dat` has a sidecar
   `hot-<width>.crc` holding one little-endian CRC32C per 4 KiB page; the sidecar
   is derived/rebuildable. The 4096-byte file header starts with `MKDHOT01`,
   width, slot_count, free_cursor, epoch, and its own CRC32C at byte offset 40.
   Slot header `reserved` bytes are zero. (`ARCHITECTURE.md §3.4` inventory gains
   `hot-<width>.crc`; docs task X-01 records it.)
2. **DocID allocator:** DocIDs are 1-based, monotonically allocated per
   collection by `LocatorTable.NextDocID()`; `0` means invalid. `locators.dat`
   record is 24 bytes: `docID:u64 | tier:u8 | classBytes:u16 | pad:u8 | slot:u64 |
   crc32c:u32`, 32-byte file header (`MKDLOCT1`, version, count, header CRC).
3. **WAL frame:** `len:u32 | lsn:u64 | crc32c:u32 | payload[len]` (all
   little-endian; `len` is payload length; `crc32c` covers `lsn||payload`;
   `payload[0]` is `RecordType`). Max payload 64 MiB. A frame with insufficient
   remaining bytes at EOF is a torn tail `(nil, nil)`; a checksum mismatch is
   `KindCorrupt`.
4. **Node-level WAL (updated by audit 2026-12-30).** Segments live in
   `<data_dir>/wal/wal.NNNNNN` (+ `wal.index`). Every record carries its
   `CollectionID`; one commit sequencer/group committer serves the node so a
   transaction touching multiple collections is one atomic WAL batch. Sharded
   servers have one data dir (and WAL) per shard node. (Replaces the earlier
   per-collection WAL stream; see M1-25 and G1 in `docs/PLAN_AUDIT.md`.)
5. **Index package:** `Index` interface stays as in `index.go`; ordered indexes
   also expose `ScanRange(lo, hi *IndexKey, reverse bool, fn func(IndexKey, DocRef) error) error`.
   `BTreeIndex` is internally RWMutex-synchronized in M3 (copy-on-write latch-free
   reads deferred until profiling after M5).
6. **Doc layer API:** `Find(ctx, filter, opts) (Cursor, error)` streams batches;
   add `FindAll` convenience for tests/embedded. `Filter` compilation is
   shared by `doc` and `query`; query imports doc (never the reverse).
7. **CLI backup/restore** commands are stubs that return `KindUnsupported` until
   M13 wires `internal/backup`; M2 CLI covers init/shell/exec/import/export/
   stats/doctor/explain/index/bench.
8. **Priority cuts for v1:** P0/P1 only through M8; M9–M11 P1; M12 P1 except
   REST/Redis/pgwire shims (P3); M11b, SQL (M4-08), cross-region (M8-07) are P2.

---

## 1. Parallel work map

### 1.1 Lanes (file-ownership groups)

A lane is a serial queue: **one active task per lane**. Different lanes can run
in parallel once their `Depends on` tasks are done. Every file in `internal/`,
`cmd/`, `bench/`, `conformance/`, `admin-ui/`, `docs/` is owned by exactly one
lane; cross-lane changes are follow-up tasks, not drive-by edits.

| Lane | Owned files | Tasks in serial order |
|---|---|---|
| `core-value` | `internal/core/value.go`, `core/doc.go` | M1-01 |
| `core-sys` | `internal/core/errors.go`, `ids.go`, `clock.go`, `durability.go`, `metrics.go` | M1-02 |
| `core-config` | `internal/core/config.go` | M1-03 |
| `storage-io` | `internal/storage/encoding.go`, `slot.go` (new), `pagecache.go`, `fileio.go` (new), `alloc.go` | M1-04, M1-05, M1-06 |
| `storage-hot` | `internal/storage/hot.go`, `hot_test.go`, `hot_s*.go` | M1-07 |
| `storage-manifest` | `internal/storage/manifest.go` | M1-08 |
| `storage-locator` | `internal/storage/locator.go` | M1-09 |
| `storage-history` | `internal/storage/history.go` | M1-10 |
| `wal` | `internal/wal/*.go` (all WAL code/tests) | M1-11, M1-12, M1-13, M1-14, M1-15 |
| `txn-snapshot` | `internal/txn/mvcc.go` | M1-16 |
| `txn-undo` | `internal/txn/undo.go` | M1-17 |
| `txn-lock` | `internal/txn/lockmgr.go` | M1-18 |
| `txn-occ` | `internal/txn/occ.go` | M1-19 |
| `storage-engine` | `internal/storage/engine.go`, `disk.go` (new), `docstore.go` (new), `storage.go`, `disk_*_test.go`, `internal/txn/walcommit.go` (new) | M1-20, M1-25, M10-02, M12-02b |
| `txn-core` | `internal/txn/txn.go`, `concerns.go`, `isolation.go`, `twophase.go` | M1-21, M7-01, M7-02 |
| `storage-maint` | `internal/storage/compaction.go` | M1-22 |
| `storage-warm` | `internal/storage/warm.go`, `warm_test.go` | M10-01 |
| `storage-cold` | `internal/storage/cold.go`, `cold_test.go` | M10-03 |
| `storage-tiering` | `internal/storage/tiering.go`, `tiering_test.go` | M10-04 |
| `storage-acceptance` | `internal/storage/crash_test.go`, `memory_test.go`, `internal/txn/acceptance_test.go` | M1-23, M7-04 |
| `codec-bson` | `internal/codec/bson.go`, `bson_test.go`, `bson_fuzz_test.go` | M2-01 |
| `codec-json` | `internal/codec/json.go`, `json_test.go` | M2-02 |
| `codec-doc` | `internal/codec/document.go`, `path.go`, `document_test.go`, `path_test.go` | M2-03 |
| `doc-filter` | `internal/doc/filters.go`, `filters_*.go`, `filters_test.go` | M2-04, M6-06 |
| `doc-update` | `internal/doc/updateops.go`, `updateops_test.go` | M2-05 |
| `doc-proj` | `internal/doc/projection.go`, `sort.go`, `projection_test.go`, `sort_test.go` | M2-06 |
| `doc-validate` | `internal/doc/validate.go`, `validate_test.go` | M2-07 |
| `doc-catalog` | `internal/doc/collection.go`, `catalog.go` (new), `ddlrecover.go` (new), `timeseries.go` (new), `collection_test.go` | M2-08, M2-17, M10-08 |
| `doc-primary` | `internal/doc/primaryindex.go`, `primaryindex_test.go` | M2-09 |
| `doc-crud` | `internal/doc/crud.go`, `cursor.go` (new), `crud_*_test.go` | M2-10 |
| `doc-schema` | `internal/doc/schemaevolution.go`, `schemaevolution_test.go` | M2-11 |
| `doc-policy` | `internal/doc/policy.go` (new), `policy_test.go` | M12-06 |
| `index-key` | `internal/index/key.go`, `key_test.go` | M3-01 |
| `index-btree` | `internal/index/btree.go`, `page.go` (new), `btree_test.go` | M3-02 |
| `index-hash` | `internal/index/hash.go`, `hash_test.go` | M3-03 |
| `index-extra` | `internal/index/multikey.go`, `wildcard.go` (new), `functional.go` (new), tests | M3-04 |
| `index-manager` | `internal/index/index.go`, `manager.go` (new), `spec.go`, `build.go`, `ttl.go`, tests | M3-05, M3-06, M3-07 |
| `index-acceptance` | `internal/index/integrity_test.go`, `differential_test.go` | M3-08 |
| `index-fts` | `internal/index/inverted.go`, `inverted_test.go` | M6-01 |
| `index-vector` | `internal/index/vector.go`, `hnsw.go` (new), `ivfpq.go` (new), `quantize.go` (new), tests | M6-02, M6-03 |
| `index-geo` | `internal/index/geo.go`, `geo_test.go` | M6-04 |
| `index-aux` | `internal/index/bitmap.go`, `filters.go`, tests | M6-05 |
| `query-ir` | `internal/query/ir.go`, `expr.go` (new), `ir_test.go` | M4-01 |
| `query-frontend` | `internal/query/frontendmql.go`, `frontendmql_test.go` | M4-02 |
| `query-stats` | `internal/query/stats.go`, `stats_test.go` | M4-03 |
| `query-planner` | `internal/query/optimizer.go`, `cost.go` (new), `optimizer_test.go`, `internal/index/planner.go` | M4-04, M10-09 |
| `query-exec` | `internal/query/executor.go`, `operators.go` (new), `query.go`, `executor_test.go` | M4-05 |
| `query-agg` | `internal/query/aggregate.go`, `expr_eval.go` (new), `aggregate_test.go` | M4-06 |
| `query-explain` | `internal/query/explain.go`, `cache.go`, tests | M4-07, M12-13 |
| `query-sql` | `internal/query/frontendsql.go`, `sql_parser.go` (new), `frontendsql_test.go` | M4-08 |
| `query-search` | `internal/query/vectorsearch.go`, `search.go` (new), `vectorsearch_test.go` | M6-07 |
| `query-graph` | `internal/query/graph.go`, `graph_test.go` | M6-08 |
| `query-acceptance` | `internal/query/differential_test.go` | M4-09 |
| `protocol-wire` | `internal/protocol/wire.go` (new), `mongo.go`, `protocol.go`, `wire_test.go`, `mongo_test.go` | M5-02, M5-10 |
| `protocol-compression` | `internal/protocol/compression.go`, `compression_test.go` | M5-03 |
| `protocol-auth` | `internal/protocol/auth.go`, `auth_test.go` | M5-04 |
| `protocol-cursor` | `internal/protocol/cursor.go`, `cursor_test.go` | M5-05 |
| `protocol-errors` | `internal/protocol/errorcodes.go`, `errorcodes_test.go` | M5-06 |
| `protocol-dispatch` | `internal/protocol/dispatch.go` (new), `handlers_*.go` (new), tests | M5-07, M7-03, M12-16 |
| `protocol-session` | `internal/protocol/session.go` (new), `session_test.go` | M5-08 |
| `protocol-transport` | `internal/protocol/transport.go`, `transport_test.go` | M5-09 |
| `protocol-couchdb` | `internal/protocol/couchdb.go`, `couchdb_test.go` | M11-11 |
| `protocol-misc` | `internal/protocol/rest.go`, `sql.go`, `redis.go` | M12-15 |
| `security-auth` | `internal/security/auth.go`, `auth_test.go` | M5-11, M5-15, M12-05 |
| `security-authz` | `internal/security/authz.go`, `authz_test.go` | M12-04 |
| `security-tls` | `internal/security/tls.go`, `tls_test.go` | M12-01 |
| `security-enc` | `internal/security/encryption.go`, `fieldencryption.go`, `searchable.go`, tests | M12-02, M12-03 |
| `security-audit` | `internal/security/audit.go`, `audit_test.go` | M12-07 |
| `security-ratelimit` | `internal/security/ratelimit.go`, `ratelimit_test.go` | M12-08 |
| `security-acceptance` | `internal/security/acceptance_test.go`, `internal/server/security_test.go` | M12-14 |
| `server-bootstrap` | `internal/server/bootstrap.go`, `flags.go` (new), `cmd/mkdocumentd/main.go` | M5-13, M8-08, M9-06 |
| `server-runtime` | `internal/server/runtime.go`, `runtime_test.go`, `connpool.go`, `connpool_test.go` | M5-12, M5-16 |
| `server-sync` | `internal/server/sync.go` (new), `sync_test.go` | M11-08 |
| `server-purge` | `internal/server/purge.go` (new), `purge_test.go` | M11-09 |
| `edge-embedded` | `internal/edge/embedded.go`, `embedded_test.go` | M2-12, M11-01 |
| `edge-crdt` | `internal/edge/crdt.go`, `crdt_test.go` | M11-02 |
| `edge-offline` | `internal/edge/offline.go`, `offline_test.go` | M11-03 |
| `edge-sync` | `internal/edge/sync.go`, `loop.go`, `sync_test.go` | M11-04 |
| `edge-wasm` | `internal/edge/wasm.go`, `wasm_test.go`, `testdata/*.wasm` | M11-05 |
| `edge-scope` | `internal/edge/scope.go` (new), `scope_test.go` | M11-06 |
| `edge-reconcile` | `internal/edge/reconcile.go` (new), `reconcile_test.go` | M11-07 |
| `edge-pull` | `internal/edge/pull.go` (new), `pull_test.go` | M11-08b |
| `edge-sim` | `internal/edge/sim.go` (new), `sim_test.go` | M11-10 |
| `repl-raft` | `internal/repl/raft.go`, `raftlog.go` (new), `sim.go` (new), tests | M8-01, M8-02 |
| `repl-transport` | `internal/repl/transport.go`, `transport_test.go` | M8-03 |
| `repl-multiraft` | `internal/repl/multiraft.go`, `multiraft_test.go` | M8-04 |
| `repl-replicaset` | `internal/repl/replicaset.go`, `replicaset_test.go` | M8-05 |
| `repl-oplog` | `internal/repl/oplog.go`, `changestream.go`, tests | M8-06 |
| `repl-crossregion` | `internal/repl/crossregion.go`, `crossregion_test.go` | M8-07 |
| `repl-acceptance` | `internal/repl/chaos_test.go`, `linearizability_test.go` | M8-09 |
| `shard-key` | `internal/shard/shardkey.go`, `shardkey_test.go` | M9-01 |
| `shard-chunks` | `internal/shard/chunks.go`, `chunks_test.go` | M9-02 |
| `shard-zone` | `internal/shard/zone.go`, `zone_test.go` | M9-03 |
| `shard-reshard` | `internal/shard/reshard.go`, `reshard_test.go` | M9-04 |
| `shard-router` | `internal/shard/router.go`, `router_test.go`, `unique.go`, `unique_test.go` | M9-09, M9-05 |
| `shard-syncorder` | `internal/shard/syncorder.go` (new), `syncorder_test.go` | M9-07 |
| `shard-acceptance` | `internal/shard/chaos_test.go` | M9-08 |
| `timeseries-codec` | `internal/timeseries/compression.go`, `compression_test.go` | M10-05 |
| `timeseries-buckets` | `internal/timeseries/buckets.go`, `buckets_test.go` | M10-06 |
| `timeseries-views` | `internal/timeseries/retention.go`, `continuous.go`, tests | M10-07 |
| `backup-core` | `internal/backup/backup.go`, `pitr.go` (new), `cluster.go` (new), `format.go` (new), tests | M13-01, M13-02, M13-03, M13-04, M13-05 |
| `backup-acceptance` | `internal/backup/acceptance_test.go` | M13-08 |
| `observe-metrics` | `internal/observe/metrics.go`, `tracing.go`, `slowlog.go`, `observe.go`, tests | M12-09 |
| `observe-admin` | `internal/observe/adminapi.go`, `adminapi_test.go` | M12-10 |
| `observe-ai` | `internal/observe/advisor.go`, `regression.go`, `nlquery.go`, tests | M12-12 |
| `admin-ui` | `admin-ui/*` | M12-11 |
| `cli` | `internal/cli/cli.go`, `repl.go`, `migrate.go`, `cmd/mkdocument/main.go`, `internal/cli/testdata/**` | M2-13, M2-19, M13-06 |
| `edge-bench` | `bench/ycsb/**`, `bench/doc/**`, `bench/search/**`, `bench/ts/**`, `bench/sync/**`, `bench/cluster/**`, `bench/crash/**`, `bench/results/**` | M1-24, M6-09, M10-10, M11-12 |
| `conformance` | `conformance/**`, `internal/protocol/fuzz_m5_test.go` | M5-14 |
| `build` | `go.mod`, `go.sum`, `scripts/*`, `.github/*` | M5-01, M2-DEP, M11-DEP, M12-DEP, X-01, M1-29 |
| `docs` | `docs/**`, `README.md` | X-02, M13-07 |
| `core-decimal` | `internal/core/decimal.go`, `decimal_test.go` | M1-27 |
| `core-namespaces` | `internal/core/namespaces.go`, `namespaces_test.go` | M2-16 |
| `core-limits` | `internal/core/limits.go`, `limits_test.go` | M2-18 |
| `storage-vfs` | `internal/storage/vfs*.go` | M1-28 |
| `storage-space` | `internal/storage/space.go`, `space_test.go` | M1-26 |
| `collation` | `internal/collation/*` | M2-15 |
| `index-mvcc` | `internal/index/visibility.go`, `unique.go`, `visibility_test.go` | M3-09 |
| `index-recovery` | `internal/index/recovery.go`, `recovery_test.go` | M3-10 |
| `query-spill` | `internal/query/spill.go`, `spill_test.go` | M4-10 |
| `server-jobs` | `internal/server/jobs.go`, `jobs_test.go` | M8-10 |
| `repl-snapshot` | `internal/repl/snapshot.go`, `snapshot_test.go` | M8-11 |
| `bench-workloads` | `bench/workloads/**` | M1-30 |

### 1.2 Recommended parallel waves (critical path M1→M5 first)

Generated from the `Depends on` graph plus lane serialization (one task per lane
per wave; wave = longest dependency chain level, so everything in a row is ready
once all earlier waves are `[x]`). Use this as the dispatch order; if you change
a `Depends on` edge, regenerate it.

| Wave | Ready tasks (dependency-ordered; lanes disjoint within a row) |
|---|---|
| **0** | M1-01, M1-02, M1-03, M5-01, M1-28 |
| **1** | M1-04, M1-11, M1-16, M1-17, M1-18, M1-19, M2-02, M5-05, M5-06, M5-09, M5-11, M8-03, M10-05, M11-02, M12-01, M12-02, M12-07, M1-27, M2-DEP, M2-16, M2-18 |
| **2** | M1-05, M1-08, M1-09, M1-10, M2-01, M5-04, M8-01, M11-DEP, M12-03, M1-26, M2-15, M5-15 |
| **3** | M1-06, M1-07, M1-12, M2-03, M3-01, M5-02, M8-02, M10-01, M11-05, M12-05, M12-DEP, M4-10 |
| **4** | M1-13, M2-04, M2-06, M2-07, M3-02, M3-03, M4-01, M5-03, M6-05, M9-01, M10-03 |
| **5** | M1-14, M2-05, M2-09, M3-04, M9-03, M12-04, M3-09 |
| **6** | M1-15, M4-02 |
| **7** | M1-20, M4-08 |
| **8** | M1-21, M1-22, M1-24, M2-08, M5-08 |
| **9** | M2-10, M4-03, M7-01, M8-06, M1-25, M1-29, M1-30 |
| **10** | M1-23, M2-11, M2-12, M3-05, M4-05, M7-02, M9-07, M10-02, M10-06, M11-06, M12-06, M2-17, M9-09 |
| **11** | M2-13, M3-06, M4-04, M4-06, M6-02, M6-04, M7-04, M10-04, M10-07, M10-08, M11-01, M11-03, M11-07, M11-08b, M12-02b, M12-08, M13-01, M3-10 |
| **12** | M3-07, M4-07, M6-01, M6-03, M6-08, M10-09, M11-04, M13-02, M2-19, M8-11 |
| **13** | M3-08, M4-09, M5-07, M6-06, M6-07, M8-04, M13-03 |
| **14** | M5-10, M6-09, M7-03, M8-05, M9-02, M12-15 |
| **15** | M5-12, M8-07, M9-05, M10-10, M12-16 |
| **16** | M5-13, M9-04, M12-14, M5-16, M8-10 |
| **17** | M5-14, M8-08, M11-08, M12-09 |
| **18** | M8-09, M9-06, M11-09, M11-11, M12-10 |
| **19** | M9-08, M11-10, M12-11, M12-12, M13-04 |
| **20** | M11-12, M12-13, M13-05 |
| **21** | M13-06 |
| **22** | M13-07, M13-08 |

### 1.3 Conflict avoidance & merge rules

- One lane = one writer at a time. If two tasks in this document touch the same
  file, they are in the same lane and ordered.
- Do not create shared helper packages across lanes; keep helpers package-local
  (`internal/x/...`) or in `core` (owned by `core-*` lanes).
- New test files are named after the task (e.g. `hot_s07_test.go`,
  `crud_m2_10_test.go`) when the lane's primary test file is already owned by an
  earlier task.
- `go.mod`/`go.sum`/`scripts/` only by the `build` lane. Feature tasks that need a
  dependency name the build task in `Depends on`.
- `docs/` only by the `docs` lane. **Parallel agents must not edit this plan file
  concurrently**: each agent works in its own git worktree/branch for one lane,
  reports the task ID + evidence in the PR description, and the orchestrator
  flips the checkbox after merge. Never run two active tasks in the same lane or
  shared worktree.
- Cross-lane integration is always a small follow-up task in the lane whose files
  change (e.g. query rewrite in `query-planner`, policy filter in `doc-policy`).

---

## 2. Guiding rules (non-negotiable across all phases)

1. **Correctness first, then performance.** Every feature ships with crash/fault
   tests (torn writes, fsync failures), property tests, and a benchmark gate.
2. **No performance regression** on the benchmark suite between milestones
   (`BENCHMARKS.md`).
3. **Every subsystem has an explicit failure model** (crash, full disk, OOM,
   partition) documented in code, `ARCHITECTURE.md`, and tests.
4. **No hidden global locks on hot paths.** Actor-per-shard ownership (D6);
   cross-shard via channels; any global mutex must be justified and benchmarked.
5. **Wire compatibility is a feature, not the architecture.** MQL/Mongo wire is a
   frontend over the internal IR; the engine never special-cases protocol details.
6. **Go idioms only.** `context.Context` for cancellation/deadlines, `log/slog`,
   `net/http`, `encoding/json`, interfaces for seams, goroutines + channels.
   No cgo on hot paths (`CGO_ENABLED=0` core build); SIMD/assembly only behind
   build tags if profiling proves a win.

**Critical path order:** M1 → M2 → M3 → M4 → M5 → M7 → M8 → M9 → M10 → M11 → M12 → M13.
**M6 (search/vector/geo) is not on the critical path:** start after M8 (or in
parallel once M3 index interfaces are stable) so ACID/HA land first.

---

## M0 — Skeleton & foundations (done) · ~1 week

- [x] Go module `github.com/techwithryanwong/mkddb/mkdocument` (go 1.26), 18 internal
      packages + 2 commands, stdlib-only; `go build`, `go vet`, `go test` green.
- [x] `internal/core`: `Error`, `ObjectID`, `DocID`/IDs, `Value`/`Document`,
      `Config`, `Clock`, `DurabilityLevel`, `Metrics` interface.
- [x] Stub types/interfaces + TODO specs for every subsystem.
- [x] Docs: ARCHITECTURE, DECISIONS, IMPLEMENTATION_PLAN, BENCHMARKS,
      COMPATIBILITY, SECURITY, OFFLINE_SYNC, WHY_US, OPERATIONS, REST_API,
      SQL_FRONTEND, README.
- [x] CI commands defined (run in `mkdocument/`): `gofmt -l ./cmd ./internal`,
      `go vet ./...`, `go build ./...`, `go test ./... -race -count=1`;
      `./scripts/check.sh` runs the full check locally.
- [x] **X-01 CI workflow file** (`build` lane; `.github/workflows/mkdocument.yml`):
      runs `./scripts/check.sh`, the conformance Go-driver smoke and admin-ui
      tests on push/PR; `.github/workflows/bench.yml` adds benchmark fixture
      checks plus a self-hosted reference-container bench gate. DoD: workflow
      runs `scripts/check.sh` on PRs. Done: both workflows added and validated.
- [x] **X-02 Plan/doc sync** (`docs` lane): record pinned decisions (§0) in
      ARCHITECTURE §3.4 (`hot-<width>.crc`, slot CRC convention, locator record
      layout) and DECISIONS as needed. DoD: docs cross-reference this plan.
      Done: ARCHITECTURE §3.4 and DECISIONS D14 document the `MKDLOCT1` 32-byte
      header (including header CRC32C) and the 24-byte locator record layout
      (docID, tier, classBytes, pad, slot, record CRC32C).

---

## M1 — Storage engine v1: hot tier + WAL + MVCC + identity · P0

Goal: durable, crash-safe single-node storage with O(1) `_id` point reads,
in-place updates, stable DocID relocation, and snapshot reads.

### Core primitives

- [x] **M1-01 · Core value model & BSON total ordering** · `core-value`
  - **Depends on:** —
  - **Owns:** `internal/core/value.go`, `internal/core/doc.go`, `internal/core/value_test.go`
  - **Do:** Add missing `ValueKind`s `KindMinKey`, `KindMaxKey`, `KindTimestamp`
    and a proper `Decimal128` (`type Decimal128 [16]byte`; change `Value.Decimal`
    to that type or add `Dec [16]byte` while keeping string formatting helper).
    Implement `CompareBSON(a, b Value) int` with full order: MinKey < Null <
    Numbers (exact cross-type Int32/Int64/Double/Decimal128 comparison; NaN/-0
    per BSON spec) < String < Document < Array < Binary < ObjectID < Bool < Date
    < Timestamp < Regex < MaxKey. Add `EqualBSON`, `Clone`, `HashValue` (stable
    canonical hash for grouping), numeric normalization helpers, `TypeOrder`.
  - **Accept:** table-driven order/equality tests incl. `1 == 1.0 == 1L`,
    `-0 == 0`, NaN comparisons, Decimal128 edge values; property test
    antisymmetry/transitivity over random values; `go test ./internal/core -race`.
  - **Evidence:** tests TestTypeOrderAndNames, TestCompareBSONTypeOrdering,
    TestCompareBSONWithinTypes, TestCompareBSONNumericCrossType,
    TestCompareBSONNaNAndDecimalEdges, TestHashValueCanonicalAndStable,
    TestCloneDeepCopies, TestCompareBSONProperties, TestNumericRatHelper.

- [x] **M1-02 · Core errors, IDs, HLC** · `core-sys`
  - **Depends on:** —
  - **Owns:** `internal/core/errors.go`, `ids.go`, `clock.go`, `durability.go`, `metrics.go`, `sys_test.go`
  - **Do:** Extend `core.Error` with structured details (`Collection`, `Key`,
    `Details map[string]string`, `Cause error`, `Unwrap()`; keep `Newf`).
    Add `ErrorsIs` helpers as needed. Implement `HLC.Tick(nowMs)`, `HLC.Update(remote)`,
    `Compare` (total order wall/logical), max-drift check; persist/restore hook
    (caller supplies last value). Make `ObjectID` generation worker-safe (no
    hot-path atomic contention; shard counter per P or accept documented atomic
    for M1). `DurabilityLevel` parse/validate helper.
  - **Accept:** error kind/details/unwrap tests; HLC monotonicity under clock
    regression, update merge, compare order; ObjectID uniqueness under parallel
    generation; `go test ./internal/core -race`.
  - **Evidence:** tests TestErrorKindDetailsAndUnwrap, TestHLCTickMonotonicAndRegression,
    TestHLCUpdateMergeAndCompare, TestHLCDriftAndPersistence,
    TestNewObjectIDParallelUniqueness, TestDurabilityParseAndValidate.

- [x] **M1-03 · Config validation & loaders** · `core-config`
  - **Depends on:** —
  - **Owns:** `internal/core/config.go`, `config_test.go`, `configfile.go` (new)
  - **Do:** Implement `Config.Validate()` (bounds: HotMaxBytes ≤ DocMaxBytes,
    WALSegmentBytes > 0, SnapshotLease > 0, MemoryBudgetBytes > 0, non-empty
    DataDir, retention matrix `OplogRetentionSecs ≥ TombstoneRetentionSecs ≥
    longest offline window`, `IdempotencyRetentionSecs` ≥ retry window,
    `ConflictSiblingRetentionSecs` ≥ 0, positive caps). Add loaders: JSON/TOML-
    free (JSON) config file + `MKDOCUMENT_*` env overrides + merge with defaults;
    parse `Durability` strings. Keep `DefaultConfig` unchanged unless tests flake.
  - **Accept:** Tests for every validation failure, env override precedence,
    file+env+explicit merge, round-trip defaults; `go test ./internal/core -race`.
  - **Evidence:** configfile.go JSON+MKDOCUMENT_* loaders; tests TestDefaultConfigValidates,
    TestConfigValidateFailures, TestConfigValidateAllowsZeroOptionalValues,
    TestConfigFileLoaderAndDefaultsMerge, TestConfigNumericDurationAndUnknownFields,
    TestConfigFileMissingIsIOError, TestConfigEnvOverridePrecedenceAndMerge,
    TestConfigEnvInvalidValues, TestConfigRoundTripDefaults.

### Storage I/O & formats

- [x] **M1-04 · Storage encodings: CRC32C, varints, slot/page codec** · `storage-io`
  - **Depends on:** M1-01, M1-02
  - **Owns:** `internal/storage/encoding.go`, `internal/storage/slot.go` (new), `encoding_test.go`, `slot_test.go`
  - **Do:** Implement `Checksum` via `hash/crc32` Castagnoli. Implement
    `WriteVarint`/`ReadVarint` with truncation checks. Define and implement the
    exact 24-byte slot header in `slot.go`:
    `status:u8 | flags:u8 | payloadLen:u16 | version:u64 | historyOffset:u64 | reserved:u32`
    (little-endian) with `EncodeSlotHeader`/`DecodeSlotHeader` and validation
    (payloadLen ≤ width-24). Pin page CRC as sidecar `<file>.crc` (one u32
    CRC32C per 4 KiB page, helper `PageCRCIndex(offset,length)`); implement
    `SealPages`/`VerifyPage` helpers. Define file header offsets per §0 decision.
  - **Accept:** CRC32C known vectors; varint round-trip/fuzz; slot header
    round-trip, bad-length rejection; page boundary/offset math table tests incl.
    slots spanning 4 KiB pages.
  - **Evidence:** Checksum CRC32C Castagnoli, zstd Compress/Decompress (bounded), varints, 24-byte SlotHeader + hot header offsets + `.crc` page helpers; tests TestChecksumCRC32CKnownVectors, TestVarintRoundTripAndTruncation, FuzzReadVarint, TestSlotHeaderRoundTripAndValidation, TestPageCRCIndexTable, TestSealPagesAndVerifyPage, TestCompressDecompressBounded.

- [x] **M1-05 · PageCache + paged file I/O** · `storage-io`
  - **Depends on:** M1-04, M1-28
  - **Owns:** `internal/storage/pagecache.go`, `internal/storage/fileio.go` (new), `pagecache_test.go`, `fileio_test.go`
  - **Do:** Implement `PagedFile` (`Open`, `ReadAt`, `WriteAt`, `Sync`, `Close`,
    `Size`, `Truncate`) using `os.File.ReadAt/WriteAt` (pread/pwrite), plus
    sidecar CRC read/write/verify. Implement sharded `PageCache` keyed by
    `(Collection, FileID, PageNo)`: pin/unpin, dirty tracking, LRU/CLOCK
    eviction, strict byte budget from `CapacityBytes` (reject/evict, never
    exceed), metrics (hits/misses/evictions/dirty), thread-safe. `GetOrLoad`
    must not hold shard lock during load (singleflight per key is fine).
  - **Accept:** concurrency stress under `-race`; budget invariant asserted
    after random ops; pin prevents eviction; dirty pages flushed on `Flush`;
    file I/O round-trip and short-read/short-write handling.
  - **Evidence:** Sharded PageCache (FileID key, pin/unpin, dirty Flush, strict global byte budget, singleflight GetOrLoad without locks) + PagedFile on VFS with short-read/write loops and atomic `.crc` sidecar; tests TestPageCacheGetOrLoadAndBudgetInvariant, TestPageCacheGetOrLoadSingleflightAndNoShardLockDuringLoad, TestPageCachePinPreventsEvictionAndMetrics, TestPageCacheDirtyFlushAndUpdate, TestPageCacheConcurrentStressRace, TestPagedFileRoundTripAndShortReadWrite, TestPagedFileOSVFSAndSidecarCRC.

- [x] **M1-06 · Arena / BytePool / allocation helpers** · `storage-io`
  - **Depends on:** M1-05
  - **Owns:** `internal/storage/alloc.go`, `alloc_test.go`
  - **Do:** Implement `Arena` bump allocator with alignment and growth, `Reset`;
    `BytePool` power-of-two buckets with `sync.Pool` sharded per P (use small
    per-shard arrays keyed by `runtime_procPin`-free approach or lock-free
    atomic index; keep simple and race-free). Provide `testing.AllocsPerRun`
    check that `Arena.Alloc` does not allocate after warm-up.
  - **Accept:** alignment/overflow tests, pool reuse and zero-alloc steady-state
    test, race test.
  - **Evidence** Arena slabs retain alignment and existing slices through growth. `TestArenaAlignmentGrowthAndReuse` and `TestBytePoolConcurrentReuse` cover overflow, zero allocations after warm-up, reuse, and concurrent acquisition.

- [x] **M1-07 · HotTier file implementation** · `storage-hot`
  - **Depends on:** M1-04, M1-05, M1-28
  - **Owns:** `internal/storage/hot.go`, `hot_s07_test.go`
  - **Do:** Implement `OpenHotTier(path, class, opts)` (create/load 4096-byte
    header; header layout per hot.go comment + CRC at offset 40), `ReadSlot`,
    `WriteSlot`, `DeleteSlot`, slot scan, used-bitmap `used-<width>.bits`
    maintenance + `RebuildBitmap()`, persisted free list/backfill cursor,
    power-of-two file growth, page CRC sidecar updates, slot header version/
    historyOffset accessors, `Close`/`Sync`. Single-writer ownership (document
    that HotTier itself is not goroutine-safe; callers serialize).
  - **Accept:** model-based randomized insert/update/delete/reopen vs map
    oracle; growth across capacity doubling; bitmap rebuild equals live slots;
    corrupt payload byte detected as `KindCorrupt` via page CRC; tombstone
    status; `hot_test.go` existing tests still pass.
  - **Evidence** Hot tiers persist a CRC-protected header, page sidecar, tombstones, and reusable slot state. `TestHotTierModelGrowthReopenAndCRC` and `TestHotTierReclaimedSlotSurvivesReopen` cover growth, bitmap rebuild, checksum failure, metadata, reuse, and cache coherence.

- [x] **M1-08 · Collection manifest** · `storage-manifest`
  - **Depends on:** M1-04, M1-28
  - **Owns:** `internal/storage/manifest.go`, `manifest_test.go`
  - **Do:** Extend `Manifest` with all fields in the file comment (format
    version, collection id, name, options JSON, schema/validator version, index
    specs JSON, checkpoint_lsn, catalog_epoch, history_start_version, tracked
    file inventory). Implement JSON envelope + CRC (or sidecar `.crc`),
    `LoadManifest` (nil,nil if absent; accept current and N-1 format versions),
    `StoreAtomic` using temp file + fsync + rename + dir fsync, and a
    fault-injection hook (package-level `var fsyncFile = ...` / `renameFile`)
    used by crash tests.
  - **Accept:** round-trip all fields; absent returns nil,nil; fault injection
    at write/fsync/rename leaves previous manifest intact; N-1 parse succeeds.
  - **Evidence:** Full Manifest fields + CRC JSON envelope, current v2 / N-1 v1 load, atomic temp+fsync+rename+dir fsync, fsyncFile/renameFile hooks; tests TestManifestRoundTripAllFieldsAndAbsent, TestManifestFaultInjectionLeavesPreviousIntact, TestManifestAcceptsPrevVersionAndRejectsInvalid.

- [x] **M1-09 · LocatorTable** · `storage-locator`
  - **Depends on:** M1-04
  - **Owns:** `internal/storage/locator.go`, `locator_test.go`
  - **Do:** Implement `OpenLocatorTable(path)` / `NewLocatorTable` with exact
    24-byte record + 32-byte header per §0 decision, 1-based DocIDs,
    `Lookup`, `Put`, `Remove`, `NextDocID`, `Count`, `Sync`, `Close`, and
    in-memory sharded cache/page loading bounded by a byte budget. `Put` appends
    new DocIDs or updates in place + CRC. Handle partial/torn trailing record
    by truncating (with WAL recovery verifying). Encoded fields: tier u8
    (`TierHot/Warm/Cold`), classBytes u16 (0 for non-hot), slot u64.
  - **Accept:** model test vs map over 10k random ops; reopen persists;
    torn-tail truncation; record CRC corruption returns `KindCorrupt`; DocID
    allocator monotonic across reopen; `Locator` fields preserved (add `Tier`
    `ClassBytes` `Slot`; document that no DocID field is stored in struct).
  - **Evidence:** 32-byte MKDLOCT1 header + exact 24-byte record format on VFS, 1-based monotonic NextDocID persisted across reopen, sparse/gap records, torn-tail truncation, CRC KindCorrupt, sharded bounded LRU cache; tests TestLocatorTableModelRandomOpsAndReopen, TestLocatorTableTornTailTruncationAndCorruption, TestLocatorTableSparseIDsAndTierFields.

- [x] **M1-10 · HistoryLog (`history.dat` MVCC pre-images)** · `storage-history`
  - **Depends on:** M1-04, M1-28
  - **Owns:** `internal/storage/history.go`, `history_test.go`
  - **Do:** Implement record format from the file comment
    (`len:u32 | crc32c:u32 | version:u64 | docID:u64 | flags:u8 | payload[len]`),
    append-only segments `history.NNNNNN.dat`, in-memory index
    `(docID, version) -> offset` rebuilt on open (bounded/segmented), `Append`,
    `ReadVersion(docID, atVersion)` (newest version ≤ atVersion; includes
    tombstones), `CompactBefore(keepFrom)` crash-safe rewrite (tmp + fsync +
    rename) returning bytes reclaimed, `HistoryStartVersion`, `Close`.
  - **Accept:** model test with random versions/deletes; reopen index rebuild;
    CompactBefore preserves all needed versions; torn tail CRC handling;
    concurrent reader during compaction (old segments kept until reader
    done or document single-writer contract).
  - **Evidence:** Segmented history.NNNNNN.dat records (len/crc/version/docID/flags/payload), fsynced Append, rebuild index + ReadVersion newest<=atVersion, crash-safe CompactBefore keeping floor+versions>=keepFrom, RWMutex reader contract, torn-tail truncate + CRC KindCorrupt; tests TestHistoryLogModelRandomVersionsAndReopen, TestHistoryLogTornTailAndCRC, TestHistoryLogCompactBeforePreservesNeededVersions, TestHistoryLogSegmentationAndConcurrentWrite.

### WAL

- [x] **M1-11 · WAL frame codec & record payloads** · `wal`
  - **Depends on:** M1-01, M1-02
  - **Owns:** `internal/wal/record.go`, `record_test.go`, `record_fuzz_test.go`
  - **Do:** Implement frame encode/decode per §0 decision (CRC32C Castagnoli
    over `lsn||payload`, `payload[0]` = RecordType, max payload 64 MiB checked
    before allocation) and typed payload helpers for Insert/Update/Delete/
    TxBegin/TxCommit/TxAbort/Checkpoint/IndexOp/DDL (little-endian; include
    txn id, collection, doc id/version, locator, pre/post bytes as needed).
    `DecodeFrame` returns `(nil, nil)` on truncated tail at end-of-buffer,
    `KindCorrupt` on checksum/type/length errors; `EncodeFrame`.
  - **Accept:** round-trip every record type; truncation at every byte boundary
    → `(nil,nil)` only for prefix-truncated tail; checksum flip → `KindCorrupt`;
    fuzz decoder (no panic, bounded alloc).
  - **Evidence:** WAL frame encode/decode (CRC32C over lsn||payload, common header, 64 MiB cap before alloc) + typed payloads for all record types; tests TestWALFrameRoundTripAllTypes, TestWALTypedPayloadRoundTrip, TestWALFrameTruncationAndCorruption, FuzzDecodeFrame.

- [x] **M1-12 · Segmented node-level WAL, rotation, index** · `wal`
  - **Depends on:** M1-11, M1-28, M1-26
  - **Owns:** `internal/wal/segment.go`, `wal.go`, `segment_test.go`, `wal_test.go`
  - **Do:** Segment header (magic, version, segment id, base LSN, header CRC);
    `OpenSegment`, `Append` (assigns next LSN atomically within writer), `Sync`,
    `Close`; rotation at `WALSegmentBytes`; `wal.index` (segment id → base
    LSN/size, atomic write); `ListSegments(dir)` sorted; frame iterator from
    `sinceLSN`; segment deletion only ≤ checkpoint LSN. WAL location per §0
    decision: node-level `<data_dir>/wal/`, records carry `CollectionID`. No
    concurrency internally (group committer owns writes).
  - **Accept:** reopen resumes LSN; rotation at small test threshold; index
    rebuild by scanning; read frames across segments; fuzz truncated segment.
  - **Evidence** The node WAL rotates checksummed segments, rebuilds the atomic index, streams inclusive LSN ranges, and retains the active segment when deleting through a checkpoint. Recovery validates sealed segments and repairs only an incomplete newest tail. Covered by `TestWALRotationRetentionAndRecovery`, `TestWALRejectsDamagedSealedSegment`, and `FuzzSegmentTail`.

- [x] **M1-13 · Group commit** · `wal` GroupCommitter strict/balanced/fast/ephemeral batching, bounded queue overload, drain-close, LSN/frame ordering tested under `-race`.
  - **Depends on:** M1-12
  - **Owns:** `internal/wal/groupcommit.go`, `groupcommit_test.go`
  - **Do:** Implement `GroupCommitter` with single worker goroutine + bounded
    queue (reject/`KindOverloaded` when full), per-request completion channels,
    LSN assignment in enqueue order, commit order preserving LSN order, one
    fsync per batch. Durability semantics: `Strict` = batch size 1 + fsync;
    `Balanced` = batch up to `MaxBatchRecords` or `MaxDelay` then write+fsync;
    `Fast` = ack after write, background fsync ~10ms; `Ephemeral` = no fsync.
    Metrics hooks (batch size, fsync latency, queue depth). `Close` drains.
    Injected `LogWriter` seam for tests. Fix `Commit` signature per §0.
  - **Accept:** fsync-count assertions (`Strict` = 1/commit; `Balanced` under
    concurrent c=64 far fewer fsyncs than commits); ordering/LSN monotonic under
    race test; Ephemeral no fsync; Close drains; queue-full error.

- [x] **M1-14 · WAL recovery** · `wal` — tests: recovery property/truncation/corruption (self)
  - **Depends on:** M1-12, M1-13
  - **Owns:** `internal/wal/recovery.go`, `recovery_test.go`
  - **Do:** Implement `Recover(dir, sinceLSN, apply)` per §0 frozen contract:
    iterate segments/frames from checkpoint LSN; stop at first torn tail and
    truncate the tail file to last good frame (record `TruncatedTailBytes`);
    mid-log CRC/shape corruption → `KindCorrupt` (never skip); buffer per-txn
    records and call `apply` only for committed txns in commit order (TxCommit
    requires open tx; abort discards); idempotent apply contract documented;
    parallel recovery helper across collection WAL dirs preserving per-log order.
    Also expose a two-pass mode / `DecodeAll` for replay plus rebuild.
  - **Accept:** property test: for every prefix of a write sequence, recovery
    yields committed state; torn tail (truncate at every byte) truncates
    cleanly; mid-log corruption returns `KindCorrupt`; uncommitted tx discarded;
    report fields correct.

- [x] **M1-15 · WAL checkpoint coordinator** · `wal` — tests: TestCheckpointRunOnceReturnsLSN, TestCheckpointCrashBoundariesRetainSegments, TestCheckpointDeletesOnlySegmentsBelowPersistedCheckpoint, TestCheckpointAfterDeleteFaultReturnsErrorButCheckpointIsDurable, TestCheckpointConcurrentRunOnce, TestCheckpointBackgroundRunAndMetrics
  - **Depends on:** M1-14
  - **Owns:** `internal/wal/checkpoint.go`, `checkpoint_test.go`
  - **Do:** Implement `Coordinator` with config (interval, WAL size threshold,
    dirty-page threshold) and injected `Checkpointable` (storage): capture
    target LSN, call `FlushUpTo(lsn)` (flush pages → fsync data → persist
    manifest checkpoint_lsn atomically), then delete segments below checkpoint;
    crash between flush and manifest write is safe (replay from old checkpoint);
    background `Run(ctx)` + `RunOnce`; metrics; fault-injection hooks. Define
    `Checkpointable` in `wal` (already stubbed) and keep it minimal. In the
    node-level WAL (D27), flushing covers all collections; per-collection
    manifest/checkpoint coordination and min-LSN segment deletion are tested
    with M1-25.
  - **Accept:** fake storage crash tests at each step (before/after flush, before
    manifest, before delete); old segments retained until manifest persisted;
    RunOnce returns checkpoint LSN; race test with concurrent RunOnce calls.
  - **Evidence:** Coordinator serializes RunOnce, flushes via FlushUpTo, verifies the manifest persisted target before WAL DeleteThrough, exposes Run(ctx) with interval/WAL-size/dirty-page triggers, metrics and stage fault hooks; tests TestCheckpointRunOnceReturnsLSN, TestCheckpointCrashBoundariesRetainSegments, TestCheckpointDeletesOnlySegmentsBelowPersistedCheckpoint, TestCheckpointAfterDeleteFaultReturnsErrorButCheckpointIsDurable, TestCheckpointConcurrentRunOnce, TestCheckpointBackgroundRunAndMetrics.

### Transactions / MVCC

- [x] **M1-16 · Snapshot registry, visibility, leases** · `txn-snapshot`
  - **Depends on:** M1-02
  - **Owns:** `internal/txn/mvcc.go`, `mvcc_test.go`
  - **Do:** Implement `SnapshotRegistry` with `Register(readTS, ttl)` returning
    handle + release; expiry evaluated via injected `core.Clock`; `Check` returns
    `core.KindTimeout` when lease expired; background/on-call sweeper aborts
    expired snapshots; `SafeGCTs()` = oldest active (or latest commit when none);
    `Visible(commitTS, snapshot)` with aborted/committed flags; renewal
    (`Renew(handle, ttl)`); concurrency-safe. Keep `NewSnapshotRegistry`.
  - **Accept:** concurrent register/release race; expired snapshot `KindTimeout`;
    GC not below oldest active; SafeGCTs advances after release; renew extends.
  - **Evidence:** SnapshotRegistry with injected core.Clock, leases/expiry KindTimeout, Renew, Sweep/RunSweeper, SafeGCTs/latest commit, Visible; tests TestSnapshotRegistryLeaseExpiryRenewAndGC, TestSnapshotRegistryExpiredCheckWithoutSweep, TestSnapshotRegistryRegisterCurrent, TestSnapshotRegistryConcurrentRaceAndSweeper.

- [x] **M1-17 · UndoLog with budget spill** · `txn-undo`
  - **Depends on:** M1-01
  - **Owns:** `internal/txn/undo.go`, `undo_test.go`
  - **Do:** Implement budgeted `UndoLog` (byte budget per txn, spill to temp
    file when exceeded; temp file removed on Close), `Record`, `Savepoint`,
    `RollbackTo(mark, revert)` reverse order with error propagation,
    `RollbackAll`, savepoint release. Define spill file format (length-prefixed
    entries). Ensure no data loss.
  - **Accept:** spill path produces identical rollback sequence as in-memory;
    savepoints nested; revert error stops and surfaces; temp file cleanup; race.
  - **Evidence:** Budgeted UndoLog with length-prefixed spill file, savepoints/release, reverse rollback with error stop, cleanup on Close; tests TestUndoLogInMemoryAndSpillRollbackEquivalent, TestUndoLogSavepointsNestedAndRelease, TestUndoLogRollbackErrorStopsAndSurfaces, TestUndoLogConcurrentRecordAndClose.

- [x] **M1-18 · LockManager with deadlock detection** · `txn-lock`
  - **Depends on:** M1-02
  - **Owns:** `internal/txn/lockmgr.go`, `lockmgr_test.go`
  - **Do:** Sharded lock table keyed `LockKey{Collection, DocID}` (change Slot→
    DocID), shared/exclusive + upgrade rules, FIFO wait queues with context/
    timeout, wait-for graph cycle detection → abort victim with `KindDeadlock`,
    timeout → `KindLockTimeout`, `ReleaseAll` on commit/abort, metrics.
    `Acquire(ctx, txn, key, mode)` signature. No busy-wait.
  - **Accept:** concurrent readers/writer exclusivity; upgrade deadlock/cycle
    detection; timeout; release wakes waiters; race/fuzz high contention.
  - **Evidence:** Sharded LockManager{Collection,DocID}, shared/exclusive/upgrade rules, FIFO queues, context/timeout, wait-for graph cycle detection -> KindDeadlock, ReleaseAll wakeups, metrics; tests TestLockManagerSharedExclusiveExclusivity, TestLockManagerUpgradeAndDeadlockDetection, TestLockManagerTimeoutCancelAndBoundedWait, TestLockManagerFIFOAndReleaseWakesWaiters, TestLockManagerUpgradeWithQueuedWriter, TestLockManagerCancelHeadWakesNextWaiter, TestLockManagerHighContentionRace, FuzzLockManagerOperations.

- [x] **M1-19 · OCC validator** · `txn-occ`
  - **Depends on:** M1-01
  - **Owns:** `internal/txn/occ.go`, `occ_test.go`
  - **Do:** Redefine `ReadObservation`/`WriteObservation` to
    `{Collection string, DocID core.DocID, Version uint64}`; implement
    `Validate(reads, writes) error` returning `KindConflict` on changed observed
    version or non-free write target (per provided current-version lookup
    callback); helper `AddRead/AddWrite`; deterministic error details.
  - **Accept:** unchanged passes; read changed conflicts; write-write conflict;
    conflict details carry collection/doc; race.
  - **Evidence:** OCCValidator with CurrentVersionFunc lookup, {Collection,DocID,Version} read/write observations, AddRead/AddWrite, deterministic KindConflict details; tests TestOCCValidateUnchangedPasses, TestOCCValidateConflictsAndDetails, TestOCCWriteWriteConflictAcrossValidations, TestOCCValidateConcurrentRace.

- [x] **M1-20 · DiskEngine + DocStore** · `storage-engine` — tests: TestDiskEngineCollectionLayoutLifecycleAndManifest, TestDiskEngineLowLevelSlotCRUDAndScan, TestDiskEngineReopenPersistenceCheckpointAndStats, TestDiskEngineRecoveryHooksAndOrder, TestDiskEngineSpaceGuardInjectionAndFailure, TestDiskEngineKillInjectionCrashRecovery, TestDiskEngineConcurrentCRUDRace, TestDocStoreSnapshotReadsAcrossUpdatesAndDeletes, TestDocStoreRelocationGrowthPreservesDocIDAndSnapshots, TestDocStoreReopenPersistence, TestDocStoreMoveDocAndValidation, TestDocStoreConcurrentReadWriteRace
  - **Depends on:** M1-07, M1-08, M1-09, M1-10, M1-13, M1-14, M1-15, M1-26, M1-28
  - **Owns:** `internal/storage/engine.go`, `disk.go` (new), `docstore.go` (new), `disk_test.go`, `docstore_test.go`
  - **Do:** Freeze `DocStore`/`DocRecord`/`Committer` signatures from §0;
    implement `DiskEngine` opening data dir (dirs/db/collection layout per
    ARCHITECTURE §3.4), manifest load, WAL open + recovery hook, hot tier
    registry per collection, `CreateCollection`/`DropCollection`/exists/list,
    low-level slot `Get/Put/Delete/Scan`, `Flush` checkpoint integration,
    `Stats`. All file I/O uses `storage.VFS` (M1-28) and write paths call the
    injected `SpaceGuard` (M1-26). Expose `IndexRecoveryHook` callback for
    startup (implemented by M3-10). Implement `DocStore` over locator + hot
    tiers + history: `PutDoc`
    (insert/replace, choose size class by payload length vs `HotMaxBytes`;
    oversized → `KindValidation` in M1 since warm tier lands M10, or
    `KindUnsupported` when AllowWarmTier — pin: M1 returns `KindValidation`
    "exceeds hot tier; warm tier not yet available" and M10-02 lifts it),
    `GetDoc` snapshot read via history, `DeleteDoc` tombstone + history,
    `DocLocator`, `MoveDoc`, `ScanDocs` snapshot-consistent. Relocation on
    growth allocates new hot slot, appends pre-image, updates LocatorTable,
    DocID unchanged. Do **not** write WAL inside DocStore in M1 — `TxnManager`
    drives WAL via `Committer` (storage methods accept explicit version).
  - **Accept:** reopen persistence; snapshot reads across overwrites/deletes;
    relocation growth leaves DocID stable and locator updated; MemEngine still
    satisfies `StorageEngine`; crash recovery test after kill injection; race.
  - **Evidence:** VFS-backed `DiskEngine` (default/db/collection layout, atomic manifest, locator/history/hot-tier registry, WALRecoveryHook + IndexRecoveryHook startup order, SpaceGuard reservations, low-level slot CRUD/scan, FlushUpTo/LastCheckpoint, Stats) and `DocStore` MVCC snapshots over in-place updates, growth relocation (stable DocID), tombstones/reinsert, MoveDoc, snapshot-consistent ScanDocs, idempotent replay, oversize validation, kill-injection reopen recovery and race tests above; `./scripts/check.sh` green.

- [x] **M1-21 · TxnManager single-node** · `txn-core` — tests: TestTxnManagerBasic, TestTxnManagerAutocommitUpdateDeleteAndScan, TestTxnManagerSnapshotIsolationAndConflict, TestTxnManagerDeadlineCancelAndSnapshotLease, TestTxnManagerSavepointsAndRetry, TestTxnManagerRetryTxConflictRecovery, TestTxnManagerWALFailureHookAndErrors, TestTxnManagerNilAndInvalidOperations (internal/txn/txn_test.go)
  - **Depends on:** M1-13, M1-14, M1-16, M1-17, M1-18, M1-19, M1-20
  - **Owns:** `internal/txn/txn.go`, `concerns.go`, `isolation.go`, `txn_test.go`
  - **Do:** Implement single-node `TxnManager` per §0 frozen contract: `Begin`
    (snapshot lease registration, read/write sets, undo log), buffered
    `Get/Put/Delete/Scan` with snapshot reads + own-write overlay, OCC + lock
    conflict handling (bounded retry with jitter for callers/`RetryTx` helper),
    `Commit` flow: validate OCC/locks → allocate commit_ts via atomic sequencer
    → encode WAL records (Insert/Update/Delete + pre-image + post-image/locator
    move + TxCommit, each tagged with `CollectionID`) → single node-level
    `GroupCommitter.Commit` batch → apply to DocStore/history in commit order →
    advance visible commit sequence → run `CommitHook`s → release locks/snapshot;
    `Abort` undo rollback; `Autocommit(ctx, fn)` single-doc fast path;
    savepoints; deadline/cancel `KindTimeout`; commit mutex/sequence ensures
    visibility order == commit_ts order. Multi-collection transactions commit
    atomically through the node-level WAL (M1-25); multi-doc explicit
    transactions work here but 2PC is M7.
  - **Accept:** commit order visibility; abort restores state; concurrent
    increment/transfer invariants; snapshot isolation; OCC conflict returns
    `KindConflict`; durability level Strict vs Ephemeral fsync behavior via
    injected committer; reopen after commit preserves data; a transaction
    touching two collections commits or aborts atomically across crash points
    (M1-25).

- [x] **M1-22 · GC, compaction, vacuum** · `storage-maint` — check.sh green
  - **Depends on:** M1-20, M1-16, M1-26
  - **Owns:** `internal/storage/compaction.go`, `compaction_test.go`
  - **Do:** Implement maintenance scheduler + jobs: tombstone vacuum (reuse
    slots), hot compaction (pack live slots, update LocatorTable, DocID stable),
    history GC (`CompactBefore(min(SafeGCTs, retentionWatermark))` using injected
    `SafeGCTs func() uint64` and retention config), throttling/yield points,
    resumable state, metrics, snapshot pinning (never reclaim needed versions).
    Wire optional background loop start/stop.
  - **Accept:** vacuum removes tombstoned slots; compaction preserves docs +
    locators; history GC respects active snapshot; throttling; crash/restart
    resumes; race with readers.

- [x] **M1-23 · M1 acceptance: crash matrix, stress, RSS, retention** · `storage-acceptance`
  - **Depends on:** M1-20, M1-21, M1-22, M1-25, M1-26
  - **Owns:** `internal/storage/crash_test.go`, `memory_test.go`, `internal/txn/acceptance_test.go`
  - **Do:** Implement crash matrix (fsync disabled/failing at each WAL/storage
    step, torn tail, partial page), concurrent insert/update/delete stress,
    MVCC snapshot isolation under concurrency, history GC with active/expired
    snapshots, relocation correctness preserving `_id`/secondary hooks,
    snapshot lease expiry aborting with `KindTimeout`, retention validation
    integration, and a bounded-memory test (RSS plateau over long loop, skipped
    in `-short`). Add allocator-zero-churn check on hot read path.
  - **Accept:** all listed tests pass under `-race`; `go test -short` stays fast.
  - **Evidence:** Crash matrix covers kill injection, fsync failure, torn hot tails, partial-page CRC rejection, concurrent insert/update/delete, DocID-preserving relocation, snapshot lease expiry, history GC, retention validation, zero-alloc hot reads, and a skipped-in-short RSS plateau. Hot writes persist an undo page so a torn data/CRC pair recovers on reopen.

- [x] **M1-24 · Benchmark harness v0 + storage microbench + YCSB A–F** · `edge-bench` — check.sh green
  - **Depends on:** M1-20
  - **Owns:** `bench/**`
  - **Do:** Implement per `bench/README.md` + `BENCHMARKS.md`: results JSON
    schema capturing env (Go version, GOGC, GOMEMLIMIT, GOMAXPROCS, CPU, fsync
    baseline), JSON run writer, `benchstat`-compatible output; storage
    microbenchmarks (insert/point-read/update/scan, single conn + c=16/c=64);
    YCSB A–F generator with record sizes 200 B/4 KB/16 KB and durability tiers;
    `go test ./bench/...` smoke + runnable `go run ./bench/ycsb`. Record baseline
    numbers in `bench/RESULTS.md`.
  - **Accept:** benches compile/run from `mkdocument/`; results file contains env +
    metrics; README updated with commands; no regression gate script yet.

---

## M2 — Document layer + embedded API + CLI · P0

- [x] **M2-01 · BSON codec** · `codec-bson`
  - **Depends on:** M1-01, M2-18
  - **Owns:** `internal/codec/bson.go`, `bson_test.go`, `bson_fuzz_test.go`
  - **Do:** Full BSON encode/decode for all element types (double, string,
    document, array, binary+subtype, objectid, bool, datetime, null, regex
    (pattern+options), timestamp, int32, int64, decimal128(16B), min/max key,
    undefined/deprecated rejected or preserved). Size cap before allocation
    (16 MiB / configurable), strict length/key validation (UTF-8, null
    terminators, no trailing garbage, nesting depth cap), canonical re-encode
    helper, decode copies strings/binary. Public `EncodeBSON`, `DecodeBSON`,
    `DecodeBSONInto`/pooled variant if needed.
  - **Accept:** golden vectors + round-trip all types; malformed corpus;
    `FuzzDecodeBSON` seed corpus (no panic, alloc bounded); large-size rejection
    before alloc; field order preserved.
  - **Evidence:** Hand-rolled BSON encode/decode for all BSON 1.1 types (incl. binary subtype 2, decimal128, min/max, regex) with 16MiB pre-allocation cap, depth cap, UTF-8/NUL/terminator/trailing-garbage validation, copied decode, canonicalize helper; tests TestBSONGoldenVectors, TestBSONRoundTripAllTypesAndFieldOrder, TestBSONMalformedCorpus, TestBSONSizeLimitBeforeAllocation, FuzzDecodeBSON.

- [x] **M2-02 · Extended/relaxed JSON codec** · `codec-json`
  - **Depends on:** M1-01
  - **Owns:** `internal/codec/json.go`, `json_test.go`
  - **Do:** `ToRelaxedJSON`, `ToExtendedJSON`, `FromJSON` supporting `$oid`,
    `$date` (ISO-8601/$numberLong), `$numberLong`, `$numberDecimal`, `$binary`,
    `$regularExpression`, `$regex`, `$timestamp`, min/max key; preserve field
    order (token-stream decoder, not map); size/depth limits; clear errors.
  - **Accept:** round-trip fixtures for every BSON type in both modes; field
    order preserved; invalid input errors; depth limit.
  - **Evidence:** Relaxed/canonical Extended JSON v2 encoder and ordered token-stream decoder with $oid/$date/$numberLong/$numberInt/$numberDouble/$numberDecimal/$binary/$regularExpression/legacy $regex/$timestamp/min-max, depth/size/UTF-8 limits; tests TestJSONRoundTripAllBSONTypesBothModes, TestJSONFieldOrderAndTypedShapes, TestJSONExtendedInputForms, TestJSONInvalidInputErrors, TestJSONDepthLimit, TestJSONFieldNameLimit, FuzzFromJSON.

- [x] **M2-03 · Document helpers & field paths** · `codec-doc`
  - **Depends on:** M1-01, M2-01
  - **Owns:** `internal/codec/document.go`, `path.go`, `document_test.go`, `path_test.go`
  - **Do:** Implement `EncodedSize` (exact BSON size without allocating full
    encoding; plus `SizeCache` wrapper if useful), `DeepClone`, `CanonicalHash`
    (stable over BSON canon), `Equal`. `ParsePath` with escaped dots (`a\.b`),
    reject invalid/empty segments, wildcard `$**`; `GetPath`, `SetPath`
    (creating intermediates), `UnsetPath`, plus `GetPathAll` fan-out across
    arrays (for filters/index) and missing-vs-null distinction. Define semantics
    for numeric array indexes vs document keys.
  - **Accept:** table tests nested/arrays/escaped names/missing; SetPath creates
    objects/arrays and errors on scalar traversal; UnsetPath parent cleanup
    rules; EncodedSize equals len(EncodeBSON); fuzz paths.
  - **Evidence** The BSON encoder shares a counting mode with `EncodedSize`. Path tests cover escaped names, fan-out, wildcard traversal, array gaps, and missing versus null. `FuzzPathRoundTrip` exercises parsing and rendering.

- [x] **M2-04 · MQL filter parser & evaluator** · `doc-filter` Filter parser/evaluator for comparison, array/elemMatch, regex/RE2, $expr subset, type/code sets, limits and defect handling; fuzz parser passes.
  - **Depends on:** M2-03, M2-01, M2-15, M2-18
  - **Owns:** `internal/doc/filters.go`, `filters_parse.go` (new if split), `filters_test.go`
  - **Do:** Typed filter tree + `ParseFilter(mql string)` (ordered JSON decode,
    depth/size limits, strict operator validation with clear `KindValidation`
    messages; reject unknown `$operators`). `Filter.Match(doc)` implement:
    `$eq,$ne,$gt,$gte,$lt,$lte,$in,$nin,$exists,$type,$regex,$elemMatch,$size,
    $all,$mod,$not,$and,$or,$nor,$expr` (basic expression subset: comparisons,
    logical, arithmetic, field paths/literals; full agg expression engine M4-06),
    array element semantics + `$ne/$nin` no-element rule, array fan-out dotted
    paths, numeric array index, missing vs null, BSON comparison via
    `core.CompareBSON`, `$regex` RE2 with options i/m/s/x and explicit rejection
    of lookaround/backrefs/PCRE constructs, `$type` aliases + numeric codes.
    Compile to closure tree; expose `Filter.IsEmpty()`, `Filter.MatchesBSON`
    optional fast path interface, `Explain/Fields` helper for planner. Also
    expose parse/compile for reuse by indexes (e.g. `CompileFilter`).
  - **Accept:** table-driven Mongo-semantics cases incl. arrays/nested/null;
    parser error cases; fuzz parser; differential vs a simple reference
    evaluator over random docs.

- [x] **M2-05 · Update operators** · `doc-update` — tests: self
  - **Depends on:** M2-03, M2-04
  - **Owns:** `internal/doc/updateops.go`, `updateops_test.go`
  - **Do:** Parse update document or pipeline (pipeline deferred to M4-06 hook;
    return clear error until wired). Implement `$set,$unset,$inc,$mul,$min,$max,
    $rename,$setOnInsert,$currentDate,$bit,$push($each,$slice,$sort,$position),
    $pop,$pull,$pullAll,$addToSet($each)` with Mongo semantics: numeric
    promotion int32→int64→double overflow, path conflicts (two ops same path
    error), cannot traverse scalar with non-$set? (Mongo behavior table),
    array index growth, `$rename` validation, `$pull` condition as filter
    predicate, `$push` modifier order. API: `ParseUpdate(raw string, now
    core.Clock) (*UpdateSpec, error)`; `Apply(doc *core.Document, opts
    UpdateOptions) (modified bool, dirty []codec.Path, err error)`; `IsEmpty`;
    detect upsert `$setOnInsert` fields separately.
  - **Accept:** table tests per operator + edge cases; numeric promotion;
    conflict errors; dirty paths; fuzz update docs.

- [x] **M2-06 · Projection & sort** · `doc-proj` Projection matrix (inclusion/exclusion, _id, $slice, $elemMatch, nested/array paths, collisions), sort comparator, array min/max and parallel-array errors, TopK parity tested.
  - **Depends on:** M2-03, M2-15
  - **Owns:** `internal/doc/projection.go`, `sort.go`, `projection_test.go`, `sort_test.go`
  - **Do:** Projection: inclusion/exclusion validation (mixed error except
    `_id:0` with inclusion), default `_id` inclusion, `$slice` (positive/neg/
    `[skip,limit]`), `$elemMatch`, preserve field order; `$` positional and
    computed fields validation errors for now (M4 hook). Sort: parse
    `{"a":1,"b":-1}` to `[]SortKey`, comparator via `core.CompareBSON` +
    collation hook (simple collation v1; collation spec struct forward-compat),
    multiple array-field sort error like Mongo, "sort on array uses min/max
    element" rule, stable ordering; TopK heap helper for limit.
  - **Accept:** projection matrix incl. `_id` cases/errors; nested/array
    projection; sort comparator table; array-sort rules; TopK equals full sort
    prefix; fuzz.

- [x] **M2-07 · JSON-Schema validator** · `doc-validate` Compiled JSON-Schema subset, JSON pointer errors, strict/moderate/off helper and validator cache race tested.
  - **Depends on:** M2-03, M1-01
  - **Owns:** `internal/doc/validate.go`, `validate_test.go`
  - **Do:** Compile `$jsonSchema` subset: bsonType (string/array incl. "number",
    "bool", "object", "array", "null", "int","long","double","decimal","date",
    "objectId","binData","regex","timestamp","minKey","maxKey"), required,
    properties, additionalProperties (bool/schema), patternProperties, minimum/
    maximum/exclusiveMinimum/Maximum (numeric across types), minLength/maxLength,
    pattern (RE2), enum, items (schema or array), minItems/maxItems, uniqueItems,
    allOf/anyOf/oneOf/not, description. Validation levels strict/moderate/off
    helper; error envelope with JSON pointer + message wrapped in
    `core.KindValidation`; cache compiled validators.
  - **Accept:** valid/invalid corpus per keyword; nested error pointers;
    allOf/oneOf semantics; compile error messages; race cache.

- [x] **M2-08 · Collection catalog & options** · `doc-catalog` — check.sh green
  - **Depends on:** M1-08, M1-20, M2-16
  - **Owns:** `internal/doc/collection.go`, `catalog.go` (new), `collection_test.go`
  - **Do:** Persistent catalog at `<data_dir>/catalog.json` (+ per-collection
    manifest link) written atomically; databases/collections create/drop/rename/
    collMod with epoch bump + DDL WAL record; collection options validation
    (HotMaxBytes ≤ DocMaxBytes, time-series required fields, schema version,
    conflict policy enums); OpenCollection loads manifest/storage handles;
    `Collection.ID`, `Epoch()`, indexes spec storage slot (M3 fills validation);
    internal system-collection create/open API for reserved namespaces (M2-16)
    used by auth/system.profile/sync/oplog; namespace validation via
    `core.ValidateDatabaseName`/`ValidateCollectionName`
    (M2-16) with reserved namespace protection; startup exposes a DDL recovery
    hook finalized by M2-17 (`doc.ReconcileDDL`); list databases/collections
    for protocol.
  - **Accept:** create/drop/rename/collMod persistence across reopen; epoch
    monotonic; duplicate namespace errors; concurrent read/DDL; atomic write
    fault test.

- [x] **M2-09 · PrimaryIndex (`_id` → DocID)** · `doc-primary` — tests: self
  - **Depends on:** M3-01, M3-02, M2-01
  - **Owns:** `internal/doc/primaryindex.go`, `primaryindex_test.go`
  - **Do:** Implement `BTreePrimaryIndex` persisted in
    `<collection>/index/primary.btree` (via `index.BTreeIndex`) using encoded
    `_id` key → DocID; `LookupID`, `Insert` (duplicate → `KindDuplicateKey`),
    `Delete`, `OpenPrimaryIndex(collDir)`, rebuild-from-scan helper, scan
    ordered by `_id`, `_id` immutability check helper. Optional dense-int fast
    path deferred (document).
  - **Accept:** CRUD model vs map; duplicate error detail; reopen persists;
    ordered scan matches BSON order; integration with index B+tree invariants.

- [x] **M2-10 · CRUD, Cursor, hooks** · `doc-crud`
  - **Depends on:** M2-04, M2-05, M2-06, M2-07, M2-08, M2-09, M1-21
  - **Owns:** `internal/doc/crud.go`, `cursor.go` (new), `crud_test.go`, `crud_errors_test.go`
  - **Do:** Define `IndexHook`, `OplogHook`, `PolicyHook`, `Validator` hooks and
    `Hooks` struct per §0; implement `CollectionHandle` operations with
    `context.Context` and `Hooks`:
    `InsertOne/InsertMany`, `Find(ctx, filter, opts) (Cursor, error)` (batched
    streaming, projection/sort/skip/limit, batchSize, singleBatch, maxTimeMS),
    `FindAll` helper, `UpdateOne/UpdateMany` (OCC retry loop re-reading +
    re-evaluating filter, upsert with `_id` generation, `$setOnInsert`),
    `ReplaceOne`, `DeleteOne/DeleteMany`, `FindOneAndUpdate/Replace/Delete`
    (atomic under row lock/OCC), `BulkWrite` ordered/unordered with per-op
    errors, `CountDocuments`, `EstimatedDocumentCount` (stats fast path or
    fallback), `Distinct`, `_id` validation/ObjectID generation/duplicate key,
    `_id` immutable on update, validator check on insert/replace/update result,
    schema upcast hook on reads, dirty-path-aware `IndexHook` calls,
    `PolicyHook` filter ANDing + write validation, index-only path via
    `PrimaryIndex`, autocommit via `txn.TxnManager`, deadline propagation.
    Cursor interface frozen in §0; cursor closes on exhaustion.
  - **Accept:** CRUD matrix (nested paths, arrays, null vs missing, sort,
    projection, limit/skip, upsert, replace, findAndModify, bulk ordered/
    unordered, distinct/count); duplicate `_id`; `_id` change rejected; validator
    error mapping; OCC conflict retry with injected conflict; hooks called with
    right old/new docs; cursor streaming/close/cancel.

- [x] **M2-11 · Schema evolution & backfill** · `doc-schema`
  - **Depends on:** M2-08, M2-10
  - **Owns:** `internal/doc/schemaevolution.go`, `schemaevolution_test.go`
  - **Do:** Migration registry per collection (`FromVersion→ToVersion`
    transform name + registered Go function; WASM hook later), read-time upcast
    in collection get path (via hook), writes produce current `_sv`, version
    bump in catalog/manifest, resumable idempotent backfill job with cursor/
    stats/pause/cancel, `BackfillState.Step` real implementation.
  - **Accept:** v1→v2→v3 chained upcast; read-only upcast doesn't mutate stored
    doc; backfill migrates all docs idempotently/resumes after crash; rollback
    not required.
  - **Evidence:** Chained upcasts and resumable backfill tested.

- [x] **M2-12 · Embedded API v1 (`mkdocument.Open`)** · `edge-embedded`
  - **Depends on:** M2-10, M2-08
  - **Owns:** `internal/edge/embedded.go`, `embedded_test.go`
  - **Do:** `OpenEmbedded(path)` opens data dir (DiskEngine/catalog/handle),
    `OpenInMemory()` (MemEngine path), `Close()` (checkpoint + release lock);
    `DB.Collection(name)` returning handle with `InsertOne/Find/UpdateOne/
    DeleteOne` context-aware wrappers and cursor iteration per API sketch in
    the file comment. Single-file `.mkdocument` snapshot and WASM scaffolding remain
    M11-01. Type aliases `core.Document` etc. stay.
  - **Accept:** open→insert→find→update→delete→close→reopen round-trip in both
    modes; context cancellation; concurrent readers.
  - **Evidence:** Disk and in-memory CRUD, snapshot cursors, cancellation, and reopen tested.

- [x] **M2-13 · CLI v1 (`mkdocument`)** · `cli`
  - **Depends on:** M2-12, M2-10, M2-08
  - **Owns:** `internal/cli/cli.go`, `repl.go`, `cmd/mkdocument/main.go`, `cli_test.go`
  - **Do:** Implement subcommand dispatcher (std flag or small router):
    `init`, `shell` (MQL REPL: `use`, `show dbs/collections`, `db.coll.find/
    insertOne/insertMany/updateOne/deleteOne/aggregate`, multiline brace
    balancing, `exit`), `exec "<mql>"`, `import`/`export` for JSON/CSV/BSON and
    Mongo `mongoexport`/`mongodump` BSON compatibility, `stats`, `doctor`
    (basic file/manifest checks; deeper M13), `explain`, `index` (list/create/
    drop via M3 manager), `bench` (runs a benchmark case from `bench/`),
    `backup`/`restore` return `KindUnsupported` until M13-06. Use embedded API;
    extended JSON via codec.
  - **Accept:** CLI tests via `exec.Command` against temp data dir: init,
    import/export round-trip byte-identical (JSON/CSV/BSON), mongo BSON fixture
    import fidelity, stats/doctor exit codes, REPL command script.
  - **Evidence:** CLI subcommands, REPL/MQL execution, JSON/CSV/BSON import/export with Mongo fixture fidelity, stats/doctor/explain/index/bench wired; exec.Command tests cover round-trips, exit codes and scripts.

---

## M3 — Index suite v1 · P0

- [x] **M3-01 · Order-preserving key encoding** · `index-key`
  - **Depends on:** M1-01, M2-15, M2-18
  - **Owns:** `internal/index/key.go`, `key_test.go`
  - **Do:** `EncodeTuple(values []core.Value, dirs []SortDir) (IndexKey, error)`
    (+ keep `EncodeKey(values)` asc), type tags in BSON order (0x01..0xFF),
    normalized numeric encoding (exact across int32/int64/double/decimal; document
    scheme), string UTF-8 with collation sort-key hook (simple binary v1),
    composite tuple separator with 0x00 escaping, descending direction byte
    inversion, `Decode`/prefix helpers for covering reads, `Compare`.
  - **Accept:** property test vs `core.CompareBSON` for random values incl.
    composites/directions; bound-prefix truncation tests; fuzz no panic.
  - **Evidence** Tuple bytes preserve BSON ordering across numeric types and per-field directions. Covering reads recover comparison-equivalent values and prefix bounds preserve complete fields. Covered by `TestIndexTupleOrderAndCoverage` and `FuzzDecodeIndexKey`.

- [x] **M3-02 · Persistent B+tree index** · `index-btree` 4KiB CRC pages, B+tree splits/delete/root collapse, bulk-load parity, invariant checker, random differential, corruption/reopen and race tested.
  - **Depends on:** M1-04, M1-05, M3-01
  - **Owns:** `internal/index/btree.go`, `page.go` (new), `btree_test.go`
  - **Do:** `BTreeIndex` over 4 KiB pages: header (root, height, key schema
    version), leaf/internal node layout, keys = `IndexKey`, values = `DocRef`
    lists (replace/split overflow), split/merge/rebalance, bulk-load sorted
    input, point/range/reverse/prefix scans via `ScanRange`, covering scan
    callback, page CRC32C, persisted root/height, `OpenBTreeIndex`,
    `Insert/Remove/LookupEq/LookupRange/Stats`, RWMutex internal sync (M3
    decision), page read/write through injected small cache interface (use
    `storage.PageCache` or own callback). On-disk crash safety: page updates
    via atomic page writes + WAL `RecIndexOp` replay or rebuild hook; torn page
    detected as `KindCorrupt`.
  - **Accept:** invariant checker (sorted order, balanced, no dangling child)
    over 10k random insert/delete; differential scan order vs sorted slice;
    reverse/prefix; reopen; corruption detection; bulk-load matches inserts.

- [x] **M3-03 · Hash index** · `index-hash` Paged hash chains, forced collisions, growth/rehash, unique conflict, exact removal/reopen, corruption and random differential tested under `-race`.
  - **Depends on:** M3-01
  - **Owns:** `internal/index/hash.go`, `hash_test.go`
  - **Do:** Persisted fixed-page open-addressing/chained hash table; stable
    64-bit hash (FNV-1a or xxhash64 implemented locally, pinned), store full key
    for collision resolution, growth/incremental rehash, unique enforcement,
    `LookupEq` (range returns `KindUnsupported`), `Spec`, `Stats`, RWMutex.
  - **Accept:** forced collisions; grow/rehash; remove/reopen; unique conflict;
    differential vs map over random ops; race.

- [x] **M3-04 · Multikey, wildcard, functional key extraction** · `index-extra` — tests: self
  - **Depends on:** M3-02, M2-03
  - **Owns:** `internal/index/multikey.go`, `wildcard.go` (new), `functional.go` (new), `extra_test.go`
  - **Do:** `MultiKeyIndex` backed by B+tree: `ExtractKeys(spec, doc)` handling
    scalars, arrays (fan-out + per-doc dedup), nested arrays/objects via
    `GetPathAll`; `$elemMatch`/`$in` bounds classification helper; wildcard
    `$**` index with depth/entry limits + wildcard projection filtering;
    functional index extraction via injected `ExpressionEvaluator` interface
    (function name + args -> value; simple evaluator in tests; wired to query
    engine in M4/M6 follow-up) with `IndexSpec` validation rejecting unsupported
    without evaluator. Persistent storage uses BTreeIndex.
  - **Accept:** array dedup, nested fan-out, `$in`/`$elemMatch` bounds;
    wildcard index entries and limits; functional index with fake evaluator;
    differential vs brute-force key extraction.

- [x] **M3-05 · Index manager & maintenance hooks** · `index-manager`
  - **Depends on:** M3-02, M3-03, M3-04, M2-10, M3-09, M2-18
  - **Owns:** `internal/index/index.go`, `manager.go` (new), `spec.go`, `manager_test.go`, `spec_test.go`
  - **Do:** `Manager` per collection: index catalog from manifest, open/create
    index files, `CreateIndex`/`DropIndex`/`ListIndexes`/`GetIndex`, validate
    specs (`IndexSpec.Validate`: name uniqueness, directions, TTL/partial/
    sparse/hidden/collation/text/vector/geo params, wildcard projection), implement
    `doc.IndexHook` (`OnInsert/OnUpdate/OnDelete`) computing dirty-path keys and
    updating all indexes; unique enforcement across current state with correct
    delete-old/insert-new ordering and error `KindDuplicateKey`; partial filter
    evaluation; sparse skipping; hidden; TTL index mapping; index stats counters
    and usage; batched per-statement delta overlay (bounded) + background merge
    for write batching; startup rebuild/verify helper; wire `RecIndexOp` WAL
    replay hook via commit hook interface.
  - **Accept:** hook integration on insert/update/delete; unique conflict
    pre-commit and no partial writes; partial/sparse/hidden; spec validation
    table; drop/create persistence across reopen; race with concurrent reads.
  - **Evidence:** Manager persists specs, preflights unique keys, applies sparse/partial/hidden/TTL rules, merges pending ordered keys in the background, and commits `RecIndexOp` deltas through the embedded WAL hook. Tests cover preflight, replay, reopen, and concurrent lookups.

- [x] **M3-06 · Online resumable index builds** · `index-manager`
  - **Depends on:** M3-05
  - **Owns:** `internal/index/build.go`, `build_test.go`
  - **Do:** Implement `IndexBuilder` per comment: capture snapshot ts T, chunked
    sorted bulk-load bounded memory, concurrent write capture since T (injected
    change source interface / WAL tail reader), catch-up verify, atomic
    registration in manifest + collection epoch bump, progress/step API,
    cancel, restart recovery (resume or discard, never half-registered),
    commit-quorum hook (no-op single node).
  - **Accept:** write workload during build ends with index == full-scan
    reference; crash/restart mid-build never exposes incomplete index; cancel
    cleans up; progress callbacks.
  - **Evidence:** IndexBuilder snapshot scan + change catch-up under quiesce, resumable checkpoints, cancel cleanup, atomic SingleNodeCoordinator registration and quorum hook; tests cover concurrent writers == full scan, restart resume/discard, sparse/partial/multikey.

- [x] **M3-07 · TTL sweeper & spec validation** · `index-manager`
  - **Depends on:** M3-05
  - **Owns:** `internal/index/ttl.go`, `ttl_test.go`, `spec_validate_test.go`
  - **Do:** `TTLSweeper` periodic (configurable interval) range scan on TTL
    index expiry ≤ nowMS, batched deletes via normal doc delete path (so
    oplog/hooks fire), owner/leader predicate hook for replica sets, metrics
    (expired count, sweep duration), validation compound-TTL rejection/date
    field type. Spec validation edges covered here if not in M3-05.
  - **Accept:** expired docs deleted in batches; non-expired kept; hook/oplog
    called; invalid TTL specs rejected; interval/stop lifecycle.

- [x] **M3-08 · Index acceptance: differential & integrity tests** · `index-acceptance`
  - **Depends on:** M3-05, M3-06, M3-07, M3-09, M3-10
  - **Owns:** `internal/index/integrity_test.go`, `differential_test.go`
  - **Do:** Randomized docs/filters differential (indexed lookup results ==
    full-scan filter results for single/compound/multikey/partial indexes incl.
    updates/deletes/relocations); index rebuild after simulated torn page /
    manifest crash; unique constraint stress under concurrent writers; index
    build time/write-overhead benchmark hooks.
  - **Accept:** randomized suite passes under `-race` with fixed seeds; crash
    tests.
  - **Evidence:** `internal/index/differential_test.go` + `integrity_test.go`: seeded randomized docs/filters differential vs full-scan oracle over single/compound/multikey/partial/hash indexes with updates/deletes/relocations and rebuild; torn-page/bit-corrupt/missing-file/stale-manifest index rebuild; concurrent unique constraint stress; benchmark hooks. Tests TestIndexDifferentialRandomizedDocsFiltersUpdatesDeletesRelocations, TestIndexUniqueConstraintStressConcurrentWriters, TestIndexRebuildAfterTornPageAndManifestCrash, TestUniqueReservationConcurrentSafety pass `-race`.

---

## M4 — Query engine v1: planner, stats, executor · P0

- [x] **M4-01 · Logical IR & expression AST** · `query-ir` Typed expression AST and LogicalPlan fields with constructors, Walk, DeepCopy, ExplainString, ValidateExpr/ValidatePlan and cycle checks tested.
  - **Depends on:** M1-01, M2-03
  - **Owns:** `internal/query/ir.go`, `expr.go` (new), `ir_test.go`
  - **Do:** Replace string placeholders with typed IR: `LogicalPlan` node
    structs for each `PlanKind` (read-only compile-time structs; keep fields
    usable), typed expression AST (`Literal`, `FieldPath`, `BinaryOp`, `UnaryOp`,
    `Call`, `AggRef`, `Cond/Switch/IfNull`, `Let`, `ArrayExpr`, `ObjectExpr`,
    `Map/Filter/Reduce` placeholders), `Walk`, `DeepCopy`, `ExplainString`,
    validate helpers. Keep `LogicalPlan` type name/fields that frontends and
    executor target (add fields as needed; this task owns the final shape).
  - **Accept:** construction/walk/deepcopy unit tests; no import cycles;
    `go vet` clean.

- [x] **M4-02 · MQL find & aggregate lowering** · `query-frontend` — tests: TestParseFindMatrix, TestParseAggregateAllStages, TestParseAggregateExpressions, TestRenderLogicalPlanSnapshot, TestParseAggregateErrors, FuzzParseMQL
  - **Depends on:** M4-01, M2-04, M2-05, M2-06, M2-18
  - **Owns:** `internal/query/frontendmql.go`, `frontendmql_test.go`
  - **Do:** `ParseFind(commandJSON)` and `ParseAggregate(commandJSON)` (ordered
    JSON decode with size/depth limits, strict arg validation/errors):
    find(collection, filter, projection, sort, skip, limit, batchSize,
    singleBatch, maxTimeMS, allowDiskUse, hint, collation, comment);
    aggregate pipeline lowering for `$match,$project,$addFields,$set,$unset,
    $group,$sort,$limit,$skip,$unwind,$lookup (local/foreign + pipeline),
    $count,$facet,$unionWith,$out,$merge,$replaceRoot,$replaceWith,
    $sortByCount,$sample,$bucket,$bucketAuto`; full expression language
    lowering (operators/accumulators per COMPATIBILITY §3/aggregate comment);
    `$search/$vectorSearch/$changeStream` parse to typed nodes (execution M6/M8);
    `$where` rejected unsupported. Reuse `doc.ParseFilter`/`ParseUpdate`.
  - **Accept:** parse matrix + error cases (bad operators/types/depth);
    explain-text snapshot of lowered plans; find+aggregate fixtures; fuzz parse.
  - **Evidence:** Ordered codec.FromJSON command/pipeline decode with size/depth/filter/stage/facet limits; find options and all listed aggregation stages lower to LogicalPlan chain with canonical JSON predicates/specs/expressions (including $search, $vectorSearch, $changeStream, $where rejection and per-stage validation); RenderLogicalPlan deterministic explain snapshots; tests TestParseFindMatrix, TestParseAggregateAllStages, TestParseAggregateExpressions, TestRenderLogicalPlanSnapshot, TestParseAggregateErrors, FuzzParseMQL.

- [x] **M4-03 · Statistics & ANALYZE** · `query-stats`
  - **Depends on:** M2-08, M2-03
  - **Owns:** `internal/query/stats.go`, `stats_test.go`
  - **Do:** `StatsStore.Analyze(collection, sampleSize)` bounded-memory sampling
    (reservoir/streaming), exact for small; doc count, avg size, size
    histogram; per-field NDV/null/missing/MCV/equi-depth histogram/min/max;
    deterministic sampling seed; persist `stats.json` per collection with epoch
    + atomic write; `StatsCatalog` impl; lazy refresh trigger after write delta
    threshold; `Selectivity(field, predicate)`, `EstimateGroupCard`.
  - **Accept:** exact small-collection stats; deterministic sampled stats;
    persisted/reload; invalidation on writes/DDL; selectivity sanity on known
    distributions.

- [x] **M4-04 · Optimizer, cost model, index selection** · `query-planner`
  - **Depends on:** M4-01, M4-03, M3-05, M2-04
  - **Owns:** `internal/query/optimizer.go`, `cost.go` (new), `optimizer_test.go`, `internal/index/planner.go`
  - **Do:** Rule passes: predicate pushdown (into index bounds/join build/
    lookup), projection pruning, limit/top-K pushdown, constant folding, safe
    pipeline reorder (`$match` before `$group`/`$sort`, etc.), index selection
    per predicate (prefix match, equality/range bounds, sort satisfaction,
    covering), join strategy (index nested-loop vs hash), greedy/exhaustive
    join order ≤8 relations, index intersection/union, runtime filter
    placeholders, adaptive re-plan hook. Cost model using stats + index
    heights/entries + calibrated op constants. Hints/pinned plan hash; optimizer
    trace records; `index/planner.go` replaced to delegate or removed (keep
    helper consistent with query types via small public spec summary, no import
    cycle).
  - **Accept:** selectivity/plan-choice tests on crafted stats; predicate
    pushdown correctness (results unchanged); trace contains alternatives;
    covering/sort index selection; unit cost monotonicity.
  - **Evidence:** Optimizer passes (pushdown, projection pruning, TopK, const folding, index intersection/union/hints, join strategy/reorder/runtime filter/adaptive), cost model, trace alternatives, planner summaries; tests cover crafted stats choices, semantics, monotonicity.

- [x] **M4-05 · Executor core operators** · `query-exec`
  - **Depends on:** M4-01, M2-10, M1-20, M3-09, M4-10
  - **Owns:** `internal/query/executor.go`, `operators.go` (new), `query.go`, `executor_test.go`
  - **Do:** Batch type (columnar fixed-width/bytes/null bitmap) + `Operator`
    pull interface; operators: Scan (snapshot pinned DocStore ScanDocs), IndexScan
    (BTree/multikey/hash range -> DocID -> fetch), Filter (compiled predicate
    fast path on raw bytes + decoded), Project, Sort/TopK (spill to temp file
    over memory budget), Limit/Skip, Distinct, Materialize, Union, plus
    `Executor.Execute(ctx, plan, snapshot)`; per-query memory budget +
    accounting via `SpillManager` (M4-10); backpressure (bounded batches);
    cancellation/deadlines checked
    at boundaries; parallel morsel workers option (bounded by budget/
    GOMAXPROCS); explain counters hookup. Query service facade `query.Execute`.
  - **Accept:** operator unit tests vs brute-force slices; streaming 1M rows
    constant memory; spill sort correctness; cancel returns `KindTimeout`;
    budget exceeded spills or `KindOverloaded`.
  - **Evidence:** Core pull operators, bounded morsels, spill sorting, and policy-aware scans tested.

- [x] **M4-06 · Aggregation operators & expression evaluation** · `query-agg`
  - **Depends on:** M4-01, M4-05, M4-10
  - **Owns:** `internal/query/aggregate.go`, `expr_eval.go` (new), `aggregate_test.go`
  - **Do:** Expression evaluator for full MQL expression language (arithmetic,
    comparison, boolean, conditional, string, array, date, set, type conversion,
    `$let`, `$map/$filter/$reduce`, `$function` hook for M11 WASM); aggregation
    stages: `$group` (hash aggregate, spill over budget), accumulators `$sum/
    $avg/$min/$max/$first/$last/$push/$addToSet/$stdDevPop/$percentile/$median`,
    `$unwind` (includeArrayIndex), `$lookup` (local/foreign + pipeline),
    `$facet`, `$count`, `$sortByCount`, `$sample`, `$bucket/$bucketAuto`,
    `$unionWith`, `$replaceRoot/$replaceWith`, `$out/$merge` via injected doc
    writer hook, `$project/$addFields/$set/$unset`, `$limit/$sort/$skip/$match`
    (share operator), pipeline update support hook for doc layer. Window
    functions (`$setWindowFields`) P1 optional.
  - **Accept:** differential vs reference slice-based evaluator over randomized
    pipelines (100+ fixtures); spill group; `$lookup` correctness; `$out/$merge`
    transactional via hook; edge cases (null/missing, empty arrays).
  - **Evidence:** Expression evaluator + pipeline engine with $group accumulators/spill, $lookup, $facet, $bucket(Auto), $unionWith, $out/$merge hooks, pipeline update; 130 randomized fixtures differential + operator tests.

- [x] **M4-07 · Explain, caches, query facade** · `query-explain`
  - **Depends on:** M4-04, M4-05, M4-06
  - **Owns:** `internal/query/explain.go`, `cache.go`, `explain_test.go`, `cache_test.go`
  - **Do:** Explain tree with estimated/actual rows, cost, index bounds, stats,
    optimizer trace (text + JSON renderers); plan cache keyed by normalized
    command shape + collection epoch + stats version + session settings
    (collation/timezone), bounded LRU, invalidation on DDL/ANALYZE; result cache
    for heavy shapes (aggregations/joins/search) with dependency epochs, byte
    budget, 2048-row cap, deep-copy on hit; plan pin/hint support; cache stats.
  - **Accept:** explain text/JSON golden; cache hit/invalidate on epoch bump/
    budget eviction/result cap; concurrent access race; plan shape stable cache
    key.

- [x] **M4-08 · SQL-for-documents frontend (P2)** · `query-sql` — tests: TestSQLParseAndLowerDocExamples, TestSQLParseAndLowerExpressionsAndFunctions, TestSQLParseErrorsAndUnsupportedFeatures, TestSQLTypedIRLoweringAndValidation, TestSQLDifferentialExecutionOnSmallDataset, TestSQLDifferentialMatchesReferenceEvaluator
  - **Depends on:** M4-02
  - **Owns:** `internal/query/frontendsql.go`, `sql_parser.go` (new), `frontendsql_test.go`
  - **Do:** Hand-rolled recursive-descent parser per `docs/SQL_FRONTEND.md`:
    SELECT/FROM/WHERE/GROUP BY/HAVING/ORDER BY/LIMIT/OFFSET/JOIN on collections,
    JSON path operators `->`, `->>`, casts, functions in doc; lower to
    `LogicalPlan`; clear syntax errors. pgwire/MySQL wire stays M12 P3.
  - **Accept:** doc examples parse+lower; error cases; differential execution
    on small dataset.
  - **Evidence:** Recursive-descent SQL parser + expression AST/renderer in `sql_parser.go` (tokenizer with line/column errors, SELECT/FROM/WHERE/GROUP BY/HAVING/ORDER BY/LIMIT/OFFSET/JOIN, DISTINCT/UNION/CTE/subquery/unnest, ->/->>/::/CAST, CASE/functions/aggregates/FILTER/OVER, DML examples; KindUnsupported features) and LogicalPlan lowering in `frontendsql.go` (legacy string fields + typed PredicateExpr/Projection/SortKeys/GroupExpr/AggregateSpecs/Join/Command validated by ValidatePlan); in-test evaluator differential results vs hand-computed reference; tests above; `./scripts/check.sh` green.

- [x] **M4-09 · Query differential acceptance** · `query-acceptance`
  - **Depends on:** M4-02..M4-07
  - **Owns:** `internal/query/differential_test.go`
  - **Do:** 10k+ randomized docs + find/aggregate queries vs brute-force
    evaluator; index choice on selectivity fixtures; memory bounded over budget
    with spill; benchmark hooks wired to `bench/doc` (edge-bench task M6-09
    extension).
  - **Accept:** seeded randomized suite passes `-race`; explain shows expected
    access path on selectivity cases.
  - **Evidence:** `internal/query/differential_test.go`: 10k seeded randomized docs with find (filter/projection/sort/skip/limit/regex/$expr) and aggregate pipelines differential vs brute-force evaluator; skewed selectivity fixture IndexScan vs Scan explain; over-budget sort spill and allowDiskUse:false KindOverloaded; bench hooks. Tests TestQueryDifferential10kRandomizedFindAndAggregate, TestQueryDifferentialIndexChoiceSelectivityAndExplain, TestQueryDifferentialMemoryBudgetSpillAndLimit pass `-race`.

---

## M5 — Mongo wire protocol + auth + cursors + server · P0

First real client-visible milestone. Acceptance: `mongosh` connect + CRUD;
driver smoke matrix (Go/Node/Python) from COMPATIBILITY §7; protocol fuzz;
1M-row cursor constant RSS; secure defaults test.

- [x] **M5-01 · Build deps (wire compression + conformance client)** · `build`
  - **Depends on:** —
  - **Owns:** `go.mod`, `go.sum`
  - **Do:** Add `github.com/klauspost/compress` (zstd), `github.com/golang/snappy`
    (snappy), and for conformance `go.mongodb.org/mongo-driver/v2` (only if
    `go get`/network succeeds; if offline, document fallback to raw-socket
    handshake script and mark conformance Go driver P2). Pin versions; verify
    `CGO_ENABLED=0 go build ./...` and `go mod tidy`.
  - **Accept:** `go build ./...` + `go vet ./...` clean; versions recorded here.
  - **Evidence:** pinned github.com/klauspost/compress v1.21.0,
    github.com/golang/snappy v1.0.0, go.mongodb.org/mongo-driver/v2 v2.11.0;
    CGO_ENABLED=0 go build ./... and go vet ./... clean (deps not imported until M5-03).

- [x] **M5-02 · Wire framing codec** · `protocol-wire`
  - **Depends on:** M2-01, M2-18
  - **Owns:** `internal/protocol/wire.go` (new), `wire_test.go`, `wire_fuzz_test.go`
  - **Do:** Header (messageLength, requestID, responseTo, opCode), OP_MSG
    (2013) kind-0 body + kind-1 document sequences, flags (checksumPresent,
    moreToCome, exhaustAllowed; reject unsupported flags clearly), OP_QUERY
    (2004)/OP_REPLY (1) legacy, OP_COMPRESSED (2012) wrapper (claims flag, id,
    uncompressedSize, body), `PeekOpcode`, encode/decode with max message size
    (48 MB) and max BSON size checks before alloc, checksum validation when
    flag set. Define frozen `wireDoc`/message structs used by dispatch.
  - **Accept:** round-trip all message forms; every truncation boundary error;
    fuzz decoder no panic/bounded alloc; oversized length rejected before
    allocation; checksum mismatch error.
  - **Evidence** `TestWireMessageRoundTripAndTruncation`, `TestWireLimitsBeforeReadingBody`, and `FuzzDecodeWire` cover all message forms, checksum verification, unsupported required flags, and length limits.

- [x] **M5-03 · Wire compression** · `protocol-compression` zstd/snappy/zlib/noop round trips, bounded streaming decompression, bomb rejection, malformed/trailing input, negotiation and fuzz tested.
  - **Depends on:** M5-01, M5-02
  - **Owns:** `internal/protocol/compression.go`, `compression_test.go`
  - **Do:** Implement zstd/snappy/zlib/noop IDs (0..3), `Compress`,
    bounded `Decompress(algo, b, maxOut)` rejecting output over maxOut before
    allocation/streaming, negotiation helpers (`compression` hello array ->
    supported list intersect), malformed input errors.
  - **Accept:** round-trip each algo; decompression bomb rejected; empty/edge
    inputs; fuzz.

- [x] **M5-04 · SCRAM-SHA-256 + x.509/PLAIN auth** · `protocol-auth`
  - **Depends on:** M1-02, M5-11
  - **Owns:** `internal/protocol/auth.go`, `auth_test.go`
  - **Do:** `ScramServer` state machine per RFC 5802/7677 using
    `crypto/sha256`, `crypto/hmac`, stdlib `crypto/pbkdf2`; server nonce
    generation via crypto/rand; username SASLprep/escaping; steps
    Start(mechanism, payload)/ContinueSASL; channel binding unsupported
    `-PLUS`; x.509 cert→principal mapping hook; PLAIN only over TLS/loopback;
    `saslSupportedMechs` helper; constant-time proof verify; errors mapped to
    auth failure. Uses `security` user store interface (`GetSCRAM(username)`)
    — define interface in protocol to avoid cycle.
  - **Accept:** RFC 7677 test vector; full client/server round-trip; bad
    password/proof/nonce/iteration errors; no secrets in errors/logs; fuzz.
  - **Evidence:** ScramServer state machine (stdlib PBKDF2/HMAC/SHA-256, SASLprep, username escaping, constant-time proof verify, -PLUS rejected), SCRAMLookup seam, PLAIN TLS/loopback gate, X.509 mapper hook, saslSupportedMechs helper; tests TestSCRAMRFC7677TestVectorAndRoundTrip, TestSCRAMBadPasswordProofNonceIterationErrors, TestSCRAMUsernameEscapingAndSASLprep, TestPlainAuthTLSOrLoopbackAndX509, TestMechanismParsingAndSASLSupportedMechs, FuzzScramPayloads.

- [x] **M5-05 · Cursor registry** · `protocol-cursor`
  - **Depends on:** M1-02
  - **Owns:** `internal/protocol/cursor.go`, `cursor_test.go`
  - **Do:** CursorID random uint64; `CursorRegistry` per connection/session with
    `Open(source iterator)`, `GetMore(id, batchSize)` bounded batches (prefetch
    ≤1 batch), idle timeout sweeper, max open cursors (`KindOverloaded`),
    `Kill`, `KillAll`, tailable/awaitData interface hook for change streams
    (M8), metrics. Cursor owns source `Next`/`Close`.
  - **Accept:** batch sizes, exhaustion, kill, timeout, max cap, concurrent
    access race, cancel closes source.
  - **Evidence:** CursorRegistry with CursorSource ownership, random IDs, bounded batches, idle timeout/sweeper, max-open overload, Kill/KillAll, tailable/awaitData hooks, metrics, SliceSource; tests TestCursorRegistryBatchSizesAndExhaustion, TestCursorRegistryKillAllAndMaxCap, TestCursorRegistryIdleTimeoutAndSweeper, TestCursorRegistryCancelClosesSource, TestCursorRegistryTailableHook, TestCursorRegistryConcurrentRace.

- [x] **M5-06 · Mongo error mapping** · `protocol-errors`
  - **Depends on:** M1-02
  - **Owns:** `internal/protocol/errorcodes.go`, `errorcodes_test.go`
  - **Do:** Complete `MapError(err)` catalog: 11000 DuplicateKey, 121
    DocumentValidationFailure, 13 Unauthorized, 26 NamespaceNotFound, 48
    NamespaceExists, 112 WriteConflict, 50 MaxTimeMSExpired, 6/89/91 network/
    shutdown, 2/9/14/22/251/117/118/211/259/244 etc., labels
    TransientTransactionError/UnknownTransactionCommitResult/RetryableWriteError;
    typed `ErrorReply` builder `{ok:0, errmsg, code, codeName, errorLabels}`;
    SQLSTATE helper stub for M12.
  - **Accept:** table per kind/detail; unknown error fallback; reply document
    shape/tests.
  - **Evidence:** Complete MapError catalog (codes 2/6/9/13/14/22/26/48/50/59/89/91/112/117/118/121/211/244/251/259/11000 etc.), labels, ErrorReply builder/Document, SQLState stub; tests TestMapErrorCatalogTable, TestErrorReplyShapeAndLabels, TestSQLStateStub.

- [x] **M5-07 · Command dispatch (handlers over Engine seam)** · `protocol-dispatch`
  - **Depends on:** M5-02, M5-06, M2-10, M4-07
  - **Owns:** `internal/protocol/dispatch.go` (new), `handlers_crud.go` (new), `handlers_admin.go` (new), `dispatch_test.go`
  - **Do:** Freeze `Engine` seam (§0). Command table + handlers per
    COMPATIBILITY §2: hello/isMaster/buildInfo/getParameter/saslStart/
    saslContinue/saslSupportedMechs, find/insert/update/delete/findAndModify/
    getMore/killCursors/count/distinct/aggregate/createIndexes/dropIndexes/
    listIndexes/listCollections/listDatabases/drop/create/collMod/
    renameCollection/bulkWrite/ping/serverStatus subset/endSessions/
    refreshSessions, transaction commands parsed forward to engine.
    Strict arg validation (types/required/unknown fields where Mongo errors),
    writeConcern/readConcern parsing into request structs, session lsid +
    txnNumber parsing, `hello` capabilities (maxBsonObjectSize, maxMessageSize,
    maxWriteBatchSize, logicalSessionTimeoutMinutes, wire versions 0/25,
    saslSupportedMechs, topology fields hook). Unknown command → error 59 with
    clear message. Handlers marshal via codec BSON.
  - **Accept:** table tests each command against fake `Engine` asserting
    parsed request + response BSON; unknown command 59; malformed arg errors;
    hello fields; getMore cursor routing.
  - **Evidence:** `internal/protocol/dispatch.go`, `handlers_crud.go`, `handlers_admin.go`: frozen Engine seam command table/parsers for CRUD/admin/handshake/SASL/session/transaction commands, strict BSON arg validation, write/read concern + lsid/txnNumber envelope parsing, retryable-write dedup, hello capabilities/topology hook, getMore/killCursors routing, error 59 mapping. Tests TestDispatchHelloBuildInfoParametersAndPing, TestDispatchCRUDAndAdminForwardingTable, TestDispatchUnknownAndMalformedCommandErrors, TestDispatchGetMoreKillCursorsRouting, TestDispatchSessionsAndRetryableWrites, TestDispatchSaslStartContinueAndUnknownSequence pass `-race`.

- [x] **M5-08 · Sessions & retryable writes** · `protocol-session` — check.sh green
  - **Depends on:** M5-02, M1-20
  - **Owns:** `internal/protocol/session.go` (new), `session_test.go`
  - **Do:** Parse/validate logical session id (UUID subtype 4), session cache
    keyed lsid with timeout (logicalSessionTimeoutMinutes), txnNumber
    monotonicity, durable retryable-write dedup store `(lsid, txnNumber) ->
    cached reply/result` (storage-backed via interface; 30 min retention),
    retry detection, `endSessions`/`refreshSessions`, expired session error
    code 259, `NoSuchTransaction` 251 helpers. Wire retry into dispatch write
    handlers.
  - **Accept:** retry same lsid+txnNumber returns cached result without
    reapply; different txnNumber executes; expiry; malformed lsid error;
    concurrent sessions race; restart persistence via fake store.

- [x] **M5-09 · Transport listeners** · `protocol-transport`
  - **Depends on:** M1-02
  - **Owns:** `internal/protocol/transport.go`, `transport_test.go`
  - **Do:** `ListenerConfig` + `Listen`/`AcceptLoop`: TCP + Unix socket,
    SO_REUSEPORT per worker using `net.ListenConfig` + `syscall.SetsockoptInt`
    (platform build-tagged fallback where unsupported), TLS hook (`*tls.Config`
    applied later by security-tls), per-connection pooled buffers, connection
    cap, idle timeout, graceful shutdown (stop accept, close listeners), in-memory
    `Stream`/`net.Pipe` test transport, real used bytes accessors for tests.
  - **Accept:** TCP + Unix accept/echo; connection cap; SO_REUSEPORT two
    listeners on Linux/macOS (skip if unsupported); graceful shutdown waits
    handlers; race.
  - **Evidence:** Listener TCP/Unix, SO_REUSEPORT workers with build-tagged fallback, TLS hook, connection cap, idle timeout, pooled buffers, graceful Shutdown, UsedBytes/stream metrics, net.Pipe helpers; tests TestTransportTCPAcceptEchoAndUsedBytes, TestTransportUnixSocket, TestTransportConnectionCap, TestTransportGracefulShutdownWaitsHandlers, TestTransportSOReusePortTwoListeners, TestTransportTLSHook, TestTransportPipePairAndConcurrentRace.

- [x] **M5-10 · Mongo connection loop** · `protocol-wire`
  - **Depends on:** M5-02, M5-04, M5-07, M5-09
  - **Owns:** `internal/protocol/mongo.go`, `mongo_test.go`
  - **Do:** `ServeConnection`: handshake phase (only hello/isMaster/buildInfo/
    getParameter/sasl*/ping allowed pre-auth when auth enabled; legacy OP_QUERY
    handshake support), SCRAM state machine, compression negotiation,
    authenticated dispatch via `Engine`, batched reply writes (`bufio.Writer`/
    `net.Buffers`), OP_COMPRESSED replies, backpressure pause when output high,
    per-connection session state + cursor registry, graceful close kills
    cursors, panic recovery per connection, error mapping to wire replies,
    malformed frame closes with protocol error. `Engine` fake in tests.
  - **Accept:** in-memory stream e2e: hello, compact/legacy handshake, auth
    success/failure, CRUD via fake engine, compression on/off, malformed input
    no panic, concurrent connections race.
  - **Evidence:** Mongo connection loop implemented in internal/protocol/mongo.go (handshake, legacy OP_QUERY handshake, SCRAM auth gating, compression negotiation/OP_COMPRESSED replies, buffered writes, per-connection sessions/cursors with graceful cursor cleanup, panic recovery, CRUD/transport dispatch via Engine/Dispatcher, transaction interception). Tests: TestMongoConnectionHandshakeLegacyAndCRUD, TestMongoConnectionSCRAMAuthAndGate, TestMongoConnectionCompressionNegotiation, TestMongoConnectionMalformedPanicAndConcurrency, TestMongoConnectionCloseKillsCursors; `go test ./internal/protocol`.

- [x] **M5-11 · Minimal credential store & user commands data layer** · `security-auth`
  - **Depends on:** M1-02
  - **Owns:** `internal/security/auth.go`, `auth_test.go`
  - **Do:** Implement minimal user store persisted atomically in
    `<data_dir>/users.json` (or system collection hook; choose file + WAL
    record via interface): user{username, source, SCRAM-SHA-256 salt/iterations
    (default 15000)/storedKey/serverKey, roles}, lookup for auth; `CreateUser`
    (validation, duplicate error), `UpdateUser`, `DropUser`, `UsersInfo`,
    `CRED` derivation helpers (`DeriveSCRAM(password, salt, iter)` shared with
    protocol tests), API keys placeholder fields. Passwords never logged; file
    0600. M12-05 extends roles/API keys/Argon2.
  - **Accept:** create/lookup/drop; wrong password proof fails; duplicate
    user error; persistence across reopen; SCRAM stored-key vector check;
    file permissions.
  - **Evidence:** Atomic 0600 users.json credential store with SCRAM-SHA-256 derivation (DeriveSCRAM/CheckPassword/GetSCRAM), Create/Update/Drop/UsersInfo/Lookup, redacted info, AuthService, API-key placeholder; tests TestDeriveSCRAMKnownVector, TestUserStoreCRUDPersistenceAndPermissions, TestUserStoreAuthServiceAndCorruption.

- [x] **M5-12 · Server runtime (actor-per-shard + connection dispatch)** · `server-runtime`
  - **Depends on:** M5-09, M1-21, M2-10, M5-10
  - **Owns:** `internal/server/runtime.go`, `runtime_test.go`
  - **Do:** Runtime worker/shard actors: one driver goroutine per shard owns
    shard state/writes; routing table `collection (+shard key) -> shard`
    (single shard 0 in M5); request envelope with `context.Context` cancel/
    deadline + reply channel; connection goroutines (from protocol transport)
    dispatch through actors; metrics (connections, requests, queue depth);
    panic isolation per actor; graceful drain/shutdown; shutdown waits in-flight
    with timeout. Implements `protocol.Engine` seam delegating to doc/query
    service (fake in unit tests).
  - **Accept:** concurrent requests routed/cancelled; actor panic doesn't kill
    process; graceful drain; race test.

- [x] **M5-13 · Server bootstrap, config, data-dir lock, GOMEMLIMIT, signals** · `server-bootstrap`
  - **Depends on:** M1-03, M1-20, M1-21, M2-08, M5-09, M5-12, M5-11, M5-15
  - **Owns:** `internal/server/bootstrap.go`, `flags.go` (new), `cmd/mkdocumentd/main.go`, `bootstrap_test.go`, `flags_test.go`
  - **Do:** Implement flags/env/config file parsing to `core.Config` (flags in
    OPERATIONS.md); exclusive data-dir `flock` via `syscall.Flock` (build-tagged
    non-unix fallback error); open DiskEngine (WAL recovery first), catalog,
    background workers (checkpoint, GC, vacuum, TTL, tiering lifecycle);
    mode dispatch standalone vs unimplemented modes return clear error until
    M8/M9; set `GOMEMLIMIT` ~85% cgroup limit (read cgroup v2/v1, fallback
    MemoryBudgetBytes+overhead); budgets propagated to caches; secure defaults:
    bind 127.0.0.1 default, non-loopback refuses without auth AND TLS unless
    explicit insecure flag (log warning); auth enable/disable flag for loopback
    (default: auth off on loopback? Pin: auth required when users exist or
    non-loopback; document); listeners start, log "waiting for connections";
    SIGHUP/SIGINT/SIGTERM graceful shutdown (stop accept, drain, checkpoint,
    release lock); `mkdocumentd --help`.
  - **Accept:** startup/shutdown integration test with temp dir + ephemeral
    port; second process lock conflict error; non-loopback without auth/TLS
    rejected; GOMEMLIMIT computation table; crash-restart recovers committed
    data; flags/env precedence; `--help` output.
  - **Evidence:** ParseArgs/Validate flags > env > JSON config > defaults with Usage/--help (`internal/server/flags.go`, `cmd/mkdocumentd/main.go`), non-blocking flock data-dir lock with build-tagged non-unix error, catalog + DiskEngine WAL-replay hook + node WAL reopen across catalog DDL, background workers (checkpoint, snapshot GC, vacuum, TTL, tiering), mode dispatch (standalone/replset; shard/router clear unsupported), cgroup v2/v1 + budget GOMEMLIMIT table, secure defaults via security bootstrap/TLS cert reload/audit warning, listeners with waiting-for-connections log, SIGHUP reload + SIGINT/SIGTERM graceful drain/checkpoint/unlock, mkdocumentd --help; tests TestBootstrapGOMEMLIMITComputationTable, TestBootstrapStartShutdownWireAndRestartRecovery, TestBootstrapDataDirLockConflict, TestBootstrapNonLoopbackSecureDefaultsAndUnimplementedModes, TestBootstrapTLSListenerAndReload, TestBootstrapWALRecoveryReplaysCommittedRecord, TestFlagsHelpOutput, TestFlagsEnvConfigPrecedence, TestFlagsSecurityDefaultsAndTLS, TestFlagsAdminTokenCookieAndAI, TestFlagsInvalidInputs.

- [x] **M5-14 · Protocol fuzz + conformance/driver smoke harness** · `conformance`
  - **Depends on:** M5-10, M5-13, M5-01
  - **Owns:** `conformance/**`, `internal/protocol/fuzz_test.go` (new file in protocol? place fuzz under conformance? fuzz belongs protocol; create `internal/protocol/fuzz_m5_test.go` — add to `protocol-wire` ownership after M5-10? Simpler: conformance owns `conformance/fuzz_test.go` importing protocol? Fuzz target in protocol package needs package tests; assign `internal/protocol/fuzz_m5_test.go` to conformance lane in the table too. Note both files added to conformance lane.)
  - **Do:** `FuzzWireDecoder` + `FuzzCommandDecoder` seed corpus; Go driver smoke test
    (connect, handshake, CRUD, indexes, aggregate, cursor, auth) gated by env
    `MKDOCUMENT_CONFORMANCE=1`; Node/Python/mongosh scripts (`npm i mongodb`,
    `pip install pymongo`) with instructions; script starts `mkdocumentd` on
    ephemeral port/temp dir and runs all; 1M-row cursor constant-RSS measurement
    helper; update COMPATIBILITY §7 status notes in `conformance/README.md`.
    Include modern-driver handshake checks: awaitable `hello`
    (`topologyVersion`/`maxAwaitTimeMS`), exhaust/`moreToCome` cursor replies,
    speculative SASL auth in `hello`, and `getParameter` keys requested by
    current drivers (audit G15).
  - **Accept:** fuzz seeds pass (no crash); Go smoke passes against live `mkdocumentd`
    when enabled; awaitable hello/exhaust/speculative-auth tests pass; scripts
    run locally; documented in conformance README.
  - **Evidence:** Go driver smoke, fuzz seeds, awaitable hello/exhaust/speculative
    SASL, 1M-row cursor constant-RSS test (1 MiB growth vs 128 MiB bound), and
    mongosh 2.14.4 / Node mongodb / PyMongo smoke scripts all pass. Fixed
    driver compatibility and hot-path bottlenecks found by the extras:
    `hello` accepts `client.env` and boolean `backpressure`; SpaceGuard uses
    statfs instead of spawning `df` per write; `find` streams cursors without
    materializing the full result set; batched inserts reuse per-page undo
    journaling.

---

## M6 — Full search suite: FTS, vector, geo, bitmap · P1/P2 (not on critical path)

Start after M8, or in parallel once M3 interfaces are stable.

- [x] **M6-01 · Inverted full-text (BM25)** · `index-fts`
  - **Depends on:** M3-05, M4-06
  - **Owns:** `internal/index/inverted.go`, `inverted_test.go`
  - **Do:** Unicode tokenizer/normalization, stopwords, stemming (English
    Porter implemented in-package or `x/text` via build dep), phrase/negation/
    prefix/fuzzy queries, postings delta-varint + skip lists + positions,
    per-field length norms, BM25 with weights, highlighting, incremental
    updates + tombstones + segment merges, language override; `$search` stage
    support hooks.
  - **Accept:** ranking sanity fixtures; phrase/prefix/negation tests;
    incremental update/merge equals rebuild; property/fuzz tokenizer.

- [x] **M6-02 · Vector index HNSW** · `index-vector`
  - **Depends on:** M3-05
  - **Owns:** `internal/index/vector.go`, `hnsw.go` (new), `vector_test.go`
  - **Do:** HNSW graph (M, efConstruction, efSearch), cosine/dot/L2,
    filtering hook during traversal, SQ8 int8 quantization, soft-delete
    tombstones + rebuild, persistence snapshot + WAL upserts, corruption
    rebuild, memory accounting formula, `Search(query, k, filter)`.
  - **Accept:** recall@10 ≥0.95 on synthetic clustered 100k×128 in-memory
    benchmark (skip if `-short`); filter correctness; delete/rebuild;
    persisted reopen; distance metric tests.
  - **Evidence:** HNSW vector index (L2/cosine/dot), SQ8 int8, tombstones/rebuild, snapshot+WAL persistence, corruption detection, memory estimate; recall/filter/metrics/100k benchmark.

- [x] **M6-03 · IVF-PQ + quantizers** · `index-vector`
  - **Depends on:** M6-02
  - **Owns:** `internal/index/ivfpq.go` (new), `quantize.go` (new), `ivfpq_test.go`
  - **Do:** k-means training on sample (nlist), product quantization
    subquantizers, search nprobe, scalar int8/binary quantization, persistence,
    rebuild, selection by corpus size/memory budget.
  - **Accept:** recall/QPS sanity on synthetic set; quantization round-trip
    error bounds; train/save/load; race.

- [x] **M6-04 · Geo index (2dsphere + 2d)** · `index-geo`
  - **Depends on:** M3-05
  - **Owns:** `internal/index/geo.go`, `geo_test.go`
  - **Do:** GeoJSON parse/validate (Point/LineString/Polygon/Multi*/
    GeometryCollection), S2-cell-style or geohash/quadtree cell covering (no
    external S2 dep required; implement hierarchical cell IDs), spherical
    distance haversine R=6378137, 2d sphere & 2d index, `$geoNear` (distance
    + maxDistance), `$geoWithin` (box/circle/polygon), `$geoIntersects`,
    antimeridian handling, polygon winding, exact candidate verification.
  - **Accept:** geometry validation errors; distance accuracy within tolerance
    fixtures; antimeridian/polygon winding; brute-force differential over
    random points.
  - **Evidence:** GeoJSON validation/parse, hierarchical cell IDs, haversine, 2d/2dsphere near/within/intersects, antimeridian/winding, brute-force differential tests.

- [x] **M6-05 · Bitmap, bloom, zone maps** · `index-aux` Sparse bitmap And/Or/AndNot, BitmapIndex ops vs model oracle, bloom sizing/false-positive rate/serialization, zone-map pruning/serialization tested.
  - **Depends on:** M3-01
  - **Owns:** `internal/index/bitmap.go`, `filters.go`, `aux_test.go`
  - **Do:** BitmapIndex per distinct value (paged bitset or roaring subset)
    with And/Or, LookupEq/LookupRange, cardinality, compaction; BloomFilter
    sizing from expected items/fp-rate with double hashing (FNV/xxhash),
    serialization; ZoneMap min/max encode/compare; tests for fp rate/cardinality
    /pruning; implement `Index` interface.
  - **Accept:** bitmap ops vs map oracle; bloom fp rate within bounds;
    zone map pruning; serialization round-trip.

- [x] **M6-06 · Search/geo predicates in filters** · `doc-filter`
  - **Depends on:** M2-04, M6-04, M6-01
  - **Owns:** `internal/doc/filters.go`, `filters_search.go` (new), `filters_search_test.go`
  - **Do:** Extend filter parser/evaluator for `$text`, `$near`, `$nearSphere`,
    `$geoWithin`, `$geoIntersects` with validation and non-indexed fallback
    evaluation (exact geometry); planner hooks to require geo/text index when
    applicable (predicate metadata exposed to query planner).
  - **Accept:** parse/eval tests; error when `$text`/geo invalid; fallback
    geometry correctness vs brute force.
  - **Evidence:** `internal/doc/filters_search.go` + filters.go/filters_parse.go: top-level $text (Unicode tokens/phrases/negation/case+diacritic flags, Error on invalid) and field-level $near/$nearSphere/$geoWithin/$geoIntersects with GeoJSON/legacy geometry validation and exact haversine/planar fallback, antimeridian handling, planner metadata Filter.Metadata/RequiresTextIndex/RequiresGeoIndex/GeoFields. Tests TestFilterTextParsingEvaluationAndMetadata, TestFilterTextValidationErrors, TestFilterGeoNearValidationAndEvaluation, TestFilterGeoWithinAndIntersectsGeometry, TestFilterGeoAntimeridianAndGeometryCollection pass `-race`.

- [x] **M6-07 · Search & hybrid execution in query engine** · `query-search`
  - **Depends on:** M4-02, M6-01, M6-02, M6-03, M6-04, M3-05
  - **Owns:** `internal/query/vectorsearch.go`, `search.go` (new), `vectorsearch_test.go`
  - **Do:** Parse/lower executed forms of `$search`, `$vectorSearch`
    (`queryVector`, `path`, `limit`, `numCandidates`, `filter`, index
    selection), hybrid RRF `k=60`/weights, metadata filter pre vs post chosen
    from stats selectivity, `$meta`/score projection, explain output.
  - **Accept:** end-to-end queries on fixture indexes; RRF fused ordering;
    filtered search exactness; explain contains index choice.
  - **Evidence:** `internal/query/vectorsearch.go` + `search.go`: $vectorSearch/$search typed parsing via Plan specs, vector index selection/filtered exactness with numCandidates ef override, BM25 SearchIndex (text/phrase/prefix/fuzzy/wildcard/regex/equals/range/exists/compound/queryString), RRF k=60 weighted fusion + hybrid execution, stats-based pre/post filter choice, $meta score projection, explain nodes with index choice. Tests TestVectorSearchParseLowerAndValidation, TestExecuteVectorSearchFilteredAndPlanned, TestSearchStageParseAndTextIndex, TestSearchIndexSelectionAndRRFHybridMeta pass `-race`.

- [x] **M6-08 · Graph traversal / `$graphLookup`** · `query-graph`
  - **Depends on:** M4-06
  - **Owns:** `internal/query/graph.go`, `graph_test.go`
  - **Do:** Implement `$graphLookup` (from, startWith, connectFromField,
    connectToField, as, maxDepth, depthField, restrictSearchWithMatch) using
    index-backed expansion, cycle detection/visited set, memory bounds, BFS/
    DFS option; `Traverse` API.
  - **Accept:** multi-hop fixtures, cycles, maxDepth/depthField, restriction
    filter; memory bound on large graph.

- [x] **M6-09 · Search/vector/geo benchmarks & acceptance** · `edge-bench`
  - **Depends on:** M6-01..M6-07
  - **Owns:** `bench/search/**`, `bench/doc/**`
  - **Do:** ANN recall@10 + QPS sweep (HNSW/IVF-PQ, int8/fp32), hybrid RRF,
    BM25, geo precision, doc-workload benchmarks per BENCHMARKS; results JSON
    and baseline in `bench/RESULTS.md`.
  - **Accept:** targets from BENCHMARKS measured/reported on reference
    container; scripts documented.

---

## M7 — Transactions, consistency, conditional writes · P0
  - **Evidence:** Search/vector/geo acceptance + benchmark harness in bench/search and bench/doc (HNSW fp32/int8 recall/QPS sweep at ef32/64/128, IVF-PQ auto-skip until M6-03, BM25 inverted index ranking/phrase/QPS, geo precision/recall/antimeridian/QPS, hybrid RRF ordering, doc nested update/filter-project-sort/BSON streaming/TTL sweep). Results JSON baselines in bench/results/search-baseline.json and doc-baseline.json; baseline report in bench/RESULTS.md; scripts bench/search/run.sh, bench/search/reference-container.sh, bench/doc/run.sh. Tests: TestSearchAcceptanceSuite, TestSearchRRFFusionPinned, TestBM25RankingPhrasePrefixAndWeights, TestGeoPrecisionNearWithinAndAntimeridian, TestHybridExecutionMatchesManualRRF, TestDocWorkloadsAcceptance; `go test ./bench/search ./bench/doc`.

- [x] **M7-01 · Multi-doc transactions, concerns, causal tokens, SSI** · `txn-core`
  - **Depends on:** M1-21
  - **Owns:** `internal/txn/txn.go`, `concerns.go`, `isolation.go`, `txn_m7_test.go`
  - **Do:** Per-session transaction state and lifecycle; snapshot/read/write
    sets; conflict detection/commit/abort; savepoints; timeouts; read concerns
    local/majority/linearizable (leader lease/read index hook)/snapshot;
    write concerns `w:0/1/majority`, `j`, `wtimeout` mapping to
    `RequiredAcks`/durability (replica set hook from M8, error
    `UnknownTransactionCommitResult` helpers); causal consistency cluster-time
    tokens (`$clusterTime`, `operationTime`) with `afterClusterTime`/
    `atClusterTime` wait hooks; conditonal writes/CAS `_ver`, atomic
    findAndModify path; OCC bounded retries/deadlock victim labels; SSI option
    (design note in `docs` lane X-03 plus read-set validation implementation —
    document best-effort predicate coverage); isolation `ReadCommitted`
    refresher.
  - **Accept:** transfer invariants under concurrency; snapshot isolation;
    read/write concern behavior with fake replica hook; causal monotonicity
    tests; SSI write-skew test (read-set validation); savepoints/abort/retry.

- [x] **M7-02 · Two-phase commit (replicated decision)** · `txn-core`
  - **Depends on:** M7-01
  - **Owns:** `internal/txn/twophase.go`, `twophase_test.go`
  - **Do:** Implement `Coordinator.Commit` per file comment using
    `DecisionLog`: replicate prepare/participant list, send Prepare collect
    votes, replicate commit/abort decision, send decisions, recovery driver
    resolving undecided txns on leader change/startup, idempotent RPCs keyed
    txn id, participants keep prepared state/locks until decision (define
    `Participant` concrete impl hooks for storage/WAL), timeouts/retries.
  - **Accept:** crash at every step (prepare/vote/decision/commit) + coordinator
    leader change → all participants converge; idempotent duplicate RPCs;
    in-memory replicated DecisionLog fake; empty/large participant sets.
  - **Evidence:** Replicated prepare and decision interfaces, retry, and leader recovery tested with a replicated-log fixture.

- [x] **M7-03 · Protocol transaction commands & retry labels** · `protocol-dispatch`
  - **Depends on:** M5-07, M7-01, M7-02
  - **Owns:** `internal/protocol/handlers_txn.go` (new), `txn_commands_test.go`
  - **Do:** Wire startTransaction/commitTransaction/abortTransaction with
    lsid/txnNumber/session state, `autocommit:false`, first-command
    startTransaction recovery semantics, read/write concern parsing, error
    labels (TransientTransactionError, UnknownTransactionCommitResult),
    retryable commit/abort behavior; transactions spanning commands return
    `NoSuchTransaction` 251 on unknown session/txn.
  - **Accept:** fake engine command tests; labels on conflict/crash hooks;
    session lifecycle; retry commit idempotent.
  - **Evidence:** Transaction command lifecycle in internal/protocol/handlers_txn.go wired into mongo.go: lsid/txnNumber validation, startTransaction/autocommit:false continuation, commitTransaction/abortTransaction forwarding via Dispatcher, read/write concern parsing, idempotent cached commit/abort retries, NoSuchTransaction 251, timeout 244, TransientTransactionError/UnknownTransactionCommitResult labels, commit/abort crash hooks, disconnect abort. Tests: TestProtocolTransactionsLifecycleAndNoSuchTransaction, TestProtocolTransactionsErrorLabelsAndCrashRetry, TestProtocolTransactionsTimeoutMalformedAndRace; `go test ./internal/protocol`.

- [x] **M7-04 · Isolation checker (Elle/Jepsen-style) + acceptance** · `storage-acceptance`
  - **Depends on:** M7-01, M1-23
  - **Owns:** `internal/txn/acceptance_test.go` (extend), `internal/txn/elle_test.go`
  - **Do:** List-append/transfer history generator + checker for snapshot
    isolation and serializability under concurrent transactions, single node
    (replica set mode in M8-09); 2PC crash/leader matrix integration tests;
    causal read tests.
  - **Accept:** checker detects injected anomalies (self-test) and passes
    implementation; long stress under `-race`.
  - **Evidence:** Elle/Jepsen list-append isolation checker (G0/G1/G2 + cycles), SI/SSI write validation at commit, DiskEngine/MemStore concurrent workloads, write skew/lost update/causal/abort-storm race tests.

---

## M8 — Replication: Raft, multi-raft, replica set, change streams · P0

- [x] **M8-01 · Dedicated Raft log + persistent state** · `repl-raft`
  - **Depends on:** M1-02, M1-04
  - **Owns:** `internal/repl/raftlog.go` (new), `raftlog_test.go`
  - **Do:** Raft log separate from storage WAL: entries `(index, term,
    command)` append + conflict-suffix truncation, segment files + fsync before
    RPC reply, persisted `currentTerm`/`votedFor` atomic store, base
    index/term after snapshot, compaction below snapshot index; CRC per segment;
    tests truncation/crash/reopen; fuzz.
  - **Accept:** append/truncate/reopen matches model; fsync ordering; suffix
    truncation only on conflict; snapshot compaction.
  - **Evidence:** RaftLog with raftlog.NNNNNN.seg segments (CRC header+records, fsync-before-return, torn-tail recovery), Append/AppendEntries conflict-suffix/TruncateSuffix, atomic CRC raft.meta currentTerm/votedFor/base, Compact (meta-first crash-safe), State monotonic vote guard; tests TestRaftLogAppendTruncateReopenModel, TestRaftLogAppendEntriesConflictSuffixOnlyOnConflict, TestRaftLogSnapshotCompactionAndTruncation, TestRaftLogPersistentStateAndFsyncOrdering, TestRaftLogTornTailAndCorruption, TestRaftLogAppendValidation, TestRaftLogRepresentsRandomModel, FuzzOpenRaftLog.

- [x] **M8-02 · Raft core + deterministic simulation + linearizability checker** · `repl-raft`
  - **Depends on:** M8-01
  - **Owns:** `internal/repl/raft.go`, `sim.go` (new), `raft_test.go`, `sim_test.go`
  - **Do:** Election with PreVote + randomized 150–300 ms, heartbeat 50 ms,
    AppendEntries batching/backtracking, commit rule majority current term,
    apply in order to `ApplyStateMachine`, leader lease + ReadIndex, InstallSnapshot
    chunked streaming, joint-consensus membership add/remove/learner,
    stepdown/transfer; in-process simulation harness (fake clock, network with
    partitions/reorder/duplicate/drop, crash/rejoin) and linearizability
    checker for single register; chaos scenarios.
  - **Accept:** deterministic sim tests: single leader per term, committed
    entries preserved across leader changes, log matching, snapshot install,
    membership safety, linearizability; race-free.
  - **Evidence** The deterministic simulation covers quorum elections, partitioned reads and proposals, conflict rollback, snapshot restore and reopen, joint membership, and transfer. ReadIndex confirms leadership with a quorum. The leader lease reports recent quorum contact.

- [x] **M8-03 · Raft transport** · `repl-transport`
  - **Depends on:** M1-02
  - **Owns:** `internal/repl/transport.go`, `transport_test.go`
  - **Do:** Framed binary RPC `u32 len | u16 version | u8 msg_type | payload`,
    TCP (+TLS config hook; mTLS wired M12), connection pooling per peer,
    batching/backpressure, timeouts/reconnect backoff, handshake cluster/node
    IDs, fault-injection hooks, metrics; in-memory transport for sim.
  - **Accept:** net.Pipe/TCP unit tests; pool reuse; reconnect; oversized frame
    rejection; race.
  - **Evidence:** Framed Raft transport (len/version/msg_type/payload), TCP/TLS, per-peer pooling, in-flight backpressure, reconnect backoff, cluster/node handshake, fault hooks, metrics, InMemoryNetwork; tests TestTransportFramingRoundTripAndValidation, TestTCPTransportSendReceivePoolAndMetrics, TestTCPTransportReconnectBackoffAndFaultInjection, TestTCPTransportTLSHook, TestInMemoryNetworkAndFaults, TestTransportFramingOverNetPipe, TestTCPTransportConcurrentSendsRace.

- [x] **M8-04 · Multi-Raft** · `repl-multiraft`
  - **Depends on:** M8-02, M8-03, M8-11
  - **Owns:** `internal/repl/multiraft.go`, `multiraft_test.go`
  - **Do:** Group registry `shardID -> RaftNode + state machine`, metadata
    group, RPC routing by group ID (unknown → error), group creation/removal
    through config change, per-group leader lease/ReadIndex, follower reads
    with bounded staleness, snapshot transfer throttling; tests multi-group
    elections/route reassignment.
  - **Accept:** in-process 2-group cluster elects/proposes independently;
    routing; snapshot restore; follower read staleness bounds; race.
  - **Evidence:** `internal/repl/multiraft.go`: per-shard Raft groups + metadata group (id 0), group registry, multipart group RPC envelope routing (unknown group NotFound), group create/remove through metadata config change log, ReadIndex/leader lease, bounded-staleness follower reads, throttled multi-chunk snapshot transfer. Tests TestMultiRaftTwoGroupsElectionsProposalsRoutingAndRemoval, TestMultiRaftSnapshotRestoreThrottleAndFollowerReadStaleness pass `-race`.

- [x] **M8-05 · Replica set coordination** · `repl-replicaset`
  - **Depends on:** M8-04
  - **Owns:** `internal/repl/replicaset.go`, `replicaset_test.go`
  - **Do:** Config model (set name, members with priority/votes/arbiter/
    hidden/delayed/tags, term/version), commands replSetInitiate/Reconfig/
    GetStatus/StepDown/SyncFrom, role transitions + priority election, initial
    sync (snapshot + oplog catch-up), read preference routing + maxStaleness,
    write concern majority acks, topology `hello` fields, fencing errors
    NotPrimary/PrimarySteppedDown, member health.
  - **Accept:** in-process 3-node cluster initiate/election/reconfig/stepdown/
    failover; read preference routing; majority write waits; hidden/delayed
    behavior; race.
  - **Evidence:** Replica set coordination in internal/repl/replicaset.go: typed config/members, replSetInitiate/Reconfig/GetStatus/StepDown/SyncFrom, priority/applied-index elections with quorum, failover/stepdown/health, initial sync snapshot+oplog catch-up, read preference routing with maxStaleness/tags/hidden/delayed, majority write concern acknowledgements (PSA/quorum aware), hello topology fields, NotPrimary 10107/PrimarySteppedDown 11602 fencing, metrics. Tests: TestReplicaSetInitiateElectionWritesAndFencing, TestReplicaSetPrimaryFailureFailoverAndRecovery, TestReplicaSetReconfigHiddenDelayedAndInitialSync, TestReplicaSetHelloStatusValidationAndConcurrency; `go test ./internal/repl -run TestReplicaSet`.

- [x] **M8-06 · Oplog, resume tokens, change streams** · `repl-oplog`
  - **Depends on:** M1-02, M1-21
  - **Owns:** `internal/repl/oplog.go`, `changestream.go`, `oplog_test.go`, `changestream_test.go`
  - **Do:** Oplog entry encode/decode, capped view, retention pruning per
    `Config.Sync` windows/checkpoints, HLC cluster time + shard id + op index,
    resume token encode/decode (version + cluster time + op index + checksum,
    validation, history-lost error), transactional-outbox write in same
    commit via txn `CommitHook` (interface already frozen), change streams:
    `$changeStream` options, event shape (operationType/ns/documentKey/
    fullDocument/fullDocumentBeforeChange/updateDescription/lsid/txnNumber),
    tailable awaitData blocking with timeout, resumeAfter/startAfter/
    startAtOperationTime, invalidate on drop/rename, bounded per-cursor queue,
    pipeline subset (`$match/$project/$addFields` via injected evaluator),
    history-lost error. Cross-shard ordering handled M9.
  - **Accept:** resume across restart; exclusive/inclusive token semantics;
    fullDocumentBeforeChange from history; slow consumer doesn't block oplog;
    retention error; txn entries share token adjacency.
  - **Evidence:** `internal/repl/oplog.go` and `changestream.go` implement durable JSONL oplog append/load, retention/count/byte caps, CRC32C resume tokens, blocking `NextEvent`/`WaitFor`, event shaping and resync errors; torn trailing lines are isolated before further appends. Owned tests: `oplog_test.go` (`TestOplogResumeTokenEncodingAndCaps`, `TestOplogAppendPersistenceTrimAndWait`, `TestOplogFileTornTailAndAppendMany`) and `changestream_test.go` (`TestChangeStreamResumeAcrossRestarts`, `TestChangeStreamRetentionAndResyncAfterRestart`, `TestChangeStreamTxnAdjacencyAndSlowConsumer`). `TestChangeStreamResumeAcrossRestarts` synchronizes on NextEvent start with a long await timeout instead of the flaky 25ms sleep vs 50ms timeout. `go test -race -count=3 ./internal/repl -run 'TestChangeStream|TestOplog'`, `-count=10`, and full `go test -race ./internal/repl` pass.

- [x] **M8-07 · Cross-region async replication (P2)** · `repl-crossregion`
  - **Depends on:** M8-05, M11-02
  - **Owns:** `internal/repl/crossregion.go`, `crossregion_test.go`
  - **Do:** Region topology, async apply with lag tracking, conflict
    detection via version vectors/HLC+origin, per-collection policy LWW/max/min/
    merge/custom resolver, deterministic tie-break, causal token wait per
    region, merkle-range anti-entropy repair; metrics.
  - **Accept:** simulated two-region conflicts converge per policy; causal read
    waits; anti-entropy repairs divergence.

- [x] **M8-08 · Replica-set mode wiring** · `server-bootstrap`
  - **Depends on:** M5-13, M8-05, M8-06, M5-07, M5-10, M8-10
  - **Owns:** `internal/server/bootstrap.go`, `flags.go`, `cmd/mkdocumentd/main.go`, `internal/server/raft_wiring.go` (new)
  - **Do:** `--replset <name>` mode: start MultiRaft groups, wire Raft transport
    + TLS hook, apply state machine to storage/txn, route replica admin commands
    from protocol to ReplicaSet, hello topology fields from runtime, oplog
    commit hook into write path (via `OplogHook`), leader-only writes with
    NotPrimary redirect, secondary read preference routing, graceful stepdown
    on shutdown. Tests: 3 `mkdocumentd` processes (or in-process servers) form set,
    elect, replicate, failover.
  - **Accept:** in-process 3-node e2e replication; kill primary → new primary;
    client write/read via wire works; graceful shutdown; cluster metadata
    persisted.

- [x] **M8-09 · Replica-set chaos & linearizability acceptance** · `repl-acceptance`
  - **Depends on:** M8-08
  - **Owns:** `internal/repl/chaos_test.go`, `linearizability_test.go`
  - **Do:** Kill/partition/rejoin leader chaos tests, linearizability checker
    on client operations, failover latency vs BENCHMARKS target, replication
    lag metrics, change-stream resume across restarts, deterministic in-process
    simulation harness cleanup.
  - **Accept:** chaos suite passes with seeded scenarios; failover target
    measured/reported; no committed write lost.
  - **Evidence:** `chaos_test.go` covers seeded kill/partition/rejoin chaos, committed-write preservation and convergence, configurable simulation cleanup, replication lag reports; `linearizability_test.go` validates the register checker and checks client read/write histories over ReplicaSet failover and Raft ReadIndex operations. Change-stream resume across oplog restarts with retention/gap resync lives in `changestream_test.go` with `oplog_test.go` backing `oplog.go`/`changestream.go`, and the former timing flake is fixed by synchronizing on NextEvent start with a long await timeout. Failover latency is measured against the 2s target; full `go test -race ./internal/repl` passes.

---

## M9 — Sharding & routing · P1

- [x] **M9-01 · Shard keys** · `shard-key` Pinned xxhash64 vectors, presence/type extraction via M3-01 encoding, immutable-update validation, shard-key bounds extraction/pruning and unique-index prefix rules tested.
  - **Depends on:** M3-01, M2-03
  - **Owns:** `internal/shard/shardkey.go`, `shardkey_test.go`
  - **Do:** `ShardKeySpec` fields/strategy; stable 64-bit hash (xxhash64 or
    FNV-1a pinned with vectors — choose xxhash64 implemented locally); Extract
    from document + presence validation; document immutability validation on
    update; bounds extraction from query predicates (equality/range/in) for
    pruning; shard key compatibility with unique indexes rules.
  - **Accept:** hash vectors; extract validation; bounds extraction table;
    immutability error.

- [x] **M9-02 · Chunk metadata, split, migration, balancer** · `shard-chunks`
  - **Depends on:** M9-01, M8-04
  - **Owns:** `internal/shard/chunks.go`, `chunks_test.go`
  - **Do:** Chunk `[min,max)` keyed by encoded shard key; metadata stored in
    Raft-replicated config via injected `ConfigStore` interface (shards,
    databases, collections, chunks, epochs); chunk split on size threshold +
    sampled split points; migration snapshot + change capture + catch-up +
    epoch-checked cutover; forwarding StaleConfig/ChunkNotFound; balancer
    converges chunk counts with throttling; draining; metrics. Tests with
    in-memory config store + fake shard data.
  - **Accept:** split/merge/migrate correctness vs single-shard reference;
    epoch stale rejection/retry; balancer converges within threshold; crash
    mid-migration resumable.
  - **Evidence:** Chunk metadata/split/migration/balancer in internal/shard/chunks.go: versioned ConfigStore (CAS) + MemoryConfigStore, shards/collections/chunk coverage validation, SplitChunk/Merge/MaybeSplit with size threshold+samples/midpoint, snapshot+change-capture+catch-up+epoch-checked cutover migrations with crash-resumable persisted phases/cleanup, StaleConfig/ChunkNotFound/epoch rejection, MemoryShardData reference store, Balance with throttling/zone constraints/draining/RemoveShard, metrics. Tests: TestChunkSplitMergeAndAutoSplit, TestChunkMigrationEpochStaleAndWrites, TestChunkMigrationCrashResumeAtEachPhase, TestChunkBalancerConvergesThrottleDrainingZones, TestChunkConcurrentConfigCASAndWritesRace; `go test ./internal/shard -run TestChunk`.

- [x] **M9-03 · Zones / data residency** · `shard-zone` — tests: self
  - **Depends on:** M9-01
  - **Owns:** `internal/shard/zone.go`, `zone_test.go`
  - **Do:** Zone configs `{name, shard tags, key ranges}`, overlap validation,
    shard tag matching, balancer zone restriction hook, strict residency
    rejection on writes whose key maps outside allowed zone, tests.
  - **Accept:** overlap rejection; placement respects zones; strict policy
    error; range lookup.

- [x] **M9-04 · Online resharding** · `shard-reshard`
  - **Depends on:** M9-02, M9-05
  - **Owns:** `internal/shard/reshard.go`, `reshard_test.go`
  - **Do:** ReshardJob state machine: config entry with new shard key/epoch,
    dual-write phase, backfill snapshot at T, catch-up, epoch-barrier cutover,
    rollback before cutover, crash-resumable with persisted state; tests random
    reads/writes in flight final state equals single-shard reference.
  - **Accept:** reshard under load equals reference; failure rollback; resume
    after crash at each state.
  - **Evidence:** ReshardJob persisted in CollectionConfig with new shard key/chunks/epoch/staging namespace/snapshot and caught-up per-shard positions/cutover substage; ReshardCoordinator dual-write with globally monotonic versions, stale staging clearing when new shard key changes, version-ordered cross-shard catch-up, epoch-barrier cutover (old-range clear + idempotent staging copy with crash-safe persisted substage), rollback before commit, crash-resumable Resume, metrics; tests TestReshardPhaseSequenceAndFinalLayout, TestReshardUnderConcurrentLoadMatchesReference, TestReshardCrashResumeAtEachState, TestReshardRollbackBeforeCutoverAndAfterCommitRejected, TestReshardValidationAndExplicitChunkLayout (under -race).

- [x] **M9-05 · Sharded router** · `shard-router`
  - **Depends on:** M9-01, M9-02, M9-09, M3-05, M4-07, M5-07, M7-02
  - **Owns:** `internal/shard/router.go`, `router_test.go`
  - **Do:** Router: metadata cache/version/epoch watch, namespace shard key
    extraction + shard pruning (targeted vs scatter-gather), request dispatch
    to shard `Engine`/transport with context, reply merge (write counts/errors),
    cursor management with per-shard sub-cursors + k-way merge sorted results
    with skip/limit, aggregate combine/re-aggregate where possible, transaction
    anchor shard + coordinator forwarding 2PC, retry on StaleConfig with
    refresh/backoff, change-stream merged ordering, explain shard info.
  - **Accept:** 3-shard fake cluster: targeted routing, scatter merge sort/
    skip/limit, count/aggregate merge, transaction across shards commit/abort,
    stale config retry, cursor cleanup.

- [x] **M9-06 · Shard/router server modes + config Raft group** · `server-bootstrap`
  - **Depends on:** M5-13, M8-08, M9-02, M9-05
  - **Owns:** `internal/server/bootstrap.go`, `flags.go`, `cmd/mkdocumentd/main.go`, `internal/server/shardmode.go` (new)
  - **Do:** `--shard` and `--router` modes: start shard node (MultiRaft groups
    per shard + chunk manager) or router (mongos-like entry), config Raft group
    for `config.*` metadata replicated via M8, routers watch metadata epochs,
    runtime actor routing by shard id, cluster join/bootstrap flags, admin
    commands forwarding; tests 3-shard + router in-process e2e via wire.
  - **Accept:** e2e sharded cluster create collection/shard key/writes/queries;
    router restart reloads metadata; config replication survives shard leader
    failover.
  - **Evidence:** `shardmode.go` implements `ShardNodeWiring` (MultiRaft config group `ShardConfigGroup` plus per-shard data group, `ChunkManager` over replicated config store, config CAS/broadcast forwarding over wire, bootstrap loop) and `RouterWiring` (metadata watcher + persisted cache, `shardCollection`/`addShard`/`listShards` admin forwarding, sharded insert targeting, scatter-gather find/count/aggregate with global sort/skip/limit, update/delete/index forwarding). Flags add `--shard`/`--router`, `--cluster-id`, `--shard-id`, `--shard-hosts`, `--shard-peers`, `--bootstrap`, `--join` validation. `shardmode_test.go` runs a 3-shard + router wire e2e covering collection/shard-key creation, distributed writes/queries, metadata epoch watch, router restart reload, and config-group leader failover.

- [x] **M9-07 · Sync ordering helpers (sharded streams)** · `shard-syncorder`
  - **Depends on:** M1-02, M8-06
  - **Owns:** `internal/shard/syncorder.go` (new), `syncorder_test.go`
  - **Do:** Pure functions + k-way merge for per-shard scope streams ordered
    by `(ClusterTime.wallMs, ClusterTime.logical, ShardID, opIndex)`, dedup
    `(shardID, seq)`, txn entries sharing TxnID/ClusterTime contiguous, watermark
    checkpoint computation, compaction/tombstone-gap detection →
    `resyncRequired(tombstone_gap)` signal, max spool bounds.
  - **Accept:** randomized merge equals global sort oracle; txn contiguity;
    watermark; gap detection; memory bounds.
  - **Evidence:** Ordered merge, transaction grouping, watermarks, and tombstone gaps tested.

- [x] **M9-08 · Sharded acceptance/chaos** · `shard-acceptance`
  - **Depends on:** M9-06, M9-07
  - **Owns:** `internal/shard/chaos_test.go`
  - **Do:** 3-shard chaos, reshard while writes in flight, scatter-gather vs
    single-shard reference, balancer convergence, zone policy tests, sharded
    scope pull strictly increasing stream + atomic cross-shard group changes.
  - **Accept:** seeded chaos suite passes; reference comparisons exact.
  - **Evidence:** `internal/shard/chaos_test.go` seeded suite: 3-shard scatter-gather vs single-shard reference with chunk splits/migrations/balancer/drain exact comparisons, zone-constrained balancing/residency validation, `ReshardCoordinator` reshard under concurrent writes matching reference across 3 seeds, and `MergeSync` sharded scope strict sequence ordering/resume/tombstone-gap/cross-shard txn grouping oracle. Tests TestChaosThreeShardScatterChunkMigrationsBalancerReference, TestChaosReshardUnderWritesMatchesReference, TestChaosZonePoliciesAndBalancerPlacement, TestChaosShardedScopeStrictOrderAndAtomicGroups pass `-race`.

---

## M10 — Tiered storage + time-series · P1

- [x] **M10-01 · Warm block store** · `storage-warm`
  - **Depends on:** M1-04, M1-05, M1-10
  - **Owns:** `internal/storage/warm.go`, `warm_test.go`
  - **Do:** Format: header magic/block id/doc count/codec ids/compressed len/
    crc; offset index varint delta docID+offsets; top-level zone maps + bloom;
    payload ZSTD (klauspost from M5-01) with block size 1–4 MiB; WriteBlock,
    ReadDoc(docID) point read via offset index, block scan with pruning,
    vectorized decode cursor, corrupt block error, block cache hooks. No doc
    shredding (D19).
  - **Accept:** round-trip docs (incl. >16 KiB), point read, pruning skips
    blocks, corruption detected, compression ratio sanity, memory-cache budget.
  - **Evidence** Warm blocks persist a delta index, zone maps, and a bloom filter alongside a ZSTD payload. `TestWarmTierReadPruneAndCache` and `TestWarmZoneAdmissionCannotHideEarlierValues` cover point reads, batched scans, corruption, compression, and cache bounds.

- [x] **M10-02 · DiskEngine warm-tier integration & relocation** · `storage-engine`
  - **Depends on:** M1-20, M10-01
  - **Owns:** `internal/storage/disk.go`, `docstore.go`, `warm_integration_test.go`
  - **Do:** Lift M1 oversize error: docs > HotMaxBytes (≤DocMaxBytes) move to
    warm blocks when AllowWarmTier (default) or fail `KindValidation`;
    relocation on growth hot→warm and warm→hot (promotion) atomically updates
    LocatorTable with history pre-image + WAL record; `TierWarm` locator
    class/slot encodes block/offset; snapshot reads from warm; warm compaction
    hooks; `OpenDiskEngine` loads warm block inventory/cache budget from
    MemoryBudgetBytes.
  - **Accept:** oversize insert/read/update/reopen; hot↔warm relocation
    preserves DocID/snapshots; growth relocation; AllowWarmTier=false error;
    crash recovery.
  - **Evidence:** Warm relocation, history, compaction, and reopen tested through DocStore.

- [x] **M10-03 · Cold tier ObjectStore** · `storage-cold` Atomic checksummed LocalObjectStore, key validation/list, LRU pinned byte-budget cache, retry/backoff, checksum/async/restore and manifest refs tested.
  - **Depends on:** M10-01, M1-05
  - **Owns:** `internal/storage/cold.go`, `cold_test.go`
  - **Do:** `LocalObjectStore` (atomic temp+rename, checksum, list prefix) +
    path-validated keys; `ObjectStore` interface ready for S3/GCS adapters
    (build-tagged later); local block cache with LRU + pinning + byte budget;
    async upload/download with retry/backoff + checksum verify; manifest remote
    refs; restore/download helper; tests local FS + fake failing remote.
  - **Accept:** put/get/delete/list round-trip; retry on transient failure;
    checksum mismatch error; cache pinning/eviction; restore.

- [x] **M10-04 · Heat scoring & tiering jobs** · `storage-tiering`
  - **Depends on:** M10-02, M10-03
  - **Owns:** `internal/storage/tiering.go`, `tiering_test.go`
  - **Do:** Per-doc heat (decayed access count + recency + size, no per-access
    alloc), placement policy hot/warm/cold thresholds, background bounded
    batches with hysteresis and snapshot pinning, migration uses DocStore
    relocation path (locator atomic + WAL), metrics, thrash tests; scheduler
    integration hook.
  - **Accept:** no oscillation under steady heat; migration preserves docs/
    snapshots; crash mid-migration resumes; bounded batch memory.
  - **Evidence:** HeatTracker decay/no-alloc, hot/warm/cold policy hysteresis, TieringJob bounded batches/pins/WAL hook/scheduler, DiskEngine migration via locator+MVCC history, hot-warm-cold/fake tests.

- [x] **M10-05 · TS compression codecs** · `timeseries-codec`
  - **Depends on:** M1-01
  - **Owns:** `internal/timeseries/compression.go`, `compression_test.go`
  - **Do:** Delta-of-delta timestamps (FIRST/DOD), Gorilla XOR/Chimp float
    (exact all float64 bit patterns incl. NaN/Inf/-0), delta+zigzag varint ints,
    RLE constant columns, chunked 128-value blocks with random access,
    `EncodeTimestamps/DecodeTimestamps` + analogous column APIs; compression
    ratio test data.
  - **Accept:** exact round-trip bit patterns; random access within block;
    compression ratio ≥5x on typical metrics fixture; malformed input errors.
  - **Evidence:** Chunked 128-value columnar codecs: delta-of-delta timestamps, Gorilla XOR floats (exact bits incl. NaN/-0), delta+zigzag int64, RLE uint/int, random access, deterministic malformed errors; tests TestTimestampsRoundTripAndRandomAccess, TestFloatsExactBitPatternsAndRandomAccess, TestInt64DeltaZigzagAndRLE, TestCompressionRatioTypicalMetricsFixture, TestCompressionMalformedInputErrors, FuzzDecodeColumns.

- [x] **M10-06 · TS buckets** · `timeseries-buckets`
  - **Depends on:** M10-05, M2-10
  - **Owns:** `internal/timeseries/buckets.go`, `buckets_test.go`
  - **Do:** Bucket schema {meta, min/max time, count, columnar data}, bucket
    span auto from granularity + density, bucket cap split, `BucketStore.Append`
    active bucket lookup, sealed compaction, `ScanRange` bucket pruning by
    time+meta + vectorized decode, point lookup index on (meta,min_time), late/
    out-of-order insert into right bucket/reopen sealed; integration API for
    doc collection sink/source.
  - **Accept:** ingest/query fixtures; out-of-order; pruning; bucket split;
    retention metadata compatibility; memory bounded.
  - **Evidence:** BucketStore selects span from granularity and measured density, splits capped buckets, seals/compresses, accepts late points, prunes by time and meta, and exposes document adapters. Tests cover split/prune/late points, adaptive span, and document round-trip.

- [x] **M10-07 · TS retention, rollups, continuous aggregates** · `timeseries-views`
  - **Depends on:** M10-06, M8-06
  - **Owns:** `internal/timeseries/retention.go`, `continuous.go`, `retention_test.go`, `continuous_test.go`
  - **Do:** RetentionJob drops whole expired buckets (metadata delete, no
    rewrite), background jitter; downsampling rollups 1m/1h/1d built
    incrementally on bucket seal + late-window recompute; `ContinuousAggregate`
    definition validation (incrementalizable pipelines), refresh 1 via oplog
    subscription, refresh 2 periodic merge, watermarks/lateness, full refresh,
    backfill from historical buckets, query-rewrite API (selector struct
    consumed by M10-09).
  - **Accept:** retention drops only expired buckets cheaply; rollup exact vs
    full recompute; continuous aggregate incremental == full refresh; late
    data recompute.
  - **Evidence:** Retention job/drop expired buckets/jitter scheduler; rollup 1m/1h/1d incremental seal+late recompute+backfill+query selectors; continuous aggregates incremental/periodic merge/watermarks/sink.

- [x] **M10-08 · Time-series collection integration** · `doc-catalog`
  - **Depends on:** M2-08, M10-06
  - **Owns:** `internal/doc/collection.go`, `timesseries.go` (new), `timeseries_doc_test.go`
  - **Do:** Wire collection `TimeSeries` options: validated create collection,
    insert path routing points into BucketStore buckets (time field parse,
    meta field grouping, measurement columns), find/aggregate read path
    (bucket scan/source interface), retention/collMod options, index restrictions
    per Mongo time-series semantics; upcast/bucket metadata fields.
  - **Accept:** create time-series collection → insert points → find/aggregate
    returns expected docs; invalid options error; mixed time/measurement
    types; retention job scheduled.
  - **Evidence:** Time-series options validation, index restrictions, Collection runtime routing BucketStore inserts/find/source/retention/CollMod, shared catalog runtime; tests cover mixed types, aggregate source, append+drop+TTL+index rules.

- [x] **M10-09 · Continuous aggregate query rewrite** · `query-planner`
  - **Depends on:** M4-04, M10-07
  - **Owns:** `internal/query/optimizer.go`, `cost.go`, `rollup_test.go`
  - **Do:** Match query pipeline/time range against registered rollups/views
    and rewrite to view scans when semantics match (granularity/time window),
    explain note, fallback to raw source.
  - **Accept:** matching queries use view; non-matching not rewritten; results
    identical; explain shows rewrite.

- [x] **M10-10 · Tiered/TS acceptance + benchmarks** · `edge-bench`
  - **Depends on:** M10-02..M10-08
  - **Owns:** `bench/ts/**`
  - **Do:** Warm-block aggregate, cold-tier restore/query, TS ingest/query
    benchmarks per BENCHMARKS; results JSON + baseline; retention proof no full
    rewrite.
  - **Accept:** targets measured/reported; README updated.
  - **Evidence:** bench/ts/workload.go, bench/ts/ts_test.go, bench/ts/README.md,
    bench/results/ts-baseline.json; tests TestTSAcceptanceSuite and
    TestGenerateTSBaselineResults pass.

---

## M11 — Edge/embedded, offline sync, CRDTs, WASM UDFs · P1 (offline is the wedge)

Spec: [OFFLINE_SYNC.md](OFFLINE_SYNC.md). Recommended order: embedded/single
file → CRDT types → outbox → scope engine → server reconcile/pull/endpoints →
client loop → sim acceptance → WASM.

- [x] **M11-01 · Embedded single-file `.mkdocument` + WASM scaffolding** · `edge-embedded`
  - **Depends on:** M2-12, M1-15
  - **Owns:** `internal/edge/embedded.go`, `embedded_test.go`
  - **Do:** Single-file `.mkdocument` snapshot format = manifest + checkpointed data
    + indexes (copy/backup/open); runtime uses sidecar WAL dir; `ExportFile`/
    `OpenFile`; tiny-footprint build tags to exclude server/protocol/tls;
    `GOOS=js GOARCH=wasm` build compiles (storage in-memory/OPFS adapter
    interface + browser persistence adapter stub with test fake); graceful
    Close checkpoint + lock.
  - **Accept:** export/open round-trip; file copy backup; JS build check in
    script; sidecar WAL crash recovery.
  - **Evidence:** Single-file .mkdocument snapshot ExportFile/OpenFile/ExportBytes with sidecar runtime WAL crash recovery, browser persistence adapter + memory fake, wasm hook + tiny build script, graceful Close export/lock.

- [x] **M11-02 · CRDT types** · `edge-crdt`
  - **Depends on:** M1-01, M1-02
  - **Owns:** `internal/edge/crdt.go`, `crdt_test.go`
  - **Do:** Implement version vector merge, LWWRegister merge by
    (TS,Logical,Node), GCounter (merge max/sum), PNCounter inc/dec/merge,
    ORSet add/remove(tags)/merge (unique per-node tags), LWWMap, RGAText
    (deterministic order by ID/ParentID with tombstones); merge is associative/
    commutative/idempotent; schema field→CRDT type mapping + mergeDoc helper.
  - **Accept:** convergence property tests under random reorder/duplicate;
    algebraic laws; deterministic JSON/bytes encoding round-trip.
  - **Evidence:** Convergent CRDTs: VersionVector, LWWRegister, GCounter, PNCounter, ORSet, LWWMap, RGAText with tombstones, deterministic binary/JSON encodings, CRDTSchema + MergeDoc; tests TestVersionVectorMergeLawsAndEncoding, TestLWWRegisterMergeAndTieBreak, TestCountersConvergenceAndEncoding, TestORSetConvergenceRemoveAddAndEncoding, TestLWWMapMergeAndEncoding, TestRGATextConvergenceTombstonesAndEncoding, TestMergeDocSchemaAndAssociativity, TestMergeDocCrossTypeTieBreakCommutative.

- [x] **M11-03 · Offline outbox (`PendingOp` queue)** · `edge-offline`
  - **Depends on:** M1-21, M2-12
  - **Owns:** `internal/edge/offline.go`, `offline_test.go`
  - **Do:** Durable append-only local outbox persisted atomically with local
    apply (same local transaction/WAL batch via embedded DB), entry fields per
    `PendingOp`, chain rule (`prevOpId` + original `baseVersion`), atomic group
    queueing (`txnGroupID`), per-doc FIFO, safe coalescing (`$set` consecutive
    same field only), idempotent retries with exponential backoff+jitter
    (1s→5min ±20%), pause on permanent errors, bounded queue/cache (never evict
    pending), read-your-writes overlay, multi-tab single-writer lock (file lock
    + Web Locks adapter interface), local cache/outbox encryption hook (at-rest
    key adapter). `Enqueue`, `MarkInflight`, `TrimAcked`, `Coalesce`.
  - **Accept:** crash between local apply and enqueue is atomic; trim only
    after durable ack; chain ordering; coalescing boundary tests; backoff
    schedule; queue bound; concurrent writer lock.
  - **Evidence:** Durable file/memory outbox, encrypted records/torn tail, chain/group queue, atomic apply rollback, coalesce, backoff/pause, bounds/cache protection, overlay/locks; tests.

- [x] **M11-04 · Sync client state machine + loop** · `edge-sync`
  - **Depends on:** M11-03, M11-02, M11-06
  - **Owns:** `internal/edge/sync.go`, `loop.go`, `sync_test.go`
  - **Do:** Client side of `SyncSession`: `Handshake`, `Bootstrap(pageToken,
    pageSize)` resumable mid-page frozen checkpoint progress, `Pull(checkpoint,
    limit, maxBytes)` applying changes atomically with checkpoint (oplog merge),
    `Push` batching with idempotent retry same `(clientId, opId)`, conflict
    callback/rebase, dependency_failed chain rebase as unit, atomic group
    results/groupStatus, `StreamChanges` live SSE consumer interface;
    `SyncLoop.RunOnce(ctx)` = pull → rebase pending → push → apply results →
    advance checkpoint → stream; per-scope loops; connectivity detection,
    background triggers, cache eviction preserving pending ops, sync status
    observability. Transport interface (HTTP impl in M11-08/server).
  - **Accept:** deterministic fake server scenarios: bootstrap mid-page resume,
    lost push retry applied once, conflict rebase, chain/group unit handling,
    tombstone gap resync, authz/server_restored resync, two clients converge.

- [x] **M11-DEP · Build deps for M11 (wazero)** · `build`
  - **Depends on:** —
  - **Owns:** `go.mod`, `go.sum`
  - **Do:** Add `github.com/tetratelabs/wazero` (pure Go, no cgo) at a pinned
    version; verify `CGO_ENABLED=0 go build ./...` and `GOOS=js GOARCH=wasm`
    build of `internal/edge`.
  - **Accept:** module checksum in `go.sum`; `go build ./...` clean; version
    recorded in the task evidence line.
  - **Evidence:** github.com/tetratelabs/wazero v1.12.0 pinned in go.mod with go.sum checksum; CGO_ENABLED=0 go build ./... and GOOS=js GOARCH=wasm go build ./internal/edge pass.

- [x] **M11-05 · WASM UDF runtime (wazero)** · `edge-wasm`
  - **Depends on:** M1-02, M11-DEP
  - **Owns:** `internal/edge/wasm.go`, `wasm_test.go`, `testdata/*.wasm`
  - **Do:** wazero runtime: load module bytes, compile cache, fuel + memory
    limits per call, no fs/network imports, host functions `get_field`,
    `set_field`, `log`, `now_ms` (injected deterministic clock), bounded
    `query_read(collection,filter)` with budget, JSON-in/out ABI exports
    validate/on_insert/on_update/on_delete/udf/merge_resolver, timeout, hot
    reload from module registry, version pinning, per-collection trigger
    ordering; integration hooks (validator/trigger/conflict resolver/$function)
    via interfaces.
  - **Accept:** tiny wasm fixtures compiled in testdata; deterministic result;
    fuel exhaustion/memory limit tripped returns typed error; host fn budget;
    hot reload; race.
  - **Evidence** The wazero runtime meters guest instructions and memory growth, bounds host calls, and supports pinned trigger versions. Two fixture modules cover determinism, host and query budgets, cancellation, hot reload, and trigger order.

- [x] **M11-06 · Scope engine** · `edge-scope`
  - **Depends on:** M2-04, M2-10
  - **Owns:** `internal/edge/scope.go`, `scope_test.go`
  - **Do:** Scope definition (collections + MQL filter + projection) persisted
    in `_sync_scopes` with owner principal, compiled predicate, coverage
    collections/paths, scopeHash, authzEpoch; caps validation (32 scopes/client,
    16 collections/scope, filter depth 20, 64 projection fields); compile
    server-side and AND with policy/security filter; evaluate only scopes
    referencing changed collection; metrics; derived `scope_exit` events when
    doc stops matching scope/ACL; scope change bumps hash; ACL change bumps
    epoch.
  - **Accept:** caps rejections; scopeHash stable/deterministic; filter AND
    with policy; scope_exit derivation on update/delete; evaluation limited to
    referenced collections; coverage index.
  - **Evidence:** Persisted scopes, policy coverage, and scope exits tested.

- [x] **M11-07 · Server reconcile: push, conflicts, idempotency, chains, groups** · `edge-reconcile`
  - **Depends on:** M11-06, M7-01, M3-05, M8-06
  - **Owns:** `internal/edge/reconcile.go`, `reconcile_test.go`
  - **Do:** Server-side `Push`: validate authz/scope/schema; per-op results in
    order; baseVersion OCC; chained prevOpId resolution (parent result version;
    `dependency_failed` → rebase whole chain); same-client/doc batch auto-chain;
    `txnGroupID` + Atomic ≤100 ops in one server transaction/oplog txn
    all-or-nothing + groupStatus; idempotency store `(clientId, opId)` durable
    retained ≥ `IdempotencyRetentionSecs` returning stored result; per-op error
    isolation; limits/splitting guidance; conflict policies reject default/
    per-field LWW (server-clamped HLC + clientId tiebreak)/merge_ops/CRDT/custom
    wasm; conflict payload serverDoc+serverVersion, types
    version_mismatch/duplicate_key/deleted/schema_outdated/dependency_failed;
    bounded audit conflict records; unique constraint explicit reject; delete
    vs update conflict and no resurrection; chains/groups resolve as unit;
    oplog entries in same commit (transactional outbox).
  - **Accept:** all push scenarios: idempotent retry after long offline,
    chains/groups, LWW deterministic tiebreak, unique constraint, resurrection
    prevention, conflict audit cap, oplog consistency; property tests for
    idempotency/convergence.
  - **Evidence:** Server Push with OCC, chains, batch auto-chain, idempotency store retention+durability, atomic group rollback, LWW/merge_ops/CRDT/wasm policies, unique constraints, schema/authz hooks, conflict audit, streams; tests.

- [x] **M11-08 · Sync HTTP/SSE endpoints + server plumbing** · `server-sync`
  - **Depends on:** M11-06, M11-07, M11-04, M5-13, M8-06, M9-07
  - **Owns:** `internal/server/sync.go` (new), `sync_test.go`
  - **Do:** `/sync/v1` HTTP endpoints: handshake (protocolVersion,
    minSupportedClientProtocol, limits, retention values, clusterId,
    incarnation, authzEpoch), scopes CRUD, bootstrap paginated snapshot
    resumable mid-page with progress, pull (scopeHash, seq) strictly increasing
    delta/full-doc self-healing, push, stream SSE/WebSocket live + long-poll
    fallback, heartbeats, stable error codes from OFFLINE_SYNC §6.6, JSON +
    optional zstd, per-device auth on every endpoint, rate/batch/stream/scope
    limits, TLS required non-loopback, audit sync sessions, metrics (sync lag,
    batch latency/bytes, conflict rate, resync count, bootstrap duration, scope
    eval rate); sharded merge via M9-07.
  - **Accept:** httptest e2e HTTPS handlers with fake auth; SSE stream ordering/
    reconnect; long-poll fallback; limits errors; scope authz rejection;
    sharded scope stream ordered/contiguous.

- [x] **M11-08b · Server pull/bootstrap projections** · `edge-pull`
  - **Depends on:** M11-06, M8-06
  - **Owns:** `internal/edge/pull.go`, `pull_test.go`
  - **Do:** Server-side pull computation: take oplog/change log since watermark
    per scopeHash, project changes (delta or full-doc self-healing, scope_exit,
    txnId adjacency, schemaVersion, tombstones), strictly increasing seq;
    frozen-checkpoint bootstrap pagination (snapshot at checkpoint + pageToken
    bound to checkpoint + cursor, resumable); stale checkpoint/tombstone gap →
    resyncRequired reasons (tombstone_gap/scope_changed/authz_changed/
    server_restored from incarnation/authzEpoch); retention enforcement and
    compaction; `ChangeBatch` assembly with max changes/bytes.
  - **Accept:** pull ordering/dedup; self-healing after missed delta; bootstrap
    resume mid-page; all resync reasons; bounds enforced.
  - **Evidence:** Server Pull projections delta/full self-heal/scope exits/schemaVersion, opaque checkpoints with resync reasons, retention trim, frozen bootstrap pages, ScopeEngine/direct scopes; tests.

- [x] **M11-09 · Retention, purge, right-to-be-forgotten, device revoke** · `server-purge`
  - **Depends on:** M11-06, M11-08, M8-06, M13-03, M12-05
  - **Owns:** `internal/server/purge.go` (new), `purge_test.go`
  - **Do:** Admin purge removes doc + MVCC history + tombstone, writes durable
    purge record/purge log retained ≥ backup/PITR retention, emits scope_exit/
    purge events to sync clients, offline beyond purge window → resync; backup/
    PITR restore replays purge records (`PurgeReplay` hook for M13); backup
    rotation drops purged data within retention; legal-hold policy recorded;
    device revoke -> `device_revoked` + client wipe signal; logout wipe; tombstone
    retention/compaction jobs aligned with Config.Sync; retention matrix
    enforced at startup.
  - **Accept:** purge removes all copies/history/index entries; offline client
    gets scope_exit/resync; restore cannot resurrect; rotation drops backups;
    device revoked errors; legal hold blocks purge.
  - **Evidence:** `purge.go` adds hard purge over DiskEngine slot/locator/history plus index removal, durable purge.log records replicated to registered backup dirs, legal-hold policy persistence, sync `PurgeDocument` scope_exit/delete events with retention resync, `PurgeReplayHook` + reapply-after-restore hard purge, backup rotation helper, retention job aligned with `Config.Sync` and startup retention-matrix validation, and `DeviceRegistry`/revoke/logout-wipe signals producing `device_revoked`. `purge_test.go` covers history/raw payload/index removal, reopen, online scope_exit + offline tombstone-gap resync, legal hold blocking, restore non-resurrection, backup rotation w/ legal hold, device revoke/logout wipe and startup validation. Wired `Node.Purges` and `edge.SyncServer.PurgeDocument`.

- [x] **M11-10 · Deterministic sync simulation + acceptance** · `edge-sim`
  - **Depends on:** M11-04, M11-07, M11-08, M11-08b, M11-09
  - **Owns:** `internal/edge/sim.go` (new), `sim_test.go`
  - **Do:** In-process deterministic simulation harness (fake clock, virtual
    network partitions/loss/duplication/reordering, persistent client stores)
    and scenarios per OFFLINE_SYNC §15: chained edits, atomic groups,
    idempotency after long offline, authz/restore incarnation resync, purge →
    offline client, local encryption/wipe, sharded scope ordering, bootstrap
    mid-page resume, lost push response retried once, unique conflict, CRDT
    convergence; two offline clients converge with zero data loss/explicit
    conflict outcomes; sync targets vs BENCHMARKS §2.1 reported.
  - **Accept:** full scenario suite passes deterministically (seeded) under
    `-race`; no data loss invariants; target numbers noted.
  - **Evidence:** `internal/edge/sim.go` deterministic SimClock/SimNetwork (partitions, drop, lost response, duplication, reordering, injected one-shot faults, variable latency), encrypted persistent SimClientStore, SimWorld restore point/authz epoch/incarnation/purge, SimShardedTransport over `shard.MergeSync`, and BENCHMARKS §2.1 target report (`DefaultSyncTargets`: pull 300ms/push 400ms/bootstrap 2000 docs/s; in-process proxy measured ~1.7ms pull/1000, ~2.5ms push/256, ~402k docs/s bootstrap 1k proxy). `sim_test.go` covers chained edits, atomic group rebase, lost push retried exactly once, 20-day-offline idempotency, bootstrap mid-page resume across restart, authz_changed/server_restored/tombstone_gap resync, purge to offline client, encrypted store + remote wipe on device_revoked, sharded scope strict ordering + contiguous cross-shard txns, seeded two-client convergence under drop/lost/dup/reorder faults, explicit reject/rebase conflict, unique conflict, CRDT PN-counter merge, and target reporting; all pass `-race` deterministically (seeded).

- [x] **M11-11 · Optional CouchDB/PouchDB replication compat (P2 stretch)** · `protocol-couchdb`
  - **Depends on:** M11-08, M5-11, M12-05
  - **Owns:** `internal/protocol/couchdb.go`, `couchdb_test.go`
  - **Do:** HTTP endpoints: GET /, /_session (GET/POST/DELETE) + Basic/cookie
    auth; HEAD/GET/PUT /{db}; GET /{db}/_changes normal/longpoll/continuous;
    POST /{db}/_revs_diff; GET /{db}/{docid}?revs=true&open_revs; POST
    /{db}/_bulk_docs + PUT /{db}/{docid}?new_edits=false; POST /_ensure_full_commit;
    GET/PUT /{db}/_local/{id}; POST _bulk_get if pinned PouchDB needs. Revision
    mapping `_rev = gen-hash` (gen = doc version, hash = first 32 hex of
    SHA-256(canonical doc bytes + parent rev hash)), ancestry depth default
    1000, conflict sibling leaves bounded (ConflictSiblingRetentionSecs, max 10,
    cap error never silent loss), `_deleted` tombstones, inline base64
    attachments; `_changes` backed by oplog/scope seq; `_local` checkpoints;
    CouchDB error JSON + 401/403/404/409/412/500; RBAC principals; cookies
    HttpOnly Secure SameSiteStrict; TLS non-loopback; audit/rate limits.
  - **Accept:** httptest bidirectional sync with `new_edits=false`, `_local`
    checkpoints, `_session`/Basic, 409 conflicts, resume after drop, open_revs
    siblings, cap behavior; optional PouchDB npm e2e script documented.
  - **Evidence:** `couchdb.go` implements the CouchDB HTTP surface over `Engine` with deterministic `gen-hash` SHA-256 revision mapping, ancestry `_revisions`, bounded/retained conflict siblings with explicit cap errors, `_deleted` tombstones, inline base64 attachments validation, `_changes` normal/longpoll/continuous with include_docs/resumption, `_revs_diff`, `_bulk_docs`/`_bulk_get`/`open_revs`/`_local` checkpoints, session cookie + Basic auth, RBAC, TLS remote guard, rate limits/audit and CouchDB JSON errors; `couchdb_test.go` covers bidirectional sync, conflicts, open_revs siblings, cap/retention, changes resume, checkpoints and auth; PouchDB e2e notes in `testdata/couchdb-pouchdb-e2e.md`.

- [x] **M11-12 · Sync benchmarks** · `edge-bench`
  - **Depends on:** M11-08, M11-10
  - **Owns:** `bench/sync/**`
  - **Do:** Push/pull batch throughput/latency, conflict/rebase, bootstrap,
    idempotency replay, outbox depth/cache, sharded scope merge per BENCHMARKS
    §2.1; results JSON/baseline.
  - **Accept:** targets measured/reported; scripts documented.
  - **Evidence:** In-process sync harness in `bench/sync` measuring pull/push batches, 30% conflict/rebase mix, bootstrap + mid-page resume, idempotency replay, outbox depth/cache eviction, sharded scope merge and live-stream latency; JSON/baseline via `MKDOCUMENT_BENCH_WRITE=1`; scripts in `bench/sync/README.md` and `run.sh`. Test TestSyncAcceptanceSuite.

---

## M12 — Security, observability, admin UI, AI-native · P1 (REST/Redis/pgwire P3)

Details: [SECURITY.md](SECURITY.md), [OPERATIONS.md](OPERATIONS.md).

- [x] **M12-01 · TLS/mTLS config & cert reload** · `security-tls`
  - **Depends on:** M1-02
  - **Owns:** `internal/security/tls.go`, `tls_test.go`
  - **Do:** `BuildServerConfig(cfg TLSConfig) (*tls.Config, error)` (update stub
    signature): TLS 1.3 min, server cert/key load (PEM/PKCS8), client CA bundle
    for mTLS, ALPN, SNI, cipher suites default safe, cert hot reload (file watch/
    SIGHUP callback), validation errors, node identity cert helpers, self-signed
    test cert generation.
  - **Accept:** config builds/validates; reload picks new cert; mTLS rejects
    bad client cert; self-signed handshake test.
  - **Evidence:** TLS 1.3 BuildServerConfig/WithReloader, mTLS client CA verification, ALPN, content-aware cert hot reload, client/node identity configs, self-signed/CA/cert generators; tests TestBuildServerConfigValidationAndSelfSignedHandshake, TestMTLSRejectsUntrustedClientCert, TestTLSReloadConcurrentRace.

- [x] **M12-02 · At-rest encryption, KMS, rotation (security core)** · `security-enc`
  - **Depends on:** M1-02
  - **Owns:** `internal/security/encryption.go`, `encryption_test.go`
  - **Do:** AES-256-GCM per 4 KiB page/block with random 96-bit nonce, tag
    verified, key id in header; key hierarchy master→DEK per collection/segment
    wrapped by master; `KMS` interface + `LocalKMS` wrap/unwrap; rotation:
    rewrap DEKs + background re-encrypt progress crash-safe + read old keys;
    WAL encryption helper; backup encryption hook; zeroize helpers; tests
    tamper/nonce uniqueness/rotation/restart.
  - **Accept:** round-trip/tamper detection; nonce reuse detection in test;
    rotation with in-flight reads; LocalKMS unwrap wrong key error.
  - **Evidence:** AES-256-GCM block/page encryption with random nonces + key id header/AAD, LocalKMS wrap/unwrap, KeyManager DEK creation/rotation/rewrap/restart state file, old-key reads, ReencryptBlock, WAL/backup helpers, zeroize; tests TestLocalKMSWrapUnwrapAndWrongKey, TestKeyManagerEncryptDecryptTamperAndNonceUniqueness, TestKeyManagerRotationInFlightReadsAndPersistence.

- [x] **M12-02b · Storage encryption integration** · `storage-engine`
  - **Depends on:** M1-20, M10-02, M12-02
  - **Owns:** `internal/storage/disk.go`, `docstore.go`, `crypto.go` (new), `encrypted_test.go`
  - **Do:** Page/block cipher hook in `PagedFile`/warm blocks/WAL writes:
    encrypt before write, decrypt+verify on read, key id header, plaintext
    checksum vs ciphertext auth tag; config-driven encryption enable + key
    provider interface; migration/re-encrypt hook; tests encrypted file cannot
    be read without key, queries match plaintext results.
  - **Accept:** encrypted engine opens/reopens with key; wrong key fails;
    at-rest bytes don't contain plaintext; performance smoke.
  - **Evidence:** Block cipher PagedFile/warm block encryption (plaintext CRC + AEAD key id), wrong key/corruption detection, re-encrypt rotation, WAL helpers, DiskEngine option; tests at-rest scan/roundtrip.

- [x] **M12-03 · Field-level + searchable encryption** · `security-enc`
  - **Depends on:** M12-02
  - **Owns:** `internal/security/fieldencryption.go`, `searchable.go`, `searchable_test.go`
  - **Do:** CSFLE metadata in collection schema (key id, algorithm,
    deterministic/randomized), key vault collections (`encryption.__keyVault`),
    validation hooks (reject plaintext on encrypted fields if configured);
    deterministic equality tokens via AES-SIV (RFC 5297) or HMAC-SHA256 derived
    SIV + AES-CTR (document construction); bucketed order-preserving encoding
    for ranges with padding option; key-version tags + rotation background
    rewrite; leakage documented in SECURITY (no plaintext in index bytes);
    `EncryptDeterministic`/`EncryptOrderPreserving` real impl.
  - **Accept:** equality/range queries on encrypted field return same result
    set as plaintext; ciphertext deterministic only for equality tokens;
    different plaintexts don't collide; rotation rewrites tokens; no plaintext
    in index bytes.
  - **Evidence:** HMAC-SHA256 SIV + AES-CTR deterministic equality tokens (version/alg/keyVersion header, constant-time verify, rotation helpers), bucketed keyed monotone OPE with rotation, randomized AES-256-GCM field values, FieldEncryptionSchema JSON/validation hook + encryption.__keyVault persisted CRUD/ValidateSchema; tests TestDeterministicEncryptionPropertiesAndRoundTrip, TestDeterministicTokenRotation, TestOrderPreservingRangeQueriesAndRotation, TestDeterministicEqualityIndexMatchesPlaintext, TestFieldEncryptionSchemaAndKeyVault, TestSearchableEncryptionConcurrentRace.

- [x] **M12-04 · RBAC/ABAC/policy core** · `security-authz` — tests: self
  - **Depends on:** M1-02, M2-04
  - **Owns:** `internal/security/authz.go`, `authz_test.go`
  - **Do:** Roles (name, privileges resource/actions, inherited roles,
    built-ins root/readWriteAnyDatabase/readAnyDatabase/dbAdmin/read/readWrite),
    privileges action set per comment, `Allows(resource, action)`, role graph
    resolution + cycle detection, ABAC attributes rules (allow/deny if attr
    matches principal/doc attrs), document-level policy expression compiled to
    MQL filter string (used by doc PolicyHook) + write validation expression,
    tenant isolation helpers, `AuthzEpoch` bump notification, tests.
  - **Accept:** built-in role matrix; inheritance; deny overrides; ABAC
    allow/deny; policy compile to parseable filter; epoch increments on change.

- [x] **M12-05 · Full authentication: users, Argon2id, API keys, sessions** · `security-auth`
  - **Depends on:** M5-11
  - **Owns:** `internal/security/auth.go`, `auth_test.go`
  - **Do:** Full users collection `{_id, mechanisms:{SCRAM-SHA-256:{salt,
    iterations, storedKey, serverKey}}, roles, customData, authzEpoch}`;
    `createUser/updateUser/dropUser/usersInfo/grantRoles/revokeRoles` operations
    + role grants; Argon2id for non-wire secrets (add `golang.org/x/crypto` via
    build task M12-DEP); API keys hashed SHA-256 + prefix lookup; session tokens
    256-bit random hashed at rest, expiry, revocation; per-device credentials
    for sync (revoke → M11-09 wipe); brute-force per-user/IP throttling +
    lockout backoff; audit hooks; password never logged/returned.
  - **Accept:** lifecycle tests; SCRAM keys work with M5 auth; Argon2id hash/
    verify; API key lookup/revoke; token expiry/revoke; throttling; race.
  - **Evidence** The user store migrates legacy SCRAM records and persists roles, custom data, credential verifiers, and authorization epochs. Tests cover SCRAM interoperability, Argon2id, API keys, session expiry, throttling, device revocation, and audit hooks.

- [x] **M12-06 · Doc-layer policy enforcement + bypass tests** · `doc-policy`
  - **Depends on:** M2-10, M12-04
  - **Owns:** `internal/doc/policy.go` (new), `policy_test.go`
  - **Do:** Implement `PolicyHook` over security authz: compile policy filter
    per (principal, collection) once/query cache; AND with every read/update/
    delete/count/distinct/aggregate/lookup path (via canonical `Hooks.Policy`
    applied in CollectionHandle and exposed filter for query scan/lookup);
    validate writes on resulting doc; change-stream event filtering helper;
    tests for bypass attempts (aggregation `$lookup`, change streams, index-only
    scans, count/distinct, findAndModify, bulkWrite, upsert).
  - **Accept:** cross-tenant reads/writes blocked on every path; policy changes
    invalidate cache; bypass matrix passes; performance overhead smoke.
  - **Evidence:** DocumentPolicy caches compiled filters by principal, collection, action, and authz epoch. CollectionHandle and the query executor AND that filter into CRUD, count, distinct, lookup, index scan, findAndModify, bulkWrite, upsert, and change-event paths. Tests cover cross-tenant bypass attempts, cache invalidation, and a 200-document overhead smoke.

- [x] **M12-07 · Tamper-evident audit log** · `security-audit`
  - **Depends on:** M1-02
  - **Owns:** `internal/security/audit.go`, `audit_test.go`
  - **Do:** Append-only hash chain `{seq, ts, principal, srcIP, action,
    resource, outcome, details, prevHash, hash=SHA-256(prevHash||canonical)}`,
    fsync policy config, storage adapter (file + loopback collection), external
    anchor checkpoint (head hash to file/object), `Verify` from 0/anchor,
    tamper/truncation detection, retention/archive, query search API
    (`auditSearch` filters), emit helpers for auth/DDL/DCL/admin/backup/config
    events; tests.
  - **Accept:** chain verifies; edit/delete/reorder detected; anchor catches
    truncation; concurrent append ordering; retention.
  - **Evidence:** Hash-chained audit log with fsync policy, atomic file persistence, external anchor checkpoints, tamper/truncation/reorder detection, archive retention with baseline verification, Search/filters, emit helpers, memory backend; tests TestAuditLogChainVerifyAndSearch, TestAuditLogTamperDetectionEditDeleteReorder, TestAuditLogAnchorCatchesTruncation, TestAuditLogConcurrentAppendOrdering, TestAuditLogRetentionAndArchive, TestMemoryAuditLog.

- [x] **M12-08 · Rate limiting & resource governor** · `security-ratelimit`
  - **Depends on:** M1-02, M4-05
  - **Owns:** `internal/security/ratelimit.go`, `ratelimit_test.go`
  - **Do:** Token buckets per conn/IP/user/tenant for ops/s + bytes/s,
    `Governor.Admit(tenant, cost)` with per-tenant budgets (concurrent queries,
    memory bytes, scan docs), query cost estimation hook, queue vs reject
    (`KindOverloaded`/`KindTimeout`), IP allowlist per listener, weighted fair
    queuing across tenants, metrics; tests.
  - **Accept:** bucket refill/burst/limits; per-tenant isolation; queue
    admission/rejection; allowlist; race.
  - **Evidence:** Token buckets conn/IP/user/tenant ops+bytes, Governor tenant/global budgets, estimator hook, queue WFQ overload/timeout, IP allowlist CIDR, metrics; tests.

- [x] **M12-09 · Metrics, tracing, slow log, profiler** · `observe-metrics`
  - **Depends on:** M1-02, M4-05, M5-13
  - **Owns:** `internal/observe/metrics.go`, `tracing.go`, `slowlog.go`, `observe.go`, tests
  - **Do:** `core.Metrics` adapters (Prometheus text registry + OTel adapter via
    build deps M12-DEP), OTel spans for query/storage/RPC with context
    propagation (`$comment` trace context), slog structured JSON logs with trace
    IDs, slow query log ring buffer + profiler levels off/slow/all + capped
    `system.profile` collection + per-shape aggregation (count, p50/p99, rows
    examined/returned), pprof behind admin auth, HELP/TYPE/histogram/gauges
    rendering; wire metrics into storage/wal/query/server where missing via
    constructor parameter (owner lanes expose hooks already).
  - **Accept:** Prometheus render golden; OTel span attributes with fake
    exporter; slowlog threshold/sampling; profiler cap; pprof auth.

- [x] **M12-10 · Admin HTTP API** · `observe-admin`
  - **Depends on:** M4-07, M12-04, M12-07, M12-09, M1-03
  - **Owns:** `internal/observe/adminapi.go`, `adminapi_test.go`
  - **Do:** `net/http` ServeMux (Go 1.22 method+path patterns) implementing
    OPERATIONS §5: collections/documents CRUD/query, indexes, aggregate/explain,
    metrics/stats, cluster status/actions, changes SSE/WS, backup/restore hooks
    (M13), advisor, audit search, profile endpoints; auth bearer/session cookie
    (`HttpOnly; Secure; SameSite=Strict`), CSRF/CORS policy, pagination,
    JSON errors, rate limits; tests via httptest with fake services/auth.
  - **Accept:** route/auth/CSRF tests; pagination; SSE stream; error shapes.
  - **Evidence:** `adminapi.go` provides `AdminServer`/`AdminService`/`EngineAdminService`, Go 1.22 route table for all OPERATIONS §5 resources (incl. pprof behind admin auth), bearer/session-cookie auth, double-submit CSRF, CORS allowlist, non-loopback TLS guard, pagination cursors, JSON error envelopes, rate limiting, mutation auditing, SSE and WebSocket change feeds; `adminapi_test.go` httptest tests cover auth/RBAC/CSRF, pagination, CRUD/actions, metrics/stats/cluster/advisor/profile/audit/users/devices/sync scopes, SSE+WS, CORS/TLS, rate limits and error shapes.

- [x] **M12-11 · Admin web UI** · `admin-ui`
  - **Depends on:** M12-10
  - **Owns:** `admin-ui/**`
  - **Do:** Static SPA (plain HTML/JS/CSS or minimal build checked in; no
    external CDN runtime requirement for offline) with pages: collections/
    documents browser, index manager, aggregation runner, change stream tail,
    cluster/replica/shard status, query profiler, backup/restore, advisor,
    audit search; auth login/session flow; served by admin API; `admin-ui/README`.
  - **Accept:** pages load against running server (documented manual/Playwright
    smoke); no XSS injection of doc content; README.
  - **Evidence:** `admin-ui/{index.html,app.js,api.js,dom.js,styles.css}` zero-build static SPA covering collections/documents CRUD+query, index manager, aggregation/EXPLAIN, SSE change tail, cluster status/actions, profiler, backup/restore, advisor, audit search/verify, stats/metrics; session cookie+CSRF/bearer login/logout flow; strict CSP and DOM builder inserting all document/API content via textContent (no innerHTML/eval); README documents serving/manual/Playwright smoke; `smoke.mjs` Playwright script; `node --test admin-ui/test/*.test.mjs` 6 tests pass (DOM XSS safety, static sink/CDN scan, CSRF/bearer client, SSE parser).

- [x] **M12-12 · AI-native features (off by default)** · `observe-ai`
  - **Depends on:** M4-03, M4-07, M12-10
  - **Owns:** `internal/observe/advisor.go`, `regression.go`, `nlquery.go`, tests
  - **Do:** Index advisor (query shape normalization, candidate generation
    single/compound equality+sort/multikey, benefit simulation via stats,
    unused/duplicate detection using index usage counters, opt-in auto-approve
    via online build), query regression detection (baseline per shape+namespace
    p50/p99/plan hash, abrupt shift alerts webhook/audit), NL→MQL/SQL
    (provider interface + OpenAI-compatible/Ollama HTTP adapter, schema sampler
    redacted/sampled, validation parse+EXPLAIN cost guard, read-only/confirm
    flow, audit, cache; never execute `$where` or writes unconfirmed); feature
    flag off by default + config validation; tests with mock provider.
  - **Accept:** advisor recommends expected index on synthetic workload;
    regression detects injected shift; NL mock provider validation/rejection;
    disabled by default; no secrets/encrypted fields in schema context.
  - **Evidence:** `internal/observe/advisor.go` (AIConfig master/per-feature flags off by default with validation, query shape normalization, single/compound ESR equality+sort+range/multikey/covering/reorder candidates, selectivity benefit simulation via stats, unused/duplicate drop recommendations, versioned apply/reject/auto-approve online applier + audit), `regression.go` (per namespace+shape baseline p50/p99/plan hash windows, plan/latency/rows alerts, WebhookNotifier, auto-update, audit/metrics hooks), `nlquery.go` (NLProvider + OpenAI-compatible/Ollama HTTPProvider, redacted SchemaSampler excluding sensitive/encrypted fields, schema-epoch cache, parse+EXPLAIN cost guard, `$where`/write rejection, read-only/confirm execution flow, audit). Tests TestAdvisorDisabledByDefaultAndConfigValidation, TestAdvisorRecommendationsCompoundSingleMultikeyAndCovering, TestAdvisorUnusedDuplicateDropAndAutoApproveApplyReject, TestRegressionDisabledByDefaultAndConfigValidation, TestRegressionDetectsInjectedPlanLatencyRowsShift, TestRegressionAutoUpdateAutoBaselineAndWebhookNotifier, TestNLQueryDisabledByDefaultAndConfigValidation, TestSchemaSamplerRedactsSecretsAndEncryptedFields, TestNLQueryTranslateCachesAuditsAndRedactsPrompt, TestNLQueryValidationRejectionsAndConfirmFlow, TestHTTPProviderOpenAIOllamaAndErrors pass `-race`.

- [x] **M12-13 · Semantic result cache** · `query-explain`
  - **Depends on:** M4-07, M12-12
  - **Owns:** `internal/query/cache.go`, `semantic_cache.go` (new), `semantic_cache_test.go`
  - **Do:** Semantic cache keyed by embedded query text similarity threshold
    with tenant/collection isolation, explicit invalidation, feature flag off by
    default, byte budget; tests with fake embedder.
  - **Accept:** hit within threshold, miss outside/tenant isolation; invalidation.
  - **Evidence:** SemanticCache with Embedder, cosine threshold, tenant/collection isolation, explicit invalidation, byte-budget LRU, off by default; Facade.Semantic hook. Tests TestSemanticCacheDisabledByDefault, TestSemanticCacheHitWithinThresholdAndMissOutside, TestSemanticCacheTenantAndCollectionIsolation, TestSemanticCacheInvalidation, TestSemanticCacheByteBudgetEvictsLRU.

- [x] **M12-14 · Security integration acceptance** · `security-acceptance`
  - **Depends on:** M12-01..M12-08, M12-16
  - **Owns:** `internal/security/acceptance_test.go`, `internal/server/security_test.go`
  - **Do:** Encrypted-index queries match plaintext; audit chain verify;
    bypass tests fail-safe across wire/admin/sync paths; cluster transport
    mTLS rejects removed node; admin token/cookie flags; AI features disabled
    without config; secure defaults e2e.
  - **Accept:** full matrix under `-race`.
  - **Evidence:** Acceptance matrix tests in internal/security/acceptance_test.go and internal/server/security_test.go: deterministic encrypted-index equality matches plaintext index, audit chain/anchor tamper detection, wire/REST/admin-token/revoked-key fail-closed bypasses, doc policy + sync scope policy tenant isolation and scope_exit, cluster transport mTLS rejecting rotated-out CA node while valid member delivers RPCs, admin token Argon2id hash + Secure/HttpOnly/Strict cookie flags, AI disabled by default and opt-in provider validation, non-loopback secure defaults + existing-users auth e2e + loopback first-admin window; tests TestAcceptanceEncryptedIndexQueriesMatchPlaintext, TestAcceptanceAuditChainVerifyAndTamper, TestAcceptanceWireBypassFailsClosed, TestAcceptanceAdminAndRESTBypassFailsClosed, TestAcceptanceSyncAndDocPolicyBypassFailsClosed, TestAcceptanceClusterTransportMTLSRejectsRemovedNode, TestAcceptanceAIFeaturesDisabledWithoutConfig, TestSecurityAdminTokenCookieFlagsAndAIDefaults, TestSecuritySecureDefaultsE2EAndWireAuthBypass (all under -race).

- [x] **M12-15 · Optional REST / SQL wire / Redis shims (P3)** · `protocol-misc`
  - **Depends on:** M5-07, M4-08
  - **Owns:** `internal/protocol/rest.go`, `sql.go`, `redis.go`, tests
  - **Do:** Per REST_API.md (net/http handlers over Engine seam, relaxed/
    extended JSON, SSE changes, auth bearer), pgwire (startup/simple+extended
    query/SCRAM auth/row description/data rows/errors SQLSTATE mapping), optional
    Redis RESP2/RESP3 shim (SET/GET/TTL/HASH/LIST/ZSET subset). Deferred unless
    demanded; implement in listed order.
  - **Accept:** doc examples per protocol tested with minimal client.
  - **Evidence:** Optional wire shims in internal/protocol/{rest.go,sql.go,redis.go}: REST data API over Engine seam (CRUD/query/cursor pagination/aggregate/indexes/collections/stats/schema/SSE changes, relaxed/extended JSON, bearer auth, CORS, ETag/If-Match, Idempotency-Key, ETag/idempotency cache, status/error mapping); pgwire v3 subset (startup/SSLRequest refusal/trust/cleartext/SCRAM-SHA-256 auth, simple+extended Parse/Bind/Describe/Execute/Sync/Close, text rows, SQLSTATE mapping, SQL SELECT/aggregate/DML over Engine with params); RESP2/RESP3 shim (HELLO negotiation, AUTH/NOAUTH, SET/GET/TTL/expiry strings, hashes, lists, sorted sets, pipelining, inline commands). Tests: TestRESTDocumentsCRUDAndErrors, TestRESTQueryPaginationAggregateIndexesAndSchema, TestRESTAuthCORSChangesSSEAndStream, TestSQLWireSimpleQueryAggregateAndDML, TestSQLWireExtendedQueryAndParams, TestSQLWireAuthenticationSSLRequestAndSCRAM, TestRESP2StringsExpiryAndPipelining, TestRESP2StringsExpiryCorrect, TestRESPHashListZSetSubset, TestRESP3HelloAuthAndConcurrency; `go test ./internal/protocol`.

- [x] **M12-16 · Protocol integration: auth commands, RBAC, audit hooks** · `protocol-dispatch`
  - **Depends on:** M5-07, M12-05, M12-04, M12-07, M12-01
  - **Owns:** `internal/protocol/handlers_security.go` (new), `handlers_security_test.go`
  - **Do:** Wire createUser/updateUser/dropUser/usersInfo/grantRoles/
    revokeRoles commands to security auth; enforce RBAC/ABAC per command +
    namespace via Engine/authorizer interface; audit events on auth success/
    failure/DDL/admin; connection TLS config from security-tls; hello
    `saslSupportedMechs`; tests with fake authz/audit.
  - **Accept:** unauthorized commands return 13/labels; user commands work
    with M5 user store/SCRAM; audit entries emitted; TLS handshake.

- [x] **M12-DEP · Build deps for M12** · `build`
  - **Depends on:** —
  - **Owns:** `go.mod`, `go.sum`
  - **Do:** Add `golang.org/x/crypto` (argon2/hkdf), OTel packages if used
    (`go.opentelemetry.io/otel` + sdk/exporters) and Prometheus client optional
    (hand-rolled text exposition acceptable if network limited); pin versions.
  - **Accept:** `go build ./...` clean; versions recorded.
  - **Evidence** Pinned `golang.org/x/crypto v0.55.0` for Argon2id. `go mod verify` and `go build ./...` passed.

---

## M13 — Backup, PITR, upgrades, production readiness · P1

- [x] **M13-01 · Backup manifest + full backup** · `backup-core`
  - **Depends on:** M1-15, M1-16, M2-08, M7-02
  - **Owns:** `internal/backup/backup.go`, `backup_test.go`
  - **Do:** Manifest checksummed JSON (format_version, backup_id, created,
    cluster_time, checkpoint_lsn, incremental/base_backup_id, include_indexes,
    file entries path/size/SHA-256, purge log checkpoint, encryption metadata);
    `Create(dataDir, backupDir, includeIndexes, incremental)`: pin MVCC snapshot
    S, copy manifests + hot/warm/cold files + WAL up to checkpoint while writers
    continue (copy-on-write or history-protected file copy; document method),
    indexes optional; incremental changed files/WAL segment range since base;
    atomic manifest write; crash-safe; tests with concurrent writers and
    consistent snapshot verification.
  - **Accept:** backup opens cleanly; files/checksums complete; incremental
    restores to base+inc; concurrent writes don't corrupt backup; crash during
    backup leaves no invalid manifest.
  - **Evidence:** Checksummed backup manifest, full/incremental changed-file capture + base chain restore, stable concurrent reads, atomic manifest, Verify/Load; tests full/index/checksum/crash/concurrent/incremental chain.

- [x] **M13-02 · Restore & verify** · `backup-core`
  - **Depends on:** M13-01
  - **Owns:** `internal/backup/backup.go`, `restore_test.go`
  - **Do:** `Verify(backupDir)` recomputes every SHA-256/size; `Restore`
    verifies manifest+files before swapping, refuses non-empty dataDir unless
    force, stages to temp dir + atomic rename/swap, deterministic index rebuild
    option (if indexes omitted/corrupt), restore purge records replay hook;
    backup rotation drops backups containing purged data within configured
    retention; legal hold policy recorded; crash during restore safe.
  - **Accept:** corrupt file refuses restore; overwrite protection; restored
    state equals live snapshot byte/data-equivalent; index rebuild identical;
    crash mid-restore safe.

- [x] **M13-03 · Point-in-time recovery** · `backup-core`
  - **Depends on:** M13-02, M8-06
  - **Owns:** `internal/backup/pitr.go` (new), `pitr_test.go`
  - **Do:** Replay WAL (single node) / oplog (cluster) from backup checkpoint
    LSN to target cluster time inclusive, idempotent, stop at target; clear
    errors for target before backup or beyond available log; purge records
    replayed after restore so purged data can't resurrect; backup encryption
    key integration; tests byte-equivalent state at target, out-of-range
    errors.
  - **Accept:** PITR to arbitrary times between writes equals reference;
    idempotent replay twice; purge survival; errors.
  - **Evidence:** `internal/backup/pitr.go` (+ backup.go Create/Restore/Verify support): WAL and oplog archive PITR from checkpoint LSN to inclusive target cluster time, idempotent replay, before-backup/beyond-log validation errors, purge-log replay after restore/PITR with tombstone above target preventing resurrection, AES-256-GCM backup key integration, atomic staged restore. Tests TestBackupRestoreVerifyAndPITR, TestPITROplogArchive pass `-race`.

- [x] **M13-04 · Cluster-wide backup/restore** · `backup-core`
  - **Depends on:** M13-03, M9-06
  - **Owns:** `internal/backup/cluster.go` (new), `cluster_test.go`
  - **Do:** Global snapshot across shards/Raft groups (cluster time + per-shard
    checkpoint LSN/index), include Raft config/membership + snapshot metadata,
    restore into single node or cluster, bump `incarnation` so sync clients get
    `server_restored` resync; tests with in-process multi-shard fake.
  - **Accept:** cluster backup/restore consistent; membership/config restored;
    incarnation bump.
  - **Evidence:** `internal/backup/cluster.go` cluster manifest + per-shard backups, restore to cluster layout or merged single node, incarnation bump on restore/PITR; covered by `TestAcceptanceShardedRestoreAndPITRMatchLiveSnapshot` and `TestAcceptanceClientsResyncOnIncarnationBump`, plus `cluster_test.go` (`TestClusterBackupRestoreMembershipConfigAndIncarnationBump`, `TestClusterVerifyDetectsTampering`).

- [x] **M13-05 · Format versions & rolling upgrades** · `backup-core`
  - **Depends on:** M13-02
  - **Owns:** `internal/backup/format.go` (new), `format_test.go`
  - **Do:** Format version gate helpers for manifest/backup/index/on-disk
    formats accepting current and N-1; feature gate flags; upgrade marker and
    rollback procedure test harness N→N+1→rollback with old reader rejecting
    unknown newer version with clear error; tests.
  - **Accept:** N-1 accepted, N+1 rejected clearly; rollback procedure test
    passes; feature gates.
  - **Evidence:** Format gates for manifest/backup/index/on-disk (current and N-1), feature flags requiring cluster minima, upgrade marker, RollbackUpgrade and RunUpgradeRollbackHarness. Tests TestFormatGatesAcceptNMinusOneAndRejectNewer, TestOldReaderRejectsNewerFormatClearly, TestFeatureGatesRequireClusterMinimum, TestUpgradeMarkerRoundTripAndRollbackHarness.

- [x] **M13-06 · CLI backup/restore/doctor + migration tooling** · `cli`
  - **Depends on:** M13-02, M13-05, M2-13
  - **Owns:** `internal/cli/cli.go`, `repl.go`, `cmd/mkdocument/main.go`, `cli_m13_test.go`
  - **Do:** Wire `backup`/`restore`/`pitr` commands (flags per OPERATIONS),
    `doctor` full corruption detection + recovery recommendation (manifest
    verify, index verify/rebuild hint, WAL tail check, report), `migrate
    --from-mongodump`/BSON import mapping (indexes/schema). Tests CLI e2e.
  - **Accept:** backup→restore→query via CLI; doctor detects corrupted file
    with recommendation; migration fixture.

- [x] **M13-07 · Operations, runbooks, migration docs** · `docs`
  - **Depends on:** M13-06
  - **Owns:** `docs/OPERATIONS.md`, `docs/README` links, `docs/MIGRATION.md` (new), `README.md`
  - **Do:** Deployment guide, capacity/memory tuning (`MemoryBudgetBytes`,
    GOMEMLIMIT, cache sizing), runbooks (disk full, OOM, corruption, failover,
    restore), SLOs/dashboards, MongoDB migration guide (`mongodump`/BSON import,
    index/schema mapping), upgrade/rollback procedure, backup/purge retention
    procedure; update plans/status.
  - **Accept:** docs cross-links resolve; commands match CLI `--help`.
  - **Evidence:** OPERATIONS §§9–13 (deployment, memory tuning, runbooks, dashboards, upgrade/rollback, backup/purge retention); new MIGRATION.md and docs/README.md; README links; CLI table matches `mkdocument --help`.

- [x] **M13-08 · Backup/PITR/upgrade acceptance** · `backup-acceptance`
  - **Depends on:** M13-06, M13-04
  - **Owns:** `internal/backup/acceptance_test.go`
  - **Do:** Single-node + sharded restore/PITR byte-equivalent live snapshot;
    purge survives restore; crash during backup/restore; rolling upgrade test
    N→N+1→rollback; `mkdocument doctor` corruption detection; clients resync on
    incarnation bump.
  - **Accept:** all pass `-race`.
  - **Evidence:** `internal/backup/acceptance_test.go` — TestAcceptanceSingleNodeRestoreAndPITRMatchLiveSnapshot, TestAcceptanceShardedRestoreAndPITRMatchLiveSnapshot, TestAcceptancePurgeSurvivesRestore, TestAcceptanceCrashDuringBackupAndRestore, TestAcceptanceRollingUpgradeRollback, TestAcceptanceDoctorDetectsCorruption, TestAcceptanceClientsResyncOnIncarnationBump; `go test ./internal/backup -race`.

---

## M11-DEP / M11b notes (optional)

M11b (CouchDB compat) is **P2/stretch**, tracked as M11-11 above. Treat it as
deferrable until native sync (M11-04..M11-10) passes acceptance.

---

## 3. Audit follow-up tasks (merged 2026-12-30)

These tasks close the gaps documented in [PLAN_AUDIT.md](PLAN_AUDIT.md) (G1–G25).
They are part of this plan and have the same DoD/contract as §0. Lanes listed in
§1.1 are extended as follows; new lanes are owned exclusively by the tasks
below (each task owns all its listed files).

All lanes/tasks below are merged into §1.1 (no separate lane table); new lanes
are listed there. `M2-17` lives in `doc-catalog`.

Additional tasks added to existing lanes (appended to those lanes' queues):
`storage-engine` += M1-25; `build` += M2-DEP, M1-29; `cli` += M2-19;
`security-auth` += M5-15; `server-runtime` += M5-16; `shard-router` += M9-09.

- [x] **M1-25 · Node-level WAL & multi-collection atomic commit** · `storage-engine`
  - **Depends on:** M1-12, M1-13, M1-14, M1-20, M1-21
  - **Owns:** `internal/storage/disk.go`, `docstore.go`, `internal/txn/walcommit.go` (new), `disk_wal_test.go`, `internal/txn/walcommit_test.go`
  - **Do:** Complete the §0 decision 4 node-level WAL integration: committed
    batches may span collections (M1-12 already writes node-level segments and
    `Record.CollectionID`). Implement **global checkpoint coordination**:
    capture global LSN, flush/fsync every collection up to it, persist each
    collection's manifest `checkpoint_lsn` atomically, then allow WAL segment
    deletion **only when every collection manifest's `checkpoint_lsn` covers the
    segment's max LSN** (segments with any lagging collection are retained);
    recovery replays committed batches atomically across collections and
    advances each collection's applied LSN idempotently. Expose `IndexRecoveryHook` interface for M3-10; `DocStore`
    methods accept transaction/commit context. Do not reimplement M1-12 segment
    code; own cross-collection commit/recovery/checkpoint coordination + tests.
  - **Accept:** crash matrix at every boundary (before WAL fsync, after WAL
    fsync before apply, partial apply across collections, after apply before
    manifest) — two-collection transaction is all-or-nothing; recovery replays
    each committed batch exactly once; reopen after crash yields consistent
    snapshots; group commit still batches across collections; WAL segment
    deletion never drops records needed by a collection whose manifest
    checkpoint lags (mixed-lag test).

- [x] **M1-26 · Disk-space guard, reserved WAL headroom, ENOSPC handling** · `storage-space`
  - **Depends on:** M1-02, M1-04
  - **Owns:** `internal/storage/space.go`, `space_test.go`
  - **Do:** Implement `SpaceGuard` with configurable reserved headroom
    (`Config.ReservedDiskBytes`, default e.g. 128 MiB or 5% of volume), free-space
    probe, pre-write reservation for WAL segments/large allocations, ENOSPC /
    EDQUOT / short-write mapping to `core.KindStorageFull`; pause background
    maintenance when low; allow reads/checkpoint to free space; expose
    `Stats`/metrics. Define the `SpaceGuard` interface used by WAL writer,
    DiskEngine writes, spill, and compaction; those lanes depend on M1-26 and
    call `Reserve`/`Release`/`Stats` (no edits to their files from this task).
  - **Accept:** fake bounded filesystem/fault injection: write fails with
    `KindStorageFull` before data corruption; background jobs pause and resume;
    reserved headroom keeps checkpoint/recovery possible; config validation test.
  - **Evidence:** SpaceGuard free-space probe hook (df default, works cross-compiled), Reserve/Release/Stats/SetWALReserve, headroom+pause/resume hysteresis, ENOSPC/EDQUOT/short-write MapStorageError -> KindStorageFull, config validation; tests TestSpaceGuardReserveReleaseAndBackgroundPause, TestSpaceGuardConcurrencyAndFaultInjection, TestMapStorageErrorAndConfigValidation, TestSpaceGuardDefaultProbeRealFilesystem.

- [x] **M1-27 · Decimal128 arithmetic & numeric promotion** · `core-decimal`
  - **Depends on:** M1-01
  - **Owns:** `internal/core/decimal.go`, `decimal_test.go`
  - **Do:** Implement `Decimal128` (16-byte BID or IEEE 754 decimal128)
    parse/string/compare, add/sub/mul/div with 34-digit precision, rounding
    half-even, NaN/Inf/-0/overflow semantics, and a documented numeric
    promotion table for Int32/Int64/Double/Decimal128 used by updates and
    aggregation (`$inc/$mul/$sum/$avg`, `$toDecimal`). Keep `Value` integration
    minimal (helpers callable by update/aggregation). Tests against MongoDB
    reference vectors.
  - **Accept:** arithmetic/rounding/overflow/NaN vectors; promotion table tests;
    no precision loss in comparison/encoding round-trips.
  - **Evidence:** Decimal128 BID parse/string/compare, add/sub/mul/div with 34-digit round-half-even, NaN/Inf/-0/overflow/underflow, numeric promotion helpers NumericAdd/Sub/Mul/Div/Avg/ToDecimal; tests TestDecimal128ParseStringAndPreservation, TestDecimal128CompareAndValueIntegration, TestDecimal128ArithmeticVectors, TestDecimal128RoundingAndOverflow, TestDecimal128Components, TestDecimal128PromotionTable.

- [x] **M1-28 · VFS abstraction for OS / memory / WASM** · `storage-vfs`
  - **Depends on:** —
  - **Owns:** `internal/storage/vfs.go`, `vfs_os.go`, `vfs_mem.go`, `vfs_test.go`
  - **Do:** Define a small `VFS`/`File` interface (Open/Create/ReadAt/WriteAt/
    Sync/Truncate/Close/Stat/Rename/Remove/ReadDir/MkdirAll/fsyncDir/Lock) with
    OS implementation (build-tagged for `syscall.Flock`), in-memory
    implementation for tests/WASM scaffolding, and a browser adapter hook
    (OPFS/IndexedDB) for M11-01, plus a conformance suite both implementations
    pass. This task owns only `vfs*.go`; PagedFile/HotTier/Manifest/WAL tasks
    depend on M1-28 and take `VFS` from the start (no later refactor edits).
    Add `GOOS=js GOARCH=wasm` compile target note/build check.
  - **Accept:** OS and memory VFS pass same conformance suite; lock conflict
    works (or deterministic error on unsupported platforms); `GOOS=js
    GOARCH=wasm go build ./internal/storage` compiles with memory VFS; no perf
    regression on hot read path (bench smoke).
  - **Evidence:** OSVFS (flock on unix) + MemVFS + BrowserVFSFactory hook; tests
    TestVFSConformance (os+mem), TestMemVFSDirectoryRename, TestBrowserVFSHookUnsupported,
    BenchmarkOSVFSReadAt/BenchmarkMemVFSReadAt; GOOS=js GOARCH=wasm build clean.

- [x] **M1-29 · Benchmark regression gate & baseline plumbing** · `build`
  - **Depends on:** M1-24
  - **Owns:** `scripts/bench-compare.sh`, `bench/results/README.md`, `.github/workflows/bench.yml`
  - **Do:** Implement script comparing two results JSON sets with benchstat/
    median thresholds from BENCHMARKS §4 (>5% throughput or >10% p99 regression,
    p<0.05 across 5 runs), baseline storage/format and failure exit code; wire
    local `scripts/check.sh` optional `--bench`? (do not slow default check);
    workflow runs reference-container bench (documented runner requirement);
    document baseline update procedure.
  - **Accept:** fixture comparison tests (regression detected/clean exit 0);
    script works without network; results JSON schema validated.
  - **Evidence:** Local gate implemented in `scripts/bench-compare.sh` (schema
    validation, >5% throughput / >10% p99 median regressions, p<0.05
    Mann-Whitney across 5 runs, `--self-test` fixtures) with baseline procedure
    in `bench/results/README.md`; `go test -race ./bench/results` and
    `scripts/bench-compare.sh --self-test` pass. `.github/workflows/bench.yml`
    runs the fixture/schema checks on PRs and the 5-run gate on a self-hosted
    reference container (1 vCPU / 1 GiB Linux NVMe).

- [x] **M1-30 · Workload loader + runner interface for CMS/Reddit/logging** · `bench-workloads`
  - **Depends on:** M1-24
  - **Owns:** `bench/workloads/workloads.go`, `workloads_test.go`, `runner.go` (new)
  - **Do:** Parse and validate the three JSON workload specs (`cms.json`,
    `reddit.json`, `logging_analytics.json` — embedded via `go:embed` and
    loadable by name), validate required fields/weights/operations/collections/
    indexes; define runner interface (parameter substitution hook, operation
    execution callback, result collector) and weighted mix selection helper
    using seed; no engine dependency yet. Integrate into `bench/` docs and
    xrefs in BENCHMARKS §5.
  - **Accept:** `Load`/`LoadEmbedded` tests parse all three files, validate
    weights >0, non-empty collections/operations, reject malformed specs;
    deterministic mix selection test.

- [x] **M2-DEP · Build dep: `golang.org/x/text` for collation** · `build`
  - **Depends on:** —
  - **Owns:** `go.mod`, `go.sum`
  - **Do:** Add `golang.org/x/text` pinned version; verify `CGO_ENABLED=0 go
    build ./...`.
  - **Accept:** module checksum present; build clean.
  - **Evidence:** golang.org/x/text v0.45.0 pinned in go.mod with go.sum checksum; CGO_ENABLED=0 go build ./... passes (all packages build clean).

- [x] **M2-15 · Collation engine & wiring** · `collation`
  - **Depends on:** M1-01, M2-DEP
  - **Owns:** `internal/collation/collation.go`, `collation_test.go`
  - **Do:** Implement documented collation subset (`locale`, `strength`,
    `caseLevel`, `caseFirst`, `numericOrdering`, `alternate`, `maxVariable`,
    `normalization`, `backwards`) via `x/text/collate` or deterministic
    sort-key generator; canonical sort keys stable across processes; compare;
    integration contract for filters/sort/group/distinct/index key encoding and
    unique index equality (simple binary default). This task owns only
    `internal/collation/*`; M2-04, M2-06, M3-01 depend on M2-15 and consume it
    (no edits to their files from this task). Document supported locales and
    unsupported options in COMPATIBILITY (docs lane).
  - **Accept:** golden sort-key fixtures; equality/ordering matches MongoDB for
    documented subset; index range/equality tests with collation; unsupported
    options return clear validation errors.
  - **Evidence:** x/text/collate-backed Collation Parse/Validate/SortKey/Compare/Hash/EncodeStringKey with locale allowlist and clear errors for unsupported caseFirst/maxVariable/locale, mutex-serialized cached collators for race safety; tests TestParseValidDefaultsAndOptions, TestParseAndValidateRejectsUnsupportedOptions, TestSortKeyGoldenFixtures, TestCollationOrderingMatchesDocumentedSubset, TestSortKeyStableAndHashGrouping, TestIndexEqualityAndRangeWithCollation, TestCollationConcurrentRace.

- [x] **M2-16 · System/reserved namespaces registry & validation** · `core-namespaces`
  - **Depends on:** M1-02
  - **Owns:** `internal/core/namespaces.go`, `namespaces_test.go`
  - **Do:** Define reserved DBs (`admin`, `local`, `config`), system collections
    (`local.oplog.rs`, `config.*`, `_sync_scopes`, `system.profile`,
    `system.users`, `encryption.__keyVault`, sessions/idempotency, purge log),
    helpers `IsSystemDatabase/IsSystemCollection/IsReservedCollection`,
    namespace name validation (length, forbidden chars `/. "$*<>:|?`, NUL),
    user-visible/DDL-protection rules metadata; tests. Wire enforcement into
    catalog M2-08/DDL and protocol later.
  - **Accept:** naming validation table vs MongoDB rules; reserved namespace
    classification tests; existing valid names accepted.
  - **Evidence:** Reserved DB/collection registry (admin/local/config/encryption + system collections), classification/policy metadata, namespace name validation per MongoDB rules; tests TestValidateDatabaseName, TestValidateCollectionName, TestReservedNamespaceClassification.

- [x] **M2-17 · DDL crash recovery & orphan data GC** · `doc-catalog`
  - **Depends on:** M1-25, M1-20, M1-28
  - **Owns:** `internal/doc/ddlrecover.go`, `ddlrecover_test.go`, `internal/doc/catalog.go` (recovery hook only — serialized after M2-08 in this lane)
  - **Do:** Make DDL WAL records source of truth; startup reconciliation between
    catalog, per-collection manifests (epoch/collection ID), directory tree and
    temp files: complete or roll back create/drop/rename/collMod based on WAL;
    delete orphan collection dirs/tmp manifests; idempotent, resumable, logged
    with metrics. Tests crash at every DDL step.
  - **Accept:** crash-matrix for create/drop/rename/collMod leaves no orphan or
    half-visible collection; catalog epoch monotonic; reopen deterministic.
  - **Evidence:** WAL reconciliation, staged renames, and orphan cleanup tested.

- [x] **M2-18 · Limits catalog enforcement** · `core-limits`
  - **Depends on:** M1-02
  - **Owns:** `internal/core/limits.go`, `limits_test.go`
  - **Do:** Centralize hard limits from OPERATIONS §2 (BSON nesting depth 100,
    field name ≤1 KiB, max doc size, aggregation pipeline stage ≤1000, `$facet`
    sub-pipelines ≤16, maxWriteBatchSize, max message 48 MB, max array elements,
    index key ≤1024 B incl. compound) as constants/helpers with enforcement
    points documented; add validation helpers used by codec/filter/aggregation/
    index-manager/protocol; tests table per limit and clear errors. This task
    owns only `internal/core/limits.go`; M2-01, M2-04, M3-01, M3-05, M4-02,
    M5-02 depend on M2-18 and call its validators (no edits to their files).
  - **Accept:** every OPERATIONS §2 limit has a unit test; no off-by-one;
    error kinds/messages deterministic.
  - **Evidence:** Centralized OPERATIONS §2 limits constants + deterministic validators for docs/depth/fields/arrays/index keys/compound indexes/aggregation/facet/write batch/message/filter/projection/sync/txn/buckets/collections/cursors; tests TestLimitsCatalogBoundaries, TestLimitHelperErrorsDeterministic, TestOperationDefaultsCatalog.

- [x] **M2-19 · Migration fidelity fixtures (`mongodump`/`mongoexport`)** · `cli`
  - **Depends on:** M2-13
  - **Owns:** `internal/cli/migrate.go`, `migrate_test.go`, `internal/cli/testdata/**`
  - **Do:** Support documented `mongodump` archive/BSON subset (multiple
    collections/DBs, metadata/options, compression if easy) and `mongoexport`
    JSON/CSV options; map indexes/options (collation, partial, sparse, TTL,
    text weights, wildcard, hidden), validators, time-series options; checked-in
    fixture generated from MongoDB 7/8; round-trip import tests + fidelity
    report.
  - **Accept:** fixture imports with matching doc counts/types/indexes;
    unsupported archive features return clear error; BSON/JSON round-trip
    byte/type fidelity.

- [x] **M3-09 · MVCC index visibility, version GC, unique reservations** · `index-mvcc` — tests: self
  - **Depends on:** M3-02, M1-16
  - **Owns:** `internal/index/visibility.go`, `unique.go`, `visibility_test.go`
  - **Do:** Pin index entry model (normative): every entry carries
    `(Key, DocID, Version)` (version = DocRef.Version); snapshot scan returns
    entries with `Version <= snapshot`, deduped to the newest visible entry per
    DocID, then validates against doc/history at that snapshot; index GC removes
    entries below `SafeGCTs()`/retention watermark. Implement unique reservation:
    in-flight insert reserves unique key in transaction scope/lock manager,
    duplicate against committed current version or another reservation returns
    `KindDuplicateKey`; abort releases; commit promotes. Expose interfaces
    consumed by M3-05 (index manager) and M4-05 (IndexScan); this task does not
    edit their files (M3-05/M4-05 depend on M3-09 and wire them).
  - **Accept:** snapshot read after in-place update returns old indexed value;
    concurrent unique insert stress returns exactly one success under `-race`;
    GC respects active snapshot; deleted/relocated docs consistent.

- [x] **M3-10 · Index crash consistency, WAL replay, verify-or-rebuild** · `index-recovery`
  - **Depends on:** M3-05, M3-09, M1-25, M1-14
  - **Owns:** `internal/index/recovery.go`, `recovery_test.go`
  - **Do:** Pin commit protocol: index delta records (`RecIndexOp`) are in the
    same node WAL batch as data mutations; recovery replays index deltas in
    commit order idempotently; startup `VerifyOrRebuild` checks index header
    (format/epoch/entry count/CRC), replays WAL tail or rebuilds from collection
    data deterministically if corrupt/missing; index header records format/epoch
    and the collection manifest inventory (frozen in M1-08) references the index
    epoch. This task provides the callback registered through M1-20's
    `IndexRecoveryHook` (no edits to storage-engine files).
  - **Accept:** kill after WAL fsync/before data apply/between data & index apply/
    torn index page → index equals reference rebuild; no stale entries after
    reopen; rebuild deterministic and resumable.
  - **Evidence:** CRC32C index file format, VerifyOrRebuild, idempotent WAL delta replay with version tombstones, deterministic resumable RebuildIndexFile, index recovery hook with manifest epoch/inventory; tests cover torn page, WAL, hook, resume.

- [x] **M4-10 · Query spill-file lifecycle & quotas** · `query-spill`
  - **Depends on:** M1-02, M1-26
  - **Owns:** `internal/query/spill.go`, `spill_test.go`
  - **Do:** `SpillManager`: temp dir config (`Config.SpillDir` default under data
    dir/tmp), per-query/per-server byte quota, `allowDiskUse:false` enforcement,
    file create/cleanup on close/cancel/crash startup GC of stale spill dirs,
    optional at-rest encryption hook when encryption enabled, ENOSPC →
    `KindStorageFull` (via `SpaceGuard`), metrics. This task owns `spill.go`
    only; M4-05 and M4-06 depend on M4-10 and use `SpillManager` for spilling
    sorts/groups (no edits to executor/aggregate from this task).
  - **Accept:** spill file removed on success/error/cancel; stale dirs cleaned
    on startup; quota/disk-full errors typed; allowDiskUse false blocks spill;
    no plaintext spill when encryption enabled (hook test).
  - **Evidence** `TestSpillQuotasCleanupAndCancellation` and `TestSpillEncryptionGuardAndStartupGC` cover per-query and total quotas, disabled disk use, encrypted readback, cancellation, disk-full typing, metrics, and crash cleanup.

- [x] **M5-15 · First-admin bootstrap & auth enablement flow** · `security-auth`
  - **Depends on:** M5-11
  - **Owns:** `internal/security/auth.go`, `auth_test.go`
  - **Do:** Define canonical persistent user store from M5 onward (system
    collection `admin.system.users` with file fallback for embedded; no
    migration gap to M12-05), bootstrap states: loopback auth optional by
    default; non-loopback requires auth+TLS; first admin created via localhost
    exception window or CLI `mkdocumentd --create-user`/`mkdocument user create`; refuse
    startup without users if auth enforced; `authzEpoch` init. Document in
    SECURITY/OPERATIONS (docs lane).
  - **Accept:** first-admin creation paths; second user creation blocked except
    authenticated admin; non-loopback without admin fails; embedded auth path;
    restart persists.
  - **Evidence:** Canonical admin.system.users UserCollection seam + users.json fallback, AuthzEpoch init/persist/increment, EvaluateBootstrap/AuthBootstrap localhost window + non-loopback TLS/admin enforcement + insecure override state, admin-gated CreateUser, BootstrapAdminOffline CLI first-admin; tests TestAuthBootstrapLoopbackFirstAdminAndPersistence, TestAuthBootstrapNonLoopbackAndSecureDefaults, TestAuthBootstrapAdminGatedUserCreation, TestAuthBootstrapOfflineCLIAndCollectionBackend, TestAuthBootstrapConcurrentFirstAdminRace.

- [x] **M5-16 · Server connection admission & pooling layer** · `server-runtime`
  - **Depends on:** M5-09, M5-12
  - **Owns:** `internal/server/connpool.go`, `connpool_test.go`, `internal/server/runtime.go`
  - **Do:** Add explicit server-side connection/command admission: per-listener
    max connections (already `MaxConnections`), optional active-command slot
    pool with timeout/queue (port the pattern from the existing `mysqlwire`
    `ConfigurePool` — `poolSize`, `maxClients`, wait timeout, counters active/
    queued/acquired/timeouts), per-connection buffer reuse via `sync.Pool`,
    backpressure pause reads, metrics; client-side pooling remains official
    MongoDB drivers (D24). Raft peer connection pool is M8-03. Tests: cap
    enforcement, pool timeout error, no starvation/deadlock, graceful close,
    race.
  - **Accept:** concurrent connection storm respects caps; queue/timeout
    metrics; existing sessions/cursors cleaned on close; pool counters race-safe.
  - **Evidence:** CommandPool bounded active-command admission with immediate/timeout queue and active/queued/acquired/timeouts counters, BufferPool sync.Pool per-connection buffer reuse with leak tracking, Backpressure high/low-water valve pausing reads, PooledStream pooled reads with pause hook, Runtime actor-per-shard dispatch with panic isolation/context cancellation/queue depth/pool integration, connection metrics and session/cursor registry cleanup on close/shutdown, listener MaxConnections storm cap enforcement; tests TestCommandPoolLimitsAndReleases, TestCommandPoolDisabled, TestCommandPoolImmediateTimeoutWhenFull, TestCommandPoolQueueFairnessNoStarvation, TestCommandPoolContextCancellationWhileQueued, TestCommandPoolConcurrentRaceSafeCounters, TestBufferPoolReuseAndLeakTracking, TestPooledStreamBufferReuseAndBackpressure, TestBackpressureValveTransitionsAndCancel, TestRuntimeActorPanicIsolationAndCancellation, TestRuntimeCommandPoolAdmissionTimeoutMetrics, TestRuntimeGracefulShutdownDrainsAndCleansBuffers, TestRuntimeBackpressurePausesReadsAndBuffersReused, TestRuntimeConnectionStormRespectsCapsAndCursorsCleaned (under -race).

- [x] **M8-10 · Background job leadership & fencing** · `server-jobs`
  - **Depends on:** M5-12, M8-05
  - **Owns:** `internal/server/jobs.go`, `jobs_test.go`
  - **Do:** Define `Job` interface and leader-only scheduler with Raft
    term/leader-lease fencing token: jobs check token before each destructive
    batch (checkpoint, MVCC GC, vacuum/compaction, TTL, index build, tiering,
    balancer, retention, continuous refresh, purge cleanup); role-aware
    (secondary-only apply/checkpoint vs primary-only TTL/GC); stale leader
    aborts before side effects; metrics (last success, duration, failures).
  - **Accept:** leader change mid-job prevents stale leader side effects;
    partition scenario; job registration/lifecycle; no duplicate TTL deletes;
    deterministic simulation tests.
  - **Evidence:** Job/JobFunc/BatchJob interfaces, JobScheduler registration/lifecycle and role-aware leader-only/secondary-only/any scheduling, FenceToken (term/node/lease/role) with guard-backed Check() called before every destructive batch, stale-leader and expired-lease aborts before side effects, UpdateFence invalidation, per-job and aggregate metrics (runs/failures/skipped/stale aborts/last success/duration), batch timeouts and interval scheduling, ReplicaSet/Raft fence adapters; tests TestJobSchedulerRegistrationLifecycle, TestJobSchedulerLeaderChangeMidJobAbortsStaleLeader, TestJobSchedulerPartitionLeaseExpiryStopsSideEffects, TestJobSchedulerRoleAwareAndNoDuplicateTTLDeletes, TestJobSchedulerIntervalsTimeoutAndMetrics, TestFenceFromReplicaSetAdapter (under -race).

- [x] **M8-11 · Raft snapshot ↔ storage/index state-machine snapshot** · `repl-snapshot`
  - **Depends on:** M8-02, M1-25, M3-10
  - **Owns:** `internal/repl/snapshot.go`, `snapshot_test.go`
  - **Do:** Define snapshot bundle encoding (inside the existing
    `ApplyStateMachine.Snapshot()/RestoreSnapshot([]byte)` byte slice; do not
    edit `raft.go`, which is frozen by M8-02): storage checkpoint LSN + manifest
    + index manifest or rebuild marker + Raft lastIncludedIndex/lastIncludedTerm
    + config/membership; helper for idempotent apply keyed by Raft index across
    replay/follower restore; InstallSnapshot chunked streaming/throttling with
    failure cleanup; follower restores indexes deterministically.
  - **Accept:** snapshot install mid-write restores state machine exactly;
    restart with snapshot+tail applies once; index rebuild matches leader;
    corrupt/partial snapshot rejected; large snapshot chunking bounded memory.

- [x] **M9-09 · Cross-shard unique indexes & upsert semantics** · `shard-router`
  - **Depends on:** M9-01, M7-01, M3-09
  - **Owns:** `internal/shard/unique.go` (new), `unique_test.go`
  - **Do:** Pin and implement helper semantics for M9-05: unique secondary
    indexes must include shard key prefix (validator used at createIndex);
    `_id` default hashed sharding unless declared; helpers for scatter upsert
    existence check then targeted insert/update or duplicate error; concurrent
    cross-shard uniqueness enforcement via deterministic routing + per-shard
    unique check or documented rejection; tests. Router wiring lives in M9-05
    (which depends on M9-09).
  - **Accept:** cross-shard upsert no duplicate; non-shard-key unique index
    rejected with clear error; concurrent conflicting upserts under random
    routing yield one success; explain shows scatter/targeted routing.
  - **Evidence:** Shard-key prefix validation and deterministic upsert targeting tested.

---

## 4. Remaining known gaps (not yet tasked; non-blocking for M1–M5)

Tracked from the audit as P2/deferrable, but do not forget before v1:

- **G19 session/idempotency retention cleanup & quotas:** durable retryable-write
  dedup and session stores need TTL/GC, per-client caps, and metrics
  (M5-08/M7-03/M11-07 mention retention but no cleanup task).
- **G20 aggregation expression completeness vs COMPATIBILITY:** verify/assign
  `$setWindowFields`, `$densify`, `$fill`, `$lookup` `let`/pipeline variables,
  `$$ROOT`/`$$CURRENT`, and `$out`/`$merge` transactional/protocol details;
  M4-06 covers the main list only.
- **G21 backup/restore with KMS key rotation:** restoring a backup encrypted
  with an older DEK version after rotation needs explicit tests/hooks
  (M12-02/M12-03/M13-01..03).
- **G22 config reload / feature-flag lifecycle:** which config fields are
  live-reloadable vs restart-required; `SIGHUP` reload validation for retention,
  auth, TLS, sync, AI flags (docs/OPERATIONS.md).
- **G23 graceful-degradation chaos matrix:** one end-to-end suite covering disk
  full, memory budget exceeded, connection storm/backpressure, slow consumer,
  expired snapshot, leadership loss (parts exist per lane but no single gate).
- **G24 workload runner execution & dataset generators:** `bench/workloads`
  loader exists (M1-30) but actual generators/execution against the engine for
  CMS/Reddit/logging workloads need a task once engine APIs exist.
- **G25 documented limits conformance at the protocol boundary:** M2-18 unit
  tests core limits; add a wire-level conformance test proving `hello`,
  `getParameter`, createIndex, and batch writes enforce the documented limits.
- **G26 docs sync for new defaults:** OPERATIONS/SECURITY/COMPATIBILITY need the
  new `ReservedDiskBytes`, spill settings, collation subset, auth bootstrap, and
  system namespace tables (docs-lane task X-02 should include these).

## Cross-cutting: testing strategy

- **Unit + integration** per package: `go test ./... -race`.
- **Property-based** (`testing/quick` or gopter): codec round-trips, key encoding
  order preservation, B+tree invariants, CRDT convergence, history/snapshot walks.
- **Model-based / differential**: random docs + queries vs brute-force evaluator;
  protocol/BSON fuzz targets (`go test -fuzz`).
- **Fault injection**: fsync failure/short write/torn tail/disk full/process kill
  at every step; recovery invariants; snapshot lease expiry during GC.
- **Distributed**: in-process deterministic simulation harness (fake clock, message
  bus with partitions/reorder/duplicate) for Raft/sharding; Jepsen/Elle-style
  checker; offline-sync simulation (offline periods, duplicate/out-of-order
  pushes, lost acks, tombstone expiry, scope changes, CRDT convergence).
- **Performance gates**: `bench/` runs YCSB + doc + search + TS + cluster
  workloads per BENCHMARKS.md; `benchstat` significance; PR fails on >5%
  throughput or >10% p99 regression (p<0.05, 5 runs).

## Cross-cutting: performance engineering (Go)

- Allocation discipline: zero per-row allocations on hot read/write paths; arenas;
  `sync.Pool` buffers; avoid `any`/interface boxing and `map[string]any` in hot
  loops (`testing.AllocsPerRun`, `go test -gcflags=-m`, pprof).
- Actor-per-shard ownership (D6): no shared data locks on hot write path; channel
  hop only; measure actor serialization; optional read-lock snapshot fast path.
- `bufio.Writer` + `net.Buffers` batched wire writes; `SO_REUSEPORT` listeners;
  pooled buffers.
- I/O: pread/pwrite (via `os.File.ReadAt/WriteAt` or `golang.org/x/sys/unix`)
  for data files; flock for the data dir; no mmap by default (D18); io_uring
  only via a wrapper if measured as a clear win.
- Memory: `GOMEMLIMIT` ≈ 85% of cgroup limit, budgets from `MemoryBudgetBytes`,
  `GOGC` recorded; no unbounded caches.
- Profile every milestone (`go tool pprof` CPU/heap/mutex/block, `benchstat`);
  keep `bench/RESULTS.md`. Go assembly/SIMD only behind build tags when profiles
  justify it.

## Open decisions (revisit as data arrives)

1. Raft: hand-rolled package vs `hashicorp/raft` / `etcd/raft` (M8 start;
   hand-rolled by default for multi-raft control).
2. Vector index defaults: HNSW vs IVF-PQ by corpus size/memory (M6 measurements).
3. BSON codec: hand-rolled (chosen for allocation limits; M2-01).
4. `$regex` engine: RE2 (decided) — revisit PCRE2 behind build tag only if
   compatibility reports demand it.
5. Optional read-only mmap for cold large scans behind a flag (post-M10 bench).
6. B+tree concurrency: RWMutex in M3; revisit copy-on-write/latch-free reads
   after M5 profiles.
7. SSI exactness: read-set validation coverage vs predicate locks (M7-01 design
   note).
