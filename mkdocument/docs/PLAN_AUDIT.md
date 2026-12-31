# Plan Audit — gaps found after the task-level rewrite

Date: 2026-12-30
Status: **merged into the plan (§3 audit tasks) and skeleton stubs on 2026-12-30.**
Scope: [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) against
[ARCHITECTURE.md](ARCHITECTURE.md), [COMPATIBILITY.md](COMPATIBILITY.md),
[OPERATIONS.md](OPERATIONS.md), [BENCHMARKS.md](BENCHMARKS.md),
[SECURITY.md](SECURITY.md), [OFFLINE_SYNC.md](OFFLINE_SYNC.md), and the current
Go skeleton.

This audit looks for gaps the task breakdown did **not** catch. Items marked
**P0** can cause data loss, incorrect results, or block a milestone; **P1** are
correctness/scale gaps that will bite during integration; **P2** are polish or
deferrable.

## Summary of the most important gaps

1. **Per-collection WAL vs multi-collection transactions (P0).**
2. **MVCC visibility and unique enforcement in secondary indexes (P0).**
3. **Index/derived-file crash consistency (P0).**
4. **Collation is promised in COMPATIBILITY but has no implementation task (P0/P1).**
5. **Disk-full / ENOSPC handling is in the failure model but nowhere in the tasks (P1).**
6. **Bootstrap of the first admin user and auth enablement flow (P1).**
7. **System namespaces/collections are scattered and lack ownership/rules (P1).**
8. **Decimal128 numeric arithmetic is only half-specified (P1).**
9. **WASM/embedded I/O abstraction is missing from storage (P1).**
10. **Benchmark regression gate, job leadership/fencing, spill-file lifecycle, DDL crash/GC, request limits, awaitable hello/exhaust, and migration fidelity have no tasks (P1).**

---

## Detailed gaps and proposed fixes

### P0 — correctness / data-loss risks

#### G1. Multi-collection transaction atomicity vs per-collection WAL
- **Where:** `IMPLEMENTATION_PLAN.md` pinned decision 4 (WAL stream = collection),
  M1-12, M1-21, M7-01.
- **Gap:** Each collection has its own WAL directory. A transaction writing to two
  collections (allowed by M2/M7 CRUD) would append to two independent WALs. There
  is no atomic commit protocol across them. Crash after collection A's commit
  record is durable but before collection B's leaves a half-committed transaction.
  `M7-02` 2PC is specified for cross-shard, not intra-node multi-collection.
- **Proposed fix:** choose one and pin it in ARCHITECTURE/DECISIONS:
  - **Option A (simplest):** node-level WAL stream with `(db, collection)` in each
    record; all collections in a node share the commit sequencer/group committer;
    recovery replays per-collection idempotently. Collection data files remain
    per-collection.
  - **Option B:** keep per-collection WALs and run intra-node 2PC through a small
    durable transaction coordinator (`TxDecision` record in a node-level
    coordinator WAL/collection) with participant WAL prepare/commit records.
  - Add task in `storage-engine` + `txn-core` lanes with crash-test matrix across
    collections.

#### G2. MVCC visibility and unique checks in secondary indexes
- **Where:** M3-02 (B+tree values are `DocRef{DocID, Version}`), M3-04, M3-05,
  M4-05 (`IndexScan`), M7-01.
- **Gap:** In-place hot-slot updates mean the document payload is overwritten;
  index entries for older versions may linger until GC. The plan never states:
  - how an `IndexScan` at snapshot `V` filters out index entries whose `Version > V`
    and finds the entry visible at `V`;
  - whether indexes keep per-version entries or only latest + rely on history
    (if only latest, snapshot reads via index can miss/incorrectly include docs);
  - how index GC removes entries for versions below `SafeGCTs`;
  - how concurrent uncommitted transactions enforce `_id`/unique indexes (two
    transactions inserting the same unique key can both pass a check if
    uniqueness is only checked against committed state). This applies to the
    primary index too.
- **Proposed fix:** new task(s) in `index-manager`/`index-btree` and `txn-core`:
  - index entries keyed `(IndexKey, DocID, Version)` with snapshot-aware scan
    callback `(docID, version)` and query-layer visibility filtering (or
    latest-entry-with-history-resolution, explicitly documented);
  - unique reservation protocol: insert a unique key reservation in the same
    transaction/lock scope or validate under a uniqueness lock at commit;
    abort releases reservations; `KindDuplicateKey` returned deterministically;
  - index GC tied to `SnapshotRegistry.SafeGCTs()` and retention watermarks.
  - Tests: snapshot read sees old indexed value after in-place update; unique
    concurrent insert conflict under `-race`; GC with long reader.

#### G3. Index durability, replay, and rebuild protocol
- **Where:** M1-21 commit flow, M3-05, M3-02 (`RecIndexOp` mentioned in M1-11).
- **Gap:** Index data lives in separate `index/*.btree` files and is updated via
  `CommitHook`s after storage apply. The plan doesn't pin:
  - whether index delta records are in the same WAL batch/commit as the data
    change (must be, for `OnCommit` crash safety);
  - what startup does when the WAL is ahead of index files (replay `RecIndexOp`)
    vs when index files are corrupt/torn (rebuild from data, with epoch check);
  - how a crash between storage apply and hook execution is recovered before
    acknowledgment.
- **Proposed fix:** add explicit contract to M1-21/M3-05 and a new crash-test
  task: WAL commit record includes index deltas; apply order = data + index
  replay in commit sequence; startup runs `VerifyOrRebuild` per index file
  (CRC + epoch + entry count); tests kill after WAL fsync, after data apply, mid
  index apply, torn index page.

#### G4. Collation implementation (and dependency)
- **Where:** COMPATIBILITY §"Collation: UTF-8 simple binary and a documented
  subset of ICU-style collations"; plan only has hooks (`M2-06`, `M3-01`,
  `M3-05` "collation" validation).
- **Gap:** No task defines the collation package, supported options
  (`locale`, `strength`, `caseLevel`, `caseFirst`, `numericOrdering`, `alternate`,
  `maxVariable`, `normalization`, `backwards`), sort-key generation, index key
  encoding with collation, `group`/`distinct` equality semantics, or tests
  against MongoDB. `golang.org/x/text/collate` is not in a build task.
- **Proposed fix:** new lane `collation` (`internal/collation` or
  `internal/codec/collation.go` — avoid codec lane collision by new package) +
  task: parse/validate collation spec, produce deterministic sort keys, wire
  into filter `$eq/$in/range`, sort, index keys, group/distinct, unique indexes;
  build lane dep if using `x/text/collate`. Tests: documented subset vs MongoDB
  fixtures, sort-key stability across processes/versions.

### P1 — important correctness / operations gaps

#### G5. Disk-full / ENOSPC / reserved WAL headroom
- **Where:** ARCHITECTURE §12 and OPERATIONS runbook claim reserved WAL headroom
  and `KindStorageFull`, but no task implements it.
- **Gap:** no free-space monitor, no pre-write headroom reservation, no
  `ENOSPC`/short-write mapping, no pause of background jobs, no startup behavior
  when disk is full, no metrics/alert.
- **Proposed fix:** task in `storage-io`/`wal` + `storage-maint`: reserve WAL
  headroom config, check before large allocations, map ENOSPC to
  `core.KindStorageFull`, pause background maintenance and reject writes with
  clear error while allowing reads/checkpoint, expose metrics; fault-injection
  tests with a bounded fake filesystem.

#### G6. First-admin bootstrap and auth enablement flow
- **Where:** M5-13 secure defaults, M5-11 user store, M12-05 full auth.
- **Gap:** If auth is required on non-loopback and no users exist, how is the
  first admin created? Plan mentions no localhost exception, no
  `mkdocumentd --create-user`/init flow, no migration path from M5 `users.json` to
  M12 users collection (different storage locations), no auth behavior for
  embedded mode/replica-set join.
- **Proposed fix:** define bootstrap auth states (auth disabled loopback →
  create first admin via localhost exception or CLI flag → persist; non-loopback
  refuses until admin exists), and one canonical user store format from M5
  onward (system collection) so M12 doesn't migrate. Add task/tests.

#### G7. System namespaces and reserved names
- **Where:** scattered mentions (`local.oplog.rs`, `config.*`, `_sync_scopes`,
  `system.profile`, key vault, sessions/idempotency tables, `system.users`).
- **Gap:** no central registry or rules for: which databases/collections are
  hidden from `listDatabases`/`listCollections`, whether user writes/DDL are
  rejected, how they are backed up/restored/sharded, how `dropDatabase`/rename
  affects them, namespace/collection name validation (length, `$`, `.`, null).
- **Proposed fix:** task in `doc-catalog` (+ protocol): reserved namespace spec,
  system collection inventory with access/shape/retention, name validation per
  MongoDB rules, enforced in DDL/createIndex/rename/drop and backup inventory;
  tests for visibility and protection.

#### G8. Decimal128 arithmetic and numeric promotion rules
- **Where:** M1-01 covers comparison; M2-05 mentions numeric promotion only for
  `$inc/$mul`; M4-06 expressions/accumulators mention math operators without
  numeric semantics.
- **Gap:** no defined arithmetic for Decimal128 (precision 34, rounding
  half-even, NaN/Inf, overflow/precision errors), int64 overflow promotion,
  `$sum`/`$avg` type preservation, `$toDecimal`, comparison edge cases in
  expressions, update operator errors.
- **Proposed fix:** task in `core-value` or new `core-numeric` lane: Decimal128
  arithmetic helpers + promotion table + rounding; tests against MongoDB
  reference vectors; wire into update ops, aggregation, schema validation bounds.
  (`codec-bson` already handles encode/decode.)

#### G9. Storage I/O abstraction for WASM/embedded targets
- **Where:** M11-01 claims `GOOS=js GOARCH=wasm` build compiles and OPFS/IndexedDB
  adapter; M1-05/M1-07/M1-12/HotTier use `os.File`, `os.Rename`, directory fsync,
  and `syscall.Flock` directly (syscall.Flock is unavailable on js/wasm).
- **Gap:** no filesystem abstraction/build tags in storage/WAL; wasm target will
  not compile or has no persistence path; no memory-filesystem test adapter
  that exercises the same engine paths.
- **Proposed fix:** define a small `vfs` interface (open/readAt/writeAt/sync/
  rename/remove/truncate/lock/fsyncDir) in `storage` (or internal/vfs package),
  OS implementation in build-tagged file, in-memory + browser (OPFS/IndexedDB)
  implementations; refactor HotTier/WAL/Manifest/DiskEngine to use it. Add task
  and `GOOS=js` CI build check (plus tiny build tags M11 requirement).

#### G10. Benchmark regression gate and CI tasks missing
- **Where:** cross-cutting says PR fails on >5% throughput / >10% p99; M1-24
  explicitly says "no regression gate script yet"; X-01 only adds workflow file.
- **Gap:** no task owns `scripts/bench-compare`/results baseline/CI benchmark
  job; no owner for committing `bench/results` baselines; no benchmark job machine
  spec; no PR comment/reporting format.
- **Proposed fix:** add `build` lane task: `scripts/bench-compare.sh` (benchstat
  5-run median, thresholds, p<0.05), `bench/results/` schema + sample baseline,
  `.github/workflows/bench.yml` (blocked workflow scope noted), artifact upload.

#### G11. Background job leadership / fencing across replica sets & shards
- **Where:** jobs: checkpoint, MVCC GC, compaction, vacuum, TTL sweeper, index
  builds, tiering, balancer, retention/continuous aggregates, purge cleanup,
  quota/GC of idempotency/sessions.
- **Gap:** only TTL mentions "owner/leader". Without a leader lease/fencing
  token, two nodes may run destructive jobs (compaction, TTL deletes, balancer
  migrations) concurrently after failover. No task defines a job scheduler with
  leadership check.
- **Proposed fix:** task in `server-runtime`/`repl-replicaset` (+ per job hook):
  leader-only job election via Raft group / leader lease with term fencing,
  secondary-only jobs (replication apply/checkpoint) vs primary-only; tests with
  leader change and partitioned old leader (stale leader must not delete).

#### G12. Query spill temp-file lifecycle and encryption
- **Where:** M4-05/M4-06 spill sorts/groups to temp files; `allowDiskUse`.
- **Gap:** no temp directory config, per-query/per-server spill quota, cleanup
  on crash, `allowDiskUse:false` enforcement, encryption at rest of spilled data
  when at-rest encryption is enabled, disk-full behavior during spill.
- **Proposed fix:** task in `query-exec` or `core-config`/`storage-maint`:
  spill manager with temp dir, quota, crash GC of stale spill dirs, optional
  encryption hook, errors (`KindOverloaded`/`KindStorageFull`); tests.

#### G13. DDL crash recovery and orphan data GC
- **Where:** M2-08 catalog atomic write + DDL WAL; collection directories.
- **Gap:** no defined recovery for crash mid-create/drop/rename/collMod:
  orphan collection directories, manifest/temp files, catalog vs per-collection
  manifests mismatch, epoch rollback. No versioned catalog format or startup
  reconciliation scan.
- **Proposed fix:** task in `doc-catalog` + `storage-engine`: DDL WAL record as
  source of truth; startup reconciles catalog, collection manifests, orphan
  dirs/tmp files (delete/complete by epoch); tests crash at every step
  create/drop/rename/collMod.

#### G14. Request/BSON/index limits enforcement
- **Where:** OPERATIONS §2 catalog (nesting depth ≤ 100, field name ≤ 1 KiB,
  aggregation stage/facet limits, maxWriteBatchSize, etc.).
- **Gap:** individual tasks mention some (BSON size, depth for filters) but not a
  cross-cutting limits test matrix; **index key length limit** (MongoDB 1024 B
  per key/compound key; `failIndexKeyTooLong` behavior) is absent from M3; max
  document growth / max array elements / max pipeline stage count enforcement
  unassigned.
- **Proposed fix:** add limits table to a `core-config`/conformance task, add
  index key size validation in `index-manager`, and a limits conformance test
  suite in `conformance`; expose relevant limits via `hello`/`getParameter`.

#### G15. Awaitable hello / exhaust / speculative auth / modern driver handshake
- **Where:** M5-07 hello handler, M5-02 framing flags, M5-10 connection loop.
- **Gap:** COMPATIBILITY targets MongoDB 8.0 wire version 25, but the plan doesn't
  mention awaitable `hello` (`topologyVersion`, `maxAwaitTimeMS`, streaming
  `moreToCome` replies), exhaust cursors, `speculativeAuthenticate` in hello,
  or `getParameter` keys drivers query; these are used by modern drivers/monitoring
  and can cause topology churn/timeouts if mishandled.
- **Proposed fix:** extend M5-02/M5-07/M5-10 acceptance with awaitable hello
  (plus `maxAwaitTimeMS` wakeup on topology change), `moreToCome` streaming
  replies for exhaust, speculative SASL in hello, and record conformance tests.

#### G16. Migration fidelity for `mongodump`/`mongoexport` archives
- **Where:** M2-13 CLI import; M13-06 migrate tooling.
- **Gap:** no task covers `mongodump` compressed archive format (`.archive`,
  compression, metadata for multiple collections/DBs/indexes/options), CSV type
  options, BSON `_id`/ObjectId fidelity, index option mapping (collation,
  partial, sparse, TTL, text weights, wildcard, hidden), or fixtures from real
  MongoDB versions. M2-13 only says "MongoDB import fidelity".
- **Proposed fix:** conformance fixtures + task in `cli`: parse `mongodump`
  archive (or document supported subset), map indexes/options/validators/
  time-series metadata; round-trip test against a checked-in fixture from
  MongoDB 7/8.

#### G17. Unique index + upsert / distributed uniqueness semantics
- **Where:** M3-05 unique enforcement; M9 sharding uniqueness rules; M7-01
  transactions.
- **Gap:** cross-shard unique indexes (must include shard key) and cross-shard
  upsert/update uniqueness behavior are mentioned as a rule but there is no
  design or test for scatter upserts (routing by non-shard-key filter) and
  duplicate detection across shards; same issue for `_id` if sharded by non-`_id`.
- **Proposed fix:** pin behavior in M9-05 acceptance: unique indexes must include
  shard key prefix; non-shard-key upsert → scatter query first (or error if
  unsupported); cross-shard `_id` uniqueness via hashed `_id` rule; tests in
  `shard-acceptance`.

#### G18. Raft snapshot vs storage/index/state-machine consistency
- **Where:** M8-01/M8-02 snapshot (`storage checkpoint + manifest + Raft snapshot
  metadata`), M3-05 index files, M8-04 InstallSnapshot.
- **Gap:** snapshot must capture indexes consistently or rebuild them on
  follower restore; state machine apply idempotency on replay after snapshot;
  membership/config state application order; max snapshot size/streaming throttle
  and failure cleanup unspecified. Also `ApplyStateMachine` interface in
  `repl/raft.go` is too coarse (no batching, no snapshot metadata term/index).
- **Proposed fix:** task in `repl-multiraft` + `storage-engine` integration:
  define snapshot bundle (storage checkpoint LSN + manifest + index manifest or
  rebuild marker + Raft lastIndex/lastTerm), apply idempotency keyed by Raft
  index, deterministic index updates via commit hook, tests install snapshot
  mid-write/follower restart.

### P2 — polish / deferrable but worth tracking

- **G19. Session/idempotency retention cleanup & quotas:** durable dedup/session
  stores grow; define TTL/GC, per-client caps, and metric. (M5-08/M7-03/M12-05)
- **G20. Aggregation expression completeness check:** `$setWindowFields`,
  `$densify`, `$fill`, `$lookup` `let`/pipeline variables, `$$ROOT/$$CURRENT`,
  `$merge` into other DB/collection, `$out` transactional semantics — verify
  against COMPATIBILITY list and add missing tasks if promised.
- **G21. Backup/restore + KMS rotation interaction:** backup encrypted with DEK
  that is rotated later; restore must unwrap old key versions; legal-hold and
  purge interactions tested; backup of system collections/oplog/Raft config.
- **G22. Config reload / feature flags:** some operations listed as config
  (durability per collection, retention, sync limits, AI flags) lack an explicit
  "live reload vs restart required" spec and admin command. OPERATIONS table
  exists but no reload task.
- **G23. Observability of background jobs & backpressure:** metrics for
  checkpoint/GC/compaction/index build/tiering/balancer/spill/sync scheduler
  exist piecemeal; define standard job metrics (duration, progress, failures,
  last success) in `observe-metrics` + `core.Metrics`.
- **G24. Graceful degradation tests matrix:** disk full, memory limit, too many
  connections, huge batch, slow client, expired snapshot, leadership loss — a
  single end-to-end "chaos matrix" test task would catch integration gaps
  (partially covered across lanes).
- **G25. Workload definitions not wired into BENCHMARKS/plan:** the new
  application-shaped workload files (`bench/workloads/cms.json`, `reddit.json`,
  `logging_analytics.json`) are not yet listed in BENCHMARKS.md §5 or executed by
  a bench task; add a `bench/workloads` runner task in the `edge-bench` lane and
  reference these in BENCHMARKS without adding numeric targets there until
  measured.

---

## Cross-check: documents vs plan

- **ARCHITECTURE.md** failure-model rows for disk full/OOM etc. are partly
  unimplemented (G5, spill G12).
- **COMPATIBILITY.md** promises collation subset, wire 25 features, transaction
  limits; gaps G4, G15, G17.
- **OPERATIONS.md** limits/defaults catalog not fully owned by a task (G14,
  G22).
- **BENCHMARKS.md** §5 workload list has YCSB/doc/search/ts/sync/cluster/crash but
  no application-shaped workloads (CMS/Reddit/logging) — addressed by the new
  files, still needs runner task wiring (G25).
- **SECURITY.md** secure defaults mention bootstrap flow implicitly; G6.

## Immediate recommendation

Fix the four P0 items before starting M3/M7 implementation. G1 (WAL topology) and
G2/G3 (index + MVCC + crash protocol) change core interfaces and would invalidate
parallel work if discovered later. G4 (collation) adds a package/dependency and
touches filter/index/query tasks across lanes.
