# mkdoc — Detailed Implementation Plan (pure Go)

Working plan for building `mkdoc`, a greenfield NoSQL database written entirely in
**Go** that aims to be strictly better than MongoDB / Couchbase / DynamoDB /
Cassandra-class systems, especially on **low hardware** (1 vCPU / 1 GiB).

This file is the task plan. Normative design: [ARCHITECTURE.md](ARCHITECTURE.md).
Numeric targets: [BENCHMARKS.md](BENCHMARKS.md) (single source of truth).
Compatibility: [COMPATIBILITY.md](COMPATIBILITY.md). Security: [SECURITY.md](SECURITY.md).
Decisions: [DECISIONS.md](DECISIONS.md).

Legend: `[ ]` todo · `[~]` in progress · `[x]` done.
Packages are under `internal/`; binaries are `cmd/mkdocd` and `cmd/mkdoc`.
Run Go commands from `mkdoc/` (it is a nested module; the repo root's
`go test ./...` does not include it).

Guiding rules (non-negotiable across all phases):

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
**M6 (search/vector/geo) is not on the critical path**: start it after M8 (or in
parallel once M3 index interfaces are stable) so ACID/HA land first. Indicative
effort ranges are per milestone for a small experienced team; they are planning
aids, not promises.

---

## M0 — Skeleton & foundations (this branch) · ~1 week
- [x] Go module `github.com/techwithryanwong/mkddb/mkdoc` (go 1.26), 18 internal
      packages + 2 commands, stdlib-only; `go build`, `go vet`, `go test` green.
- [x] `internal/core`: `Error`, `ObjectID`, `DocID`/IDs, `Value`/`Document`,
      `Config`, `Clock`, `DurabilityLevel`, `Metrics` interface.
- [x] Stub types/interfaces + TODO specs for every subsystem.
- [x] Docs: ARCHITECTURE, DECISIONS, IMPLEMENTATION_PLAN, BENCHMARKS,
      COMPATIBILITY, SECURITY, README.
- [x] CI commands defined (run in `mkdoc/`): `gofmt -l ./cmd ./internal`,
      `go vet ./...`, `go build ./...`, `go test ./... -race -count=1`.
- [ ] CI workflow file (`.github/workflows/mkdoc.yml`): blocked by push token
      missing `workflow` scope; add when token is regenerated with that scope.

Acceptance: all Go commands pass; every milestone maps to existing packages/files.

---

## M1 — Storage engine v1: hot tier + WAL + MVCC + identity · ~4–6 weeks

Goal: durable, crash-safe single-node storage with O(1) `_id` point reads,
in-place updates, stable DocID relocation, and snapshot reads.

Packages: `internal/storage`, `internal/wal`, `internal/txn`, `internal/core`.

### M1.1 Identity & layout (D14, normative in ARCHITECTURE §2–3.4)
- [ ] `_id` → `DocID` via `PrimaryIndex` (B-tree; dense-integer fast path optional),
      unique enforcement, `_id` immutable on update.
- [ ] `DocID` → `Locator` persisted in `locators.dat`; relocation protocol
      (outgrow class → new slot/class or warm block → update locator) is O(1) and
      never rewrites secondary indexes or MVCC versions.
- [ ] On-disk layout exactly as ARCHITECTURE §3.4: `manifest.json` (atomic tmp +
      fsync + rename + dir fsync), `hot-<width>.dat` per class, `used-<width>.bits`,
      `history.dat`, `locators.dat`, `wal/`, `index/`.
- [ ] Slot classes: total widths `64/256/1024/4096/16384/32768`; **24-byte** slot
      header (`status, flags, payload_len, version, history_offset, reserved`);
      payload cap per class = width − 24; default hot payload cap 16 KiB
      (`Config.HotMaxBytes`), larger → warm block store (or `KindValidation`).
- [ ] Free list + persisted backfill cursor; tombstone status byte; used bitmap
      rebuildable; `VACUUM` + `COMPACT` jobs; page CRC32C per 4 KiB + torn-write
      detection; power-of-two capacity growth.

### M1.2 WAL + durability (`internal/wal`) — storage WAL only (D15)
- [ ] Frame: `len | lsn | type | crc32c | payload`; records: Insert, Update
      (pre-image optional), Delete, TxBegin, TxCommit, TxAbort, Checkpoint,
      IndexOp, DDL.
- [ ] Multi-stream WAL (one per shard actor); per-stream LSN; commit sequencer
      assigns global commit order.
- [ ] **Group commit:** one committer goroutine + bounded queue, one fsync per
      batch; `Strict` (fsync/commit), `Balanced` (default, group commit), `Fast`
      (~10 ms background), `Ephemeral` (none); metrics (batch size, fsync latency,
      queue depth).
- [ ] Checkpoint: flush pages → fsync data → record checkpoint LSN in manifest →
      truncate WAL segments below it. Crash-safe ordering.
- [ ] Recovery: replay from checkpoint LSN; idempotent apply; truncate torn tail;
      property test: kill at every write boundary → committed state preserved.
- [ ] Note: the Raft log is a **separate** log (M8, D15); never conflate with WAL.

### M1.3 MVCC + history log + concurrency (`internal/txn`, `internal/storage`)
- [ ] `history.dat`: append pre-image record `(DocID, version, deleted, delta,
      pre-image)` before overwriting a slot; slot header `history_offset` points
      at the newest record; the WAL record carries the pre-image/delta too so
      recovery can rebuild/verify history after a crash (history is never the
      only durable copy before commit).
- [ ] Snapshot read: current slot if version ≤ snapshot, else walk history to the
      newest record with version ≤ snapshot.
- [ ] Undo log (per active txn, memory budget, spill to temp file) for
      rollback/savepoints; separate from durable history.
- [ ] Lock manager: row/document locks, wait-for graph, deadlock detection
      (victim abort `KindDeadlock`), lock-wait timeout, retry with jitter.
- [ ] OCC fast path for single-doc updates (`_ver` validation, bounded retry).
- [ ] Snapshot registry with **bounded lease** (default 5 min, configurable):
      expired snapshots abort with `KindTimeout`; GC/vacuum/compaction respect the
      oldest active snapshot and cannot be starved.
- [ ] GC: background removal of dead versions/tombstones; history budget accounting.

### M1.4 Storage engine API, I/O and memory (`internal/storage`, `internal/server`)
- [ ] `StorageEngine` disk implementation (`DiskEngine`) over hot + warm + cold +
      WAL; keep `MemEngine` for tests/embedded ephemeral.
- [ ] I/O (D18): `pread`/`pwrite` + bounded, worker-sharded `PageCache` (**no mmap
      by default**); pin/unpin; dirty-page tracking; power-of-two mapping not needed.
- [ ] Memory: size page cache/warm cache from `Config.MemoryBudgetBytes`; server
      sets `GOMEMLIMIT` ≈ 85% of cgroup limit; enforce budgets early (M1/M4), not
      only in M12.
- [ ] Arena/bump allocator per request + `sync.Pool` buffers; zero per-op heap
      churn on hot read path (verified with `testing.AllocsPerRun` and a counting
      allocator test hook).
- [ ] Cursor/scan iterators with snapshot pinning and chunked batches.

### M1.5 Acceptance / gates
- `go test ./... -race` with: crash matrix (fsync disabled/failing at each step),
  torn tail, concurrent insert/update stress, MVCC snapshot isolation, history
  GC with active/expired snapshots, relocation correctness (grow across classes,
  indexes and `_id` unaffected), snapshot lease expiry.
- Benchmarks per `BENCHMARKS.md` container matrix (single-connection latency vs
  c=16 throughput; fsync baseline measured). 5 runs, median, `benchstat`.
- No memory growth over 10M ops (RSS plateau test).

---

## M2 — Document layer + embedded API + CLI · ~4–5 weeks

Packages: `internal/doc`, `internal/codec`, `internal/cli`, `cmd/mkdoc`.

- [ ] `codec`: BSON encode/decode (size cap before allocation), canonical
      ordering, extended JSON (`$oid`, `$date`, `$numberLong`, `$binary`,
      `$decimal128`, `$regex`), field paths, Document helpers. **Decode copies**
      strings/binary by default; zero-copy only in internal batch scans with
      pinned buffers (ARCHITECTURE §6 "Zero-copy rules").
- [ ] Collection catalog + options: payload caps, durability tier, validator,
      time-series options; **v1 hybrid layout only** (LSM deferred, D17).
- [ ] Primary index (`_id` → DocID) + locator path wired through CRUD.
- [ ] CRUD: `insert_one/many` (ObjectID `_id` generation), `find` (filter,
      projection, sort, skip, limit, cursor), `update_one/many`
      (`$set,$unset,$inc,$mul,$min,$max,$rename,$push/$each/$slice/$sort/$position,
      $pop,$pull,$pullAll,$addToSet,$currentDate,$bit`), `delete_one/many`,
      `replace_one`, `find_one_and_update/replace/delete`, `bulk_write`, `upsert`,
      `count`, `distinct`.
- [ ] Filters: `$eq,$ne,$gt,$gte,$lt,$lte,$in,$nin,$exists,$type,$regex,$elemMatch,
      $size,$all,$mod,$not,$and,$or,$nor,$expr`; BSON comparison order; array
      semantics. `$regex` = **RE2 subset**; PCRE-only constructs rejected with a
      clear validation error (COMPATIBILITY §5).
- [ ] Projection (include/exclude, `$slice`, `$elemMatch`), sort with collation.
- [ ] Validator: JSON Schema (`$jsonSchema`) with clear error envelopes; optional.
- [ ] Schema evolution v1: schema version per collection, read-time upcast hook.
- [ ] Embedded API: `mkdoc.Open(path)`, `db.Collection("x")`, iterator returns,
      `context.Context` aware, in-memory mode.
- [ ] CLI `mkdoc`: `init`, `shell` (MQL REPL), `import`/`export` (JSON/CSV/BSON +
      MongoDB `mongoexport`/`mongodump` BSON compatibility for migration),
      `stats`, `doctor`, `backup`/`restore`, `explain`.
- [ ] Acceptance: CRUD matrix (nested paths, arrays, null vs missing, relocation
      on growth), validator errors, import/export round-trip byte-identical,
      MongoDB import fidelity; targets per BENCHMARKS.md.

---

## M3 — Index suite v1 · ~3–4 weeks

Packages: `internal/index` (+ hooks in `internal/doc`, `internal/storage`, `internal/wal`).

- [ ] `IndexSpec`: single/compound fields+directions, unique, sparse, partial
      (`partialFilterExpression`), TTL (`expireAfterSeconds`), hidden, collation,
      wildcard projection, text weights, vector params, geo params.
- [ ] Order-preserving tuple key encoding (type tag + normalized numeric/string
      bytes, composite separators, collation sort keys).
- [ ] **B+tree** persisted: range scans, reverse scan, covering scans, prefix
      compression, page CRC, hot-page caching; entries keyed by **DocRef (stable
      DocID)**, so relocation never rewrites indexes.
- [ ] **Hash** index (O(1) equality, unique enforcement).
- [ ] **Multi-key** arrays with per-doc dedup and `$elemMatch`/`$in` bounds.
- [ ] **Wildcard** (`$**`) with depth/entry limits; **functional/expression** indexes.
- [ ] **Partial / sparse / hidden / TTL** (sweeper goroutine, batched deletes via
      normal delete path for change-stream consistency).
- [ ] Per-statement batched index delta overlay (bounded) + background merge.
- [ ] **Online resumable builds**: snapshot scan + change capture + atomic
      manifest swap + progress; restart recovery never leaves half-registered index;
      replica-set commit quorum (M8).
- [ ] Index stats: entries, bytes, build time, usage counters (advisor input).
- [ ] Acceptance: indexed vs full-scan differential property tests on random
      docs/filters; index build time and write-overhead targets per BENCHMARKS.md;
      relocation leaves index results identical.

---

## M4 — Query engine v1: planner, stats, executor · ~4–5 weeks

Packages: `internal/query`, `internal/doc`, `internal/index`.

- [ ] Logical IR (`ir.go`): Scan, IndexScan, IndexIntersect, IndexUnion, Filter,
      Project, Sort, TopK, Limit, Skip, Aggregate, Distinct, Join, Lookup, Unwind,
      Window, Union, Materialize, VectorSearch, TextSearch, GeoSearch, Traverse,
      ChangeStream, Command.
- [ ] MQL → IR frontend (`find`, `aggregate`) with `encoding/json` + size/depth
      limits; parse-size guards.
- [ ] Rule optimizer: predicate pushdown, projection pruning, limit pushdown,
      constant folding, `$match` before `$group`, safe pipeline reordering,
      index selection.
- [ ] Stats: `ANALYZE` sampled NDV/MCV/histograms, doc-size histogram, counts;
      persisted + lazy refresh after write delta.
- [ ] Cost model: scan/index selectivity, bounded join-order search, index
      nested-loop vs hash join.
- [ ] Vectorized executor: columnar batches (Filter/Project/HashAggregate/Join/
      HashJoin/TopK), tight loops, late materialization.
- [ ] Streaming with backpressure + **per-query memory budget** (spill sorts/groups
      to temp files over budget) and basic admission control (`KindOverloaded`);
      cancellation/deadlines via `context.Context`.
- [ ] Aggregation: `$match,$project,$addFields,$group,$sort,$limit,$skip,$unwind,
      $lookup,$count,$facet,$unionWith,$out,$merge,$set,$unset,$replaceRoot,
      $replaceWith,$sortByCount,$sample,$bucket` + expression/accumulator operators.
- [ ] `distinct`, `countDocuments` (metadata fast path), `estimatedCount`.
- [ ] Explain text + JSON, optimizer trace, plan pinning/hints, adaptive re-plan hook.
- [ ] Prepared statements + compiled plan cache; result cache with collection-epoch
      dependency invalidation + byte budget.
- [ ] Acceptance: differential correctness vs brute-force evaluator (10k+ randomized
      cases); index choice on selectivity tests; memory bounded over budget with
      disk spill; targets per BENCHMARKS.md.

---

## M5 — Mongo wire protocol + auth + cursors · ~4–5 weeks

Packages: `internal/protocol`, `internal/server`, `internal/security` (minimal auth).

- [ ] Listener: TCP + Unix socket, `SO_REUSEPORT` accept workers, optional TLS;
      **secure defaults** (loopback bind; non-loopback refuses without auth+TLS, D22).
- [ ] Runtime (`internal/server`): actor-per-shard routing table (collection +
      shard key -> shard id), connection goroutines dispatching requests over
      channels with `context.Context` cancel/deadline, per-connection cursor
      registry, `GOMEMLIMIT` set from cgroup limit, graceful drain/shutdown.
- [ ] Wire: handshake (`hello`/`isMaster`/`buildInfo`/`getParameter`/`saslStart`/
      `saslContinue`/`saslSupportedMechs`), `OP_MSG`, legacy `OP_QUERY`/`OP_REPLY`/
      `getMore`/`killCursors`, `OP_COMPRESSED` (zstd/snappy/zlib).
- [ ] Auth: SCRAM-SHA-256 (crypto/sha256+hmac+PBKDF2), x.509, PLAIN over TLS/loopback.
- [ ] **Minimal credential store** (`createUser`, `updateUser`, `dropUser`,
      `usersInfo`) + SCRAM stored keys persisted; full RBAC/policies in M12.
- [ ] Commands per COMPATIBILITY.md §2: find/insert/update/delete/findAndModify/
      getMore/killCursors/count/distinct/aggregate/createIndexes/dropIndexes/
      listIndexes/listCollections/listDatabases/drop/create/collMod/
      renameCollection/bulkWrite/hello/ping/buildInfo/serverStatus subset/
      endSessions/refreshSessions. Unknown commands → error 59.
- [ ] Sessions + retryable writes (lsid + txnNumber dedup table).
- [ ] Cursors: server-side state, batches, backpressure, timeout cleanup, `maxTimeMS`.
- [ ] Error mapping (codes/labels per COMPATIBILITY.md; `KindUnsupported` → 59).
- [ ] Transaction commands wired to `internal/txn` (full multi-doc in M7).
- [ ] Acceptance: `mongosh` connect+CRUD; driver smoke matrix (Go/Node/Python)
      from COMPATIBILITY.md §7; `go test -fuzz` protocol decoder; 1M-row cursor
      with constant RSS; secure-defaults test (remote bind without auth fails).

---

## M6 — Full search suite: FTS, vector, geo, bitmap (not on critical path) · ~4–6 weeks

Packages: `internal/index`, `internal/query`.
Start after M8 (or in parallel once M3 interfaces are stable).

- [ ] **Inverted full-text**: Unicode tokenizer, normalization, stemming,
      stopwords, phrase/negation/prefix queries, BM25 scoring, field weights,
      highlighting, incremental updates + segment merges.
- [ ] **Vector index**: HNSW (M, efConstruction, efSearch, filtering hooks) +
      IVF-PQ (nlist/nprobe, training on sample) + scalar quantization (int8/binary);
      cosine/dot/L2; soft-delete tombstones + rebuild; metadata pre-filter
      (B-tree/bitmap allowed-slot set) vs post-filter chosen by planner cost;
      memory accounting per BENCHMARKS.md formulas.
- [ ] **Hybrid search**: vector + BM25 RRF (`$vectorSearch` + `$search`), weights,
      metadata filters.
- [ ] **Geo**: 2dsphere (S2 cells) + 2d (geohash/quadtree), `$geoNear`,
      `$geoWithin`, `$geoIntersects`, spherical accuracy tests.
- [ ] **Bitmap** (roaring) primary index support, **zone maps**, **bloom filters**
      for warm blocks / index blocks; index intersection/union; covering verifier.
- [ ] Acceptance: container 1 GiB: 100k × 128 ANN recall@10 ≥ 0.95 at target QPS;
      host matrix: 1M × 128/768 int8 recall/QPS with memory reported; BM25 ranking
      sanity; filtered search correctness; geo precision tests.

---

## M7 — Transactions, consistency, conditional writes · ~3–4 weeks

Packages: `internal/txn`, `internal/doc`, `internal/protocol`, `internal/server`.

- [ ] Multi-document transactions: snapshot, read/write sets, conflict detection,
      commit/abort, savepoints, per-session state, timeouts.
- [ ] **2PC (D16)**: `DecisionLog` proposed through the anchor shard's Raft group
      (or dedicated tx-coordinator group); replicated decision survives leader
      change; participants resolve by txn id; recovery tests crash at every step.
- [ ] Read concerns: `local`, `majority`, `linearizable` (leader lease/read
      index), `snapshot`; write concerns `w:0/1/majority`, `j`, `wtimeout`.
- [ ] **Causal consistency / read-your-writes across replica sets:** session
      cluster-time tokens (`$clusterTime`, `operationTime`), reads accept
      `afterClusterTime` / `atClusterTime`; tests for causal monotonicity.
- [ ] Conditional writes: update-with-filter, upsert, CAS on `_ver`,
      `findAndModify` atomic; idempotency keys for retryable writes.
- [ ] OCC bounded retries; deadlock victim abort with `TransientTransactionError`;
      lock timeout.
- [ ] Snapshot isolation default; SSI option (predicate locks or read-set
      validation) — design note first.
- [ ] Acceptance: Jepsen/Elle-style isolation checker (single node + replica
      set); transfer invariants under concurrency; 2PC crash/leader-change matrix;
      causal read tests.

---

## M8 — Replication: Raft, multi-raft, replica set, change streams · ~4–6 weeks

Packages: `internal/repl`, `internal/server`, `internal/wal`.

- [ ] **Dedicated Raft log** (D15): append + conflict-suffix truncation, currentTerm,
      votedFor, fsync before RPC replies; **not** the storage WAL.
- [ ] Raft core: election (PreVote, randomized 150–300 ms), AppendEntries batching,
      commit rule (majority on current term), apply to storage state machine,
      leader lease + ReadIndex, InstallSnapshot, joint-consensus membership changes,
      stepdown/transfer.
- [ ] Multi-Raft: group per shard, metadata group, routing by shard id, per-group
      leaders/leases, follower reads with bounded staleness, chunked snapshots.
- [ ] Transport: TCP+TLS, framed binary RPC, connection pooling, batching,
      backpressure, timeouts.
- [ ] Replica set surface: `replSetInitiate/Reconfig/GetStatus/StepDown`, `hello`
      topology fields, priorities, hidden/delayed members, read preference
      (primary/secondary/nearest + maxStaleness), write concern acks.
- [ ] Oplog: structured entries, capped `local.oplog.rs` view, resume tokens
      (cluster time + op index) with history-lost error; **change streams**
      (`$changeStream`, `fullDocument`, `fullDocumentBeforeChange`, `resumeAfter`,
      `startAfter`, `startAtOperationTime`, `updateLookup`, resume tokens, tailable
      awaitData); transactional outbox guarantee.
- [ ] Cross-region async replication, global tables with per-field conflict
      policy (LWW/max/merge/custom), causal tokens; merkle-range anti-entropy.
- [ ] Backup/PITR hooks referenced by M13 (snapshot + oplog retention).
- [ ] Acceptance: 3-node chaos (kill/partition/rejoin leader), linearizability
      checker, failover target per BENCHMARKS.md, replication lag metrics,
      change-stream resume across restarts; deterministic in-process simulation
      harness.

---

## M9 — Sharding & routing · ~4–6 weeks

Packages: `internal/shard`, `internal/protocol`, `internal/server`.

- [ ] Router (mongos-like): namespace target parsing, shard-key extraction,
      shard pruning, scatter-gather, merge/sort, cursor management, reply merging.
- [ ] Shard keys: hashed (default for monotonic `_id`) and range; compound;
      uniqueness rules (unique secondary indexes must include shard key prefix or
      be documented per-shard only).
- [ ] Raft-replicated config (`config.*`): shards, databases, collections, chunks,
      epochs; routers watch version/epoch and retry `StaleConfig`.
- [ ] Chunk splitting (size threshold + sampled split points), balancer,
      draining, zone/tag sharding with data-residency policy.
- [ ] Chunk migration: snapshot + change capture + catch-up + epoch-checked cutover.
- [ ] Online resharding: dual-write + backfill + cutover + rollback; resumable.
- [ ] Distributed transactions: 2PC across shards with replicated decisions (D16);
      anchor shard coordinator; participant recovery.
- [ ] Acceptance: 3-shard chaos; reshard while writes in flight; scatter-gather
      vs single-shard reference; balancer converges; zone policy tests.

---

## M10 — Tiered storage + time-series · ~4–5 weeks

Packages: `internal/storage`, `internal/timeseries`, `internal/query`.
LSM mode is **not** in v1 (D17); revisit post-v1 with benchmark data.

- [ ] **Warm block store (D19)**: ZSTD-compressed blocks of encoded docs (1–4 MiB),
      offset index, block zone maps + bloom, vectorized decode, block pruning;
      pread + bounded cache; optional field shredding only for declared-schema
      collections.
- [ ] **Cold tier**: `ObjectStore` (local FS, S3/GCS adapters), local block cache
      with LRU + pinning, async upload/download, checksum verification, restore.
- [ ] Heat scoring (decayed count + recency + size), background re-tier job with
      hysteresis, snapshot pinning during migration; metrics per tier.
- [ ] **Time-series**: time-bucketed collections (`timeField`, `metaField`,
      `granularity`); columnar buckets with delta-of-delta timestamps + Gorilla XOR
      floats; bucket pruning by time range + meta; late/out-of-order writes.
- [ ] Retention (drop whole buckets), downsampling rollups (1m/1h/1d), continuous
      aggregates (incremental materialized views + refresh scheduler + query rewrite).
- [ ] Acceptance: warm-block aggregate, cold-tier restore/query, and time-series
      ingest/query targets per BENCHMARKS.md; retention drops buckets without a
      full rewrite.

---

## M11 — Edge/embedded, CRDT sync, WASM UDFs · ~4–5 weeks

Packages: `internal/edge`, `internal/server`, `internal/cli`.

- [ ] Embedded mode: open path directly (no network), in-memory mode, single-file
      snapshot format (`.mkdoc`: manifest + checkpointed data + indexes),
      `GOOS=js` WASM scaffolding.
- [ ] Sync protocol: scopes (collection + filter), delta batches, checkpoints/
      resume, compression, auth, batching/backpressure.
- [ ] CRDTs: LWW-register, G/PN counters, OR-set, LWW-map, RGA text; version
      vectors; deterministic merge; convergence tests under reordering/duplication.
      **Unique-index conflicts:** server is authoritative for unique constraints;
      a conflicting offline mutation is rejected/resolved with an explicit conflict
      error (never silently merged) and the client rebases; documented + tested.
- [ ] Offline queue: persisted pending ops, idempotency keys `(client_id, op_id)`,
      retry/backoff, bounded queue, local read overlay.
- [ ] WASM UDFs/triggers/validators with **wazero** (pure Go): sandbox, fuel +
      memory limits, host functions (limited doc access, logging, `now_ms`),
      hot reload from a module registry, per-collection triggers, version pinning.
- [ ] Acceptance: two offline clients converge under modeled conflicts; unique
      conflict rule tested; sync resumes mid-batch; WASM UDF deterministic and
      resource-bounded.

---

## M12 — Security, observability, admin UI, AI-native · ~4–5 weeks

Packages: `internal/security`, `internal/observe`, `admin-ui/`.
Full details and leakage caveats: [SECURITY.md](SECURITY.md).

- [ ] Security: TLS 1.3/mTLS (`crypto/tls`, cert reload); at-rest AES-256-GCM per
      4 KiB page/block with key hierarchy + KMS interface + rotation; client-side
      field-level encryption metadata; **searchable encryption** (AES-SIV equality
      tokens; bucketed order-preserving encoding) with documented leakage model —
      never marketed as full confidentiality; RBAC + ABAC + document-level policies
      enforced on every access path (tests for aggregation/lookup/change-stream/
      count/distinct/index-only bypasses); tamper-evident audit log with external
      anchor; rate limiting, IP allowlists, query cost limits, per-tenant budgets
      and admission control (basic query budget landed in M4).
- [ ] Observability: `core.Metrics` adapters (Prometheus text + OTel), OTel traces
      on queries/RPCs, `log/slog` structured logs, slow query log, query profiler/
      samples, per-collection/WAL/storage/compaction metrics, `net/http/pprof`
      behind admin auth.
- [ ] Admin API + web UI (`admin-ui/`): collections/documents, index manager,
      aggregation runner, change stream tail, cluster/replica/shard status, query
      profiler, backup/restore, advisor, audit search.
- [ ] AI-native (**off by default, opt-in**, per SECURITY.md): index advisor
      (query-log mining + stats → recommendations with approval), query regression
      detection, NL→MQL/SQL with validation + EXPLAIN + confirmation, semantic
      result cache, metrics anomaly detection. Schema context is sampled/redacted;
      encrypted fields and secrets excluded; audited; no auto-writes.
- [ ] Acceptance: encrypted-index queries match plaintext result sets; audit
      chain verifies; bypass tests fail-safe; advisor improves benchmark QPS;
      observability dashboards load; AI features disabled without explicit config.

---

## M13 — Backup, PITR, upgrades, production readiness · ~3–4 weeks

Packages: `internal/backup`, `internal/cli`, `internal/server`, docs.

- [ ] **Full backup** from a pinned MVCC snapshot (copy-on-write/file copy while
      writers continue) + checksummed manifest (cluster time, checkpoint LSN,
      per-file SHA-256); optional index files (else rebuild on restore).
- [ ] **Incremental backup** (changed files/WAL segment range since base).
- [ ] **Restore**: verify manifest + every file; refuse to overwrite a non-empty
      data directory unless forced; deterministic index rebuild option.
- [ ] **Point-in-time recovery**: replay WAL/oplog from backup checkpoint LSN to a
      target cluster time; idempotent; clear errors for out-of-range targets;
      backup encryption via KMS (M12).
- [ ] **Format versions & rolling upgrades**: manifest/backup/index formats accept
      current and N-1; feature gates; document upgrade/rollback procedure and test
      N→N+1→rollback.
- [ ] **Operations**: deployment guide, capacity/memory tuning (`MemoryBudgetBytes`,
      `GOMEMLIMIT`, cache sizing), runbooks (disk full, OOM, corruption, failover,
      restore), SLOs/dashboards, MongoDB migration guide (`mongodump`/BSON import,
      index/schema mapping).
- [ ] Acceptance: restore + PITR produce byte-equivalent state to a live snapshot;
      crash during backup/restore is safe; rolling upgrade test passes;
      `mkdoc doctor` detects corruption and recommends recovery.

---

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
  checker.
- **Performance gates**: `bench/` runs YCSB + doc + search + TS + cluster workloads
  per BENCHMARKS.md; `benchstat` significance; PR fails on >5% throughput or >10%
  p99 regression (p<0.05, 5 runs).

## Cross-cutting: performance engineering (Go)

- Allocation discipline: zero per-row allocations on hot read/write paths; arenas;
  `sync.Pool` buffers; avoid `any`/interface boxing and `map[string]any` in hot
  loops (`testing.AllocsPerRun`, `go test -gcflags=-m`, pprof).
- Actor-per-shard ownership (D6): no shared data locks on hot write path; channel
  hop only; measure actor serialization; optional read-lock snapshot fast path.
- `bufio.Writer` + `net.Buffers` batched wire writes; `SO_REUSEPORT` listeners;
  pooled buffers.
- I/O: `golang.org/x/sys/unix` for pread/pwrite/flock; no mmap by default (D18);
  io_uring only via a wrapper if measured as a clear win.
- Memory: `GOMEMLIMIT` ≈ 85% of cgroup limit, budgets from `MemoryBudgetBytes`,
  `GOGC` recorded; no unbounded caches.
- Profile every milestone (`go tool pprof` CPU/heap/mutex/block, `benchstat`);
  keep `bench/RESULTS.md`. Go assembly/SIMD only behind build tags when profiles
  justify it.

## Open decisions (revisit as data arrives)

1. Raft: hand-rolled package vs `hashicorp/raft` / `etcd/raft` (M8 start; hand-rolled
   by default for multi-raft control).
2. Vector index defaults: HNSW vs IVF-PQ by corpus size/memory (M6 measurements).
3. BSON codec: hand-rolled vs `go.mongodb.org/mongo-driver/bson` (prefer
   hand-rolled for allocation limits/zero-copy internals; decide M2).
4. `$regex` engine: RE2 (decided) — revisit PCRE2 behind build tag only if
   compatibility reports demand it.
5. Optional read-only mmap for cold large scans behind a flag (post-M10 bench).
