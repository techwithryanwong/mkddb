# mkdoc — Detailed Implementation Plan

This is the working plan for building `mkdoc`, a greenfield NoSQL database (Rust core)
that aims to be strictly better than MongoDB / Couchbase / DynamoDB / Cassandra-class
systems. It is intentionally concrete: each milestone lists scope, tasks, the crate(s)
that own them, acceptance criteria, and benchmark gates.

Legend: `[ ]` todo · `[~]` in progress · `[x]` done.

Guiding rules (non-negotiable across all phases):

1. **Correctness first, then performance.** Every feature ships with crash/fault tests
   (torn writes, fsync failures), property tests, and a benchmark gate.
2. **No performance regression** on the benchmark suite between milestones
   (`docs/BENCHMARKS.md`).
3. **Every subsystem has an explicit failure model** (what happens on crash, full disk,
   OOM, network partition) documented in code and tests.
4. **No hidden global locks on hot paths.** Concurrency model is shard-per-core with
   OCC/row locks; any global mutex must be justified and benchmarked.
5. **Wire compatibility is a feature, not the architecture.** MQL/Mongo wire is a
   frontend over the internal IR; the engine never special-cases protocol details.

---

## M0 — Skeleton & foundations (this branch)

Goal: a compiling workspace with the full component map and the plan written down.

- [x] Workspace of 17 crates, zero external deps, `cargo check --workspace` green.
- [x] `mkdoc-core`: `Error`, `ObjectId`, `Value`, `Config`, `Clock`, `DurabilityLevel`.
- [x] Stubs + TODOs for every subsystem (storage, WAL, txn, index, doc, query,
      protocol, repl, shard, timeseries, edge, security, observe, server, cli).
- [x] Docs: architecture, decisions, benchmarks, this plan.
- [~] CI: `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test`, `cargo check`
      (add `.github/workflows/mkdoc.yml` when repo CI is set up).

Acceptance: `cargo check --workspace` passes; every milestone below maps to crates and
files that already exist as stubs.

---

## M1 — Storage engine v1 (hot tier + WAL + MVCC basics)

Goal: durable, crash-safe, single-node storage with O(1) PK reads and in-place updates.
This is the foundation everything else depends on; do not start M2 until it is solid.

Crates: `mkdoc-storage`, `mkdoc-wal`, `mkdoc-txn`, `mkdoc-core`.

### M1.1 On-disk layout & manifest
- [ ] Collection directory: `manifest.json` (format version, collection options, size
      class, index list, WAL checkpoint LSN, epoch) — atomic replace via write-tmp +
      fsync + rename.
- [ ] Hot data file (`.hot`): header (magic, version, slot size class, slot count,
      free-head), slots `4096 + slot * width` (same cheap address math as a fixed-row
      layout; consider page-aligned sections per 4 KiB page for cache friendliness).
- [ ] Size classes: 64B / 256B / 1KB / 4KB / 16KB default hot cap (configurable).
      Document goes to smallest class that fits; oversized → warm tier.
- [ ] Free list + backfill cursor persisted in header; tombstone status byte; used
      bitmap sidecar (1 bit/slot) rebuilt lazily; `VACUUM` + `COMPACT` jobs.
- [ ] Page checksums (CRC32C per 4 KiB page) + torn-write detection.

### M1.2 Write-ahead log (`mkdoc-wal`)
- [ ] Frame format: `len | lsn | type | crc32c | payload`; record types: Insert,
      Update(pre-image optional), Delete, TxBegin, TxCommit, TxAbort, Checkpoint,
      IndexOp, DDL.
- [ ] Multi-stream WAL (one per core shard); per-stream LSN; global commit ordering
      via a commit sequencer.
- [ ] **Group commit**: leader/follower batching, one fsync per batch, bounded queue
      with backpressure; metrics (batch size, fsync latency, queue depth).
- [ ] Durability tiers: `Strict` (fsync per commit), `Balanced` (group commit ~1ms),
      `Fast` (background fsync ~10ms), `Ephemeral` (no fsync). Configurable per
      collection, default `Balanced`.
- [ ] Checkpoint coordinator: flush hot pages to data file, record checkpoint LSN,
      truncate WAL segments; crash-safe ordering (fsync data before truncating WAL).
- [ ] Recovery: replay from checkpoint LSN; idempotent apply; truncate corrupt tail;
      property test: kill at every write boundary → recovered state == committed state.

### M1.3 MVCC + concurrency (`mkdoc-txn`)
- [ ] Version chain per slot: `(commit_ts, txn_id, pre-image pointer)` stored inline
      or in undo log; snapshot = read timestamp; visibility rule.
- [ ] Undo log for rollback/savepoints; memory budget per txn; spill-to-disk option.
- [ ] Lock manager: row/slot locks, wait-for graph, deadlock detection (abort victim),
      lock-wait timeout, retry with jitter.
- [ ] OCC path for single-doc updates: read `_ver`, validate at commit, retry loop.
- [ ] Garbage collection of dead versions: background GC respecting oldest active
      snapshot; incremental, no stop-the-world.
- [ ] Snapshot registry + pruning.

### M1.4 Storage engine API (`mkdoc-storage`)
- [ ] `StorageEngine` trait: `create/drop/list collection`, `get`, `put`, `delete`,
      `scan(range, snapshot)`, `batch`, `flush`, `stats`, `open`.
- [ ] In-memory `MemEngine` (tests, embedded ephemeral) + disk `DiskEngine`.
- [ ] Cursor abstraction with snapshot pinning.
- [ ] Arena/bump allocator per request + pools for hot buffers; no per-op heap
      churn on the read path (verified with allocation-count tests).

### M1.5 Acceptance / gates
- `cargo test` includes: crash matrix (fsync disabled/failing at each step), torn
  tail, concurrent insert/update stress, MVCC snapshot isolation tests.
- Microbench: point GET ≥ 150k ops/s/core, p99 < 200µs on 1 vCPU; write durability
  `Balanced` ≥ 20k commits/s/core (group commit batching ≥ 8 at c=16).
- No memory growth over 10M ops (RSS plateau test).

---

## M2 — Document layer + embedded API + CLI

Goal: usable embedded document database (SQLite-style) with a clean Go/Rust-like API.

Crates: `mkdoc-doc`, `mkdoc-codec`, `mkdoc-cli`.

- [ ] `Document` type (ordered map, cached encoded size, field index map), BSON
      encode/decode, canonical key ordering, size limit enforcement.
- [ ] JSON extended mapping (`$oid`, `$date`, `$numberLong`, `$binary`, `$decimal128`,
      `$numberDecimal`, `$regex`) for CLI/import/export.
- [ ] Collection = catalog entry + storage + indexes; options: doc size class,
      validator, durability tier, storage mode (btree/lsm — lsm deferred to M10).
- [ ] CRUD: `insert_one/many` (generate `_id` ObjectId if absent), `find` (filter,
      projection, sort, skip, limit, cursor), `update_one/many` (operators:
      `$set,$unset,$inc,$mul,$min,$max,$rename,$push/$each/$slice/$sort/$position,
      $pop,$pull,$pullAll,$addToSet,$currentDate,$bit`), `delete_one/many`,
      `replace_one`, `find_one_and_update/replace/delete`, `bulk_write`, `upsert`,
      `count`, `distinct`.
- [ ] Filters: `$eq,$ne,$gt,$gte,$lt,$lte,$in,$nin,$exists,$type,$regex,$elemMatch,
      $size,$all,$mod,$not,$and,$or,$nor,$expr` (basic); comparison order per BSON
      type order; array traversal semantics (match any element).
- [ ] Projection (include/exclude, `$slice`, `$elemMatch`), sort spec with collation.
- [ ] Validator: JSON Schema (`$jsonSchema`) with clear error envelopes; optional.
- [ ] Schema evolution v1: schema version per collection, read-time upcast hook.
- [ ] Embedded API: `mkdoc::open(path)`, `db.collection("x")`, `collection.find(...)`
      returning iterator; single-file mode (optional, later).
- [ ] CLI `mkdoc`: `init`, `shell` (MQL REPL), `import`/`export` (JSON/CSV/BSON),
      `stats`, `doctor`, `backup`/`restore`, `explain`.
- [ ] Acceptance: full CRUD matrix tests incl. nested paths, arrays, null/missing
      semantics; import/export round-trip byte-identical; 1M-doc insert ≥ 100k/s
      batch; find-by-`_id` p99 < 100µs.

---

## M3 — Index suite v1

Goal: everything a document DB needs for query performance, behind one `Index` trait.

Crates: `mkdoc-index` (+ hooks in `mkdoc-doc`, `mkdoc-storage`, `mkdoc-wal`).

- [ ] `IndexSpec`: single/compound fields + directions, unique, sparse, partial
      (`partialFilterExpression`), TTL (`expireAfterSeconds`), hidden, collation,
      wildcard projection, text weights, vector params (dim, metric, M, ef), geo.
- [ ] Order-preserving key encoding for tuples (type tag + normalized bytes;
      numeric cross-type ordering int/long/double/decimal; string collation).
- [ ] **B+tree** persisted: path indexes; composite; range scans; reverse scan;
      covering scans (return key fields without fetching doc); prefix compression;
      page-level CRC; cache of hot pages.
- [ ] **Hash** index: O(1) equality, unique enforcement.
- [ ] **Multi-key**: arrays fan out to entries, dedup within doc, array bounds
      (`$elemMatch` index bounds).
- [ ] **Wildcard** (`$**`): index every scalar path up to depth/entry limits.
- [ ] **Partial / sparse / hidden / TTL** (sweeper task: periodic batched deletes,
      expiry index on date field).
- [ ] **Functional/expression** indexes (computed from paths).
- [ ] Index maintenance hooked into write path (batch per statement, delta overlay
      bounded → merge/compact in background).
- [ ] **Online index builds**: background scan + write-capture (snapshot + change
      log) + atomic swap; resumable after restart; progress reporting; commit
      quorum in replica set (M8).
- [ ] Index stats: entries, size, build time, usage counters (for advisor).
- [ ] Acceptance: correctness property tests comparing indexed vs full-scan results
      on random docs/filters; build 10M docs ≤ 60s; index point lookup p99 < 150µs;
      write overhead with 1 secondary index ≤ 1.4x baseline.

---

## M4 — Query engine v1: planner, stats, executor

Goal: real query planning and fast execution for filters/aggregation.

Crates: `mkdoc-query`, `mkdoc-doc`, `mkdoc-index`.

- [ ] Logical IR: `Scan`, `IndexScan`, `IndexIntersect`, `IndexUnion`, `Filter`,
      `Project`, `Sort`, `TopK`, `Limit`, `Skip`, `Aggregate`, `Distinct`, `Join`,
      `Lookup`, `Unwind`, `Window`, `Union`, `Materialize`, `VectorSearch`,
      `TextSearch`, `GeoSearch`, `Traverse`, `ChangeStream`.
- [ ] MQL → IR frontend (`find`, `aggregate` pipeline stages).
- [ ] Rule-based optimizer: predicate pushdown, projection pruning, limit pushdown,
      constant folding, `$match` before `$group`, pipeline reordering (safe cases),
      index selection.
- [ ] Statistics: `ANALYZE` sampled NDV/MCV/histograms per indexed field, doc size
      histogram, collection count; persisted; invalidated/refreshed adaptively.
- [ ] Cost model: scan cost, index selectivity, join order over bounded sets
      (greedy + exhaustive small), index nested-loop vs hash join choice.
- [ ] Vectorized execution: batch-at-a-time columnar batches (Argsort/Filter/Project/
      HashAggregate/Join/HashJoin/TopK), SIMD-friendly tight loops, late
      materialization (payload fetch only for survivors).
- [ ] Streaming with backpressure + memory budget per query (spill to disk for large
      sorts/groups when over budget); cancellation/deadline via token.
- [ ] Aggregation: `$match,$project,$addFields,$group,$sort,$limit,$skip,$unwind,
      $lookup,$count,$facet,$unionWith,$out,$merge,$set,$unset,$replaceRoot,
      $replaceWith,$sortByCount,$sample,$bucket` + expression operators
      (`$field`, `$literal`, `$cond`, `$ifNull`, arithmetic, string, date, array).
- [ ] `distinct`, `countDocuments` (fast path via metadata/stats), `estimatedCount`.
- [ ] Explain: text + JSON; chosen plan vs alternatives + cost numbers; optimizer
      trace; **plan pinning** (`hint` / `planCache`); adaptive re-plan hooks.
- [ ] Prepared statements + compiled plan cache; result cache with dependency
      invalidation (table/collection epoch + version).
- [ ] Acceptance: differential correctness vs brute-force evaluator on randomized
      docs/queries (10k+ cases); TPC-H-like doc benchmark; index nested loop chosen
      correctly on selectivity tests; aggregate on 10M docs with index-ordered group
      near memory-bandwidth bound.

---

## M5 — Mongo wire protocol + auth + cursors

Goal: `mongosh`, drivers (Node/Python/Go/Java/C#) work for CRUD, indexes, cursors,
sessions, basic transactions.

Crates: `mkdoc-protocol` (`mongo` module), `mkdoc-server`, `mkdoc-security` (auth part).

- [ ] Listener: TCP + Unix socket, `SO_REUSEPORT` multi-accept, optional TLS 1.3.
- [ ] Wire: handshake (`hello`/`isMaster`/`buildInfo`/`getParameter`/`saslStart/
      saslContinue`/`saslSupportedMechs`), `OP_MSG` (sections kind 0/1), `OP_QUERY`
      legacy find/getMore/killCursors, `OP_REPLY`, `OP_COMPRESSED` (zstd/snappy/
      zlib), checksum presence.
- [ ] Auth: SCRAM-SHA-256 (with channel binding later), x.509 client certs, PLAIN.
- [ ] Commands: `find`, `insert`, `update`, `delete`, `findAndModify`, `getMore`,
      `killCursors`, `count`, `distinct`, `aggregate`, `createIndexes`,
      `dropIndexes`, `listIndexes`, `listCollections`, `listDatabases`, `drop`,
      `create`, `collMod`, `renameCollection`, `bulkWrite`, `hello`, `ping`,
      `buildInfo`, `serverStatus` subset, `endSessions`, `refreshSessions`.
- [ ] Logical sessions + retryable writes (retry on `TransientTransactionError`,
      session id + txn number dedup in a session collection).
- [ ] Cursors: server-side cursor state, batch sizes, `getMore` streaming
      (backpressure), cursor timeout/cleanup, `maxTimeMS`.
- [ ] Errors: Mongo error codes/labels for common cases (duplicate key 11000,
      validation 121, no such index, bad value, write conflict 112).
- [ ] Transactions commands (`startTransaction`/`commitTransaction`/
      `abortTransaction`) wired to `mkdoc-txn` (M7 enables multi-doc).
- [ ] Acceptance: `mongosh` connect + CRUD; official driver smoke tests for
      Go/Python/Node; protocol fuzz tests; streaming 1M-row cursor with constant RSS.

---

## M6 — Full index suite (advanced + search)

Goal: native search that today requires Mongo + Atlas Vector Search + Pinecone +
Elasticsearch.

Crates: `mkdoc-index`, `mkdoc-query`.

- [ ] **Inverted full-text**: tokenizer (Unicode), normalization, stemming (per
      language), stopwords, phrase queries, negation, prefix, BM25 scoring, weights
      per field, highlighting (`$meta:"searchScore"`), incremental updates.
- [ ] **Vector index**: HNSW (graph, ef/M params, filtering hooks) + IVF-PQ
      (training, nlist/nprobe, quantization) + scalar quantization (int8/binary);
      metrics cosine/dot/L2; upserts/soft-deletes + compaction/rebuild; recall@10
      monitoring; index options validated. Pre-filter via B-tree/bitmap indexes;
      post-filter fallback; planner cost chooses.
- [ ] **Hybrid search**: vector + BM25 fused via reciprocal rank fusion (RRF) as
      `$vectorSearch` + `$search` pipeline stages; tunable weights; metadata filters.
- [ ] **Geo**: 2dsphere (S2 cells) + 2d (geohash/quadtree), R-tree for bbox/within/
      intersects/near+maxDistance, `$geoNear` stage, spherical geometry accuracy tests.
- [ ] **Bitmap** indexes (roaring) for low-cardinality fields; **zone maps** per
      block; **bloom filters** per block/index.
- [ ] Index intersection & union; multi-index range merge; index-only verifier.
- [ ] Acceptance: ANN recall@10 ≥ 0.95 at target QPS (bench), BM25 ranking sanity,
      geo precision tests; search with metadata filter returns correct subset;
      write amplification budgets met.

---

## M7 — Transactions, consistency, conditional writes

Goal: full ACID across documents/collections with tunable durability/consistency.

Crates: `mkdoc-txn`, `mkdoc-doc`, `mkdoc-protocol`, `mkdoc-server`.

- [ ] Multi-document transactions: begin with snapshot, write set, read set,
      conflict detection (write-write, optionally write-skew/serializable SSI),
      commit/abort, savepoints, per-session state, timeout.
- [ ] 2PC for cross-shard transactions (coordinator log persisted; recovery;
      orphan handling; participant prepare/commit/abort).
- [ ] Read concerns: `local`, `majority`, `linearizable` (leader lease on
      replica set; read barrier with committed index); `snapshot`.
- [ ] Write concerns: `w:0/1/majority`, `j` (journal), `wtimeout`; map to durability
      tier + replication ack.
- [ ] Conditional writes: `update` with filter, upsert unique `_id`, CAS on `_ver`,
      `findAndModify` atomic; idempotency keys for retryable writes.
- [ ] Conflict handling: OCC retry with bounded attempts; deadlock victim abort
      with `TransientTransactionError`; lock timeout.
- [ ] Isolation: snapshot isolation default; SSI option for serializable
      (predicate locks or read-set validation) — design note first.
- [ ] Acceptance: Jepsen-style transaction isolation checker (Elle-like) on
      single node; concurrent transfer invariants; 2PC fault-injection tests
      (coordinator crash at every step).

---

## M8 — Replication: Raft, multi-raft, replica set, change streams

Goal: durable HA with automatic failover, follower reads, consistent change streams.

Crates: `mkdoc-repl`, `mkdoc-server`, `mkdoc-wal`.

- [ ] Raft core: term/vote/log/commit/apply state machine, leader lease + read
      index for linearizable reads, log compaction + InstallSnapshot, membership
      changes (joint consensus or single-server change), PreVote.
- [ ] Multi-Raft: one Raft group per shard/partition; metadata group for cluster
      config; group creation/routing; leader election per group.
- [ ] Transport: TCP + TLS, framed binary RPC, batching, pipelining, backpressure.
- [ ] Log storage on WAL; snapshots = storage checkpoint + manifest.
- [ ] Replica set mode (Mongo-compatible config, `replSetInitiate`, `replSetGetStatus`,
      `hello` with `setName`/`me`/`primary`/`secondaries`), primary/secondary roles,
      stepdown, priority, hidden/delayed members, read preference routing
      (primary/secondary/nearest + maxStalenessSeconds), write concern acks.
- [ ] Oplog: capped collection / structured entries (op, ns, o, o2, ts, v, wall,
      txnNumber), resume tokens (cluster time + op index), **change streams**
      (tailable cursor, `$changeStream` pipeline with `fullDocument`,
      `fullDocumentBeforeChange`, `resumeAfter`, `startAfter`, `startAtOperationTime`,
      `updateLookup`), transactional outbox guarantees, exactly-once consumer
      guidance.
- [ ] Cross-region async replication, global tables with per-field conflict
      resolution (LWW, max, merge, custom resolver) + causal consistency tokens.
- [ ] Acceptance: 3-node chaos tests (kill/partition/rejoin leader at random),
      linearizability checker; failover < 2s (tunable); replication lag metrics;
      change stream resume-after tests across restarts.

---

## M9 — Sharding & routing

Goal: horizontal scale with automatic balancing and online resharding.

Crates: `mkdoc-shard`, `mkdoc-protocol`, `mkdoc-server`.

- [ ] Router (mongos-like): parses target namespace, extracts shard key from
      query, prunes shards, scatters where needed, merges/sorts results, handles
      cursors.
- [ ] Shard key: hashed (default for monotonic `_id`) and range; compound keys;
      uniqueness constraints; `_id` uniqueness via hashed `_id` optional.
- [ ] Config metadata (Raft group): shards, databases, collections, chunks
      `[min, max)` per shard, version/epoch; watch/notify router on change.
- [ ] Chunk splitting (size threshold + split points via sampled keys), balancer
      (migrate chunks between shards, throttled, one at a time per collection),
      draining, zone sharding / tags.
- [ ] Chunk migration: snapshot + change capture + catch-up + cutover (two-phase
      with metadata epoch check); retriable.
- [ ] Online resharding: change shard key via dual-write + backfill + cutover.
- [ ] Distributed transactions: 2PC across shards (M7) + coordinator recovery.
- [ ] Read/write routing for transactions (anchor shard = coordinator).
- [ ] Acceptance: 3-shard cluster chaos tests; reshard while writes in flight;
      scatter-gather correctness vs single shard; balancer converges after skew.

---

## M10 — Tiered storage, LSM option, time-series

Goal: cheap scaling to large data + analytics without a separate warehouse.

Crates: `mkdoc-storage`, `mkdoc-timeseries`, `mkdoc-query`.

- [ ] Warm tier: columnar blocks (docs 4 KiB–1 MiB, and cold collections),
      ZSTD with dictionary/RLE/delta encodings, per-block zone maps + bloom,
      block index; pread + prefetch; `tier` transparent in reads.
- [ ] Cold tier: object storage trait (S3/GCS/local FS), local block cache with
      LRU eviction, async upload/download, pinned manifests, restore.
- [ ] Heat scoring (access count/recency/size), background placement job, query
      prefetch of warm blocks; thresholds configurable per collection.
- [ ] LSM storage mode option per collection (write-heavy): memtable (skiplist),
      flush to SSTable, leveled/tiered compaction, bloom filters, range scans.
- [ ] Time-series: time-bucket collections (bucket span auto by timestamp range),
      columnar buckets, compressed timestamps (delta-of-delta) + measurements;
      TTL/retention policy (drop whole buckets), downsampling/rollups, continuous
      aggregates (incremental materialized views + refresh scheduler), gap filling.
- [ ] Acceptance: warm-tier aggregate scan ≥ 3x faster than row decode; cold-tier
      restore/query round-trip; time-series ingest ≥ 500k points/s/core batched;
      retention drops buckets without rewriting.

---

## M11 — Edge/embedded, CRDT sync, WASM UDFs

Goal: offline-first apps and serverless/edge deployment with one engine.

Crates: `mkdoc-edge`, `mkdoc-server`, `mkdoc-cli`.

- [ ] Embedded mode: open DB path directly (no network), single-file snapshot
      format option, in-memory mode, WASM target scaffolding for browser.
- [ ] Sync protocol: scopes (per collection/query), change feed per scope, delta
      batches, checkpoints/resume, batching and compression, auth.
- [ ] Conflict resolution: LWW-register, merge for maps, counters (G/PN), OR-set,
      text CRDT (RGA) optional; custom resolvers; server-side reconciliation.
- [ ] Offline queue + retry + idempotency; reconnect/resume; partial sync.
- [ ] WASM UDFs/triggers/validators: wasmtime runtime, sandboxed, fuel limits,
      memory limits, host functions (limited doc access, logging), hot reload,
      language SDKs (Rust/TS/Go via wasm).
- [ ] Acceptance: two offline clients edit/merge without data loss under modeled
      conflicts; sync resumes mid-batch; WASM UDF runs with deterministic results
      and bounded resources.

---

## M12 — Security, observability, admin, AI-native

Crates: `mkdoc-security`, `mkdoc-observe`, `mkdoc-admin-ui`.

- [ ] Security: TLS 1.3/mTLS; at-rest AES-256-GCM per page/block with key hierarchy
      + KMS trait + rotation; client-side field-level encryption; **searchable
      encryption** (deterministic + order-preserving for range queries, encrypted
      indexes); RBAC + ABAC; document-level security policies (compiled into
      filters); audit log (tamper-evident chain); rate limiting; query cost limits;
      per-tenant resource governance/admission control.
- [ ] Observability: built-in metrics (Prometheus + OTel), traces on queries,
      structured logs, slow query log, query samples, per-collection stats, WAL/
      storage/compaction metrics, flame graph hooks.
- [ ] Admin API + web UI (`admin-ui/`): collection/document browser, index manager,
      aggregation runner, change stream tail, cluster/shard/replica status, query
      profiler, backup/restore.
- [ ] AI-native: index advisor (mined query log → recommend/create/drop indexes
      with approval), query regression detection, natural-language query → MQL/SQL
      with explain + confirmation, semantic result cache (embedding similarity),
      anomaly detection on metrics.
- [ ] Acceptance: encrypted-index queries match plaintext results; audit log
      verifies chain; advisor recommendations improve benchmark QPS measurably.

---

## Cross-cutting: testing strategy

- **Unit + integration** per crate; `cargo test --workspace`.
- **Property-based** (proptest/quickcheck) for codec round-trips, key encoding
  order preservation, B+tree invariants, CRDT convergence.
- **Model-based / differential**: random documents + random queries vs a brute-force
  reference evaluator; protocol round-trip fuzz.
- **Fault injection**: simulate fsync failure, short writes, torn tail, disk full,
  process kill at every write step; verify recovery invariants.
- **Distributed**: deterministic simulation / madsim or a small network harness for
  Raft/sharding; Jepsen/Elle-style consistency checker.
- **Performance gates**: `bench/` runs YCSB + doc workloads + vector/text search;
  PR fails if throughput regresses > 5% or p99 > 10% on reference hardware.

## Cross-cutting: performance engineering

- Allocation discipline: zero per-row allocations on hot read/write paths;
  arena allocators; buffer pools (verified with counting allocator in tests).
- Thread-per-core shard ownership (no shared locks on hot path); cross-shard via
  message passing.
- io_uring (Linux) for disk I/O; `SO_REUSEPORT` accept workers; `writev`/sendfile
  for results; optional kernel bypass later.
- Profile every milestone (pprof-equivalent/perf/flamegraph) and keep a
  `bench/RESULTS.md` log.

## Open decisions to revisit as data arrives

1. Hand-rolled Raft vs `openraft` (start hand-rolled for control; revisit if
   timeline slips).
2. Vector index: HNSW everywhere vs IVF-PQ for large indexes (both planned; pick
   default by measurement).
3. WASM runtime: wasmtime vs wasmi (wasmtime default; wasmi for edge size).
4. Wire protocol transport: tokio vs custom thread-per-core IO (thread-per-core is
   the performance bet; tokio can be used for control plane).
5. Storage hot format: page-aligned sections vs flat slot array (measure cache
   effects at M1).
