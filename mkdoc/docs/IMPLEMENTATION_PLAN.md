# mkdoc — Detailed Implementation Plan (pure Go)

This is the working plan for building `mkdoc`, a greenfield NoSQL database written
entirely in **Go** that aims to be strictly better than MongoDB / Couchbase /
DynamoDB / Cassandra-class systems. It is intentionally concrete: each milestone
lists scope, tasks, the package(s) that own them, acceptance criteria, and
benchmark gates.

Legend: `[ ]` todo · `[~]` in progress · `[x]` done.

Guiding rules (non-negotiable across all phases):

1. **Correctness first, then performance.** Every feature ships with crash/fault tests
   (torn writes, fsync failures), property tests, and a benchmark gate.
2. **No performance regression** on the benchmark suite between milestones
   (`docs/BENCHMARKS.md`).
3. **Every subsystem has an explicit failure model** (what happens on crash, full disk,
   OOM, network partition) documented in code and tests.
4. **No hidden global locks on hot paths.** Concurrency model is shard-per-worker
   (each worker owns its shard state; cross-worker ops use channels/messages) with
   OCC/row locks; any global mutex must be justified and benchmarked.
5. **Wire compatibility is a feature, not the architecture.** MQL/Mongo wire is a
   frontend over the internal IR; the engine never special-cases protocol details.
6. **Go idioms only.** `context.Context` for cancellation/deadlines, `log/slog` for
   structured logs, `net/http` for admin/REST, `encoding/binary`/`encoding/json`,
   interfaces for seams, goroutines + channels for concurrency. No cgo on hot paths;
   keep the core buildable with `CGO_ENABLED=0` (optional SIMD/assembly later behind
   build tags).

---

## M0 — Skeleton & foundations (this branch)

Goal: a compiling Go module with the full component map and the plan written down.

- [x] Go module `github.com/techwithryanwong/mkddb/mkdoc` (go 1.26), 17 packages,
      stdlib-only, `go build ./...`, `go vet ./...`, `go test ./...` green.
- [x] `internal/core`: `Error`, `ObjectID`, `Value`/`Document`, `Config`, `Clock`,
      `DurabilityLevel`, `Metrics` interface.
- [x] Stub types/interfaces + TODO specs for every subsystem (storage, WAL, txn,
      index, doc, query, protocol, repl, shard, timeseries, edge, security, observe,
      server, cli, cmd binaries).
- [x] Docs: architecture, decisions, benchmarks, this plan.
- [~] CI: `gofmt -l`, `go vet ./...`, `go test ./...`, `go build ./...`
      (add `.github/workflows/mkdoc.yml` when repo CI is set up).

Acceptance: `go build ./...` and `go test ./...` pass; every milestone below maps to
packages and files that already exist as stubs.

---

## M1 — Storage engine v1 (hot tier + WAL + MVCC basics)

Goal: durable, crash-safe, single-node storage with O(1) PK reads and in-place updates.
This is the foundation everything else depends on; do not start M2 until it is solid.

Packages: `internal/storage`, `internal/wal`, `internal/txn`, `internal/core`.

### M1.1 On-disk layout & manifest
- [ ] Collection directory: `manifest.json` (format version, collection options, size
      class, index list, WAL checkpoint LSN, epoch) — atomic replace via write-tmp +
      fsync + rename + dir fsync.
- [ ] Hot data file (`.hot`): header (magic, version, slot size class, slot count,
      free-head), slots `4096 + slot * width` (cheap address math); consider
      page-aligned sections per 4 KiB page for cache friendliness.
- [ ] Size classes: 64B / 256B / 1KB / 4KB / 16KB default hot cap (configurable).
      A document goes to the smallest class that fits; oversized → warm tier.
- [ ] Free list + backfill cursor persisted in the header; tombstone status byte; used
      bitmap sidecar (1 bit/slot) rebuilt lazily; `VACUUM` + `COMPACT` jobs.
- [ ] Page checksums (CRC32C via `hash/crc32` Castagnoli table) + torn-write detection.

### M1.2 Write-ahead log (`internal/wal`)
- [ ] Frame format: `len | lsn | type | crc32c | payload`; record types: Insert,
      Update(pre-image optional), Delete, TxBegin, TxCommit, TxAbort, Checkpoint,
      IndexOp, DDL.
- [ ] Multi-stream WAL (one per worker shard); per-stream LSN; global commit ordering
      via a commit sequencer.
- [ ] **Group commit**: one committer goroutine drains a queue / leader-follower
      batching, one fsync per batch, bounded queue with backpressure; metrics (batch
      size, fsync latency, queue depth).
- [ ] Durability tiers: `Strict` (fsync per commit), `Balanced` (group commit ~1ms),
      `Fast` (background fsync ~10ms), `Ephemeral` (no fsync). Configurable per
      collection, default `Balanced`.
- [ ] Checkpoint coordinator: flush hot pages to the data file, record checkpoint LSN,
      truncate WAL segments; crash-safe ordering (fsync data before truncating WAL).
- [ ] Recovery: replay from checkpoint LSN; idempotent apply; truncate corrupt tail;
      property test (Go `testing/quick` or gopter): kill at every write boundary →
      recovered state == committed state.

### M1.3 MVCC + concurrency (`internal/txn`)
- [ ] Version chain per slot: `(commit_ts, txn_id, pre-image pointer)` stored inline
      or in the undo log; snapshot = read timestamp; visibility rule.
- [ ] Undo log for rollback/savepoints; memory budget per txn; spill-to-disk option.
- [ ] Lock manager: row/slot locks, wait-for graph, deadlock detection (abort victim),
      lock-wait timeout, retry with jitter.
- [ ] OCC path for single-doc updates: read `_ver`, validate at commit, retry loop.
- [ ] Garbage collection of dead versions: background GC respecting the oldest active
      snapshot; incremental, no stop-the-world.
- [ ] Snapshot registry + pruning.

### M1.4 Storage engine API (`internal/storage`)
- [ ] `StorageEngine` interface (already sketched): create/drop/list collection, get,
      put, delete, scan, flush, stats.
- [ ] In-memory `MemEngine` (tests, embedded ephemeral — already skeletoned) + disk
      `DiskEngine` (hot + warm + cold + WAL).
- [ ] Cursor abstraction with snapshot pinning; `ScanRange`/chunked scan iterators.
- [ ] Arena/bump allocator per request + `sync.Pool` for hot buffers; no per-op heap
      churn on the read path (verified with `testing.AllocsPerRun` and a counting
      allocator test hook).

### M1.5 Acceptance / gates
- `go test ./...` includes: crash matrix (fsync disabled/failing at each step), torn
  tail, concurrent insert/update stress, MVCC snapshot isolation tests, `-race`.
- Microbench (`go test -bench`): point GET ≥ 150k ops/s/core, p99 < 200µs on 1 vCPU;
  write durability `Balanced` ≥ 20k commits/s/core (group commit batching ≥ 8 at c=16).
- No memory growth over 10M ops (RSS plateau test).

---

## M2 — Document layer + embedded API + CLI

Goal: usable embedded document database (SQLite-style) with a clean Go API.

Packages: `internal/doc`, `internal/codec`, `internal/cli`, `cmd/mkdoc`.

- [ ] `core.Document` helpers + `internal/codec`: BSON encode/decode, canonical key
      ordering, size limit enforcement, extended JSON (`$oid`, `$date`, `$numberLong`,
      `$binary`, `$decimal128`, `$numberDecimal`, `$regex`).
- [ ] Collection = catalog entry + storage + indexes; options: doc size class,
      validator, durability tier, storage mode (btree/lsm — lsm deferred to M10).
- [ ] CRUD: `insert_one/many` (generate `_id` ObjectID if absent), `find` (filter,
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
- [ ] Embedded API: `mkdoc.Open(path)`, `db.Collection("x")`, `collection.Find(...)`
      returning an iterator (`context.Context` aware); in-memory mode.
- [ ] CLI `mkdoc`: `init`, `shell` (MQL REPL), `import`/`export` (JSON/CSV/BSON),
      `stats`, `doctor`, `backup`/`restore`, `explain`.
- [ ] Acceptance: full CRUD matrix tests incl. nested paths, arrays, null/missing
      semantics; import/export round-trip byte-identical; 1M-doc insert ≥ 100k/s
      batch; find-by-`_id` p99 < 100µs.

---

## M3 — Index suite v1

Goal: everything a document DB needs for query performance, behind one `Index`
interface (`internal/index/index.go`).

Packages: `internal/index` (+ hooks in `internal/doc`, `internal/storage`, `internal/wal`).

- [ ] `IndexSpec`: single/compound fields + directions, unique, sparse, partial
      (`partialFilterExpression`), TTL (`expireAfterSeconds`), hidden, collation,
      wildcard projection, text weights, vector params (dim, metric, M, ef), geo.
- [ ] Order-preserving key encoding for tuples (type tag + normalized bytes;
      numeric cross-type ordering int/long/double/decimal; string collation).
- [ ] **B+tree** persisted: path indexes; composite; range scans; reverse scan;
      covering scans (return key fields without fetching the doc); prefix
      compression; page-level CRC; cache of hot pages.
- [ ] **Hash** index: O(1) equality, unique enforcement.
- [ ] **Multi-key**: arrays fan out to entries, dedup within doc, array bounds
      (`$elemMatch` index bounds).
- [ ] **Wildcard** (`$**`): index every scalar path up to depth/entry limits.
- [ ] **Partial / sparse / hidden / TTL** (sweeper goroutine: periodic batched
      deletes, expiry index on date field).
- [ ] **Functional/expression** indexes (computed from paths).
- [ ] Index maintenance hooked into write path (batch per statement, bounded delta
      overlay → merge/compact in background).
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

Packages: `internal/query`, `internal/doc`, `internal/index`.

- [ ] Logical IR (`internal/query/ir.go`): `Scan`, `IndexScan`, `IndexIntersect`,
      `IndexUnion`, `Filter`, `Project`, `Sort`, `TopK`, `Limit`, `Skip`, `Aggregate`,
      `Distinct`, `Join`, `Lookup`, `Unwind`, `Window`, `Union`, `Materialize`,
      `VectorSearch`, `TextSearch`, `GeoSearch`, `Traverse`, `ChangeStream`.
- [ ] MQL → IR frontend (`find`, `aggregate` pipeline stages) using `encoding/json`
      with size/depth limits.
- [ ] Rule-based optimizer: predicate pushdown, projection pruning, limit pushdown,
      constant folding, `$match` before `$group`, pipeline reordering (safe cases),
      index selection.
- [ ] Statistics: `ANALYZE` sampled NDV/MCV/histograms per indexed field, doc size
      histogram, collection count; persisted; invalidated/refreshed adaptively.
- [ ] Cost model: scan cost, index selectivity, join order over bounded sets
      (greedy + exhaustive small), index nested-loop vs hash join choice.
- [ ] Vectorized execution: batch-at-a-time columnar batches (Filter/Project/
      HashAggregate/Join/HashJoin/TopK), tight loops, late materialization (payload
      fetch only for survivors).
- [ ] Streaming with backpressure + memory budget per query (spill to disk for large
      sorts/groups when over budget); cancellation/deadline via `context.Context`.
- [ ] Aggregation: `$match,$project,$addFields,$group,$sort,$limit,$skip,$unwind,
      $lookup,$count,$facet,$unionWith,$out,$merge,$set,$unset,$replaceRoot,
      $replaceWith,$sortByCount,$sample,$bucket` + expression operators
      (`$field`, `$literal`, `$cond`, `$ifNull`, arithmetic, string, date, array).
- [ ] `distinct`, `countDocuments` (fast path via metadata/stats), `estimatedCount`.
- [ ] Explain: text + JSON; chosen plan vs alternatives + cost numbers; optimizer
      trace; **plan pinning** (`hint` / `planCache`); adaptive re-plan hooks.
- [ ] Prepared statements + compiled plan cache; result cache with dependency
      invalidation (collection epoch + version).
- [ ] Acceptance: differential correctness vs brute-force evaluator on randomized
      docs/queries (10k+ cases); TPC-H-like doc benchmark; index nested loop chosen
      correctly on selectivity tests; aggregate on 10M docs with index-ordered group
      near memory-bandwidth bound.

---

## M5 — Mongo wire protocol + auth + cursors

Goal: `mongosh`, drivers (Node/Python/Go/Java/C#) work for CRUD, indexes, cursors,
sessions, basic transactions.

Packages: `internal/protocol` (mongo.go, auth.go, cursor.go, errorcodes.go,
transport.go, compression.go), `internal/server`, `internal/security` (auth part).

- [ ] Listener: TCP + Unix socket, `SO_REUSEPORT` multi-accept workers (via
      `net.ListenConfig` + `golang.org/x/sys/unix`), optional TLS 1.3.
- [ ] Wire: handshake (`hello`/`isMaster`/`buildInfo`/`getParameter`/`saslStart/
      saslContinue`/`saslSupportedMechs`), `OP_MSG` (sections kind 0/1), `OP_QUERY`
      legacy find/getMore/killCursors, `OP_REPLY`, `OP_COMPRESSED` (zstd/snappy/
      zlib), checksum presence.
- [ ] Auth: SCRAM-SHA-256 (crypto/sha256 + crypto/hmac + PBKDF2), x.509 client
      certs, PLAIN.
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
      `abortTransaction`) wired to `internal/txn` (M7 enables multi-doc).
- [ ] Acceptance: `mongosh` connect + CRUD; official driver smoke tests for
      Go/Python/Node; protocol fuzz tests (`go test -fuzz`); streaming 1M-row cursor
      with constant RSS.

---

## M6 — Full index suite (advanced + search)

Goal: native search that today requires Mongo + Atlas Vector Search + Pinecone +
Elasticsearch.

Packages: `internal/index`, `internal/query`.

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

Packages: `internal/txn`, `internal/doc`, `internal/protocol`, `internal/server`.

- [ ] Multi-document transactions: begin with snapshot, write set, read set,
      conflict detection (write-write, optionally write-skew/serializable SSI),
      commit/abort, savepoints, per-session state, timeout.
- [ ] 2PC for cross-shard transactions (coordinator log persisted; recovery;
      orphan handling; participant prepare/commit/abort).
- [ ] Read concerns: `local`, `majority`, `linearizable` (leader lease on the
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

Packages: `internal/repl`, `internal/server`, `internal/wal`.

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

Packages: `internal/shard`, `internal/protocol`, `internal/server`.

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

Packages: `internal/storage`, `internal/timeseries`, `internal/query`.

- [ ] Warm tier: columnar blocks (docs 4 KiB–1 MiB, and cold collections),
      ZSTD with dictionary/RLE/delta encodings, per-block zone maps + bloom,
      block index; pread + prefetch; `tier` transparent in reads.
- [ ] Cold tier: object storage interface (S3/GCS/local FS), local block cache with
      LRU eviction, async upload/download, pinned manifests, restore.
- [ ] Heat scoring (access count/recency/size), background placement job, query
      prefetch of warm blocks; thresholds configurable per collection.
- [ ] LSM storage mode option per collection (write-heavy): memtable (skiplist or
      sorted append buffer), flush to SSTable, leveled/tiered compaction, bloom
      filters, range scans.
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

Packages: `internal/edge`, `internal/server`, `internal/cli`.

- [ ] Embedded mode: open a DB path directly (no network), single-file snapshot
      format option, in-memory mode, WASM target scaffolding (GOOS=js/wasm).
- [ ] Sync protocol: scopes (per collection/query), change feed per scope, delta
      batches, checkpoints/resume, batching and compression, auth.
- [ ] Conflict resolution: LWW-register, merge for maps, counters (G/PN), OR-set,
      text CRDT (RGA) optional; custom resolvers; server-side reconciliation.
- [ ] Offline queue + retry + idempotency; reconnect/resume; partial sync.
- [ ] WASM UDFs/triggers/validators: `github.com/tetratelabs/wazero` runtime (pure
      Go, no cgo), sandboxed, fuel/memory limits, host functions (limited doc
      access, logging), hot reload, language SDKs (Go/TinyGo/TS compiling to wasm).
- [ ] Acceptance: two offline clients edit/merge without data loss under modeled
      conflicts; sync resumes mid-batch; WASM UDF runs with deterministic results
      and bounded resources.

---

## M12 — Security, observability, admin, AI-native

Packages: `internal/security`, `internal/observe`, `admin-ui/`.

- [ ] Security: TLS 1.3/mTLS (`crypto/tls`); at-rest AES-256-GCM per page/block
      (`crypto/aes` + `cipher.NewGCM`) with key hierarchy + KMS adapter + rotation;
      client-side field-level encryption; **searchable encryption** (deterministic +
      order-preserving for range queries, encrypted indexes); RBAC + ABAC;
      document-level security policies (compiled into filters); audit log
      (tamper-evident chain); rate limiting; query cost limits; per-tenant resource
      governance/admission control.
- [ ] Observability: built-in metrics (Prometheus + OTel), traces on queries,
      structured logs (`log/slog`), slow query log, query samples, per-collection
      stats, WAL/storage/compaction metrics, pprof endpoints.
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

- **Unit + integration** per package; `go test ./... -race`.
- **Property-based** (`testing/quick` or gopter) for codec round-trips, key
  encoding order preservation, B+tree invariants, CRDT convergence.
- **Model-based / differential**: random documents + random queries vs a brute-force
  reference evaluator; protocol round-trip fuzz (`go test -fuzz`).
- **Fault injection**: simulate fsync failure, short writes, torn tail, disk full,
  process kill at every write step; verify recovery invariants.
- **Distributed**: in-process deterministic simulation harness (fake clock, message
  bus with partitions/reorder/duplicate) for Raft/sharding; Jepsen/Elle-style
  consistency checker.
- **Performance gates**: `bench/` runs YCSB + doc workloads + vector/text search;
  PR fails if throughput regresses > 5% or p99 > 10% on reference hardware
  (`go test -bench` + `benchstat`).

## Cross-cutting: performance engineering (Go-specific)

- Allocation discipline: zero per-row allocations on hot read/write paths; arenas;
  `sync.Pool` buffer pools; avoid `any`/interface boxing and `map[string]any` in hot
  loops (verified with `testing.AllocsPerRun` + escape analysis `-gcflags=-m`).
- Shard-per-worker ownership: each worker goroutine owns its shard state; no shared
  locks on hot paths; cross-shard via channels/message passing. Set `GOMAXPROCS`
  to cores; consider `runtime.LockOSThread` for worker loops only if profiling shows
  a win (Go's scheduler is work-stealing; ownership is logical, not OS-pinned).
- Use `bufio.Writer` + batched writes for wire responses; `writev`-style batching
  via `net.Buffers`; `SO_REUSEPORT` via `net.ListenConfig.Control`.
- I/O: `golang.org/x/sys/unix` for mmap/pread/flock; io_uring is not idiomatic in
  Go — use pread with a worker pool (or an io_uring wrapper lib only if measured as
  a clear win).
- Profile every milestone (`go tool pprof` CPU/heap/mutex/block, benchstat) and keep
  a `bench/RESULTS.md` log.
- Keep cgo off by default (`CGO_ENABLED=0`); optional hot-kernel assembly via Go
  assembler (`.s`) only where profiling justifies it.

## Open decisions to revisit as data arrives

1. Raft: hand-rolled package vs `hashicorp/raft` / `etcd/raft` (start hand-rolled
   for control over multi-raft; revisit if timeline slips).
2. Vector index: HNSW everywhere vs IVF-PQ for large indexes (both planned; pick
   default by measurement).
3. WASM runtime: `wazero` (pure Go, default) vs `wasmtime-go` (cgo).
4. Concurrency/IO model: goroutine-per-connection + netpoller + worker-owned shards
   (default) vs an explicit event loop library.
5. Storage hot format: page-aligned sections vs flat slot array (measure cache
   effects at M1).
6. BSON codec: hand-rolled vs `go.mongodb.org/mongo-driver/bson` (prefer hand-rolled
   for zero-copy + allocation limits; decide in M2).
