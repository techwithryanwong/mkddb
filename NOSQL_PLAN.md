# Superior NoSQL Database — Greenfield Blueprint

> You are not constrained by mkddb or any existing engine. This document is a from-scratch
> design for a document/NoSQL database that beats MongoDB, Couchbase, DynamoDB, Cassandra,
> ScyllaDB, Redis-class stores, and ArangoDB on the dimensions that matter, and integrates
> capabilities none of them combine well. Where mkddb primitives help, they are listed as
> optional accelerators in Appendix A — never as requirements.

---

## 0. The thesis

Every incumbent NoSQL engine is a compromise baked in 2009–2015:

- **MongoDB** = B-tree-per-collection + WiredTiger page cache + journal. Great DX,
  but record moves on growth, cache double-buffering, no native vector/graph/time-series,
  separate `mongos` hop, heavy RSS.
- **Couchbase** = memory-first + async persistence. Fast reads, weak durability defaults,
  GSI as a separate service.
- **DynamoDB** = managed only, key design tax, expensive, no ad-hoc queries.
- **Cassandra/Scylla** = LSM writes, tombstone hell, no real transactions, query
  language is CQL (limited).
- **Redis** = single-threaded (mostly), in-memory only unless AOF, no document query.
- **ArangoDB** = multi-model but RocksDB underneath, no fixed-width, heavy.

**The gap nobody fills:** a single engine that is simultaneously (1) OLTP-fast on
small documents, (2) analytically capable without a separate warehouse, (3) natively
vector + full-text + geo + time-series, (4) edge/embeddable with sync, (5) durable by
default with tunable latency, (6) multi-model (doc + KV + graph + TS), and (7) cheap
to operate (small RSS, small on-disk). That is the target.

---

## Part A — What you need (foundational components)

### A.1 Storage engine

1. **Hybrid storage layout (the core bet).**
   - **Hot tier:** fixed-width inline slots for documents up to a configurable cap
     (default 4 KiB). O(1) PK address, in-place update (zero-pad), no record moves.
     This is the OLTP win.
   - **Warm tier:** columnar compressed blocks (ZSTD, dictionary + RLE + delta) for
     documents 4 KiB–1 MiB and for cold collections. This is the analytics win and
     the size win.
   - **Cold tier:** object storage (S3/GCS) for archives, with local cache. Automatic
     tiering by access recency + size (heat score).
   - A document's tier is chosen at write time by size and updated by a background
     "re-tier" job. Reads transparently fetch from the right tier.
   - Nobody does this in one engine today (Mongo has only WT; Snowflake has only
     columnar; RocksDB has only LSM).

2. **Write-ahead log with tiered fsync.**
   - Append-only, CRC32C-framed, group commit (leader batches waiters, single fsync).
   - Durability tiers per collection: `durable` (per-commit fsync), `balanced`
     (group commit, ~ms), `fast` (async, ~10ms, Redis everysec-style), `ephemeral`
     (no fsync, cache only). Default `balanced`.
   - Multi-stream WAL (one stream per shard) for parallelism; per-stream ordering
     preserved for replication.

3. **MVCC + snapshot isolation.**
   - Per-transaction snapshot, readers never block writers.
   - Row/slot versioning with undo log; garbage collection of old versions by a
     background vacuum that respects active snapshots.
   - Read concerns: local / majority / linearizable, mapped to commit + replication
     ack.

4. **Concurrency control.**
   - Optimistic concurrency control (OCC) for documents (version field `_ver`),
     with automatic retry on conflict for idempotent ops.
   - For contended hot keys: pessimistic row locks with wait-for graph deadlock
     detection (1213) and lock-wait timeout (1205).
   - Thread-per-core / shard-per-core execution (Seastar-style): each CPU owns its
     shards; cross-shard ops use message passing. This is the single biggest
     throughput lever vs Mongo's global locks.

5. **Memory management.**
   - Arena/bump allocators per request; `sync.Pool` for hot objects; zero-copy
     where possible.
   - Explicit memory budgets per connection/query; reject/queue on exceed.
   - OS page cache + optional direct I/O for large scans (bypass cache pollution).
   - Huge pages, NUMA-aware allocation on Linux.

### A.2 Indexing (the make-or-break)

Nobody combines all of these in one engine. Integrate them all:

1. **Clustered primary index** by `_id` (documents stored in PK order in hot tier).
2. **Secondary B+tree** on any field path (ascending/descending, compound).
3. **Hash index** for exact equality (O(1)).
4. **Multi-key index** for arrays (fan-out, with dedup).
5. **Inverted full-text index** (BM25, tokenization, stemming, highlighting) —
   native, not a separate service.
6. **Vector index** (HNSW + IVF-PQ) as a first-class index type, hybrid with
   metadata filters (pre-filter or post-filter, planner chooses).
7. **Geo index** (R-tree / S2 cells) for 2d/2dsphere.
8. **Partial / sparse / unique / collation / hidden** index options.
9. **TTL index** with background sweeper + per-document expiry.
10. **Wildcard index** (`$**`) indexing every scalar path.
11. **Functional/expression index** on arbitrary computed values.
12. **Covering index** (projection served entirely from index).
13. **Zone maps / min-max** per block for range pruning on every column.
14. **Bloom filters** per block for high-cardinality equality.
15. **Bitmap indexes** for low-cardinality fields (status, type, tenant).
16. **LSM-friendly write-optimized index** option for write-heavy collections
    (memtable + SSTable + compaction), chosen per collection. Let the user pick
    B-tree (read-optimized) or LSM (write-optimized) storage per collection —
    Mongo forces one.

Online index builds, resumable, with progress and commit quorum in clusters.

### A.3 Query layer

1. **Document query language** (MQL-compatible subset) + **SQL for documents**
   (DuckDB-style `SELECT ... FROM collection WHERE doc->>'age' > 30`). Both
   frontends lower to one relational IR.
2. **Aggregation pipeline** with all stages, lowered to a relational plan with
   hash/group, window, top-K, join.
3. **Vector search** (`$vectorSearch`) and **hybrid search** (vector + BM25 via
   RRF) as first-class stages, using the vector + text indexes together.
4. **Graph traversal** (`$graphLookup` and a dedicated `TRAVERSE` operator) with
   index-backed edge expansion.
5. **Cost-based optimizer** with statistics (NDV, histograms, MCV, correlation),
   join reordering, index selection, adaptive query execution (re-plan mid-query
   based on observed cardinality), runtime filters (bloom from build side).
6. **Vectorized execution** (batch-at-a-time, SIMD where possible) on columnar
   batches; late materialization (fetch payload only for survivors).
7. **Streaming results** with backpressure; cursor resume tokens.
8. **Prepared statements + plan cache + result cache** with dependency-based
   invalidation.
9. **Query hints** and explain plans (text + JSON + tree) that are actually useful.

### A.4 Transactions and consistency

- Single-document atomicity always (no transaction needed).
- Multi-document ACID transactions with snapshot isolation, 2PC across shards.
- Conditional writes (compare-and-set) and idempotency keys.
- Read-your-writes, monotonic reads guarantees across replicas.
- Conflict resolution for offline/edge sync (CRDTs for counters/sets, LWW for
  scalars, custom resolvers).

### A.5 Replication and HA

- Raft-based replication (not Paxos gossip) for strong consistency; leader
  leases for reads.
- Multi-Raft: one Raft group per shard, so failures are isolated.
- Read replicas with follower reads (bounded staleness).
- Automatic failover, split-brain protection via quorum.
- Cross-region async replication with conflict resolution.

### A.6 Sharding

- Hash or range sharding by shard key; zone sharding for data locality.
- Automatic chunk splitting and balancing; no manual chunk management.
- Scatter-gather with pruning (query planner prunes shards by shard-key
  predicates).
- Resharding online (like MongoDB 5.0+ but cheaper via chunk migration with
  consistent hashing).

### A.7 Time-series (first-class)

- Automatic time bucketing, columnar storage per bucket, retention policies,
  continuous aggregates (materialized views that refresh incrementally), downsampling.
- No separate time-series collection type hacks — any collection can be
  time-series by declaring a time field.

### A.8 Edge / embedded / sync

- Embeddable library (like SQLite) with the same engine, single file.
- Bidirectional sync with conflict resolution (Realm/Couchbase Mobile style) for
  offline-first apps.
- WASM build for browser/edge.

### A.9 Security

- TLS 1.3, mTLS, encryption at rest (AES-256) with KMS integration.
- Field-level encryption (client-side, queryable via deterministic encryption).
- Searchable encryption (order-preserving / homomorphic-ish) for sensitive fields.
- RBAC + ABAC (row/document-level security policies).
- Audit log of all data access.
- Rate limiting, IP allowlists, query cost limits.

### A.10 Observability

- OpenTelemetry traces/metrics/logs built in.
- Slow query log, query samples, index usage stats.
- Per-collection/table metrics.
- Health checks, readiness, profiling endpoints (pprof, flame graphs).
- Admin UI (web) with document browser, index advisor, query tuner.

---

## Part B — What competitors are NOT doing (the novel integrations)

This is the actual answer to "what can I integrate that they're not doing." Each is
a concrete integration opportunity.

### B.1 Vector search as a core index, not a bolt-on
MongoDB Atlas Vector Search, Couchbase, and Pinecone are separate services/engines.
**Integrate:** HNSW + IVF-PQ + scalar quantization inside the same storage engine,
with hybrid (vector + BM25) via reciprocal rank fusion, and pre-filtering using
B-tree indexes (planner picks pre vs post filter). Result: one system for RAG
instead of Mongo + Pinecone + Elasticsearch.

### B.2 Fixed-width OLTP + columnar analytics in one engine (HTAP)
TiDB/Cockroach do HTAP via separate TiFlash columnar store. **Integrate:** hot
tier fixed-width + warm tier columnar in the same process, with the planner
routing aggregate queries to columnar blocks automatically. No separate cluster.

### B.3 Multi-model without model tax
ArangoDB is multi-model but pays RocksDB overhead. **Integrate:** documents as
primary; KV (GET/SET on `_id`) as a zero-overhead view; graph edges as documents
with `_from/_to` + traversal operator; time-series as collections with time
bucketing. One storage engine, one transaction, one query language.

### B.4 Edge/offline-first with CRDT sync
Realm/Couchbase Mobile exist but separate from server. **Integrate:** the same
engine embeds (SQLite-style) and syncs bidirectionally with conflict resolution
(CRDTs + custom resolvers) as a built-in replication mode, not a separate product.

### B.5 AI-native database features
- **Auto-indexing:** observe query log, suggest/create indexes automatically
  (with approval), drop unused indexes.
- **Natural language query:** LLM translates to MQL/SQL using schema + samples;
  runs with EXPLAIN; user confirms.
- **Anomaly detection** on metrics/time-series built in.
- **Semantic cache:** cache query results by embedding similarity, not just
  exact match.
- **Document summarization/enrichment** hooks (call model on insert).

### B.6 Searchable/encrypted fields
MongoDB has CSFLE (client-side) but not server-side searchable. **Integrate:**
deterministic + order-preserving encryption for indexed fields, so you can query
encrypted data without decrypting, plus standard at-rest encryption. Unique
differentiator for regulated industries.

### B.7 WASM UDFs and triggers
SQLite has no WASM UDFs natively; Postgres has PL/pgSQL. **Integrate:** run
triggers, validators, and UDFs as WASM modules in-process (sandboxed, fast,
portable). Users write Go/TinyGo/TS, compile to WASM, load into DB (wazero runtime).

### B.8 Tiered storage with heat-based placement
Snowflake separates compute/storage but not tiered within one node. **Integrate:**
hot (RAM) → warm (local SSD, fixed-width) → cold (object storage, columnar) with
automatic migration by heat score, and query-time prefetch. Single node can hold
PBs cheaply.

### B.9 Zero-copy network + io_uring
Most DBs use epoll + buffered I/O. **Integrate:** io_uring for disk I/O,
SO_REUSEPORT multi-accept workers, sendfile/writev for results, kernel bypass
(DPDK) optional for high-end. Target: 1M+ QPS/core for point gets.

### B.10 Deterministic, explainable plans
Mongo's optimizer is a black box. **Integrate:** every plan is a DAG with cost
estimates; `EXPLAIN` shows chosen vs alternatives and why; hints are first-class;
plan stability (pin a plan). Removes the "Mongo chose a bad index" pain.

### B.11 Schema evolution as data
Mongo has no migration framework. **Integrate:** versioned schemas per collection,
lazy migration on read (read-time upcast), background backfill with progress,
rollback. Treat schema changes like code deploys.

### B.12 Outbox / CDC / event sourcing native
Apps bolt on Debezium. **Integrate:** every write emits a structured event to an
internal log with transactional guarantee (transactional outbox built in); change
streams with exactly-once semantics and resume tokens; materialized views that
update incrementally.

### B.13 Cost-based resource governance
**Integrate:** per-tenant/per-query CPU, memory, I/O budgets; admission control
with queueing; SLO-based throttling; noisy-neighbor isolation via cgroups.

### B.14 Multi-region active-active with CRDTs
Global tables (DynamoDB Global Tables) are LWW. **Integrate:** per-field
conflict resolution strategies (LWW, max, merge, custom WASM resolver) with
causal consistency; read from nearest region.

### B.15 Observability as a product
**Integrate:** built-in dashboards, automatic index advisor, query regression
detection (alert when a query's plan/latency regresses), cost attribution per
query/tenant.

### B.16 Serverless/edge-native
**Integrate:** scale-to-zero, cold start < 50ms, billing per query, edge
replicas near users. Embeddable + sync makes this trivial.

---

## Part C — Proposed greenfield architecture

```
┌──────────────────────────────────────────────────────────────┐
│  Clients: mongosh, drivers, SQL clients, HTTP/REST, gRPC      │
├──────────────────────────────────────────────────────────────┤
│  Protocol layer: Mongo wire, SQL, REST, gRPC, Redis (compat) │
├──────────────────────────────────────────────────────────────┤
│  Query frontend: MQL + SQL + GraphQL → unified relational IR  │
│  Optimizer: cost-based, adaptive, hints, explain             │
│  Execution: vectorized, streaming, parallel (thread-per-core) │
├──────────────────────────────────────────────────────────────┤
│  Document layer: CRUD, update operators, aggregation, txn     │
├──────────────────────────────────────────────────────────────┤
│  Index layer: B-tree, hash, multi-key, FTS, vector(HNSW),     │
│               geo, partial, TTL, wildcard, functional, bitmap │
├──────────────────────────────────────────────────────────────┤
│  Storage engine: hot fixed-width slots / warm columnar blocks │
│                 / cold object storage; MVCC; WAL (group commit)│
├──────────────────────────────────────────────────────────────┤
│  Concurrency: OCC + row locks + shard-per-worker goroutines   │
├──────────────────────────────────────────────────────────────┤
│  Replication: multi-Raft, follower reads, cross-region        │
│  Sharding: hash/range/zone, online resharding                 │
├──────────────────────────────────────────────────────────────┤
│  Edge/sync: embeddable, CRDT sync, WASM UDFs                  │
├──────────────────────────────────────────────────────────────┤
│  Security: TLS, at-rest + field-level + searchable encryption │
│  Observability: OTel, admin UI, index advisor                 │
└──────────────────────────────────────────────────────────────┘
```

Language: **Go only** (Go 1.26, module `github.com/techwithryanwong/mkddb/mkdoc`).
The entire engine — storage, WAL, txn, indexes, query engine, protocols,
replication, sharding, timeseries, edge/sync, security, server, CLI — is Go, with
no Rust and no cgo on hot paths (`CGO_ENABLED=0` core build). Go gives a single
static binary, a strong stdlib (`net`, `crypto/*`, `encoding/*`, `testing`, `pprof`),
goroutines/channels + netpoller for concurrency, and fast team iteration. Hot
kernels get algorithmic wins first; Go assembly/build-tagged SIMD only if
profiling proves it is worth it. The concrete Go skeleton (17 packages, zero
external deps, compiles and tests clean) and the detailed milestone plan live in
`mkdoc/` — see `mkdoc/docs/IMPLEMENTATION_PLAN.md`, `mkdoc/docs/DECISIONS.md`,
`mkdoc/docs/ARCHITECTURE.md`, `mkdoc/docs/BENCHMARKS.md`.

---

## Part D — Phased roadmap (greenfield, Go)

The detailed, task-level plan is in `mkdoc/docs/IMPLEMENTATION_PLAN.md` (milestones
M0–M12, with per-task checkboxes, owning packages, acceptance criteria and benchmark
gates). Summary:

M0: Go module + package skeleton + docs (done on this branch).
M1: Storage engine v1 — hot fixed-width tier, WAL group commit, MVCC, basic B-tree.
M2: Document layer + embedded Go API + CLI.
M3: Index suite v1 — B-tree/hash/multikey/partial/TTL/wildcard/functional/online builds.
M4: Query engine v1 — IR, MQL frontend, optimizer + stats, vectorized executor, aggregation.
M5: Mongo wire protocol + SCRAM auth + cursors + sessions, `mongosh` works.
M6: Full search suite — FTS/BM25, vector HNSW/IVF-PQ, hybrid RRF, geo, bitmap/bloom/zone maps.
M7: Transactions & consistency — multi-doc ACID, 2PC, read/write concerns, conditional writes.
M8: Replication — Raft/multi-raft, replica sets, oplog, change streams, cross-region.
M9: Sharding — router, shard keys, chunks/migration/balancer, online resharding, zones.
M10: Tiered storage (warm columnar, cold object), LSM option, time-series + continuous aggregates.
M11: Edge/embedded, CRDT sync, offline queue, WASM UDFs (wazero).
M12: Security (TLS, at-rest + field-level + searchable encryption, RBAC/ABAC, audit),
      observability (metrics/OTel/slow log/pprof), admin API + UI, AI-native features.

---

## Part E — Benchmarks and KPIs

- YCSB A/B/C/D/E/F, plus: nested update, aggregation, vector search (ANN
  recall@10, QPS), hybrid search, time-series ingest+query.
- Targets (1 vCPU / 1 GiB, vs MongoDB 7.x): 3-5x QPS on YCSB C (point reads),
  2-3x on A (update-heavy), p99 < 2ms point get, RSS < 200MB at 1M docs,
  on-disk < 50% of Mongo for same data, cold start < 50ms (embedded).
- Gate: every phase includes benchmark regression check.

---

## Part F — Risks

- Building a storage engine from scratch is multi-year. Mitigation: ship in phases
  (M1 vertical slice first: hot slots + WAL + MVCC + point get/put), keep
  benchmarks as gates, and reuse stdlib/high-quality Go libraries for commodity
  parts (zstd, argon2, wazero) instead of re-implementing them.
- Go hot-kernel throughput vs hand-tuned C/Rust. Mitigation: measure first; use
  algorithmic wins (columnar batches, late materialization, zero-alloc hot paths,
  pooled buffers); add Go assembly/SIMD behind build tags only where profiles
  justify it. The bigger wins come from architecture (fixed slots, no record
  moves, group commit, native search indexes), not micro-optimizations.
- Mongo wire protocol completeness is huge. Mitigation: compatibility shim
  (FerretDB approach) first, optimize second.
- Team size. Mitigation: phased; ship embedded + single-node first; defer
  sharding/multi-region.

---

## Appendix A — Where things live

The Go skeleton is in `mkdoc/` (17 packages under `internal/`, binaries in `cmd/`):

- `internal/core`, `codec` — shared types, BSON/JSON, paths
- `internal/storage`, `wal`, `txn`, `index` — engine primitives
- `internal/doc`, `query` — document layer + query engine
- `internal/protocol`, `server` — Mongo wire/SQL/REST + daemon
- `internal/repl`, `shard`, `timeseries` — distributed + time-series
- `internal/edge`, `security`, `observe` — edge/sync/WASM, security, observability/AI

Each package has stub types/interfaces and `TODO(Mx):` comments for the work to be
done; the detailed task list is `mkdoc/docs/IMPLEMENTATION_PLAN.md`.

## Appendix B — Decisions already taken (see `mkdoc/docs/DECISIONS.md`)

1. Language: **Go only** — no Rust, no cgo on hot paths.
2. Backend: build the storage engine greenfield (no reuse of mkddb code).
3. Scope: single-node + replica set first, then sharding.
4. Wire compat: Mongo wire protocol first (ecosystem compatibility), SQL/REST later.