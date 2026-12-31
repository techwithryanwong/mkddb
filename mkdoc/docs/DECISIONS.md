# mkdoc — Decisions log (ADRs)

Short records of decisions taken for the initial build. Each has a revisit trigger.

## D1 — Language: Rust core, Rust workspace first
**Status:** decided.
**Decision:** the engine (storage, WAL, txn, index, query, protocol server) is Rust.
Control-plane tooling (admin UI, SDKs, AI glue) can be TS/Go.
**Why:** memory safety without GC pauses, predictable p99, thread-per-core
ownership, SIMD/io_uring access, zero-copy. Rust 1.92 available in the workspace.
**Revisit:** never for engine core; SDKs always in each client's native language.

## D2 — Backend: build greenfield, not reuse mkddb
**Status:** decided (per user direction).
**Decision:** no dependency on the existing Go `mkddb` engine. mkddb is only a
source of ideas/catalog references. The hot tier uses a new Rust fixed-width slot
format designed for documents (size classes, page checksums, zero-padded in-place
updates).
**Revisit:** none; if timing pressure appears, mkddb is a reference only.

## D3 — Scope: single node + replica set before sharding
**Status:** decided.
**Decision:** M1–M8 (single-node, then replica sets) come before M9 sharding. The
protocol must still accept and route sharded-cluster commands gracefully later.
**Why:** correctness/linearizability of one Raft group is a prerequisite for
multi-raft sharding.

## D4 — Wire compatibility: Mongo wire protocol first
**Status:** decided.
**Decision:** implement Mongo wire protocol (OP_MSG + hello + SCRAM-SHA-256 +
CRUD/indexes/cursors/transactions/aggregation subset) as the primary frontend so
existing drivers/ODMs work. SQL frontend (`doc->>'field'` syntax) and REST/gRPC
come after (M4/M12). Internal IR never leaks protocol types.
**Revisit:** add pgwire/MySQL wire only if demanded by users.

## D5 — Storage: hybrid fixed-width hot + columnar warm + object cold
**Status:** decided.
**Decision:** hot tier = fixed-width slots (size classes 64B..16KB, default max
16KB per doc); warm tier = ZSTD columnar blocks for bigger docs/cold collections;
cold = object storage cache. Automatic heat-based tiering.
**Why:** fixed-width gives O(1) reads, in-place updates, no record moves; columnar
gives analytics compression; object storage gives cheap scale.

## D6 — Concurrency: thread-per-core shards, OCC default, row locks fallback
**Status:** decided.
**Decision:** shard-per-core ownership; hot path has no shared locks; MVCC
snapshots for reads; OCC version check for writes; row locks only on write-write
conflict with wait-for graph deadlock detection.
**Revisit:** after M1 benchmark profiles.

## D7 — Durability: per-collection tiers, default Balanced
**Status:** decided.
**Decision:** `Strict` (fsync per commit), `Balanced` (group commit, ~1 ms),
`Fast` (~10 ms), `Ephemeral` (none). Default `Balanced`. Group commit leader/
follower batching with one fsync per batch.

## D8 — Replication: Raft (multi-raft), hand-rolled core
**Status:** decided, revisit at M8 start.
**Decision:** implement Raft directly (learning + control over performance and
single-process-group efficiency). Revisit `openraft` if M8 timeline slips >2
weeks.
**Why:** multi-raft with one group per shard needs tight storage integration
(WAL-backed log, snapshot = storage checkpoint).

## D9 — Vector index: HNSW default + IVF-PQ for large corpora
**Status:** decided, tune later.
**Decision:** HNSW (in-memory graph, persisted) default up to ~5M vectors;
IVF-PQ path for larger indexes and memory-constrained deployments; scalar
quantization (int8) option; metadata pre-filter via secondary indexes.

## D10 — WASM runtime: wasmtime (wasmi for edge build)
**Status:** decided.

## D11 — Storage layout: flat slot array with page checksums (not page-aligned sections) first
**Status:** decided for M1, measure later.
**Decision:** keep the cheap address `4096 + slot * width`; add page checksums per
4 KiB page. Revisit page-aligned sections if cache profiling shows a win.

## D12 — IO model: custom thread-per-core event loop for data plane; async (tokio) allowed for control plane
**Status:** decided.
**Decision:** data-plane listeners use `SO_REUSEPORT` + per-core worker threads
with blocking/pread (or io_uring on Linux); control-plane RPC (admin/cluster
management) may use an async runtime. Protocols are framed request/response;
long-lived cursors get dedicated streaming state.

## D13 — License: Apache-2.0 (workspace default)
**Status:** provisional, confirm with owner.
