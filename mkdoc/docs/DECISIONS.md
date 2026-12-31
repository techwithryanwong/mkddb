# mkdoc — Decisions log (ADRs)

Short records of decisions taken for the initial build. Each has a revisit trigger.

## D1 — Language: Go only (entire engine and tooling core)
**Status:** decided, final.
**Decision:** every engine component, server, client library, CLI, and tooling
in the mkdoc tree is written in **Go** (module `github.com/techwithryanwong/mkddb/mkdoc`,
Go 1.26). No Rust, no cgo on hot paths (`CGO_ENABLED=0` core build).
**Why:** one language for the whole team, fast iteration, strong standard library
(`net`, `crypto/*`, `encoding/*`, `testing`, `pprof`), good concurrency primitives
(goroutines/channels/netpoller), easy deployment as a single static binary, and
existing team velocity. Where raw single-core throughput of a hot kernel (e.g.
vector distance, scan/aggregate) needs more later, use algorithmic wins first,
then Go assembly/build-tagged SIMD if profiling proves it is worth it.
**Revisit:** never for the language choice.

## D2 — Backend: build greenfield, not reuse mkddb
**Status:** decided (per user direction).
**Decision:** no dependency on the existing Go `mkddb` engine. mkddb is only a
source of ideas/catalog references. The hot tier uses a new Go fixed-width slot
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
**Decision:** implement the Mongo wire protocol (OP_MSG + hello + SCRAM-SHA-256 +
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

## D6 — Concurrency: shard-per-worker, OCC default, row locks fallback
**Status:** decided.
**Decision:** each worker goroutine owns its shard state (no shared locks on the
hot path; cross-shard via channels/messages); MVCC snapshots for reads; OCC
version check for writes; row locks only on write-write conflict with wait-for
graph deadlock detection. Go's netpoller handles socket readiness; one connection
handler goroutine per connection is fine, with pooled buffers and bounded buffers.
**Revisit:** after M1 benchmark profiles (e.g. whether to batch connection I/O
into fewer workers).

## D7 — Durability: per-collection tiers, default Balanced
**Status:** decided.
**Decision:** `Strict` (fsync per commit), `Balanced` (group commit, ~1 ms),
`Fast` (~10 ms), `Ephemeral` (none). Default `Balanced`. Group commit via a single
committer goroutine + bounded request queue (one fsync per batch).

## D8 — Replication: Raft (multi-raft), hand-rolled core
**Status:** decided, revisit at M8 start.
**Decision:** implement Raft directly (learning + control over performance and
single-process-group efficiency). Revisit `hashicorp/raft` or `etcd/raft` if the M8
timeline slips >2 weeks.
**Why:** multi-raft with one group per shard needs tight storage integration
(WAL-backed log, snapshot = storage checkpoint).

## D9 — Vector index: HNSW default + IVF-PQ for large corpora
**Status:** decided, tune later.
**Decision:** HNSW (in-memory graph, persisted) default up to ~5M vectors;
IVF-PQ path for larger indexes and memory-constrained deployments; scalar
quantization (int8) option; metadata pre-filter via secondary indexes.

## D10 — WASM runtime: wazero
**Status:** decided.
**Decision:** `github.com/tetratelabs/wazero` (pure Go, no cgo). It works in tiny
builds and on all GOOS/GOARCH targets including `GOOS=js`.

## D11 — Storage layout: flat slot array with page checksums (not page-aligned sections) first
**Status:** decided for M1, measure later.
**Decision:** keep the cheap address `4096 + slot * width`; add page checksums per
4 KiB page. Revisit page-aligned sections if cache profiling shows a win.

## D12 — IO model: goroutine-per-connection + Go netpoller; shard-per-worker ownership
**Status:** decided.
**Decision:** listeners use `SO_REUSEPORT` with one accept loop per worker; each
connection is handled by a goroutine (cheap in Go, netpoller multiplexes). Data
plane uses `net.Conn` reads with pooled buffers and `bufio.Writer`;
long-lived cursors are streaming goroutines writing to a bounded channel. Mmap and
`pread` via `golang.org/x/sys/unix` where it helps (file I/O), `flock` for data-dir
locking. Control plane (admin HTTP, RPC) uses `net/http`, optionally gRPC.

## D13 — License: Apache-2.0 (module default)
**Status:** provisional, confirm with owner.
