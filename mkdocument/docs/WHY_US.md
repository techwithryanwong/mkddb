# Why mkdocument

`mkdocument` is a new, Go-only document database designed around a small set of
deliberate bets. Each one is backed by a design decision in
[ARCHITECTURE.md](ARCHITECTURE.md) / [DECISIONS.md](DECISIONS.md) and a measurable
gate in [BENCHMARKS.md](BENCHMARKS.md). Here is what makes mkdocument attractive.

## 1. Built for modest hardware first (1 vCPU / 1 GiB and up)

mkdocument is designed so a small box feels like a bigger one:

- **Predictable memory.** Data is read through `pread`/`pwrite` and a bounded,
  worker-sharded PageCache (no mmap by default). Engine memory is capped by
  `MemoryBudgetBytes`; the server sets `GOMEMLIMIT` near the container limit, and
  memory budgets are enforced from the first milestone. Process RSS and kernel
  page cache are measured separately and reported clearly.
- **Compact data on disk.** Hot documents live in fixed-width slots with small
  size classes (64 B – 4 KiB for typical docs), so short records stay dense.
  Larger or colder documents move to a ZSTD-compressed warm block store; cold
  blocks can live in object storage. You pay for the size you actually use.
- **One process, many capabilities.** Document CRUD, search (full-text, vector,
  geo), time-series, cache-style KV, embedded mode, backup/PITR, metrics and the
  admin API all live in one binary. A small deployment does not need to run a
  database plus separate search/vector services.
- **Efficient durable writes.** Group-commit WAL batches concurrent commits behind
  one fsync per batch, with per-collection durability tiers (`Strict`, `Balanced`,
  `Fast`, `Ephemeral`) so latency and safety are tunable per workload.
- **Quick start, small footprint.** A single CGO-free Go binary starts fast and
  runs the same engine embedded (library), standalone, as a replica set, or in a
  sharded cluster.

All low-hardware targets and the exact reference container/configuration are in
[BENCHMARKS.md](BENCHMARKS.md).

## 2. A fast hot path by construction

- **Direct identity path:** `_id` → primary index → stable `DocID` → locator
  table → compact slot. Point reads do the minimum work, and only the requested
  fields are decoded.
- **In-place updates:** when a document still fits its slot, the new bytes are
  written in place and the previous version goes to the history log. No record
  moves, and no touching unrelated data.
- **Stable identity, clean relocation:** when a document grows into another size
  class, or moves to the warm/cold tier, only the locator changes. Secondary
  indexes, MVCC versions and change streams reference the stable `DocID`, so
  relocations stay O(1) and never trigger index rewrites.
- **No global lock on hot paths:** an actor-per-shard design owns writes per
  shard, while reads use lock-free MVCC snapshots. Cross-shard work is explicit
  message passing.
- **Lean execution:** zero-allocation hot paths, pooled buffers, vectorized
  batch-at-a-time operators, raw-bytes filtering before decode, covering indexes,
  top-K heaps, hash joins and streaming cursors with backpressure.

## 3. Rich capabilities built in, consistently designed

- **Complete index suite as first-class citizens:** B+tree (ordered, compound,
  covering, reverse scans), hash, multi-key arrays, full-text BM25, vector (HNSW +
  IVF-PQ, int8/binary quantization, metadata filtering), geo, bitmap, bloom
  filters, zone maps, partial, sparse, TTL, wildcard, functional and hidden
  indexes — with online, resumable index builds.
- **One query engine for MQL and SQL:** both frontends lower to the same IR and
  share a cost-based optimizer with statistics/histograms, adaptive re-planning,
  plan pinning/hints, explain plans and optimizer trace.
- **Search and analytics in the same system:** `$vectorSearch`, hybrid
  vector + BM25 with reciprocal rank fusion, `$search`, `$geoNear`, and
  aggregation pipelines run against the same collections with the same
  transactions and access controls.
- **Time-series:** columnar time buckets with delta-of-delta/Gorilla compression,
  retention that drops whole buckets, downsampling rollups and incremental
  continuous aggregates.
- **ACID transactions and strong consistency:** multi-document snapshot
  isolation, optional serializable isolation, OCC with row-lock fallback,
  write-write conflict detection, two-phase commit with replicated decisions,
  tunable read/write concerns and causal-consistency tokens for replica sets.
- **Replication and scale-out:** multi-Raft with a dedicated Raft log, replica
  sets with automatic failover, an oplog with resumable change streams, sharding
  with automatic balancing and online resharding.
- **Edge and offline-first:** the same engine embeds in your app, syncs with
  CRDTs (LWW, counters, OR-sets, maps, text), keeps an idempotent offline queue,
  and runs sandboxed WASM UDFs/triggers via pure-Go wazero.
- **Offline-first built in:** the same engine embeds in your app, reads/writes
  locally with full queries, and syncs scoped data through checkpoints and a
  durable outbox with idempotent push/pull. Conflict handling is explicit —
  default reject + rebase, per-field LWW, merge ops, or CRDT types (LWW-register,
  PN-counter, OR-set, LWW-map, RGA text) — with tombstones, resumable bootstrap,
  schema/version negotiation and server-enforced scope security. Full spec:
  [OFFLINE_SYNC.md](OFFLINE_SYNC.md).
- **Security and operations:** TLS, SCRAM/x.509 auth, RBAC/ABAC with
  document-level policies enforced on every access path, hash-chained audit log,
  at-rest and field-level encryption, searchable encryption with an openly
  documented leakage model, backup + point-in-time recovery, N/N-1 upgrade
  compatibility, Prometheus/OpenTelemetry metrics and traces, slow-query logging,
  and opt-in AI helpers (index advisor, regression detection, natural-language
  queries).
- **Compatibility:** the server speaks the MongoDB wire protocol for a documented
  command/aggregation subset (see [COMPATIBILITY.md](COMPATIBILITY.md)), so
  existing tools and drivers can connect directly.

## 4. Reuse the client ecosystem — no client to write

Because the server implements the MongoDB wire protocol, the primary clients are
the **official MongoDB drivers** (Go, Node.js, Python, Java, C#, …), `mongosh`,
ODMs such as Mongoose/Prisma, Compass, and MongoDB-compatible BI tooling. We only
implement the server side; client libraries already exist, are well maintained,
and cover the language choices of virtually every application team.

For offline-first apps we reuse clients too: the embedded mkdocument engine (Go
library or WASM) handles local queries/writes with a thin sync loop, and an
optional **CouchDB Replication Protocol compatibility layer** (M11b) lets
**PouchDB** — a mature offline-first JS/React Native database — sync directly
with mkdocument, so web apps don't need a new sync SDK either. Native apps get the same
protocol via plain HTTPS JSON/SSE sync endpoints (`/sync/v1/*`).

Optional frontends planned for later broaden the reach further: REST/HTTP for
simple integrations, a SQL wire frontend, and a Redis-compatible shim for cache
workloads. The client story is deliberately "use the ecosystem you already know".

## 5. Clean, predictable operations

- One static Go binary (`CGO_ENABLED=0` core build), embeddable or server, with a
  small set of flags and one data directory.
- Clear on-disk formats with checksummed manifests, derived files that can be
  rebuilt, and explicit N/N-1 compatibility for rolling upgrades.
- Backup, restore verification and point-in-time recovery are first-class
  features, alongside an admin API/UI and structured JSON logs.
- Every subsystem documents its failure model (crash, torn write, disk full,
  memory pressure, snapshot expiry, leadership change).

## 6. Goals that are clear and measured

The numeric targets live in one place — [BENCHMARKS.md](BENCHMARKS.md) — with the
reference 1 vCPU / 1 GiB container, MongoDB baseline configuration, dataset
sizes, durability levels, fsync assumptions and statistical methodology. Headline
goals include ≥ 2.5× MongoDB QPS on YCSB C (stretch 3.5×), ≥ 2× on YCSB A/F,
on-disk size ≤ 50% of MongoDB on the same data, process RSS ≤ 200 MiB at
1M × 1 KB documents, cold start ≤ 30 ms, and recall@10 ≥ 0.95 for native vector
search on a 1 GiB box — every one of them split by latency (c=1) and throughput
(c=16) so the comparison is fair and reproducible.

## Summary: what to lead with

| Advantage | How mkdocument delivers it |
|---|---|
| Runs well on small hardware | bounded PageCache + `MemoryBudgetBytes` + `GOMEMLIMIT`; fixed-width hot slots; compressed warm blocks; single binary |
| Fast point reads & updates | `_id` → DocID → locator → slot; in-place updates; only needed fields decoded |
| No index churn on growth | stable `DocID` + locator table; indexes reference `DocRef` |
| Durable by default, tunable | group-commit WAL with per-collection durability tiers |
| Concurrent without global locks | actor-per-shard writes + MVCC snapshot reads |
| Search built in | native vector, BM25, geo, bitmap indexes and hybrid RRF in the same engine |
| Analytics on the same data | vectorized executor, aggregation pipelines, time-series buckets and continuous aggregates |
| Safe multi-document changes | snapshot isolation, OCC + row locks, replicated 2PC, causal tokens |
| Scales when needed | multi-Raft replica sets, sharding, online resharding, change streams |
| Works with existing tools | MongoDB wire protocol compatibility, official driver test matrix; optional PouchDB/CouchDB replication compatibility for offline web apps |
| Offline-first apps | embedded engine + scoped, checkpointed sync with durable outbox, idempotent push/pull, explicit conflict policies/CRDTs |
| Operable in production | backup/PITR, rolling-upgrade format policy, audit/RBAC, metrics/traces/slow log |

`mkdocument` is an ambitious build; the plan is phased from a solid single-node core to
replication, search, tiering, edge and operations, with each step gated by the
benchmark and correctness bars described in the docs. See
[IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) for the roadmap.
