# Why mkdocument — NoSQL strengths

`mkdocument` is our greenfield, **Go-only** document/NoSQL database. It speaks the
**MongoDB wire protocol**, so existing MongoDB drivers, `mongosh`, ODMs (Mongoose,
Prisma), and Compass work unchanged — we implement the server side only. It is
designed to beat MongoDB / Couchbase / DynamoDB-class systems, especially on
**modest hardware (1 vCPU / 1 GiB)**, by combining OLTP speed, built-in search +
analytics, multi-model support, edge/offline sync, and durable-by-default writes in
**one static binary**.

> Companion docs: `mkdocument/docs/WHY_US.md`, `mkdocument/docs/ARCHITECTURE.md`,
> `mkdocument/docs/BENCHMARKS.md` (single source of numeric targets).

---

## 1. Headline strengths

| Strength | How mkdocument delivers it |
|---|---|
| Runs well on small hardware | Bounded `PageCache` via `pread`/`pwrite` (no mmap by default); engine memory capped by `MemoryBudgetBytes`; `GOMEMLIMIT` ~85% of cgroup; fixed-width hot slots; compressed warm blocks; single binary |
| Fast point reads & updates | `_id` → DocID → locator → slot; in-place updates; only needed fields decoded |
| No index churn on growth | Stable `DocID` + locator table; indexes reference `DocRef`, not physical slots |
| Durable by default, tunable | Group-commit WAL with per-collection durability tiers (`Strict`/`Balanced`/`Fast`/`Ephemeral`) |
| Concurrent without global locks | Actor-per-shard writes + MVCC snapshot reads |
| Search built in | Native vector (HNSW/IVF-PQ), BM25 full-text, geo, bitmap indexes + hybrid RRF in one engine |
| Analytics on the same data | Vectorized executor, aggregation pipelines, time-series buckets, continuous aggregates |
| Safe multi-document changes | Snapshot isolation, OCC + row locks, replicated 2PC, causal tokens |
| Scales when needed | Multi-Raft replica sets, sharding, online resharding, change streams |
| Works with existing tools | MongoDB wire protocol compatibility + official driver test matrix |
| Offline-first apps | Embedded engine + scoped, checkpointed sync with durable outbox, idempotent push/pull, explicit conflict policies/CRDTs |
| Operable in production | Backup/PITR, rolling-upgrade format policy, audit/RBAC, metrics/traces/slow log |

---

## 2. What we do differently (vs. MongoDB / Couchbase / DynamoDB / Cassandra / Redis / ArangoDB)

1. **Fixed-width hot slots + stable DocID.** Documents up to 16 KiB live in fixed
   size classes (64/256/1024/4096/16384/32768 B, 24-byte header). Updates that
   still fit happen **in place**; growth only rewrites the locator, never the
   indexes. Competitors move records and rewrite indexes.
2. **Scoped HTAP in one process.** Hot fixed slots + ZSTD warm blocks + time-series
   columnar buckets + a vectorized executor with block pruning/late
   materialization — no separate TiFlash-style cluster.
3. **Multi-model without model tax.** Documents are primary; KV is a zero-overhead
   view on `_id`; graph = documents with `_from`/`_to` + traversal; time-series =
   bucketed collections. One storage engine, one transaction, one query language.
4. **Native vector + BM25 + geo + time-series.** All are first-class index types
   in the same engine/transaction. Mongo Atlas Vector/Search are cloud services;
   Pinecone/Elasticsearch are separate systems.
5. **Edge/offline-first with CRDT sync is built in**, not a separate product:
   embedded engine, scoped sync, checkpoints, durable outbox, idempotent push/pull,
   conflict policies (reject+rebase, per-field LWW, merge ops, CRDTs), tombstones,
   resumable bootstrap, optional CouchDB/PouchDB replication compat.
6. **Tiered storage with heat-based placement.** Hot (RAM/SSD slots) → warm (ZSTD
   blocks) → cold (object storage), automatic migration by heat score, bounded
   caches. A single node holds large datasets cheaply on modest hardware.
7. **Deterministic, explainable plans.** Every plan is a DAG with cost estimates;
   `EXPLAIN` shows chosen vs. alternatives and why; plan pinning/hints supported.
8. **Schema evolution as data.** Versioned schemas, lazy read-time upcast,
   background backfill with progress, rollback.
9. **Native outbox/CDC/event sourcing.** Every write emits a structured event in
   the same commit; change streams with resume tokens; materialized views.
10. **Searchable/encrypted fields.** Deterministic + order-preserving encryption
    for indexed fields, queryable without decrypting (documented leakage model).
11. **WASM UDFs/triggers** via pure-Go `wazero` (sandboxed, fast, portable).
12. **Go-only, single static binary.** No Rust, no cgo on hot paths
    (`CGO_ENABLED=0`), embeddable or server.

---

## 3. What we promise (targets on 1 vCPU / 1 GiB, Linux NVMe)

Full list: `mkdocument/docs/BENCHMARKS.md`. Highlights:

- YCSB C (100% read, 1M × 1 KB), c=16: **≥ 2.5× MongoDB QPS** (stretch 3.5×);
  p99 ≤ 0.5× Mongo p99
- YCSB A (50/50), c=16, `Balanced`: ≥ 2× Mongo throughput
- Single-doc update, `Balanced`, c=16: p99 ≤ 3 ms (stretch 1.5 ms)
- Insert batch 100 × 1 KB, `Balanced`: ≥ 40k docs/s
- Aggregation over 1M docs: ≥ 2× faster; RSS ≤ 256 MiB
- **Process RSS at 1M × 1 KB: ≤ 200 MiB** (kernel page cache reported separately)
- **On-disk size: ≤ 50% of MongoDB**
- Cold start, embedded, 1M-doc DB: ≤ 30 ms
- WAL recovery, 1M ops (~1 GB WAL): ≤ 3 s
- ANN vector search 100k × 128 dims, HNSW: recall@10 ≥ 0.95; ≥ 500 QPS/core
- BM25 full-text (100k docs): p99 ≤ 5 ms
- Time-series ingest (batched 1k/write): ≥ 100k points/s/core

Durability tiers: `Strict` (fsync/commit), `Balanced` (group commit, ~ms, default),
`Fast` (~10 ms, Redis everysec-style), `Ephemeral` (no fsync, cache only).

---

## 4. How much can we store on 1 GB CPU / 1 GB RAM?

**Short answer:** disk capacity is effectively unbounded (tiering + bounded caches);
the tuned/tested point on a 1 GiB box is **~1 million documents × 1 KB ≈ 1 GB on
disk**, with process RSS ≤ 200 MiB.

### Hot-tier slot math (payload capacity = width − 24 B header)

| Doc payload | Slot class | Slack |
|---|---|---|
| ≤ 40 B | 64 B | 1.6× |
| ≤ 232 B | 256 B | ~1.1× |
| ≤ 1000 B | 1024 B | ~1.02× |
| ≤ 4072 B | 4096 B | ~1.0× |
| ≤ 16360 B | 16384 B | ~1.0× |
| ≤ 32744 B (hot cap 16 KiB) | 32768 B | ~1.0× |
| > 16 KiB up to 16 MiB | warm block store (ZSTD) | compressed |

Schema sizing matters: a 1025-byte payload jumps from a 1024 slot to a 4096 slot
(4×). Keep documents just under class boundaries.

### Memory budget on 1 GiB (from `mkdocument/docs/OPERATIONS.md` §10)

```
memory_budget_bytes = 268435456   # 256 MiB engine budget
max_connections     = 128
reserved_disk_bytes = 134217728    # 128 MiB headroom
GOMEMLIMIT          = 870MiB      # ~85% of 1 GiB
```

Disk/page cache ≈ `MemoryBudgetBytes/4` (~64 MiB); locator cache ≈
`MemoryBudgetBytes/16` (~16 MiB); per-query budget 64 MiB with `allowDiskUse` spill.

### Vector memory (must be reported)

- raw float32 = 4·dim bytes/vector; int8 = dim; binary = dim/8; HNSW graph ≈
  (2·M·4 + ~16) bytes/vector.
- **1 GiB container target: 100k × 128 dims** (≈ 51 MiB fp32 / 13 MiB int8 + graph).
- 1M × 768 fp32 = 3 GiB raw → host matrix (32 GiB) with int8 quantization.

### Capacity summary on 1 GiB

| Resource | Realistic on 1 GiB box |
|---|---|
| Documents (1 KB avg) | ~1M docs ≈ 1 GB on disk (tuned/tested point); more possible, cold reads slower |
| Hot cached working set | tens of thousands of 1 KB docs (256 MiB budget) |
| Vector index | ~100k × 128-dim vectors (int8) |
| Time-series | ≥ 100k points/s/core ingest; 1M-point range aggregates |
| Max single doc | 16 MiB (`doc_max_bytes`); > 16 KiB → warm (ZSTD) tier |
| Collections | soft cap 10,000/database; 64 indexes/collection |

---

## 5. Client ecosystem — no client to write

Because the server implements the MongoDB wire protocol, the primary clients are
the **official MongoDB drivers** (Go, Node.js, Python, Java, C#, …), `mongosh`,
ODMs such as Mongoose/Prisma, Compass, and MongoDB-compatible BI tooling. For
offline-first apps we reuse clients too: the embedded mkdocument engine (Go
library or WASM) handles local queries/writes with a thin sync loop, and an
optional CouchDB Replication Protocol compatibility layer lets **PouchDB** sync
directly. The client story is deliberately "use the ecosystem you already know."

---

## 6. Current status (honest)

`mkdocument` builds and runs as a standalone MongoDB-wire server and embedded
Go engine. The core storage, WAL/MVCC, document, query/aggregation, index
(search/vector/geo), transaction, replication/sharding, offline-sync, backup,
security, and operations packages are implemented and covered by the test
suite (`go test ./...`). See [mkdocument/README.md](mkdocument/README.md) for
build/run instructions, [bench/RESULTS.md](mkdocument/bench/RESULTS.md) for
measured workload results and remaining gaps, and
[mkdocument/docs/COMPATIBILITY.md](mkdocument/docs/COMPATIBILITY.md) for the
supported Mongo wire/query surface.

---

## 7. Where to read more

- `mkdocument/docs/WHY_US.md` — full positive case
- `mkdocument/docs/ARCHITECTURE.md` — normative design
- `mkdocument/docs/BENCHMARKS.md` — single source of truth for numeric targets
- [mkdocument/README.md](mkdocument/README.md) — build, run, docs index, and benchmark runbook
- `mkdocument/docs/OPERATIONS.md` — config, limits, CLI, capacity tuning, runbooks
- `mkdocument/docs/COMPATIBILITY.md` — Mongo wire subset + driver matrix
- `mkdocument/docs/DECISIONS.md` — ADRs D1–D26
- `mkdocument/docs/OFFLINE_SYNC.md` — offline sync spec