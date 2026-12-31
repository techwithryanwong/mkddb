# mkdoc — Architecture

## 1. Layered view

```
┌───────────────────────────────────────────────────────────────────────┐
│ Clients: mongosh, Mongo drivers, SQL clients, REST/gRPC, Redis clients │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-protocol: Mongo wire (OP_MSG/OP_QUERY) · SQL wire · HTTP/gRPC   │
│                 · RESP compat · TLS · compression · cursors/sessions   │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-query: IR · MQL/SQL frontends · optimizer (rules + cost) ·      │
│              stats · vectorized executor · aggregation · explain      │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-doc: collections · CRUD · update operators · filters ·          │
│            validation · schema evolution · change feed hooks          │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-index: B+tree · hash · multikey · FTS(BM25) · vector(HNSW/IVF)  │
│              · geo · bitmap · bloom · zone maps · partial/TTL/wildcard │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-txn: MVCC snapshots · undo · lock manager · OCC · 2PC ·         │
│            read/write concerns · GC                                    │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-storage: hybrid engine                                           │
│   hot (fixed-width slots, in-place updates)                            │
│   warm (columnar ZSTD blocks, per-block zone maps/bloom)               │
│   cold (object storage, local cache)                                   │
│   tiering (heat score, background re-tier) · page cache · allocator    │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-wal: framed log · multi-stream · group commit · durability tiers │
│            · checkpoints · recovery                                    │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-repl: Raft · multi-raft · transport · oplog · change streams ·   │
│             replica sets · cross-region                                │
│ mkdoc-shard: router · shard keys · chunks · balancer · resharding      │
├───────────────────────────────────────────────────────────────────────┤
│ mkdoc-timeseries · mkdoc-edge (embedded/CRDT/WASM)                     │
│ mkdoc-security (TLS/encryption/RBAC/audit) · mkdoc-observe (OTel/UI/IA) │
└───────────────────────────────────────────────────────────────────────┘
```

`internal/core` and `internal/codec` are shared leaf packages used everywhere.

## 2. Data model

- **Database** = directory (embedded) or namespace in server cluster.
- **Collection** = ordered set of documents + indexes + options:
  - `_id` (primary, unique, clustered by default for integer/ObjectId locality).
  - `_doc` canonical JSON/BSON document (codec-owned; payload).
  - `_ver` (uint64, optimistic concurrency + MVCC), `_created`, `_updated`.
  - Optional generated/materialized columns for hot fields.
- Supported special types: ObjectId (12B), DateTime (ms), Decimal128, Binary,
  UUID, Regex, Timestamp, Int32/Int64/Double, Null, Bool, Array, Embedded doc.
- Size caps per collection tier:
  - hot tier class ≤ 16 KiB default (`hotMaxBytes`),
  - above → warm tier (up to `docMaxBytes`, default 16 MiB),
  - explicit errors on exceed; per-collection overflow policy (`reject` | `spill`).

## 3. Write path (single-doc autocommit, hot tier)

```
client cmd -> protocol decode -> doc layer validate/filter/update
  -> txn: assign commit_ts, lock slot (or OCC version check)
  -> wal: append frame(s), wait durability tier fsync (group commit)
  -> storage: apply in-place slot bytes (zero-padded, no record move)
  -> indexes: batch delta per statement (bounded overlay -> background merge)
  -> notify change stream / oplog consumers (after commit)
  -> ack (with write concern state)
```

Properties: one fsync per batch, never two copies of the doc on hot path, updates
never relocate (old value zero-padded in the same fixed-width slot), no page
cache double-buffering on read path (mmap/direct pread).

## 4. Read path

```
cmd -> planner -> access path:
  - PK point: slot address O(1) -> decode only needed fields
  - secondary index point/range: B+tree/hash -> slot(s) -> doc
  - covering: answer from index keys, no doc fetch
  - scan: used-slot bitmap -> batch decode -> filter (raw bytes fast path)
  - vector/text/geo: respective index -> candidates -> filter/rerank
  - streamed cursor: batches with backpressure, constant memory
all under a snapshot (read_ts) from MVCC
```

## 5. Storage format v1 (hot tier) — sketch

Per collection directory `<db>/<collection>/`:
- `manifest.json` — format version, schema, options, size class, index specs,
  checkpoint LSN, collection epoch.
- `hot.dat` — 4 KiB header + contiguous slots: slot `s` at
  `4096 + s * slot_width`; page-level CRC32C every 4 KiB; slot status byte
  (EMPTY/LIVE/TOMBSTONE/MOVED_TO_WARM).
- `used.bits` — derived used-slot bitmap (rebuildable).
- `wal/` — segments `wal.NNNNNN` (framed records, CRC32C, LSN).
- `index/<name>.btree|hash|...` — index files (own format; rebuildable).
- `hist.dat` — optional MVCC pre-images for long-lived snapshots.
- `checksums` — sidecar/page checksums where not inline.

Warm tier: columnar blocks in `warm/block-NNNNNN.col` (ZSTD, encodings, per-block
min/max + bloom + doc-id offsets). Cold tier: object keys in external store.

## 6. Concurrency model

- **Shard-per-worker (Go)**: one worker goroutine per shard; each collection/
  partition is assigned to a shard; hot-path state is owned by that worker (no
  cross-worker locks on data; cross-shard ops use channels/messages). Go's
  goroutine scheduler and netpoller handle connection I/O; `GOMAXPROCS` is set to
  the CPU count. Ownership is logical, not `LockOSThread`-pinned.
- Within a shard: single-writer apply (cheap, no locks), readers use MVCC
  snapshots. Multi-statement transactions use OCC validation + row locks only for
  contended writes; deadlock detection via wait-for graph.
- Recovery/checkpoint/compaction run on dedicated background threads with
  priority throttling and yield points.
- Admission control: bounded queues per connection/tenant/priority; reject with
  clear "overloaded" errors + retry hints; backpressure into network reads.

## 7. Process/service modes

1. **Embedded** (library): open path, single process, no network.
2. **Single node server** (`mkdocd`): protocol listeners + engine.
3. **Replica set**: multi-raft groups, one primary per group, oplog/change streams.
4. **Sharded cluster**: routers (`mkdocd --router`) + shard nodes + config Raft
   group; clients talk to router (Mongo wire compatible).

## 8. Change streams / CDC / outbox

Every committed mutation appends a structured oplog entry (op, ns, docKey, ts,
txnId, before/after optional) in the same commit as the data (transactional
outbox). Change streams are tailable cursors over oplog entries with resume tokens
(hybrid logical clock + op index); consumers get exactly-once handoff via resume
tokens; materialized views subscribe internally.

## 9. Failure model summary

| Failure | Behavior |
|---|---|
| Process crash | WAL replay from checkpoint; torn tail truncated (CRC); committed-only visible |
| Torn write to data page | page CRC mismatch → page lost → replay WAL after checkpoint; if WAL compacted → fatal corruption error surfaced (no silent corruption) |
| Disk full | writes fail with `StorageFull`; WAL keeps working until reserved headroom exhausted; background jobs pause |
| OOM | per-query/tenant budgets + admission control; process not allowed to swap-thrash; graceful `Overloaded` errors |
| Network partition | Raft quorum rules: minority rejects writes; stale reads bounded by read concern |
| Shard coordinator crash during 2PC | coordinator log drives redo; participants hold prepared txns until resolved |

## 10. Performance budgets (per 1 vCPU / 1 GiB reference container)

| Operation | Target |
|---|---|
| PK point read | p50 < 80µs, p99 < 300µs, ≥ 120k op/s |
| Secondary index point read | p50 < 150µs, p99 < 600µs |
| Insert (batch 100, Balanced) | ≥ 80k docs/s |
| Update single doc (Balanced) | p99 < 1.5ms |
| Aggregation (10M docs, indexed) | ≥ 2 GB/s scan equiv, memory bounded |
| RSS at 1M docs (~1KB) | < 250 MB |
| Cold start (embedded) | < 30 ms |
| Vector ANN (1M×768, ef=64) | ≥ 95% recall@10, ≥ 1k QPS/core (HNSW) |
