# mkdoc — Architecture (pure Go)

Normative design document. If another doc contradicts this file, this file wins
(except targets, whose single source of truth is [BENCHMARKS.md](BENCHMARKS.md),
and compatibility details, whose source of truth is [COMPATIBILITY.md](COMPATIBILITY.md)).

## 1. Layered view (Go packages)

```
┌───────────────────────────────────────────────────────────────────────┐
│ Clients: mongosh, Mongo drivers, SQL clients, REST/gRPC, Redis clients │
├───────────────────────────────────────────────────────────────────────┤
│ internal/protocol: Mongo wire (OP_MSG/OP_QUERY) · SQL wire · REST/gRPC │
│                    · RESP compat · TLS · compression · cursors/sessions│
├───────────────────────────────────────────────────────────────────────┤
│ internal/query: IR · MQL/SQL frontends · optimizer (rules + cost) ·    │
│                 stats · vectorized executor · aggregation · explain    │
├───────────────────────────────────────────────────────────────────────┤
│ internal/doc: collections · primary index · CRUD · update operators ·  │
│               filters · validation · schema evolution · change hooks   │
├───────────────────────────────────────────────────────────────────────┤
│ internal/index: B+tree · hash · multikey · FTS(BM25) · vector(HNSW/IVF)│
│                 · geo · bitmap · bloom · zone maps · partial/TTL/      │
│                 wildcard/functional · online builds                    │
├───────────────────────────────────────────────────────────────────────┤
│ internal/txn: MVCC snapshots · history-aware undo · lock manager · OCC │
│               · 2PC (Raft-replicated decision) · read/write concerns   │
├───────────────────────────────────────────────────────────────────────┤
│ internal/storage: hybrid engine (hot fixed slots · warm block store ·  │
│                   cold object tier) · DocID->Locator table · history   │
│                   log · bounded PageCache (pread/pwrite, no mmap)      │
├───────────────────────────────────────────────────────────────────────┤
│ internal/wal: framed log · group commit · durability tiers · checkpoint│
│               · recovery (truncate torn tail)                          │
├───────────────────────────────────────────────────────────────────────┤
│ internal/repl: Raft (dedicated Raft log) · multi-raft · oplog · change  │
│                streams · replica sets · cross-region                   │
│ internal/shard: router · shard keys · chunks · balancer · resharding   │
├───────────────────────────────────────────────────────────────────────┤
│ internal/timeseries · internal/edge · internal/backup                  │
│ internal/security (TLS/encryption/RBAC/audit) · internal/observe       │
└───────────────────────────────────────────────────────────────────────┘
```

`internal/core` and `internal/codec` are shared leaf packages used everywhere.

## 2. Data model & identity (normative)

```
_id (user key, any BSON scalar)
   │  PrimaryIndex (B-tree; optional hash fast path on integer dense keys)
   ▼
DocID (stable logical id; never changes for the life of the document)
   │  LocatorTable (locators.dat)
   ▼
Locator { Tier: Hot | Warm | Cold, ClassBytes (hot width), Slot/BlockID }
```

- `_id` is the user-facing unique key. It may be ObjectID, UUID, string, or any
  BSON scalar. `_id` maps to a stable `DocID` via the primary index (B-tree for
  ordered scans + range; ObjectIDs cluster naturally by time). The optional
  dense-integer fast path may set `DocID = _id` for auto-increment keys.
- **Secondary indexes, MVCC version records, change streams, and history entries
  reference `DocID`, never a raw physical slot.** A physical move (document
  outgrows its size class, is promoted to the warm block store, is re-tiered, or
  is packed by compaction) updates only the `LocatorTable` entry, O(1).
- Document record: `_id`, `_ver` (uint64 optimistic version), `_created`,
  `_updated`, and `_doc` (canonical BSON bytes; JSON only at API boundaries).
- Size caps: hot tier holds payloads up to `Config.HotMaxBytes` (default 16 KiB);
  larger payloads up to `Config.DocMaxBytes` (default 16 MiB) go to the warm block
  store when `AllowWarmTier` is true, otherwise the insert fails with
  `KindValidation`. Per-collection overrides are allowed.
- Supported special types: ObjectID (12 B), DateTime (ms), Decimal128, Binary,
  UUID, Regex, Timestamp, Int32/Int64/Double, Null, Bool, Array, Embedded doc.

## 3. Storage tiers

### 3.1 Hot tier — fixed-width inline slots
- Size classes are **total slot widths**: `64, 256, 1024, 4096, 16384, 32768`
  bytes; slot header is **24 bytes**:
  `[status:1][flags:1][payload_len:2][version:8][history_offset:8][reserved:4]`.
  Payload capacity of a class = `width - 24`. A 16 KiB payload uses the 32 KiB
  class (only large payloads pay the slack; common 200 B–4 KB docs stay compact).
- Slot `s` lives at `4096 + s*width` in `hot-<width>.dat`. `status` is
  `empty | live | tombstone | moved_to_warm`.
- Update in place when the new payload fits the slot: append the pre-image to
  `history.dat`, then overwrite payload. If it no longer fits: allocate a slot in
  the right class/tier and update the `LocatorTable` (DocID unchanged).
- Tombstones are vacuumed/compacted in the background once no active snapshot
  needs their pre-images.

### 3.2 Warm tier — compressed block store (clarified)
- The warm tier is a **ZSTD-compressed block store** of encoded documents with a
  per-block offset index, block-level zone maps (min/max of extracted top-level
  fields), and a bloom filter. Target block size 1–4 MiB. Offset index maps
  `DocID -> (block, offset)` via the `LocatorTable`.
- It is **not** a general columnar engine for arbitrary schemaless documents.
  True columnar layout (per-field columns with dictionary/RLE/delta encodings) is
  used only for:
  1. time-series buckets (`internal/timeseries`), and
  2. collections that declare a typed schema/paths for warm storage.
- The HTAP claim is therefore scoped: vectorized execution over hot slots and
  compressed warm blocks + block pruning + time-series columns — not automatic
  shredding of schemaless documents into columns.

### 3.3 Cold tier
- `ObjectStore` interface (local FS, S3/GCS adapters later) holding immutable
  block objects; a local LRU cache with pinning for active queries; checksummed
  uploads/downloads with retry/backoff. Heat score drives background re-tiering
  with hysteresis.

### 3.4 On-disk layout (normative)
```
<data_dir>/<db>/<collection>/
  manifest.json            atomic tmp+fsync+rename; format_version, options,
                           index specs, checkpoint_lsn, catalog_epoch,
                           history_start_version, file inventory
  hot-<width>.dat          one file per active size class (64..32768)
  used-<width>.bits        derived used-slot bitmap per class (rebuildable)
  history.dat              MVCC pre-image/version records (history.NNNNNN.dat
                           segments when it grows)
  locators.dat             DocID -> Locator table (persisted fixed-width array)
  wal/                     WAL segments wal.NNNNNN + wal.index
  index/<name>.{btree,hash,...}
```
All data/page/header records are checksummed with CRC32C. Derived files (used
bitmaps, secondary indexes) are rebuildable from data + WAL/manifest.

### 3.5 I/O model and memory (normative, D18)
- Reads/writes use `pread`/`pwrite` through a **bounded, worker-sharded
  PageCache** (only data cache; no mmap by default). Read-only mmap for cold
  large scans may be added later behind a flag but is never the default.
- Engine-owned memory (page cache, warm block cache, result caches, per-query
  budgets, index caches) is bounded by `Config.MemoryBudgetBytes`. The server
  sets `GOMEMLIMIT` to ~85% of the container/cgroup memory limit so Go's GC keeps
  heap under the cgroup limit; budgets must reject/spill before the runtime is
  OOM-killed. Admission control rejects excess work with `KindOverloaded`.
- Reporting distinguishes **process RSS** from **kernel page-cache memory** (not
  in RSS because we use pread, not mmap).

## 4. MVCC and history (normative, D14)
- A snapshot is a read timestamp (`read_ts`); commit timestamps come from a
  monotonic commit sequencer (allocated in commit order, applied in order).
- Hot slots are overwritten in place. Before overwrite, the previous bytes are
  appended to `history.dat` as `HistoryRecord{DocID, Version, Deleted, Delta,
  PreImage}`, and the slot header's `history_offset` is updated. The pre-image
  append must be durable before the commit is acknowledged (same WAL batch/
  ordering).
- A read at snapshot `V`: read the current slot; if its version <= V, use it;
  otherwise walk `history.dat` for `DocID` to the newest record with version <= V.
- Undo logs are per-active-transaction and memory-bounded (spill to temp file over
  budget); historical *durable* versions live in `history.dat`.
- GC: `SnapshotRegistry.SafeGCTs()` = oldest active snapshot. Background GC/
  compaction removes history records and tombstones that no active or future
  snapshot needs. **Snapshots have a lease (default 5 min, configurable); an
  expired snapshot is aborted with `KindTimeout` so GC, vacuum, and compaction are
  never starved.** Long transactions must renew their lease explicitly.

## 5. Write path (single-doc autocommit, hot tier)
```
client cmd -> protocol decode -> doc layer: resolve _id -> DocID (PrimaryIndex)
  -> validate + apply update operators (compute new doc bytes, dirty paths)
  -> txn: assign commit_ts/version, OCC check on _ver / row lock on conflict
  -> storage: pick size class; if growth -> choose new slot/class/tier
  -> append WAL record(s) carrying the pre-image (or delta) + post-image/locator
     move (the WAL is the source of truth for recovery; history.dat can be
     rebuilt/verified from it)
  -> wal group commit fsync (durability tier decides the barrier)
  -> apply in commit order: append pre-image to history.dat, overwrite slot in
     place (pread/pwrite via PageCache) or move + update LocatorTable
  -> make the new version visible (advance visible commit sequence atomically)
  -> indexes: batch delta per statement (bounded overlay -> background merge)
  -> notify change stream/oplog (same commit / transactional outbox)
  -> ack client (after apply + visibility, so reads on the same connection see it)
```
Properties: one fsync per commit batch; no record moves while the payload fits;
updates never copy the whole document into the warm tier unless it grows past the
cap; raw-slot fast paths avoid decoding untouched columns.

## 6. Read path
```
cmd -> planner -> access path:
  - _id point: PrimaryIndex -> DocID -> LocatorTable -> hot slot / warm block
    -> decode only needed fields
  - secondary index point/range: B+tree/hash -> DocID -> Locator -> doc
  - covering: answer from index keys, no doc fetch
  - scan: used-slot bitmap -> batch decode -> raw-bytes filter fast path
  - vector/text/geo: respective index -> candidate DocIDs -> filter/rerank
  - streamed cursor: batches with backpressure, constant memory, snapshot pinned
all under an MVCC snapshot (read_ts) with a bounded lease
```
Zero-copy rules: public `DecodeBSON` copies strings/binary into owned memory.
Zero-copy (`unsafe.String` aliasing a pinned buffer) is allowed only inside
internal batch scans whose source buffer stays pinned for the scan's lifetime;
pooled buffers are never handed out aliased to callers.

## 7. Concurrency model (Go, normative D6/D12)
- **Actor-per-shard for writes/mutable state.** One driver goroutine owns each
  shard (hash of collection + shard key, or per-collection on single node).
  Connection goroutines on any worker send the request over a channel to the
  owning shard and await a reply channel; requests carry `context.Context` for
  cancellation/deadlines. A routing table maps namespace/shard key -> shard id.
  No cross-goroutine data locks on the hot write path; the cost is one channel hop.
- **Reads** use MVCC snapshots; initially served through the owning shard actor,
  with an optional per-shard read-lock/snapshot fast path if profiling shows
  actor serialization limits read scaling.
- **Multi-shard/multi-collection operations** are planned by the router and
  dispatched as sub-requests to the owning shards; multi-document transactions use
  OCC + row locks (wait-for graph deadlock detection) and, across shards, 2PC.
- External I/O (WAL fsync, block reads) runs on dedicated background goroutines
  (group committer, checkpoints, compaction, GC) with bounded queues so a slow
  disk applies backpressure instead of blocking the scheduler.
- Intra-query parallelism uses morsel-driven worker goroutines over immutable
  snapshot readers, bounded by `GOMAXPROCS` and the per-query memory budget.

## 8. Transactions, replication, sharding
- **2PC (D16):** the commit/abort decision is recorded through a **replicated**
  `DecisionLog` — proposed via the anchor shard's Raft group (or a dedicated
  coordinator Raft group). A node-local WAL is never the decision store: if the
  anchor node dies after participants prepare, a new leader answers
  `LookupDecision` by txn id and drives redo.
- **Raft (D15):** Raft maintains its **own** append/truncate log with
  `(index, term)` entries and suffix truncation; it is separate from the storage
  WAL (append-only, head-truncated at checkpoints). Committed Raft entries are
  applied to the storage state machine; snapshot = storage checkpoint + manifest
  + Raft snapshot metadata. Followers never rewrite the storage WAL.
- **Sharding:** config metadata is a Raft-replicated collection (`config.*`);
  routers watch version/epoch and retry with backoff on `StaleConfig`. Chunk
  migration = snapshot + change capture + catch-up + epoch-checked cutover.
- **Causal consistency:** sessions carry cluster-time tokens (`$clusterTime`,
  `operationTime`); reads accept `afterClusterTime`/`atClusterTime` so clients get
  read-your-writes and causal reads across replica sets.

## 9. Process/service modes
1. **Embedded** (`internal/edge`): open a path in-process, no network.
2. **Single node server** (`mkdocd`): protocol listeners + engine.
3. **Replica set**: multi-Raft, one primary per group, oplog/change streams.
4. **Sharded cluster**: routers + shard nodes + config Raft group.

## 10. Change streams / CDC / outbox
Every committed mutation appends a structured oplog entry in the same commit as
the data (transactional outbox). Change streams are tailable cursors over oplog
entries with resume tokens (cluster time + op index); consumers resume
exactly-once via tokens; materialized views/continuous aggregates subscribe
internally.

## 11. Security defaults & threat model
- Bind `127.0.0.1` by default. A non-loopback listener **refuses to start**
  without auth and TLS configured (documented in [SECURITY.md](SECURITY.md)).
- Auth: SCRAM-SHA-256 credentials are available from M5 (minimal user store) so
  the Mongo wire is usable; full RBAC/ABAC, document-level policies, audit,
  at-rest and searchable encryption land in M12.
- No default passwords or accept-any auth on non-loopback addresses. At-rest
  encryption is opt-in in M12 with KMS/key rotation; searchable encryption is
  documented with its leakage profile (equality/order leakage) and is not marketed
  as full confidentiality.
- AI features (NL query, semantic cache) are **off by default**, require explicit
  opt-in + configured provider, redact/sample schema context, exclude
  field-encrypted fields, and are audited.

## 12. Failure model summary

| Failure | Behavior |
|---|---|
| Process crash | WAL replay from checkpoint; torn tail truncated (CRC); committed-only visible |
| Torn write to data page | page CRC mismatch → page lost → replay WAL after checkpoint; if WAL compacted → fatal `KindCorrupt` surfaced (no silent corruption) |
| Disk full | writes fail with `KindStorageFull`; reserved headroom for WAL; background jobs pause |
| OOM pressure | per-query/cache budgets enforced from `MemoryBudgetBytes`; admission control rejects with `KindOverloaded`; `GOMEMLIMIT` protects the Go heap; process must not swap-thrash |
| Snapshot left open | snapshot lease expires → reader gets `KindTimeout`; GC/vacuum proceed |
| Network partition | Raft quorum rules: minority rejects writes; stale reads bounded by read concern |
| Shard coordinator crash | replicated `DecisionLog` resolves prepared txns via the new leader |
| Node/download loss | restore from backup + PITR to a target cluster time (M13); backups verify SHA-256 per file |
| Upgrade | N/N-1 format compatibility; rolling upgrade requires all nodes to understand N-1 before enabling N features |

## 13. Performance budgets
Single source of truth: [BENCHMARKS.md](BENCHMARKS.md). Targets are split into
single-connection latency and aggregate throughput at stated concurrency, with
explicit hardware/durability/fsync assumptions (1 vCPU / 1 GiB Linux container,
local NVMe; macOS `F_FULLFSYNC` numbers are reported separately).

## 14. Compatibility
Mongo wire target and supported command/expression subset, `$regex` (RE2) caveats,
and driver test matrix: [COMPATIBILITY.md](COMPATIBILITY.md).
