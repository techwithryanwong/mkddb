# mkdocument — Decisions log (ADRs)

Short records of decisions taken for the initial build. Each has a revisit trigger.
Normative design details live in [ARCHITECTURE.md](ARCHITECTURE.md); numeric
targets live in [BENCHMARKS.md](BENCHMARKS.md); compatibility in
[COMPATIBILITY.md](COMPATIBILITY.md); security in [SECURITY.md](SECURITY.md).

## D1 — Language: Go only (entire engine and tooling core)
**Status:** decided, final.
**Decision:** every engine component, server, client library, CLI, and tooling in
the mkdocument tree is written in **Go** (module
`github.com/techwithryanwong/mkddb/mkdocument`, Go 1.26). No Rust, no cgo on hot paths
(`CGO_ENABLED=0` core build).
**Why:** one language for the whole team, fast iteration, strong standard library
(`net`, `crypto/*`, `encoding/*`, `testing`, `pprof`), goroutines/channels +
netpoller, single static binary, existing team velocity. Hot kernels get
algorithmic wins first; Go assembly / build-tagged SIMD only if profiling proves it
is worth it.
**Revisit:** never for the language choice.

## D2 — Backend: build greenfield, not reuse mkddb
**Status:** decided.
**Decision:** no dependency on the existing Go `mkddb` engine; it is only a source
of ideas/references. The hot tier is a new fixed-width slot format for documents.
**Revisit:** none.

## D3 — Scope: single node + replica set before sharding
**Status:** decided.
**Decision:** M1–M8 (single node, then replica sets) come before M9 sharding.
**Why:** correctness/linearizability of one Raft group is a prerequisite for
multi-raft sharding.

## D4 — Wire compatibility: Mongo wire protocol first, documented subset
**Status:** decided.
**Decision:** implement the Mongo wire protocol (target MongoDB 8.0 wire surface,
`maxWireVersion 25`) as the primary frontend so existing drivers/ODMs work for the
documented command subset (`docs/COMPATIBILITY.md`). Unsupported commands return
Mongo error 59 (CommandNotFound) with a clear message; never a crash or silent
no-op. SQL frontend (`doc->>'field'`) and REST/gRPC come after (M4/M12). Internal
IR never leaks protocol types.
**Revisit:** add pgwire/MySQL wire only if demanded by users.

## D5 — Storage: hybrid fixed-width hot + warm block store + cold object
**Status:** decided.
**Decision:** hot tier = fixed-width slots. Slot widths are **total widths**
`64/256/1024/4096/16384/32768` bytes with a **24-byte** slot header; payload cap
per class = `width - 24`. The default hot payload cap is **16 KiB**
(`Config.HotMaxBytes`); a 16 KiB payload uses the 32 KiB class. Larger payloads
(up to `DocMaxBytes`, default 16 MiB) go to the warm block store when allowed.
Warm = ZSTD-compressed **block store** (not automatic columnar shredding); true
columnar layout only for time-series buckets and collections that declare a typed
schema. Cold = object storage with a local cache. Heat-based tiering.
**Why:** fixed width gives O(1) address, in-place updates, no record moves;
columnar gives analytics compression; object storage gives cheap scale.

## D6 — Concurrency: actor-per-shard, OCC default, row locks fallback
**Status:** decided.
**Decision:** one driver goroutine owns each shard's writes and mutable state;
connection goroutines on any worker send requests to the owning shard via
channels (routing table: collection + shard key -> shard). No cross-goroutine data
locks on the hot write path; the cost is one channel hop. Reads use MVCC snapshots
(optional per-shard read-lock snapshot fast path if profiling shows actor
serialization limits read scaling). Writes use OCC `_ver` validation; row locks
only on write-write conflict with wait-for-graph deadlock detection.
**Revisit:** after M1 benchmark profiles.

## D7 — Durability: per-collection tiers, default Balanced
**Status:** decided.
**Decision:** `Strict` (fsync per commit), `Balanced` (group commit, one fsync per
batch), `Fast` (~10 ms background fsync), `Ephemeral` (none). Default `Balanced`.
Group commit = one committer goroutine + bounded request queue.
**Targets:** fsync-dependent targets in BENCHMARKS.md assume Linux NVMe; macOS
`F_FULLFSYNC` results are reported separately and are slower.

## D8 — Replication: Raft (multi-raft), hand-rolled core, separate Raft log
**Status:** decided, revisit at M8 start.
**Decision:** implement Raft directly; revisit `hashicorp/raft` or `etcd/raft` if
the M8 timeline slips >2 weeks. **D15:** the Raft log is separate from the storage
WAL (Raft needs append/truncate-conflict-suffix with index+term; the WAL is
append-only with head truncation). Snapshot = storage checkpoint + manifest + Raft
snapshot metadata.

## D9 — Vector index: HNSW default + IVF-PQ for large corpora
**Status:** decided, tune later.
**Decision:** HNSW default for small/medium collections (1 GiB container target:
100 k × 128); IVF-PQ + int8/binary quantization for larger indexes and
memory-constrained deployments. Memory formulas and targets in BENCHMARKS.md; a
1 M × 768 fp32 dataset (3 GiB raw) never runs in the 1 GiB container.
**Why:** no single vector layout fits all sizes; the planner picks by corpus size
and memory budget.

## D10 — WASM runtime: wazero
**Status:** decided.
**Decision:** `github.com/tetratelabs/wazero` (pure Go, no cgo), works on all
GOOS/GOARCH including `GOOS=js`.

## D11 — Hot layout: flat slot array with page checksums first
**Status:** decided for M1, measure later.
**Decision:** keep the cheap address `4096 + slot * width`; add page CRC32C per
4 KiB. Revisit page-aligned sections if cache profiling shows a win.

## D12 — IO model: goroutine-per-connection + Go netpoller; actor routing
**Status:** decided.
**Decision:** listeners use `SO_REUSEPORT` with one accept loop per worker;
connections are handled by goroutines (netpoller multiplexes). Data plane uses
`pread`/`pwrite` through the bounded PageCache; pooled buffers; `bufio.Writer`,
`net.Buffers`. `flock` locks the data directory. Control plane uses `net/http`.
Request routing (not connection placement) picks the owning shard actor.

## D13 — License: Apache-2.0 (module default)
**Status:** confirmed (repo LICENSE is Apache-2.0).

## D14 — Stable DocID + LocatorTable, durable MVCC history log
**Status:** decided.
**Decision:** `_id` → PrimaryIndex (B-tree; optional dense-integer fast path) →
stable `DocID` → `LocatorTable` → `{tier, class, slot/block}`. Secondary indexes,
MVCC versions, change streams, and history reference `DocID`, never raw slots, so
relocation (size-class growth, warm promotion, compaction) updates only the
LocatorTable. Updates that fit overwrite the slot in place after appending the
pre-image to `history.dat` (slot header `history_offset` points at the newest
pre-image record). Snapshots read `history.dat` for versions newer than the
snapshot. GC respects the oldest active snapshot; **snapshot leases default to 5
min** and expired snapshots abort with `KindTimeout` so compaction/GC cannot be
starved.

**Locator persistence (X-02):** `locators.dat` is a fixed-width array on the
VFS. The 32-byte header packs `magic "MKDLOCT1"` (8) | `version u32` (4, =1) |
`slot_count u64` (8) | `next_doc_id u64` (8, 1-based high-water mark) | header
CRC32C u32 (4, over bytes 0..28). Each 1-based DocID record is 24 bytes:
`docID u64` (8) | `tier u8` (1: 0 hot, 1 warm, 2 cold) | `classBytes u16` (2) |
`pad u8` (1) | `slot u64` (8) | record CRC32C u32 (4, over bytes 0..20). All
integers are little-endian. `docID == 0` (valid CRC) marks an empty slot; torn
tail records truncate on open, bad CRCs return `KindCorrupt`, and unknown
versions return `KindValidation`. Lookups go through a sharded byte-budgeted LRU
cache over `pread`.

## D15 — Raft log is separate from the storage WAL
**Status:** decided (see D8).
**Decision:** dedicated Raft log (append + conflict-suffix truncation, fsync before
RPC replies). Storage WAL stays append-only with checkpoint head truncation and
idempotent replay. Committed Raft entries apply to the storage state machine.

## D16 — 2PC commit decision is replicated via Raft
**Status:** decided.
**Decision:** `DecisionLog` proposes the prepare/commit/abort decision through the
anchor shard's Raft group (or a dedicated tx-coordinator Raft group). A node-local
WAL is never the decision store: if the anchor node dies after participants
prepare, the new leader answers `LookupDecision(txnID)` and drives redo.

## D17 — No LSM storage mode in v1
**Status:** decided.
**Decision:** v1 supports only the hybrid layout (fixed hot slots + warm block
store). LSM mode is deferred to post-v1; it doubles the storage test matrix and
the fixed-width + group-commit design is the bet for the workloads we target.
**Revisit:** after M1–M5 benchmarks if write-heavy collections hit a wall.

## D18 — pread/pwrite + bounded PageCache (no mmap by default)
**Status:** decided.
**Decision:** the PageCache is the only data cache; reads/writes go through
`pread`/`pwrite` (golang.org/x/sys/unix). No mmap on hot paths. Engine memory is
bounded by `Config.MemoryBudgetBytes`; server sets `GOMEMLIMIT` ~85% of cgroup
limit. Process RSS and kernel page cache are reported separately.
**Revisit:** optional read-only mmap for cold large scans behind a flag.

## D19 — Warm tier is a compressed block store; columnar only where schema exists
**Status:** decided.
**Decision:** arbitrary schemaless documents are NOT shredded into columns in v1.
Warm blocks store encoded docs with offset index + zone maps + bloom. True
columnar layout is used for time-series buckets and collections that declare a
typed schema/paths. HTAP scope: vectorized execution over hot slots and warm blocks,
not a schema-less columnar warehouse.

## D20 — `$regex` uses Go RE2; PCRE-only constructs are rejected
**Status:** decided.
**Decision:** Go's `regexp` (RE2) implements `$regex` with options `i/m/s/x`.
Lookahead, lookbehind, backreferences and other PCRE-only constructs return a
clear validation error and are listed in `docs/COMPATIBILITY.md`. A PCRE2 engine
may be added later behind a build tag only if compatibility demands it.

## D21 — Backup, PITR, and upgrade policy
**Status:** decided (milestone M13).
**Decision:** full/incremental backups from a pinned MVCC snapshot with a
checksummed manifest; restore verifies every file before swapping; PITR replays
WAL/oplog to a target cluster time; indexes are optional in backups and rebuildable.
On-disk/backup formats: readers accept current and N-1 format versions; rolling
upgrades require all nodes to understand N-1 before enabling N features.

## D22 — Secure defaults
**Status:** decided.
**Decision:** bind `127.0.0.1` by default; a non-loopback listener refuses to start
without auth + TLS (explicit override requires an explicit flag and logs a
warning). No default passwords or accept-any auth on non-loopback addresses.
Auth (SCRAM) with a minimal user store lands in M5 so the wire is usable; full
RBAC/ABAC, audit, at-rest encryption, and searchable encryption land in M12.
AI features are off by default and require opt-in. Details: `docs/SECURITY.md`.

## D23 — Performance targets and benchmarks have one source of truth
**Status:** decided.
**Decision:** all numeric targets live in `docs/BENCHMARKS.md`; other docs link to
it. Targets are split into single-connection latency and throughput at stated
concurrency, with explicit hardware/durability/fsync assumptions. Baseline MongoDB
config and dataset sizes are part of the methodology.

## D24 — Client strategy: MongoDB drivers primary; reuse PouchDB for offline web
**Status:** decided.
**Decision:** online clients are the official **MongoDB drivers**, `mongosh`,
ODMs (Mongoose/Prisma), Compass and BI tooling via the wire protocol — server-side
compatibility only; no general-purpose client library is written. Offline sync:
native/embedded apps use the embedded mkdocument engine (Go/WASM) + the thin sync loop
from OFFLINE_SYNC.md; web/JS apps can reuse **PouchDB** through an optional
**CouchDB Replication Protocol** subset frontend (M11b, stretch). Sync endpoints
are plain HTTPS JSON/SSE (`/sync/v1/*`) for other languages. Secondary frontends
(REST, SQL wire, Redis/RESP) come later.
**Why:** leverage mature, well-maintained ecosystems (MongoDB drivers for online
use; PouchDB for local-first JS) instead of building and maintaining our own.
**Revisit:** revisit CouchDB-compat priorities after M11 native sync lands.

## D25 — Offline sync model: local-first, scoped, checkpointed, explicit conflicts
**Status:** decided (normative spec: docs/OFFLINE_SYNC.md).
**Decision:** client keeps a durable local database + append-only outbox
(`opId` idempotency key `(clientId, opId)`) applied atomically with local writes;
per-scope pull/push with opaque checkpoints persisted with applied state;
resumable paginated bootstrap at a frozen checkpoint then incremental deltas + SSE
live stream; server-authoritative scopes (collection + filter + projection,
ANDed with RBAC/ABAC + document-level policy). Conflict policy per
collection/field: default `reject` + client rebase (OCC `baseVersion`), per-field
LWW (server-clamped HLC + clientId tiebreak), `merge_ops`, CRDT types (LWW-
register, PN-counter, OR-set, LWW-map, RGA text) or custom WASM resolver; unique
constraints rejected as `duplicate_key`; deletes carry `baseVersion` and
tombstones are retained >= tombstoneRetentionSecs (default 30 days) with
`resyncRequired` for stale checkpoints. Best practices adopted from CouchDB/
PouchDB replication (checkpoints, pull→push loop, conflict siblings, upsert on
409), Firestore offline (persistent cache cap, pending queue, local queries,
fromCache), Electric shapes (scoped sync, auth) and CRDTs (Automerge/Yjs).
**Why:** zero data loss, predictable convergence, bounded resource use on low-end
clients, and clear security boundaries.

## D26 — Sync retention matrix, incarnation/authz epochs, purge propagation & sharded scope ordering
**Status:** decided (normative details: docs/OFFLINE_SYNC.md §5.1, §6.4, §9;
retention enforced via `core.Config.Sync`). Refines D25.

**Decision:**
- **Retention matrix:** `OplogRetentionSecs`, `TombstoneRetentionSecs`,
  `IdempotencyRetentionSecs`, `ConflictSiblingRetentionSecs` all default to
  **30 days** and must satisfy `Oplog ≥ Tombstone ≥ longest supported offline
  window` and `Idempotency ≥ offline/retry window` (startup validation rejects
  inconsistent values). `Config.SnapshotLease` stays 5 minutes (MVCC snapshot
  lifetime, not a sync window). MVCC `history.dat` GC prunes below the minimum of
  the oldest active snapshot and the oldest oplog/sync watermark that still needs
  pre-images. Losing conflict revisions are retained for
  `ConflictSiblingRetentionSecs`, capped per document (default 10).
- **Chained edits & offline transactions:** ops on a document already having
  pending local edits carry `prevOpId` (server chains on the parent's version;
  parent conflict → `dependency_failed`, rebase the chain as a unit). Offline
  multi-document transactions use `txnGroupID` + `atomic` (≤100 ops, one server
  transaction/oplog txn, all-or-nothing, `groupStatus`).
- **Checkpoint identity:** checkpoints carry `clusterId`, `incarnation`
  (incremented on restore/PITR/new data dir) and `authzEpoch` (incremented on any
  RBAC/ABAC/policy change); mismatch returns `resyncRequired` with reason
  `server_restored` / `authz_changed` (plus `scope_changed`, `tombstone_gap`).
- **Scopes:** persisted in `_sync_scopes`, compiled predicates; caps: 32
  scopes/client, 16 collections/scope, filter depth 20, 64 projection fields;
  evaluation only for scopes referencing the changed collection with metrics;
  derived `scope_exit` events when a document leaves a scope/ACL.
- **Sharded scope ordering:** oplog entries carry `ClusterTime` (HLC, monotonic
  through Raft/config), `ShardID`, op index; the sync coordinator merges per-shard
  scope streams in `(ClusterTime.wallMs, ClusterTime.logical, ShardID, opIndex)`
  order, returns one strictly increasing scope stream + watermark checkpoint;
  cross-shard transaction entries share `TxnID`/`ClusterTime` and arrive
  contiguously; compacted shard logs → `resyncRequired(tombstone_gap)`.
- **Purge / right-to-be-forgotten (D21/D22):** admin purge removes doc + MVCC
  history + tombstone, writes a durable purge record/purge log retained at least
  as long as backups/PITR, emits scope-exit/delete events to offline clients, and
  is replayed after backup/PITR restore; backup rotation drops backups still
  containing purged data within the configured retention; legal hold is an
  explicit recorded policy. Offline local cache/outbox are encrypted at rest;
  `device_revoked` wipes local data; purge/wipe/CouchDB-compat auth details in
  SECURITY.md §9.
- **Targets:** offline-sync numeric targets live in BENCHMARKS.md §2.1.

## D27 — Node-level WAL for multi-collection atomicity
**Status:** decided (audit gap G1, 2026-12-30).
**Decision:** The storage WAL is node-level at `<data_dir>/wal/`; every record
carries its `CollectionID`, and a single commit sequencer/group committer serves
the node. A transaction touching multiple collections is one atomic WAL batch and
replays atomically across collections. Sharded deployments have one data dir/WAL
per shard node; this does not conflict with D15's separate Raft log.
**Why:** Per-collection WAL streams cannot provide atomic multi-collection
transactions without an extra durable coordinator; node-level WAL keeps the
simple single-fsync commit path on low hardware.
**Revisit:** if write contention on one commit queue becomes a bottleneck after
M5 benchmarks, shard the sequencer by collection *sets* with an explicit
cross-set transaction coordinator.
