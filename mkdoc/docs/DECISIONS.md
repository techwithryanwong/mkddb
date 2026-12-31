# mkdoc — Decisions log (ADRs)

Short records of decisions taken for the initial build. Each has a revisit trigger.
Normative design details live in [ARCHITECTURE.md](ARCHITECTURE.md); numeric
targets live in [BENCHMARKS.md](BENCHMARKS.md); compatibility in
[COMPATIBILITY.md](COMPATIBILITY.md); security in [SECURITY.md](SECURITY.md).

## D1 — Language: Go only (entire engine and tooling core)
**Status:** decided, final.
**Decision:** every engine component, server, client library, CLI, and tooling in
the mkdoc tree is written in **Go** (module
`github.com/techwithryanwong/mkddb/mkdoc`, Go 1.26). No Rust, no cgo on hot paths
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
