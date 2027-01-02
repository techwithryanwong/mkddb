# mkdocument performance plan 2 — memory, logging latency, balanced writes, disk

This plan follows the committed 2027-01-01 host matrix (merged to `main`,
details in `bench/RESULTS.md`). Those results are host measurements
(16 logical CPUs, 76 GiB RAM, `GOGC=400 GOMEMLIMIT=8GiB`), not the 1 vCPU /
1 GiB reference container.

## Findings to address (priority order)

1. **Container profile is not met.** Host RSS was 1.2–2.4 GB for cms/reddit and
   3.5–8.0 GB for logging on an 8 GiB Go memory limit. The server's real live
   heap after one logging c=1 run was ~665 MB; the rest is GC headroom and
   oversized caches (hot PageCache ~137 MB + list/bookkeeping, locator cache
   ~57 MB despite a 4 MB nominal budget, index entry maps ~206 MB, primary map
   ~89 MB, text index ~92 MB).
2. **Logging batch-write contention (`ingest_metrics_batch`).** `hot.go`
   reallocates the `usedBits` bitmap byte-by-byte (`make`+`copy` on nearly every
   new slot): **7.76 GB of allocations** in one c=1 run. Each document write
   also allocates a full 4 KiB page image and reinserts it in the page cache
   (**3.2 GB**), `getMore` BSON-encodes, decodes and re-encodes every returned
   document, and `documentKeys` allocates value slices and key buffers per
   index per document (**~2–3 GB**). These allocations amplify GC and dominate
   concurrent 5000-document batches.
3. **Remaining logging query gaps.** `error_rate_per_minute` scans the full
   service history because the planner scans `(service, level, ts)` with
   unconstrained middle key `level`, losing the trailing `ts` range bound.
   `host_metric_range_query` and `service_log_tail` pay double BSON
   encode/decode on `getMore`. `list_services_and_loggers` scans full index
   maps for distinct metadata. Full time-range aggregation decodes more fields
   than needed and allocates group state.
4. **Balanced write latency/offered throughput.** Multi-document transaction
   replay (`commitTransaction`) calls `runWriteCommandLocked` per statement,
   paying one WAL fsync per statement, while holding `walBatchMu` across all
   waits. Reddit balanced c=16 write latency was ~737 ms/op and offered wall
   ratio 0.083×. Transactions should enqueue one WAL batch and wait once, with
   WAL enqueue ordering preserved while allowing group commit across sessions.
5. **Memory retention.** Bound page/locator caches to actual RSS cost, compact
   per-document allocations, avoid unnecessary document clones, and use
   compact stack buffers for canonical primary keys and index keys.
6. **Disk footprint.** Hot-tier files double capacity when full (e.g. 512 MB
   for logs_metrics), and checkpoint index snapshots are JSON-of-base64 JSON
   (150+ MB). Use incremental growth and compressed binary snapshots.
7. **Tail latency / 1 vCPU container rerun.** After structural fixes, re-measure
   logging p99 and run a bounded-memory/profile check (`GOGC=100`,
   `GOMEMLIMIT=850MiB`–`1GiB`) to verify the server fits near the 1 GiB target
   and report remaining gaps.

## Implementation checklist

- [x] Exponential/amortized `usedBits` growth in `HotTier` (removed 7.76 GB of bitmap reallocations per logging c=1 run).
- [x] Batch-local mutable page staging in `HotTier.writeInternal` (reuse one
      page allocation per touched page per batch, copy-on-read safe; page writes
      and cache insertions reduced by ~16x for 256-byte slots).
- [x] Avoid document deep/shallow copy allocations on owned insert path;
      stack-buffer `CanonicalKey`; optimize `documentKeys`/key encoder and
      reuse value arrays; preallocate index key buffer; direct ObjectID primary
      map; compact single-version index entries; text-index field interning and
      inline two-field storage.
- [x] Fast `getMore` wire reply in the protocol layer (embed pre-encoded cursor
      documents without decode+re-encode).
- [x] Gap-aware constrained index ranges (branch over low-cardinality skipped
      middle keys so trailing range bounds remain effective) with cached
      distinct fields, plus strict `$gt`/`$lt` index bounds, limited ordered
      index scans, constant-group count fast path, and absent-field filter
      pruning.
- [x] Single WAL batch + single durability wait per transaction commit, with
      WAL enqueue ordering preserved and `walBatchMu` released before waiting;
      balanced coalescing window shortened to 500 µs.
- [x] Bound PageCache (incremental RSS budget, 64–128 MiB) and fix
      LocatorCache byte accounting (~3.5x over-budget before).
- [x] Incremental hot-tier capacity growth + gzip index snapshots (logging
      disk 888 MB → 482 MB). Hot/warm document-body compression is still a
      future optimization (reported gap).
- [x] Tests (`go test ./...`, `-race` on touched packages), validation of
      existing committed benchmark JSONs, and docs update (`bench/RESULTS.md`,
      `bench/RUNBOOK.md`, `docs/BENCHMARKS.md`).

## Verification

- Unit/race: `go build ./...`, `go test ./... -count=1`,
  `go test -race ./internal/doc ./internal/server ./internal/index ./internal/storage ./internal/protocol -count=1`.
- Memory target check: fresh logging seed + c=1 `balanced_observability`
  1000 ops with `GOGC=100 GOMEMLIMIT=900MiB`; record RSS, wall, median ratios.
- Query/correctness: logging c=1 worst ops (`error_rate_per_minute`,
  `host_metric_range_query`, `service_list`, `service_log_tail`,
  `request_volume_per_hour_by_service`, `ingest_metrics_batch`) and reddit
  balanced c=16 wall/offered ratio.
- Schema validation: `./scripts/bench-compare.sh --validate` on any updated
  result JSONs.


## Measured verification (2027-01-01 host, tight-memory profile)

Host noise (other workloads) means these are indicative single-run checks, not
a replacement for the committed 5-run container matrix. Commands used a fresh
`--scale 0.04` seed and 50 warmup + 1000 measured ops, `GOGC=100
GOMEMLIMIT=900MiB` on server/client, mkdocument `--durability fast` unless
noted. The server was started with `--background-maintenance=false`.

| Check | Before (2027-01-01 matrix) | After (tight profile) |
|---|---:|---:|
| Logging fast c=1 wall | 27.17 s (GOGC400/8GiB) / 40 s @850 MiB tight | **20.45 s** |
| Logging fast c=1 server RSS | 3.55 GB (host GOGC400) / 1.13 GB @850 MiB | **0.96–0.98 GB** (ps 938–963 MB; server_rss 983 MB) |
| Logging fast c=1 median per-op ratio vs committed Mongo baseline | 0.913× | **1.016×** (single run; e.g. `host_metric_range_query` 11.4→2.0 ms / 1.54×, `request_volume_per_hour_by_service` 135→0.31 ms, `audit_failures_by_action` 12.3→0.34 ms) |
| Logging balanced c=1 median ratio | 0.921× | **1.164×** (single run; wall 41.4 s incl. journal fsync, RSS ~1.01–1.03 GB) |
| Logging disk (seed + c=1) | 887–888 MB | **482 MB** (-46%) |
| Reddit balanced c=16 wall | 10.24–10.54 s | **2.17 s** (4.7× faster; write mean ~737→142 ms; RSS 450 MB) |
| Logging `ingest_metrics_batch` c=1 fast | 103.6 ms mean | **88.6 ms** mean (host; 123→77 ms in low-GC host run) |
| Logging `host_metric_range_query` c=1 fast | 11.4 ms | **2.0 ms** (strict `$lt` index bound + raw getMore) |
| Logging `service_log_tail` / `list_services` | 3.8 / 80.5 ms | **3.2–3.7 / 76–86 ms** (still below Mongo parity; documented gap) |
| Logging `error_rate_per_minute` | 15.9 ms | **~13–15 ms** (covered index branches reduce scan; still 0.2× Mongo) |

Remaining gaps after plan 2:
- `error_rate_per_minute` remains ~0.2× MongoDB: per-row key decode/grouping
  for ~20k matching entries per query is still CPU-bound.
- `http_latency_percentiles_by_endpoint`, `error_message_regex_search`,
  `list_services_and_loggers`, `service_log_tail` remain 0.4–0.65× on this host
  profile (projection/document fetch and filtered distinct scan costs).
- Balanced c=1 wall is still behind Mongo's journaled fsync path (41 s vs
  32.8 s) although median per-operation throughput is 1.16×.
- RSS in the balanced c=1 run is ~1.01–1.03 GB, slightly above the 1 GiB
  container budget; the Linux 1 vCPU/1 GiB NVMe reference container run is
  still pending.
- Disk is 482 MB for logging (vs MongoDB ~54 MB): fixed-width hot slots waste
  ~1.5–2× on small documents and no document-body compression is implemented;
  index snapshots are now gzip-compressed and hot files grow incrementally.
