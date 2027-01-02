# mkdocument — Benchmarks & Targets (single source of truth)

This file is the **only** place where numeric performance targets live. Other docs
link here. Every target states the hardware, durability setting, and concurrency it
assumes; measured results are logged in `bench/RESULTS.md` (created with the first
harness run).

## 1. Reference hardware & baseline config

### Container matrix (primary gate for low hardware)
- **1 vCPU, 1 GiB RAM, Linux x86_64, local NVMe SSD**, no CPU governor throttling,
  loopback network, no other load.
- Go runtime recorded per run: Go version, `GOMAXPROCS`, `GOGC`, `GOMEMLIMIT`
  (server sets `GOMEMLIMIT` to ~85% of the cgroup limit).
- Disk fsync baseline measured first (`fsync` p50/p99 on the container disk); any
  write target that depends on fsync states the measured baseline.

### Host matrix (throughput scaling & large-index tests)
- 8–16 physical cores, 32 GiB RAM, NVMe, Linux.

### Baseline: MongoDB 7.0/8.0 (pin exact version per report)
Same container, same document shape, **identical index set**, auth disabled on both,
loopback, single-node `mongod`:
- WiredTiger cache explicitly set to fit the box (`wiredTigerCacheSizeGB: 0.25` on
  1 GiB container; default on host matrix) — record it.
- Journaling ON. Write concern `w:1, j:true` matches mkdocument `Balanced` (durable);
  `w:1, j:false` matches mkdocument `Fast` and is reported as a separate row.
- Read concern `local` (matches mkdocument `local`).
- Default compression (snappy) on both; mkdocument warm tier zstd reported separately.
- YCSB workloads: official YCSB definitions; record count/dataset size stated per
  row (default 1M docs × 1 KB ≈ 1 GB dataset on disk; record sizes 200 B, 1 KB,
  4 KB, 16 KB use record counts scaled so on-disk data stays ~1 GB, plus a 64 KB
  warm-tier dataset on the host matrix).
- Retries/error counts and tail latency reported alongside means.

## 2. Targets — container matrix (1 vCPU / 1 GiB, Linux NVMe)

Latency is measured at `c=1` (single connection) unless stated; throughput at
stated concurrency. Note: at 1 vCPU, `c=16` latency includes queueing — do not
compare p50 across different concurrency levels.

| Scenario | Target |
|---|---|
| PK point read by `_id` (1 KB doc, warm cache), c=1 | p50 ≤ 60 µs, p99 ≤ 250 µs |
| YCSB C (100% read, 1 M docs, 1 KB), c=16, QPS | ≥ 2.5× MongoDB QPS; p99 ≤ 0.5× MongoDB p99 (stretch 3.5×) |
| YCSB A (50/50 read/update, 1 KB), c=16, `Balanced` | ≥ 2× MongoDB throughput |
| YCSB F (read-modify-write), c=16, `Balanced` | ≥ 1.5× MongoDB throughput |
| Single-doc update, `Balanced` (durable), c=16 | p99 ≤ 3 ms (Linux NVMe; stretch 1.5 ms) |
| Insert batch 100 × 1 KB, `Balanced` | ≥ 40 k docs/s (≈ 400 commits/s, one fsync per batch) |
| `Strict` single-doc update | fsync-bound; report measured ops/s (no target) |
| Nested `$inc` / `$push` update, c=16 | ≥ 2× MongoDB throughput |
| Aggregation pipeline (`$match/$group/$sort`, indexed) over 1 M docs | ≥ 2× faster than MongoDB equivalent; process RSS ≤ 256 MiB |
| Process RSS at 1 M docs × 1 KB (defaults, after warmup) | ≤ 200 MiB **process RSS** (kernel page cache reported separately; MongoDB RSS ≤ 50% comparison on same configs) |
| On-disk size, same data (warm block store on) | ≤ 50% of MongoDB on-disk size |
| Cold start, embedded, existing 1 M-doc DB | ≤ 30 ms to first query |
| WAL recovery after crash, 1 M ops (~1 GB WAL) | ≤ 3 s (stretch ≤ 2 s) |
| ANN vector search: 100 k × 128 dims, HNSW, int8 or fp32, ef=64 | recall@10 ≥ 0.95 vs exact; ≥ 500 QPS/core (stretch ≥ 1 k) |
| BM25 full-text (100 k docs, 1 term + phrase) | correctness vs reference; p99 ≤ 5 ms (stretch ≤ 2 ms) |
| Geo near/maxDistance (100 k points) | p99 ≤ 5 ms |
| Time-series ingest (batched 1 000 points/write) | ≥ 100 k points/s/core (stretch ≥ 250 k) |
| Time-series range aggregate (1 M points, bucket span 1 h) | ≥ 2× MongoDB time-series equivalent where comparable |

### 2.1 Application-shaped workload targets (`--scale 0.04`, c=1/16/64, both durability tiers)

Comparisons use the primary workload mixes `cms/balanced`,
`reddit/mixed_session`, `logging_analytics/balanced_observability` against
MongoDB 7.0 with matching durability (`fast` = `w:1,j:false` ↔ mkdocument
`Fast`; `balanced` = `w:1,j:true` ↔ mkdocument `Balanced`), 5 measured runs ×
1000 ops after ≥50 warmup ops, fresh seeded state per run, and
`--background-maintenance=false`.

| Scenario | Target |
|---|---|
| Median mk/Mongo per-operation throughput ratio, c=1 and c=16, all three workloads, both tiers | ≥ 1.0× (or explicit measured gap report with root cause) |
| `cms/balanced` c=16 `archive_content`, `content_edit_save`, `view_counter_increment`, `create_content_draft` | each ≥ 0.8× MongoDB |
| `cms/balanced` c=16 `aggregate_top_tags`, `aggregate_author_publish_counts` | each ≥ 0.7× MongoDB |
| `logging_analytics/balanced_observability` c=1 median throughput ratio | ≥ 0.8× MongoDB |
| `logging_analytics` c=16 | completes 5×1000 ops without GC saturation/errors |
| Reporting | median throughput/p50/p95/p99 ratios, offered wall throughput, RSS, disk bytes, 5-run significance (p<0.05), `retention_expiry_sweep` as `skipped: true` + `skip_reason` |
| Durability/correctness | 0 failed ops/errors; phase 3 fresh-seed restart <10 s, exact collection counts, 0 WAL corruption across 3 fresh seeds per workload |

Measured 2027-01-01 host results and the explicit logging c=1/RSS/offered-load
gap report are in `bench/RESULTS.md`; the reference 1 vCPU / 1 GiB container run
remains pending. Plan 2 (see `docs/PERFORMANCE_PLAN_2.md`) added a
tight-memory profile check (`GOGC=100`, `GOMEMLIMIT=900MiB`) that brought
logging fast c=1 RSS to ~0.96–0.98 GB with 1.016× median per-op ratio (single
run, host) and improved balanced transaction/offered throughput; remaining
gaps are documented in `bench/RESULTS.md`.

### 2.2 Offline sync targets (container + simulated clients)

Server runs on the container matrix (1 vCPU / 1 GiB / Linux NVMe) with a local
embedded client harness over loopback; scope = one collection, filter on an
indexed tenant field, 1 KB avg docs. Durability tier stated per row (default
`Balanced` for push). Reports include p50/p95/p99, bytes, server RSS and
kernel page cache; 5 runs median.

| Scenario | Target |
|---|---|
| Pull batch 1,000 changes (scope filter), single connection | p95 ≤ 300 ms; response/working memory ≤ 8 MiB |
| Push batch 256 ops (1 KB, `Balanced`), single connection | p95 ≤ 400 ms (one group-commit fsync + apply + oplog write) |
| Push batch 256 ops with a 30% conflict mix (reject + rebase hints) | p95 ≤ 600 ms; per-op results in request order |
| Bootstrap 100k docs × 1 KB at a frozen checkpoint | server-side ≥ 2,000 docs/s; per-request memory ≤ 8 MiB; resume mid-page re-downloads ≤ 1 page |
| Live stream delivery (commit → SSE event received, loopback) | p95 ≤ 100 ms; heartbeat every 20 s |
| Per active sync connection server overhead (steady state) | ≤ 512 KiB above oplog read buffers |
| Client outbox flush: 10k queued ops (1 KB, batches of 256) over loopback | ≤ 5 s end-to-end; local read-your-writes p95 ≤ 5 ms at 100k local docs |
| Scope evaluation overhead: 20 scopes × 10k docs, change-log append path | ≤ 10% latency overhead vs no scopes; metrics per scope available |

Sync benchmark runs must also report outbox depth, conflict count by policy,
resync count and idempotency-store hit rate.

**Memory math for vector targets (must be reported):**
raw float32 = `4·dim` bytes/vector; int8 = `dim` bytes; binary = `dim/8` bytes; HNSW
graph ≈ `(2·M·4 + ~16)` bytes/vector. 1 M × 768 fp32 = **3 GiB** raw, so that
dataset belongs to the host matrix with int8 quantization (~768 MiB raw + graph)
or a larger RAM budget — never the 1 GiB container. The 1 GiB container target is
100 k × 128 (≈ 51 MiB fp32 / 13 MiB int8 + graph).

## 3. Targets — host matrix (8–16 cores, 32 GiB, NVMe)

- YCSB A–F throughput scales near-linearly with workers up to memory bandwidth;
  report per-core QPS and scaling efficiency (target ≥ 70% at 8 workers vs linear).
- Vector ANN: 1 M × 128 (int8) and 1 M × 768 (int8 SQ8) — recall@10 ≥ 0.95;
  report QPS/core and total memory (formula above).
- Warm-tier aggregation over 10 M docs: ≥ 2× faster than a row-decode baseline;
  memory bounded by query budget (spill to disk when over budget).
- Index build: 10M docs with one secondary index ≤ 60 s; write overhead with one
  secondary index ≤ 1.4× baseline (same workload without the index).
- Warm-block aggregate over 10M docs: ≥ 3× faster than full row decode baseline.
- 3-node replica set: failover < 2 s (tunable); linearizability checker passes;
  replication lag reported.
- 3-shard cluster: reshard while writes in flight, correctness vs single-shard
  reference; balancer converges after skew.

## 4. Methodology rules

1. Warmup: ≥ 2 passes discarded, then **5 measured runs**, report median and
   min/max; use `benchstat` (or equivalent) for statistical significance. A PR
   gate fails when throughput regresses > 5% or p99 > 10% with p < 0.05 across 5
   runs on the reference container.
2. Cache state: "warm" = after warmup with OS page cache populated; "cold" = drop
   OS page cache between runs (`echo 3 > /proc/sys/vm/drop_caches` on Linux).
   Because mkdocument uses `pread` + a bounded PageCache (no mmap), report **process
   RSS** and **kernel page cache** separately; MongoDB page cache is inside its
   process (WiredTiger cache) — compare total memory and document the difference.
3. Durability tier is stated on every row. Never tune a benchmark by weakening
   durability without labeling it (`Fast`/`Ephemeral` rows are separate).
4. Record `GOGC`, `GOMEMLIMIT`, `GOMAXPROCS`, Go version, MongoDB version/config,
   CPU model, governor, filesystem, and disk model in every results file.
5. Report both single-connection and c=16/64 numbers; never mix latency at high
   concurrency with single-connection latency in the same headline.
6. All harnesses write JSON to `bench/results/<date>.json`; `compare` diffs against
   the previous run and enforces the regression gate.
7. Search comparisons: MongoDB Atlas Vector Search/Atlas Search are cloud services
   and not directly comparable on a 1 GiB container; container gates compare
   recall/QPS against a brute-force exact baseline (recall) and prior mkdocument runs
   (QPS). Optional host-matrix baselines against Elasticsearch / a local vector
   library are recorded separately and labeled.

## 5. Workloads

1. **YCSB A, B, C, D, E, F** — record sizes 200 B, 1 KB, 4 KB, 16 KB (hot classes)
   and 64 KB (warm block store), zipfian/uniform, threads 1/16/64.
2. **Document-specific** — nested `$inc`/`$push` updates, aggregation pipelines
   with/without indexes, cursor pagination/streaming (constant RSS), schema
   validation overhead, TTL churn, bulkWrite batches, upsert/unique conflicts.
3. **Search** — ANN recall@10 + QPS sweep (ef 32/64/128, HNSW vs IVF-PQ, int8 vs
   fp32), hybrid vector+BM25 RRF with metadata filter (pre/post), BM25 ranking
   sanity, geo near/within/intersects at 1 M points (host).
4. **Time-series** — ingest single/batched, range aggregate, downsampled rollup,
   retention drop of whole buckets.
5. **Cluster** — 3-node replica set latency + failover + recovery; 3-shard
   scatter-gather and online resharding under writes; cross-region lag.
6. **Edge/sync** — offline edit merge convergence, sync throughput, conflict rate.
7. **Crash/recovery** — kill -9 at random points, WAL replay time, corrupted page
   detection.
8. **Application-shaped workloads** — `bench/workloads/{cms,reddit,logging_analytics}.json`
   define realistic CMS, Reddit-like social, and logging/analytics query mixes
   (queries, dataset generators, indexes, transaction ops, correctness checks).
   Run them via `bench/workloads/cmd/workloadbench` and the matrix helpers in
   `bench/workloads/` (`matrix_runner.py`, `matrix_summary.py`,
   `phase3_proof.py`); targets are in §2.1, committed 5-run medians in
   `bench/RESULTS.md`. `retention_expiry_sweep` remains unsupported and must be
   reported as `skipped: true` + `skip_reason`.

## 6. Metrics captured
Throughput (ops/s or docs/s), p50/p95/p99 latency, process RSS, kernel page cache,
disk bytes, write amplification, index build time, recovery time, replication
lag, ANN recall@10, stream RSS stability, error/retry counts.

## 7. Harness layout (`mkdocument/bench/`)
```
bench/
  ycsb/       Go generator: workloads A-F, sizes, threads, durability tier
  doc/        nested update, aggregation, cursor streaming, TTL churn
  search/     ANN recall/QPS sweep, hybrid RRF, BM25, geo
  ts/         time-series ingest/query/rollups
  sync/       offline sync harness: pull/push batches, conflicts, bootstrap,
              idempotency replay, sharded scope merge (§2.1 targets)
  cluster/    multi-process 3-node replica set / 3-shard orchestrator
  crash/      kill -9 / torn-tail recovery tests + timing
  results/    JSON per run + benchstat comparison + regression gate
```
Status: placeholder; M1 adds the first storage microbenchmarks and YCSB runner.
