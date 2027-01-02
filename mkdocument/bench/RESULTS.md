# mkdocument benchmark baseline results (M6-09)

Numeric targets and methodology are defined in `docs/BENCHMARKS.md` (single
source of truth). Raw machine-readable JSON for these baselines:

- `bench/results/search-baseline.json` — M6-09 search/vector/geo/hybrid suite
- `bench/results/doc-baseline.json` — M6-09 document workload suite

Environment for this baseline run (recorded in the JSON blocks):

- Go 1.26.3, darwin/amd64, 16 logical CPUs (`GOMAXPROCS=16`), host `Ryans-iMac.local`
- **Host measurement, not the reference container.** The reference gate is
  1 vCPU / 1 GiB RAM / Linux x86_64 / local NVMe SSD per `docs/BENCHMARKS.md` §1;
  run `./bench/search/reference-container.sh` on that host to refresh
  `bench/results/search-reference.json` and `bench/results/doc-reference.json`
  (records `GOMAXPROCS`, `GOGC`, `GOMEMLIMIT`, Go version and `reference_container=1`).

Regenerate these baselines from `mkdocument/`:

```bash
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/search -run TestGenerateBaselineResults -v
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/doc -run TestGenerateDocBaselineResults -v
# Routine acceptance + Go benchmarks:
./bench/search/run.sh
./bench/doc/run.sh
```

## Search / vector / geo (generated 2026-12-31T08:03:23Z)

Dataset: HNSW recall/QPS on 5,000 × 64-dim clustered vectors (40 clusters,
30 queries, k=10, M=16, efConstruction=100); BM25 on 2,000 documents
(`index.InvertedIndex`, 40-token docs + planted rare term + phrase fixture);
geo on 2,000 random points around San Francisco (15 km radius, exact
brute-force Haversine check); hybrid RRF (k=60) on 400 docs.

| Case | Recall@10 / correctness | QPS | p50 ms | p95 ms | Target | Status |
|---|---|---:|---:|---:|---|---|
| HNSW fp32 ef=32 | recall 1.000 | 29,178 | 0.033 | 0.043 | recall≥0.95; ≥500 QPS/core on container | PASS (recall; host QPS) |
| HNSW fp32 ef=64 | recall 1.000 | 23,621 | 0.041 | 0.047 | recall≥0.95; ≥500 QPS/core on container | PASS (recall; host QPS) |
| HNSW fp32 ef=128 | recall 1.000 | 11,680 | 0.076 | 0.123 | recall≥0.95; ≥500 QPS/core on container | PASS (recall; host QPS) |
| HNSW int8 (SQ8) ef=32 | recall 0.970 | 15,592 | 0.057 | 0.097 | recall≥0.95; ≥500 QPS/core on container | PASS (recall; host QPS) |
| HNSW int8 (SQ8) ef=64 | recall 0.970 | 12,436 | 0.068 | 0.117 | recall≥0.95; ≥500 QPS/core on container | PASS (recall; host QPS) |
| HNSW int8 (SQ8) ef=128 | recall 0.970 | 11,432 | 0.081 | 0.116 | recall≥0.95; ≥500 QPS/core on container | PASS (recall; host QPS) |
| IVF-PQ fp32 / int8 | skipped | — | — | — | recall@10 ≥0.95 vs exact | Auto-enabled when M6-03 lands (`VectorIVFPQ` currently returns unsupported) |
| BM25 (`index.InvertedIndex`) | ranking sanity + phrase ✓ | 364 | 2.753 | 3.004 | correctness; p99 ≤5 ms @100k (container) | PASS on fixture; 100k container run pending |
| Geo near (`2dsphere`) | precision 1.000 / recall 1.000 / order ✓ | 1,521 | 0.615 | 0.821 | exact vs brute force; p99 ≤5 ms @100k (container) | PASS on fixture; 100k container run pending |
| Hybrid RRF (vector+BM25, k=60) | ordering ✓, 10 results | 1,397 | 0.669 | 0.701 | fused RRF ordering; filter exactness | PASS |

## Document workloads (generated 2026-12-31T08:03:25Z)

Dataset: 5,000 synthetic documents with nested `metrics`, arrays/tags/items;
20,000 nested updates; 5 rounds of filter+projection+SortTopK(10), BSON
decode+filter streaming, and TTL date-range sweep.

| Workload | Throughput | Other metrics | Status |
|---|---:|---|---|
| Nested `$inc` + `$push` update | 105,146 ops/s | p50 ~9.51 µs | PASS |
| Filter + projection + top-K sort | 340,775 docs/s | 2,962 active matches/first round | PASS |
| Cursor BSON decode + filter stream | 122,034 docs/s | 73.67 MB/s; 14,965 matched | PASS |
| TTL date-range sweep | 2,116,917 docs/s | 5,000 expired | PASS |

## Application-shaped workload matrix (generated 2027-01-01, host measurement)

Raw 5-run per-operation files: `bench/results/workloads/2027-01-01/<workload>/<tier>/c<N>/{mkdocument,mongodb}/run{1..5}.json` (180 files).
Schema-valid side-by-side summaries: `bench/results/2027-01-01-{cms,reddit,logging_analytics}-{fast,balanced}-comparison.json`.
Crash/restart proof: `bench/results/2027-01-01-phase3-proof.json`.

### Environment and methodology

- **Host measurement, not the reference container.** Intel Core i7-10700K
  @ 3.80 GHz, 16 logical CPUs, 76 GiB RAM, macOS Darwin 23.6.0/amd64,
  Go 1.26.3, `GOGC=400`, `GOMEMLIMIT=8GiB` on server and client.
- MongoDB **7.0.32**, single-node replica set `rs0`,
  `wiredTigerCacheSizeGB=0.25`; `fast` = `w:1, j:false` ↔ mkdocument
  `--durability fast`; `balanced` = `w:1, j:true` ↔ mkdocument
  `--durability balanced`.
- mkdocument `--background-maintenance=false`. Load host `fsync` baseline:
  p50 ~19.4–19.7 ms, p99 ~19.7–20.3 ms (recorded per run in JSON).
- Every cell is **5 measured runs × 1000 ops** (50 warmup ops discarded),
  `--scale 0.04`, primary mixes: `cms/balanced`, `reddit/mixed_session`,
  `logging_analytics/balanced_observability`; concurrency c=1/16/64; both
  durability tiers. Each measured run starts from a **fresh seeded state**
  with the same seed (mkdocument: cloned data directory from one seeded
  template per workload/tier; MongoDB: re-seeded database).
- All 180 raw run JSONs and the 7 summary/proof JSONs pass
  `./scripts/bench-compare.sh --validate`; every run has 0 failed ops/errors.
  `retention_expiry_sweep` is emitted as `skipped: true` with
  `skip_reason: "operation not supported by this adapter"` in every logging
  tier/concurrency row (no retention job was implemented).
- Ratios are mkdocument ÷ MongoDB for throughput, and MongoDB ms ÷ mkdocument
  ms for p50/p95/p99 (all **>1.0× means mkdocument is better**). Each row is
  the median of 5 runs per operation, then the median across the mix's
  operations. p-values/significance are exact two-sided Mann-Whitney permutation
  tests across the 5 mkdocument and 5 MongoDB runs per operation (per-op
  p-values, min/max speeds and all latency metrics are in the comparison JSON).

### Overall matrix (median of 5 runs)

| Workload | Tier | c | Median thr ratio | p50 ratio | p95 ratio | p99 ratio | Significant ops (p<0.05) | mk/Mongo wall s | Offered ratio | RSS MB mk/Mongo | Disk MB mk/Mongo |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| cms | fast | 1 | 1.273× | 1.218× | 1.295× | 1.330× | 19/23 | 0.78 / 2.66 | 3.421× | 2258 / 1449 | 751 / 82 |
| cms | fast | 16 | 2.430× | 1.868× | 3.184× | 3.283× | 20/23 | 0.18 / 1.07 | 5.829× | 2262 / 1456 | 755 / 82 |
| cms | fast | 64 | 4.166× | 3.623× | 3.614× | 3.897× | 22/23 | 0.24 / 1.04 | 4.378× | 2391 / 1481 | 760 / 82 |
| cms | balanced | 1 | 1.193× | 1.308× | 1.209× | 1.222× | 17/23 | 6.39 / 7.51 | 1.175× | 2255 / 1524 | 751 / 80 |
| cms | balanced | 16 | 3.140× | 2.080× | 3.576× | 5.011× | 23/23 | 1.51 / 1.40 | 0.925× | 2411 / 1524 | 755 / 83 |
| cms | balanced | 64 | 7.702× | 27.930× | 5.464× | 5.471× | 23/23 | 1.40 / 1.20 | 0.862× | 2413 / 1526 | 760 / 85 |
| reddit | fast | 1 | 1.135× | 1.125× | 1.115× | 1.105× | 15/22 | 1.54 / 1.03 | 0.667× | 1197 / 1524 | 181 / 14 |
| reddit | fast | 16 | 1.122× | 1.190× | 1.211× | 1.127× | 15/22 | 0.32 / 0.24 | 0.735× | 1550 / 1525 | 182 / 14 |
| reddit | fast | 64 | 1.733× | 6.060× | 0.855× | 0.841× | 21/22 | 0.41 / 0.25 | 0.612× | 1626 / 1528 | 183 / 14 |
| reddit | balanced | 1 | 1.100× | 1.114× | 1.068× | 1.048× | 19/22 | 12.24 / 5.26 | 0.430× | 1186 / 1525 | 181 / 13 |
| reddit | balanced | 16 | 1.433× | 1.286× | 1.979× | 3.266× | 22/22 | 10.54 / 0.88 | 0.083× | 1263 / 1526 | 182 / 14 |
| reddit | balanced | 64 | 3.486× | 9.398× | 2.374× | 2.329× | 22/22 | 10.95 / 0.60 | 0.055× | 1397 / 1527 | 183 / 14 |
| logging_analytics | fast | 1 | 0.913× | 1.054× | 0.961× | 0.757× | 14/22 | 27.17 / 20.86 | 0.767× | 3547 / 1349 | 887 / 54 |
| logging_analytics | fast | 16 | 1.063× | 1.776× | 1.045× | 0.941× | 15/22 | 18.53 / 5.08 | 0.274× | 5301 / 1350 | 887 / 55 |
| logging_analytics | fast | 64 | 1.145× | 1.559× | 1.369× | 1.309× | 15/22 | 18.61 / 6.33 | 0.340× | 7926 / 1470 | 886 / 57 |
| logging_analytics | balanced | 1 | 0.921× | 0.962× | 0.924× | 0.763× | 16/22 | 49.29 / 32.76 | 0.665× | 3465 / 1395 | 888 / 57 |
| logging_analytics | balanced | 16 | 1.015× | 1.173× | 1.304× | 1.219× | 15/22 | 30.10 / 7.07 | 0.235× | 5065 / 1396 | 616 / 58 |
| logging_analytics | balanced | 64 | 1.404× | 1.805× | 1.536× | 1.100× | 18/22 | 34.74 / 6.82 | 0.196× | 7982 / 1399 | 887 / 56 |

### Phase 1/2 key cms balanced c16 operations

| Operation | Throughput ratio | p50 ratio | p95 ratio | p99 ratio | p-value |
|---|---:|---:|---:|---:|---:|
| `archive_content` | 2.060× | 1.885× | 1.001× | 1.001× | 0.0079 |
| `content_edit_save` | 84.632× | 135.119× | 57.298× | 18.835× | 0.0079 |
| `view_counter_increment` | 1.375× | 1.752× | 1.037× | 1.321× | 0.0079 |
| `create_content_draft` | 1.258× | 1.668× | 1.026× | 1.027× | 0.0079 |
| `aggregate_top_tags` | 2.209× | 1.441× | 2.631× | 2.993× | 0.0317 |
| `aggregate_author_publish_counts` | 1.181× | 1.132× | 1.278× | 1.278× | 0.0079 |

### Logging c=1 worst per-operation gaps


**fast**

| Operation | Throughput ratio | mk mean ms | Mongo mean ms | p-value |
|---|---:|---:|---:|---:|
| `error_rate_per_minute` | 0.201× | 15.92 | 3.21 | 0.0079 |
| `host_metric_range_query` | 0.268× | 11.40 | 3.05 | 0.0079 |
| `list_services_and_loggers` | 0.500× | 80.51 | 40.23 | 0.0079 |
| `service_log_tail` | 0.509× | 3.78 | 1.92 | 0.0079 |
| `request_volume_per_hour_by_service` | 0.529× | 135.15 | 71.45 | 0.0079 |
| `http_latency_percentiles_by_endpoint` | 0.634× | 13.66 | 8.65 | 0.0079 |
| `error_message_regex_search` | 0.750× | 15.50 | 11.63 | 0.0159 |
| `audit_actor_search` | 0.789× | 0.95 | 0.75 | 0.5476 |

**balanced**

| Operation | Throughput ratio | mk mean ms | Mongo mean ms | p-value |
|---|---:|---:|---:|---:|
| `host_metric_range_query` | 0.176× | 14.79 | 2.60 | 0.0079 |
| `error_rate_per_minute` | 0.378× | 16.08 | 6.08 | 0.0079 |
| `list_services_and_loggers` | 0.499× | 80.77 | 40.30 | 0.0079 |
| `ingest_metrics_batch` | 0.522× | 215.45 | 112.56 | 0.0079 |
| `service_log_tail` | 0.577× | 4.13 | 2.38 | 0.0079 |
| `request_volume_per_hour_by_service` | 0.671× | 109.96 | 73.78 | 0.0079 |
| `error_message_regex_search` | 0.738× | 15.96 | 11.77 | 0.1508 |
| `audit_failures_by_action` | 0.764× | 15.66 | 11.96 | 0.1508 |

### Phase 3 fresh-seed crash/restart proof

| Workload | Seed | Collections | Total docs | Seed s | Hard-kill restart s | Graceful restart s | Exact counts | WAL corruption lines |
|---|---:|---:|---:|---:|---:|---:|---|---:|
| cms | 1 | 5 | 166678 | 21.8 | 1.51 | 1.14 | yes | 0 |
| cms | 2 | 5 | 166821 | 21.9 | 1.48 | 1.14 | yes | 0 |
| cms | 3 | 5 | 167500 | 21.3 | 1.51 | 1.16 | yes | 0 |
| reddit | 1 | 7 | 156200 | 10.5 | 1.73 | 1.23 | yes | 0 |
| reddit | 2 | 7 | 156200 | 10.5 | 1.72 | 1.21 | yes | 0 |
| reddit | 3 | 7 | 156200 | 10.5 | 1.72 | 1.22 | yes | 0 |
| logging_analytics | 1 | 4 | 508000 | 19.4 | 2.92 | 2.04 | yes | 0 |
| logging_analytics | 2 | 4 | 508000 | 19.5 | 3.02 | 2.04 | yes | 0 |
| logging_analytics | 3 | 4 | 508000 | 19.7 | 2.92 | 2.06 | yes | 0 |

### Phase 1 / Phase 2 proof rows

- `cms/balanced` c=16: `archive_content` **2.060×**, `content_edit_save`
  **84.632×**, `view_counter_increment` **1.375×**, `create_content_draft`
  **1.258×** — all four required writes exceed ≥0.8× MongoDB; median c=16 is
  **3.140×** (`fast` c=16 median **2.430×**).
- `cms/balanced` c=16: `aggregate_top_tags` **2.209×**,
  `aggregate_author_publish_counts` **1.181×** — both exceed ≥0.7× MongoDB.
- `logging_analytics/balanced_observability` c=1: median per-op throughput
  ratio **0.921×** (`fast` **0.913×**) — ≥0.8× Phase 2 target on both tiers.
  c=16 and c=64 medians are **1.015×/1.404× balanced** and
  **1.063×/1.145× fast**, and all 30 logging matrix runs (5×1000 ops each)
  completed with 0 errors at each concurrency/tier.
- `reddit` c=1/16 medians: **1.135×/1.122× fast**, **1.100×/1.433× balanced**;
  `cms` c=1/16 medians: **1.273×/2.430× fast**, **1.193×/3.140× balanced**.
  All median throughput targets at c=1 and c=16 are met on both tiers except
  the explicitly reported logging c=1 gap below.

### Explicit gap report (measured limitations)

1. **Logging c=1 median misses the ≥1.0× DoD target** (0.913× fast, 0.921×
   balanced; Phase 2's ≥0.8× target is met). Root causes are the remaining
   single-query gaps in the rows above:
   `error_rate_per_minute` (0.20×/0.38×), `host_metric_range_query`
   (0.27×/0.18×), `list_services_and_loggers` (~0.50× both),
   `request_volume_per_hour_by_service` (0.53×/0.67×),
   `service_log_tail` (0.51×/0.58×), `http_latency_percentiles_by_endpoint`
   (0.63× fast) and `error_message_regex_search` (0.75× fast). These are
   aggregation/index-scan and metadata-path costs: time-bucket grouping still
   builds per-bucket state in Go; host-metric range returns up to 10,000
   projected documents with per-document cursor/BSON work; distinct/count
   metadata scans run multiple commands; 24h volume aggregation scans a wide
   time range; regex search scans candidate messages. Balanced additionally
   pays journaled WAL commits on `ingest_metrics_batch` (0.522× at c=1).
2. **Logging offered-load wall clock still trails MongoDB at c≥16**
   (`offered_ratio` 0.274×/0.235× at c=16 and 0.340×/0.196× at c=64 for
   fast/balanced) even though the median per-op ratio is ≥1.0×. The wall is
   dominated by write-heavy `ingest_metrics_batch` operations (5000 documents
   per command across multiple indexes): under concurrent batches the
   collection write gate/index updates serialize and the large Go heap incurs
   GC/allocation pressure (host RSS 5.1–8.0 GB). Reddit balanced c=16/c=64
   has the same mix-vs-per-op effect (`offered_ratio` 0.083×/0.055×, median
   per-op ratio 1.433×/3.486×) because write operations dominate wall time
   under journal fsync latency. These are recorded as gaps, not hidden.
3. **Memory/RSS misses the 1 vCPU / 1 GiB container reference target.** Host
   measurements used `GOGC=400 GOMEMLIMIT=8GiB`; RSS was 1.2–2.4 GB for
   cms/reddit and 3.5–8.0 GB for logging (MongoDB 1.3–1.5 GB). These numbers
   demonstrate host throughput/scaling, not a 1 GiB container validation; the
   container matrix remains pending.
4. **Disk bytes**: mkdocument `collStats` storage directories are 751–888 MB
   for cms/logging and 181–183 MB for reddit, versus MongoDB storageSize
   13–85 MB at the same scale (mkdocument does not yet compress hot/warm
   document bodies the way WiredTiger snappy does). Reported here as a gap.

### Phase 3 recovery proof

Fresh `--scale 0.04` seeds on 3 new data directories per workload (9 seeds
total, fast tier): exact collection counts were captured before a hard
`SIGKILL` recovery restart (with stale-lock cleanup) and again after a graceful
restart. Every hard/graceful restart preserved exact counts for all
collections, logged 0 WAL corruption lines, and reached `waiting for
connections` in 1.14–3.02 s (<10 s target). Full per-workload counts are in
`bench/results/2027-01-01-phase3-proof.json`.

### Reproduce

```bash
# Build binaries, run the full matrix (fresh seeded state per measured run),
# then regenerate the side-by-side comparison JSONs and validate the schema.
go build -o /tmp/wb ./bench/workloads/cmd/workloadbench
go build -o /tmp/mkdocumentd ./cmd/mkdocumentd
python3 bench/workloads/matrix_runner.py --workload all --tier all
python3 bench/workloads/matrix_summary.py
go build -o /tmp/counts ./bench/workloads/cmd/collcounts
python3 bench/workloads/phase3_proof.py
./scripts/bench-compare.sh --validate bench/results/2027-01-01-phase3-proof.json
```

## Performance plan 2 verification (2027-01-01 host, tight-memory profile)

After the committed matrix, plan 2 targeted container memory, logging batch
write contention, remaining logging query paths, balanced transaction fsync
latency, allocation retention, and disk footprint. Details and the full
change list are in `docs/PERFORMANCE_PLAN_2.md`. Measured single-run sanity
checks on the same host (fresh `--scale 0.04` seed, 50 warmup + 1000 ops,
`GOGC=100 GOMEMLIMIT=900MiB` on mkdocument, `--background-maintenance=false`;
host noise from other workloads makes these indicative rather than a
replacement for a 5-run container matrix):

| Check | 2027-01-01 matrix | Plan 2 tight profile |
|---|---:|---:|
| Logging fast c=1 wall | 27.17 s (GOGC400/8GiB) / ~40 s @850 MiB | **20.45 s** |
| Logging fast c=1 RSS | 3.55 GB (GOGC400/8GiB) / 1.13 GB @850 MiB | **~0.96–0.98 GB** |
| Logging fast c=1 median per-op ratio vs committed Mongo c=1 baseline | 0.913× | **1.016×** (single run) |
| Logging balanced c=1 median per-op ratio | 0.921× | **1.164×** (single run; RSS ~1.01–1.03 GB, wall 41.4 s) |
| Logging disk (seed + c=1) | 887–888 MB | **482 MB** |
| Reddit balanced c=16 wall | 10.24–10.54 s | **2.17 s** |

Key per-operation improvements in the logging tight profile: strict `$lt`/`$gt`
index bounds and raw `getMore` replies cut `host_metric_range_query` from
11.4 ms to ~2.0 ms (1.54× Mongo); absent-field filter pruning makes
`request_volume_per_hour_by_service` and `audit_failures_by_action` return in
~0.3 ms; `ingest_metrics_batch` dropped from 103.6 ms to ~88.6 ms mean
(123→77 ms in a low-GC host run) after removing the O(n²) `usedBits` bitmap
reallocation and per-document page rewrites; `service_log_tail` is 3.2–3.7 ms
and `list_services_and_loggers` ~76–86 ms (still below Mongo parity).
`error_rate_per_minute` remains ~13–15 ms (~0.2× Mongo) due to per-row key
decode/group state; balanced c=1 wall and ~1.0 GB RSS are still slightly above
the strict 1 GiB container target, and hot-slot padding still keeps logging
disk at 482 MB (no document-body compression yet). The Linux 1 vCPU/1 GiB
reference-container matrix remains pending.

## Notes / open reference gates

- Host numbers above validate correctness and give a baseline for regression
  comparison; they do not replace the reference container matrix in
  `docs/BENCHMARKS.md` (which measures MongoDB comparisons and container RSS).
- IVF-PQ sweep rows are emitted as `skipped` until `index.VectorIVFPQ` is
  implemented; the harness attempts the real index automatically once available.
- BM25/geo 100k-document container p99 gates remain to be recorded by running
  `bench/search/reference-container.sh` on the reference container.
