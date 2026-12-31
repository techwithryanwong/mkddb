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

## Notes / open reference gates

- Host numbers above validate correctness and give a baseline for regression
  comparison; they do not replace the reference container matrix in
  `docs/BENCHMARKS.md` (which measures MongoDB comparisons and container RSS).
- IVF-PQ sweep rows are emitted as `skipped` until `index.VectorIVFPQ` is
  implemented; the harness attempts the real index automatically once available.
- BM25/geo 100k-document container p99 gates remain to be recorded by running
  `bench/search/reference-container.sh` on the reference container.
