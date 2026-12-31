# Search / vector / geo benchmarks (M6-09)

Harness: `bench/search/harness.go`; acceptance tests and Go benchmarks:
`bench/search/search_test.go`.

## What is measured

- **Vector ANN**: HNSW fp32 and int8 (SQ8) at `ef=32/64/128`, recall@10 vs an
  exact brute-force L2 baseline, QPS and p50/p95 latency. When IVF-PQ (M6-03)
  is available the harness automatically adds `vector_ivfpq_{fp32,int8}` rows;
  otherwise it records `skipped` with the unsupported error.
- **BM25**: `query.SearchIndex` text search ranking sanity (rare term must match
  only planted docs) plus QPS/latency on multi-term queries.
- **Geo**: 2dsphere `$geoNear` precision/recall vs brute-force Haversine,
  distance/order verification, antimeridian and polygon intersection tests,
  plus QPS/latency.
- **Hybrid RRF**: vector + BM25 hybrid search via `query.ExecuteHybridSearch`
  (RRF `k=60`, configurable weights), ordering and latency.

Targets are defined in `docs/BENCHMARKS.md`: ANN recall@10 >= 0.95, >= 500
QPS/core on the reference container (1 vCPU / 1 GiB Linux NVMe); geo p99
<= 5 ms @100k; BM25 p99 <= 5 ms; all queries exact on acceptance fixtures.

## Commands

Run from `mkdocument/`:

```bash
# Acceptance (small deterministic datasets, checks correctness/recall/precision)
go test ./bench/search -run TestSearchAcceptanceSuite -v

# Go benchmarks (HNSW recall%/QPS, BM25, geo, RRF)
go test ./bench/search -bench . -benchmem -benchtime=1s

# Regenerate bench/results/search-baseline.json
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/search -run TestGenerateBaselineResults -v
```

## Reference container

`docs/BENCHMARKS.md` §1 defines the reference container (1 vCPU / 1 GiB RAM /
Linux x86_64 / NVMe). Run `bench/search/reference-container.sh` on that host or set
`MKDOCUMENT_BENCH_WRITE=1 MKDOCUMENT_BENCH_OUT=bench/results/search-reference.json` with
`GOMEMLIMIT`, `GOGC`, `GOMAXPROCS` recorded in the JSON environment block.
Local host numbers in `bench/RESULTS.md` are labeled as host measurements and
are not a substitute for the container gate.
