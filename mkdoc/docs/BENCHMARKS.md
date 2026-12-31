# mkdoc — Benchmarks & Targets

## Reference hardware
- Container: 1 vCPU, 1 GiB RAM, local SSD (same as `mkddb` 1cpu/1gb matrix).
- Host matrix: 8–16 physical cores, 32 GiB RAM, NVMe (throughput scaling).

## Workloads

1. **YCSB A** (50/50 read/update, zipfian), **B** (95/5), **C** (100% read),
   **D** (read latest), **E** (short ranges), **F** (read-modify-write).
   Record sizes: 200 B, 1 KB, 4 KB, 16 KB (hot tier classes), plus 64 KB (warm).
2. **Document-specific**:
   - nested update `$inc`/`$push` on nested arrays,
   - aggregation pipeline (`$match/$group/$sort`) with/without indexes,
   - pagination (skip/limit) + cursor streaming,
   - schema-validation writes,
   - TTL churn (insert with TTL, delete expired).
3. **Search**:
   - ANN: 1M × 128/768 dims, cosine, HNSW ef 32/64/128, recall@10 vs exact
     (≥ 0.95 target), QPS.
   - Hybrid: vector + BM25 RRF, with metadata filter (pre/post).
   - Full-text: BM25 ranking sanity + latency.
   - Geo: near/maxDistance at 1M points.
4. **Time-series**: ingest (single + batched), range aggregate, downsampled query.
5. **Cluster**: 3-node replica set write/read latency + failover time; 3-shard
   scatter-gather and resharding while writing; cross-region lag.
6. **Edge/sync**: offline edit merge, sync throughput, conflict rate.

## Metrics captured
- Throughput (ops/s or docs/s), p50/p95/p99 latency, RSS, disk bytes, write
  amplification, index build time, recovery time after crash (10k/1M ops WAL),
  replication lag, ANN recall@10, stream memory (constant RSS check).

## Targets (vs MongoDB 7.x, same reference container)

| Scenario | Target |
|---|---|
| YCSB C (point read by `_id`, 1KB) | ≥ 2.5–4× QPS, p99 ≤ 1/2 |
| YCSB A (update-heavy) | ≥ 2× throughput |
| Nested `$inc` update | ≥ 2× throughput |
| Aggregation with index | ≥ 2× faster |
| RSS at 1M docs × 1KB | ≤ 50% of Mongo |
| On-disk size (same data, warm tier) | ≤ 50% of Mongo |
| Vector ANN 1M×768, recall@10 ≥ 0.95 | ≥ 1k QPS/core |
| Cold start embedded | < 30 ms |
| Recovery 1M op WAL | < 2 s |

## Harness plan (`bench/`)

- `bench/ycsb/` — workload generators in Rust (no external JMeter), configurable
  record size/distribution/threads/durability tier.
- `bench/doc/` — document + aggregation + nested-update workloads.
- `bench/search/` — ANN recall/QPS sweep, hybrid, BM25, geo.
- `bench/ts/` — time-series ingest/query.
- `bench/cluster/` — multi-process node orchestrator for 3-node and shard tests.
- All harnesses write JSON results to `bench/results/<date>.json`; a `compare`
  tool diffs against the previous run and fails on regressions (> 5% throughput or
  > 10% p99).
- Also run the existing mkddb benchmark environment where comparable to provide a
  faster baseline comparison while mkdoc matures.

## Rules
- Benchmarks run on a quiet machine, warmups excluded, median of ≥ 5 runs.
- Report both single-thread and c=16/c=64 concurrency.
- Never tune a benchmark by weakening durability; durability tier stated per run.
