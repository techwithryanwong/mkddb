# mkdoc benchmarks (planned harness)

Targets and methodology are in `../docs/BENCHMARKS.md`. Planned layout:

```
bench/
  ycsb/       Go generator (go test -bench or cmd): workloads A-F, record sizes 200B..64KB,
              threads, durability tier, JSON results
  doc/        nested update, aggregation pipelines, cursor streaming, TTL churn
  search/     ANN recall@10 + QPS sweep (HNSW/IVF-PQ), hybrid RRF, BM25, geo
  ts/         time-series ingest + range aggregate + downsampled rollups
  cluster/    multi-process 3-node replica set / 3-shard orchestrator
  results/    JSON results per run; compare tool gates PRs (>5% throughput or
              >10% p99 regression fails)
```

Status: placeholder (M1 adds the first YCSB runner once storage + WAL exist).
