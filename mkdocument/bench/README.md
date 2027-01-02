# mkdocument benchmarks

Numeric targets, baseline MongoDB config, dataset sizes, durability/fsync
assumptions, and methodology are in [`../docs/BENCHMARKS.md`](../docs/BENCHMARKS.md)
(single source of truth). Step-by-step run instructions (including the three
application-shaped workloads and the MongoDB comparison flow) are in
[`RUNBOOK.md`](RUNBOOK.md). Layout:

```
bench/
  ycsb/       Go generator: workloads A-F, record sizes 200B..16KB (+64KB warm),
              threads 1/16/64, durability tier, JSON results
  doc/        nested update, aggregation pipelines, cursor streaming, TTL churn
  search/     ANN recall@10 + QPS sweep (HNSW/IVF-PQ, int8/fp32), hybrid RRF, BM25, geo
  ts/         time-series ingest + range aggregate + downsampled rollups
  sync/       offline sync: push/pull batches, conflicts/rebase, bootstrap,
              idempotency replay, local cache/outbox, sharded scope merge
  cluster/    multi-process 3-node replica set / 3-shard orchestrator
  crash/      kill -9 / torn-tail recovery tests + timing
  workloads/  application-shaped workload specs: cms.json, reddit.json,
              logging_analytics.json (+ README format/runner contract)
  results/    JSON results per run; benchstat compare gates PRs (>5% throughput or
              >10% p99 regression, p<0.05 across 5 runs)
```

Reference container: 1 vCPU / 1 GiB / Linux NVMe. Host matrix: 8–16 cores / 32 GiB /
NVMe. Record `GOGC`, `GOMEMLIMIT`, `GOMAXPROCS`, Go version, MongoDB version/config,
CPU model, governor, filesystem, disk model, and fsync baseline in every results file.
Measure process RSS and kernel page cache separately (mkdocument uses pread + a bounded
PageCache, no mmap by default).

Status: implemented. Run `go test ./bench/... -count=1` for the suite
acceptance tests, use [`RUNBOOK.md`](RUNBOOK.md) for server-backed and MongoDB
comparison commands, and see [`RESULTS.md`](RESULTS.md) plus
`results/2027-01-01-*-comparison.json` for committed 5-run results, proof points,
measured gaps, and schema validation commands.
