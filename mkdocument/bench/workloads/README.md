# Application-shaped benchmark workloads

Three realistic application-shaped workload specifications used by the
`workloadbench` runner and the committed mkdocument-vs-MongoDB benchmark
matrix. See [`../../docs/BENCHMARKS.md`](../../docs/BENCHMARKS.md) for targets
and methodology, [`../RUNBOOK.md`](../RUNBOOK.md) for run instructions, and
[`../RESULTS.md`](../RESULTS.md) for measured results. The adapter is
implemented in `bench/workloads`; `go test ./bench/workloads` validates the
specs, runner contract, and executor.

- [`cms.json`](cms.json) — multi-tenant CMS: page render by slug, editorial
  edits/revisions, publish transactions, comments, assets, tag/text search,
  dashboard aggregates. Documents ~0.7–6 KiB with ~2% crossing `HotMaxBytes`
  (warm tier).
- [`reddit.json`](reddit.json) — Reddit-like social feed: home feed from
  subscriptions, subreddit timelines, comment trees, votes/karma transactions,
  subscriptions, moderation log, text search, trending aggregates.
- [`logging_analytics.json`](logging_analytics.json) — high-volume logging and
  analytics: time-series log events and metrics, trace spans, audit events,
  batched ingestion, error dashboards, percentile latency aggregates, retention.

## File format (v1)

Each file is a self-contained JSON workload spec:

- `workload`, `version`, `description`, `status`
- `deployments`: dataset sizes for `container` (1 vCPU / 1 GiB / Linux NVMe) and
  `host` (8–16 cores / 32 GiB / NVMe)
- `seed`: deterministic generator rules and distributions
- `collections`: document counts, avg sizes, fields, samples, time-series options
- `indexes`: collection, key spec, options (unique/TTL/partial/text/sparse)
- `parameterSources`: how the runner samples placeholder values used in queries
  (`{{name}}`); lookups return values from previously seeded collections
- `operations`: each has `name`, `weight`, `phase`, MQL-shaped `operation`
  (find/insert/update/aggregate/transaction), expected row count notes, and
  `indexExpected`. Weights are relative and normalized by the runner.
- `workloadMixes`: target read/write/aggregate ratios per mix
- `durabilityVariants`: collection durability tiers to run separately
- `correctnessChecks`: invariants/result comparisons the runner must assert
- `performance`: metrics and reporting rules (all numeric targets remain only in
  `docs/BENCHMARKS.md`)

## Runner requirements

- Deterministic seeding from a fixed seed recorded in results.
- Placeholder resolution per `parameterSources`; fixed run clock for `now`.
- Weighted mix selection; concurrency `c=1`, `c=16`, `c=64`; warmup ≥2 passes and
  5 measured runs per `docs/BENCHMARKS.md §4`.
- Multi-document transaction ops execute their `transaction` array atomically
  (retries counted separately). Non-transactional variants are separate ops.
- Output JSON per run with per-operation latency percentiles, throughput, rows/
  keys examined, process RSS, disk bytes, and error/retry counts; optionally run
  the same specs against MongoDB 7.0/8.0 with equivalent schema/indexes.
- Assert `correctnessChecks` on a sampled subset before timing, and report
  correctness failures separately from perf errors.
- Any new numeric target must be added to `docs/BENCHMARKS.md` only, never here.
