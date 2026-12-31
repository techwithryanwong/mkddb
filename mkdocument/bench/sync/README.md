# Offline sync benchmarks (M11-12)

Harness: `bench/sync/harness.go`; acceptance tests and Go benchmarks:
`bench/sync/sync_test.go`.

Numeric targets live in [`../../docs/BENCHMARKS.md`](../../docs/BENCHMARKS.md) §2.1.
The default suite uses in-process `edge.SyncServer` (the same methods the
`/sync/v1` HTTP layer wraps) with ~1 KB scoped documents.

## What is measured

- **Pull batch**: 1,000 scoped changes, p50/p95/p99 and response bytes
  (target p95 ≤ 300 ms; working memory ≤ 8 MiB).
- **Push batch**: 256 inserts × 1 KB, p50/p95/p99 (target p95 ≤ 400 ms).
- **Conflict/rebase mix**: 256 updates with ~30% stale `baseVersion` OCC
  conflicts; per-op results stay in request order and conflicts carry a
  server version rebase hint (target p95 ≤ 600 ms).
- **Bootstrap**: frozen-checkpoint snapshot pagination; mid-page resume
  re-downloads at most one page. Default N=2,000; `MKDOCUMENT_SYNC_FULL=1` uses
  100k docs and reports docs/s against the ≥ 2,000 docs/s target.
- **Idempotency replay**: the same `(clientId, opId)` batch is pushed twice;
  the second response must be a full duplicate/hit.
- **Outbox depth/cache**: queue N ops, report depth, flush in batches of 256,
  and confirm local cache eviction never drops pending documents.
  `MKDOCUMENT_SYNC_FULL=1` uses 10k ops (target flush ≤ 5 s).
- **Sharded scope merge**: three shard sources merged by
  `(ClusterTime, ShardID, opIndex)`.
- **Live stream**: commit → in-process stream delivery latency.

Every JSON report also records outbox depth, conflict count by policy,
resync count and idempotency-store hit rate.

Host latency is recorded, not gated, unless `MKDOCUMENT_SYNC_GATE=1`. Correctness
(ordering, conflict hints, bootstrap completeness, idempotency, merge order)
always fails the suite.

## Commands

Run from `mkdocument/`:

```bash
# Acceptance (correctness + measured §2.1 numbers)
go test ./bench/sync -run TestSyncAcceptanceSuite -v

# Full §2.1 sizes (100k bootstrap, 10k outbox)
MKDOCUMENT_SYNC_FULL=1 go test ./bench/sync -run TestSyncAcceptanceSuite -v

# Go benchmarks
go test ./bench/sync -bench . -benchmem -benchtime=1s

# Regenerate bench/results/sync-baseline.json
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/sync -run TestGenerateSyncBaselineResults -v
```

`./bench/sync/run.sh` runs the acceptance suite; `./bench/sync/run.sh --baseline`
writes the JSON baseline.
