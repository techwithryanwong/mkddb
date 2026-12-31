# Document workload benchmarks (M6-09)

Harness: `bench/doc/workload.go`; tests/benchmarks: `bench/doc/doc_test.go`.

## Workloads

- `nested_update_inc_push`: `ParseUpdate` once + `Apply` for nested
  `$inc` (`metrics.views`) and `$push` (`tags`), ops/s.
- `filter_project_topk`: `Filter.Match` + `Projection.Apply` + `SortTopK(10)`
  over a synthetic document collection, docs/s (building blocks of
  aggregation pipelines).
- `cursor_bson_stream`: BSON decode + filter match over batched documents
  (cursor streaming), docs/s and MB/s.
- `ttl_sweep`: date range filter over `expiresAt` fields (TTL reaper sweep),
  docs/s and expired count.

## Commands

From `mkdocument/`:

```bash
go test ./bench/doc -run TestDocWorkloadsAcceptance -v
go test ./bench/doc -bench . -benchmem -benchtime=1s
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/doc -run TestGenerateDocBaselineResults -v
```

Results are written to `bench/results/doc-baseline.json` when
`MKDOCUMENT_BENCH_WRITE=1`; the human-readable baseline lives in `bench/RESULTS.md`.
