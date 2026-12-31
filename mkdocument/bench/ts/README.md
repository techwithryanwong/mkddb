# Tiered storage & time-series benchmarks (M10-10)

Harness: `bench/ts/workload.go`; tests/benchmarks: `bench/ts/ts_test.go`.

## Workloads

- `ts_ingest`: time-series point insert into a bucket store through the document
  collection handle, points/s.
- `ts_range_query`: time-range `Find` over the bucket store, queries/s and
  points/s.
- `ts_retention_proof`: inserts an expired and a recent bucket, runs retention,
  and proves the expired bucket is dropped by metadata while the recent bucket
  survives (no full rewrite).
- `warm_block_write`: warm-tier `WriteBlock` (zstd-compressed immutable blocks),
  docs/s and MB/s.
- `warm_block_read`: warm-tier `ReadDoc` point lookups, docs/s.
- `cold_upload`: cold-tier `Upload` to the checksummed object store, blocks/s
  and MB/s.
- `cold_download`: cold-tier `Download` (cached), blocks/s and MB/s.

## Commands

From `mkdocument/`:

```bash
go test ./bench/ts -run TestTSAcceptanceSuite -v
go test ./bench/ts -bench . -benchmem -benchtime=1s
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/ts -run TestGenerateTSBaselineResults -v
```

Results are written to `bench/results/ts-baseline.json` when
`MKDOCUMENT_BENCH_WRITE=1`; the human-readable baseline lives in
`bench/RESULTS.md`.
