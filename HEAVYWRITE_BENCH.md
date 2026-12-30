# REALHEAVYWRITETEST methodology and reproducible harness

This document describes the §6 measurement split and the harness used for
heavy-write benchmark comparisons between `mkddb` and MySQL 8.4.

## Query corpus extraction

`cmd/heavywrite` parses `REALHEAVYWRITETEST.md` directly:

```bash
go run ./cmd/heavywrite -md ../../REALHEAVYWRITETEST.md -list
# queries=1000 reads=300 writes=700 sections=12
go run ./cmd/heavywrite -md ../../REALHEAVYWRITETEST.md \
  -extract bench/heavywrite_queries.json
```

The parser validates IDs `Q0001`–`Q1000`, header kinds (`read`/`write`), labels,
and section metadata; unit tests assert the 1000/300/700 split and all 23
schema definitions.

## Seed profiles

1. **Correctness seed (sparse validation seed).** Existing 123,218-row sparse
   seed with explicit IDs (`id -> slot = id - 1`) and large slot gaps. Use it to
   compare query results against MySQL; never use its timings for performance
   claims without labelling sparse-slot inflation.
2. **Dense performance seeds.** `cmd/heavywrite -seed-scale S` parses the
   reference schema/counts from the markdown and creates deterministic,
   contiguous-slot rows (1-based IDs) for all 23 tables:
   - `S=0.01` (~1% of reference rows), `S=0.10` (~10%), `S=1.0` (21.8M rows /
     7.7 GB at reference scale).
   - Seeded data uses deterministic PRNG-free formulas (row index based) with
     unique composite key pairs, FK-consistent parent IDs, realistic status/date
     distributions, and cleanup rows (deleted/revoked/dismissed before 2025)
     so write queries execute their intended shapes.
3. **Width variants.** Run each cell in `declared` width mode and in
   `optimized` mode where `mkddb optimize --table <t> --apply` runs after
   seeding and before queries (report shows old/new row width and estimated and
   actual file-size savings; composite/FK metadata and derived sidecars are
   rebuilt).

## Harness usage

```bash
# Create schema + dense seed and run the full read corpus with 3 repetitions
go run ./cmd/heavywrite -md ../../REALHEAVYWRITETEST.md \
  -addr 127.0.0.1:33071 -db social_heavy_bench \
  -fresh -seed-scale 0.01 -workload read -reps 3 -warmup 1 \
  -label mkddb-dense1pct-declared-reads \
  -json-out bench/heavywrite_results/mkddb_dense1pct_declared_reads.json

# Fresh seed + one pass of the 700 write queries (writes mutate state)
go run ./cmd/heavywrite -md ../../REALHEAVYWRITETEST.md \
  -addr 127.0.0.1:33071 -db social_heavy_bench \
  -fresh -seed-scale 0.01 -workload write -explain \
  -label mkddb-dense1pct-declared-writes \
  -json-out bench/heavywrite_results/mkddb_dense1pct_declared_writes.json

# Compare a rerun against a baseline report (reads: row count+checksum,
# writes: affected rows, tables: row counts/checksums)
go run ./cmd/heavywrite ... \
  -baseline bench/heavywrite_results/mkddb_dense1pct_declared_reads.json
```

Report JSON records:
- server version, hostname, `GOMAXPROCS`, `GOMEMLIMIT`, `GOGC`, label, workload,
  seed scale/row counts/seed time;
- per query: ID, kind, label, SQL, EXPLAIN plan label (reads), row count,
  result checksum (order-insensitive SHA-256 over row hashes), affected rows /
  last insert id (writes), per-run timings, median duration, errors;
- summary: total, mean, p50/p95/p99/max over all measured runs and error count;
- after write workloads: per-table row counts and `CHECKSUM TABLE` values;
- optional baseline comparison mismatches.

## Matrix runner

`scripts/heavywrite/run_matrix.sh` builds `mkddb` and `cmd/heavywrite`, starts a
fresh `mkddb --db DIR serve --engine mysql --listen ...` per cell with
`GOMAXPROCS=1 GOMEMLIMIT=650MiB GOGC=50`, and runs fresh seeds for each
`(scale, width variant, workload)` cell:

```bash
# Default matrix: scales 0.01/0.10/1.0, declared+optimized, read+write
scripts/heavywrite/run_matrix.sh

# Optional MySQL cells against a disposable MySQL 8.4.13 oracle
RUN_MYSQL=1 MYSQL_PORT=33062 MYSQL_PASSWORD=mkddb \
  scripts/heavywrite/run_matrix.sh
```

Authoritative constrained-target runs must wrap the same commands in Docker
with `--cpus=1 --memory=1g --memory-swap=1g` (optionally run 2–4 CPU cells to
separate CPU/IO effects). Record `MKDD_DB`, GOMAXPROCS/GOMEMLIMIT/GOGC,
fsync/WAL settings, cold vs warm cache (reps/warmup), and host load in the
report/label. Results and env snapshots are written under
`bench/heavywrite_results/`.

Recommended explicit covering keys for hot read families are in
`scripts/heavywrite/recommended_indexes.sql` (messages, notifications, posts,
comments). They are ordinary composite B+tree keys; no row format change.

## Engine instrumentation counters

Counters are exposed via `DB.ExecutionCounters()`, `DB.ExecutionCountersJSON()`,
`SHOW STATUS LIKE 'mkddb_%'` and `performance_schema.global_status`:
`mkddb_relation_rows_materialized`, `mkddb_streamed_dml_scans`,
`mkddb_streamed_dml_rows_matched`, `mkddb_index_candidate_slots`,
`mkddb_index_base_builds`, `mkddb_index_delta_entries`,
`mkddb_index_compactions`, `mkddb_subquery_cache_builds`,
`mkddb_correlated_agg_builds`, `mkddb_correlated_agg_inner_rows`,
`mkddb_correlated_agg_probes`, `mkddb_rows_decoded`, `mkddb_join_candidates`,
`mkddb_topk_streamed`, `mkddb_stream_groups_built`, `mkddb_plan_cache_hits`,
`mkddb_plan_cache_misses`. Per-table
`performance_schema.table_io_waits_summary_by_table` keeps `RowsRead` (slots
actually visited by scans). The companion REALECOM corpus harness is in
`bench/realecom/` + `cmd/realecomscale` (see [REALECOM_PERF.md](REALECOM_PERF.md)).

## Acceptance gates

- **Correctness:** all focused tests + `go test ./...`, 1000/1000
  REALHEAVY reads/writes with no errors, differential MySQL result checksums
  and final table checksums/affected rows, no mismatches.
- **Performance:** track p50/p95/p99/total and outliers on sparse and dense
  seeds; no cell regresses vs baseline; `Q0348`, `Q0595`, `Q0851`,
  message/notification scans, and point updates improve and show no full scan
  when an index exists.
- **Memory:** stay under the 1 GiB cgroup target with mmap/paged B+tree bases,
  bounded delta overlays (`max(4096, liveRows/50)` entries / 16 MiB), and sparse
  `.used` bitmap scans.
- **Docs:** update `HANDOFF.md`, `HOW_IT_WORKS.md`, `REALHEAVYWRITETEST.md`,
  `WIDTH_OPTIMIZE.md`, and benchmark result JSONs.
