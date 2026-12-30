# REALECOM performance harness

This directory carries the fixed `REALECOMTEST.md` acceptance corpus into a
reproducible, class-aware benchmark without maintaining a second handwritten
query list:

- `manifest.json` — canonical extraction of `Q0001`–`Q1000` (700 read, 300
  write, 12 sections, 20 tables): exact statement text, shape class, table
  references, fixture keys, write dependency edges, expected read result
  SHA-256 digests, expected write affected rows, and expected final table-state
  SHA-256 hashes for the smoke seed.
- `cmd/realecomscale` — extractor, deterministic TSV seed generator
  (`smoke` ~25k rows, `mid` ~1M, `reference` ~10M), wire loader, benchmark
  driver, baseline comparator, and manifest expectation updater.
- `run_matrix.sh` — loads identical TSV bytes into both engines, runs
  `ANALYZE TABLE` on both outside the timed section, runs cold/warm read
  passes, sequential and dependency-safe concurrent writes, mixed 80/20 runs,
  a separate mkddb per-query counter profile pass (`SHOW STATUS` deltas for rows
  decoded/slots, index probes, join candidates, correlated inner rows), and
  summarizes by class. The mkddb wire server is started with
  `--query-cache 0`; result caching is excluded from the fair comparison.
  Reports record mkddb `.fdb` file sizes and actual fixed row widths read from
  each file header (`width_mode`, default `declared`). An optimized-width run is
  a separate labelled job after `mkddb optimize --apply` with the server stopped;
  never mix declared and optimized widths in one comparison.
- `container_protocol.sh` — starts both engines in identical 1-vCPU / 1-GiB
  Linux containers on the same host filesystem/network path, with the Go
  client outside the containers, and invokes `run_matrix.sh`. Cold passes
  restart both servers and use `drop_cache.py` (`posix_fadvise(DONTNEED)`) on
  each engine's data files; warm passes run repeated measured trials.
- `baselines/` — checked-in smoke baseline reports for MySQL 8.4.13 and mkddb
  (read and write), kept so later engine runs can expose regressions even if
  the host changes. Run both engines in the same job and take per-class
  medians/p95/p99; publish outliers as well as totals.

## Seed contract

The generator uses deterministic formulas (PRNG seed `42`, anchor date
`2026-12-20`) and writes canonical TSV with no engine-specific formatting. All
seed tables have dense sequential IDs `1..N` (no sparse high explicit rowid
expands mkddb slot space); reserved write fixtures are deliberately *not*
seeded and are created by the write queries. Documented lookup anchors
(`alice@example.test`, customers `1–5, 42, 1001–1003, 5001`, addresses
`1–1200`, products/variants `1–1200`, categories `1–250`, coupons `13–500`,
warehouses `WH-USE`..`WH-NL`, orders/returns/order-items `1, 2, 3, 42, 1001`,
payments `stripe_0000001`/`paypal_0000002`, tracking `TRK-000001`, approved
reviews for products `1/42/1001`, and dense `daily_sales` rows for Dec 14–19
plus older pre-June-2024 rows) are all present.

## Query classes and gates

Classes are shape-based and independent of domain sections:
reads — `point_lookup`, `index_range_prefix`, `filtered_scan_pagination`,
`join`, `grouped_aggregate`, `semi_anti_subquery`,
`correlated_scalar_aggregate`, `cte_window_setop`; writes —
`single_row_insert`, `multi_row_upsert_insert_select`,
`point_update_delete`, `predicate_multirow_update_delete`,
`join_multitable_dml`, `correlated_subquery_dml`, `rollup_recompute`.

PR gate: `go test ./...` plus a smoke run; no semantic mismatches between
engines, no query error, no correlated query that rescans its inner source per
outer row, and no large scan/allocation regression on changed classes.

Release/reference gate: full smoke and reference runs on both engines in the
same job; `summary.json` reports per-class/query ratios (including outlier
totals and outlier-excluded ratios), throughput scaling by client count, and
result/state-hash correctness. Product targets: dependent aggregates
(Q0642/Q0643/Q0968–Q0970) within ~3× MySQL and never a >10× outlier; common
operational reads within 2× initially (1.5× stretch) cold and warm; aggregate
writes within 1.5× with no common write >3× without a documented reason;
c=4/16/64 throughput scaling in MySQL's band. Analytic CTE/window/set
operations that still use the materialized relational evaluator are labeled
on `EXPLAIN` and are a documented boundary, not advertised as optimized.

## Measured smoke result (host loopback, same job)

On the ~25k-row smoke seed with result caching disabled and `ANALYZE TABLE`
run after loading: 700 reads over 3 measured passes completed in ~3.6s on mkddb
vs ~3.9s on MySQL (0.93 wall ratio; 583.6 vs 544.6 QPS), with 0 row-count
differences, 0 ordered result-digest differences vs MySQL, and correlated
scalar aggregates 0.95× MySQL. On the 300 writes, all 300 affected-row counts
and all 20 final table-state hashes matched MySQL exactly. Host loopback timing is diagnostic; run
`container_protocol.sh` for the 1-vCPU / 1-GiB reference protocol (the local
APFS host inflates mkddb's per-statement fsync relative to the Docker MySQL
datadir, so write latency ratios must come from the identical-container job).
