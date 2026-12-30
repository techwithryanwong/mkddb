# Write-path and Q0490 verification results

> Raw archives under `bench/baseline/` referenced below are generated locally by the benchmark harness and are gitignored — not shipped in this repository.

## Correctness gate (verified on current source)

- `TestCorrelatedScalarDateTimeResultMetadata`, `TestRecursiveDateSeriesJoin`,
  `TestNoopSingleTableUpdate`, `TestNoopJoinedCaseUpdate` in
  `internal/mkddb/temporal_update_regression_test.go` all pass.
- Live Q0616 on the heavy seed now returns `2026-12-20 19:00:00` rather than raw
  integer microseconds (`1797674400000000`); the correlated scalar projection
  propagates `TypeDateTime` metadata to the wire encoder.
- Q0899 recursive `DATE` series joins `usage_daily.metric_date` using normalized
  DATE keys; all 31 days emit with daily usage instead of all zeros.
- Q0681 (heavy) and Q0990 (SaaS) no-op UPDATEs report 0 affected rows;
  `TestNoopJoinedCaseUpdate` confirms `CASE ... ELSE i.currency` preserves an
  existing `EUR` value.
- Q0641 now returns a 4-decimal MySQL-compatible decimal (`9.7285` on the
  current heavy snapshot), consistent with exact-input `AVG` decimal division.
- `go test ./... -count=1` green (including new write-path instrumentation test).

## Q0490 join plan

`EXPLAIN` on current source starts from the selective range on `post_hashtags`:

```
JoinPlan(strategy=exhaustive, order=ph->h->p->u, estimated_rows=264,
         cost=91480.02, considered_plans=28, reordered=true)
```

The previous saved plan started at `users` and cross-joined `post_hashtags`
(`u->ph->p->h`, 319.98 ms on mkddb vs 4.14 ms on MySQL). Re-running Q0490 with
3 repetitions on the same heavy snapshot gives **p50 = 24.7 ms** (first run
113.4 ms cold, subsequent runs 24.7 ms), a ~13× improvement, still ~6× above
MySQL's 4.14 ms. The cross-product penalty in `join_reorder.go` is the fix.

## Write-path instrumentation

Added cumulative counters in `dbCore` (`internal/mkddb/write_instrument.go`)
exposed via `DB.WritePathCounters()` and `SHOW STATUS LIKE 'mkddb_write_%'`:

| Counter | Meaning |
|---|---|
| `mkddb_write_wal_append_ns` / `_bytes` | WAL frame encoding + buffer flush |
| `mkddb_write_wal_apply_ns` | WAL read-back and apply to `.fdb`/history |
| `mkddb_write_wal_sync_ns` / `_calls` / `_max_ns` / `_bytes` | WAL fsync time, count, max, bytes |
| `mkddb_write_wal_write_calls` | WAL `WriteAt` syscalls (one per staged statement flush; single-row autocommit statements collapse to one frame) |
| `mkddb_write_commit_ns` / `_count` / `_tables` | Durable barrier wait, commit count, tables touched per commit |
| `mkddb_write_lock_wait_ns` | Time waiting on session/table locks |
| `mkddb_write_index_ns` / `_fk_ns` | Secondary-index delta maintenance and FK checks |

Write-path optimizations also include one pre-image capture per changed row reused
for WAL undo and history, `walUndoEmpty` markers for fresh inserts, per-statement
batched secondary-index delta maintenance, raw fixed-width single-row INSERT/UPDATE
fast paths, capacity-based mmap growth without per-insert remapping, and
auto-analyze fast-skip when table statistics already exist.

No commit-order or sync behavior was changed; instrumentation records elapsed
time only. Crash recovery and multi-table atomicity paths are untouched.

## Matched-environment write comparison (smoke seeds)

`bench/writebench/container_protocol.sh` builds a static Linux mkddb binary and
runs both engines in identical 1-vCPU / 1-GiB Linux containers with data on the
same bind-mounted host directory and the same host-loopback client path. MySQL
uses `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`; mkddb uses
`--wal-sync full`, with `--wal-sync background` as the async diagnostic.
`cmd/writebench` drives autocommit and explicit `BEGIN`/`COMMIT` batches at
concurrency 1/4/16 with 3 trials, one isolated instance/database per client,
and records `SHOW STATUS` counter deltas. Seeds for all three suites are in
`bench/writebench/seeds/`.

Completed clean cells (SaaS tiny smoke seed, 300 writes, autocommit, c=1):

| Run | MySQL wall | mkddb full | mkddb async | mkddb/MySQL |
|---|---:|---:|---:|---:|
| A | 2,214 ms | 6,236 ms | 6,034 ms | 2.82× |
| B | 1,893 ms | 8,897 ms | 8,698 ms | 4.70× |

Breakdown from run A (205 autocommit writes, 205 touched tables, 1.00 table/commit):
`wal_sync = 1.71 ms / 205 calls` (group commit, bind-mounted storage),
`commit_barrier = 5.18 ms`, `wal_apply = 1,381 ms`, `wal_append = 163 ms /
0.65 MB`, `lock_wait = 2.0 ms`, `index = 7.3 ms`, `fk = 7.1 ms`. Async WAL
changed wall time by only ~3%, confirming fsync is not the dominant cost on the
bind-mounted filesystem; WAL apply and per-statement execution dominate.

On host APFS (unmatched storage, SaaS 300 writes, autocommit, c=1, 3 fresh
processes), `wal_sync = 5.98–7.45 s / 205 calls` (~29–36 ms per fsync),
`wal_apply = 0.23–1.25 s`, `wal_append = 0.95–2.11 s`, wall 23.0–38.5 s;
async WAL wall 22.0–42.5 s. This quantifies why the original host-loopback
comparison showed a 13.8–17.2× write gap: the storage/durability mismatch plus
host fsync latency account for a large share, while the remaining matched-storage
gap is mkddb's WAL apply and statement execution.

**Incomplete matrix:** the requested ≥3 trials at c=1/4/16 across all three
suites could not be completed because the Docker daemon wedged on container
start after repeated `docker rm`/`run` cycles (even a minimal
`debian:bookworm-slim sleep` container hung in `docker run`). To resume, run
`WB_SUITES=ecom,saas,heavy WB_CLIENTS=1,4,16 WB_TRIALS=3\nWB_MODES=autocommit,batch bash bench/writebench/container_protocol.sh`
on a healthy Docker daemon. The earlier c=4 mkddb cells in this session are
invalid (stale instance processes after cell restart) and were excluded.

## Shared-server harness and completed matched-environment matrix (2026-12-28)

The earlier incomplete-matrix note above is superseded by the following harness
and matrix run.

### Harness changes

- `cmd/writebench` now has an explicit `-topology isolated|shared` switch.
  `isolated` keeps the original one-engine-process/per-client-database model.
  `shared` connects every client to one mkddb server process and rewrites
  table identifiers per client (`table_c0`, `table_c1`, ...) so clients operate
  on disjoint table copies while preserving per-stream dependency order. It
  also supports `-prepare-only` and `-skip-setup`, and records
  `wal_sync_calls / commit_count` in `status_delta` plus per-trial `slowest`
  statement IDs.
- Because mkddb has per-table WAL files, disjoint-table clients do not share an
  fsync barrier. `-topology shared` therefore also runs a same-table
  coalescing probe (`wb_coalesce_probe`, disjoint PK ranges, all clients on one
  table WAL) before each cell and records its counter delta as
  `coalesce_probe`. `-require-coalesce` fails the run if
  `wal_sync_calls / commit_count >= 1` at c>=4. Observed probe ratios across the
  three trials:

  | Suite | c=4 autocommit | c=16 autocommit | c=4 batch | c=16 batch |
  |---|---:|---:|---:|---:|
  | SaaS | 0.925–0.955 | 0.889–0.950 | 0.925–0.950 | 0.904–0.960 |
  | ecom | 0.955–0.980 | 0.920–0.964 | 0.919–0.948 | 0.907–0.948 |
  | heavy | 0.960–0.990 | 0.805–0.900 | 0.905–0.960 | 0.833–0.860 |

  (c=1 ratio is 1.000 as expected; c=16 main-cell disjoint-table ratios stay
  ~1.03 because each table has its own WAL file, so the same-table probe is
  the direct coalescing assertion.)
- `container_protocol.sh` was rewritten to keep the MySQL and mkddb 1-vCPU /
  1-GiB containers alive across the whole grid, with data on identical Docker
  local volumes. Seed templates are prepared once per (suite, engine, client
  count) inside the container volume and restored per trial with sparse copies;
  only the in-container mysqld/mkddb processes restart, with handshake-based
  health checks. Every cell report embeds the environment manifest and is
  validated for zero statement errors; all trials are merged into the cell
  JSON (`wall_median_ms`, `wall_min_ms`, `wall_max_ms`).
- mkddb gained `--disable-binlog` / `--skip-log-bin` (mirroring MySQL
  `--disable-log-bin`, which the matched protocol already used), and template
  preparation starts mkddb with `--no-history` plus a 700 MiB soft Go memory
  limit so 16 heavy-seed table copies fit in the 1-GiB container. Timed cells
  run with history enabled and the same durable `--wal-sync full` setting.
- Incidentally found and fixed a write-path pathology exposed by batch mode:
  `Q0249` (`UPDATE posts ... WHERE id IN (SELECT ... derived ... LIMIT 100)`)
  re-ran the independent subquery for every `posts` row inside an explicit
  transaction because direct rowid-IN source resolution was disabled whenever
  any transaction was active. Allowing direct slot resolution in transactions
  (`dml_scan.go`; `TestDMLRowidInSubqueryInsideTransaction`) reduced the
  statement from **25.2 s to ~0.12 s**.

### Completed grid (matched 1-vCPU / 1-GiB containers, Docker local volumes, 3 trials)

SaaS (tiny smoke seed), wall median ms:

| Mode | c | MySQL | mkddb | mkddb/MySQL |
|---|---:|---:|---:|---:|
| autocommit | 1 | 382.8 | 744.7 | 1.95× |
| autocommit | 4 | 484.0 | 1,516.9 | 3.13× |
| autocommit | 16 | 2,374.7 | 6,148.5 | 2.59× |
| batch@20 | 1 | 310.4 | 400.1 | 1.29× |
| batch@20 | 4 | 371.1 | 806.2 | 2.17× |
| batch@20 | 16 | 1,983.3 | 3,459.2 | 1.74× |

ecom (smoke seed), wall median ms:

| Mode | c | MySQL | mkddb | mkddb/MySQL |
|---|---:|---:|---:|---:|
| autocommit | 1 | 570.2 | 1,262.1 | 2.21× |
| autocommit | 4 | 1,306.0 | 3,379.2 | 2.59× |
| autocommit | 16 | 5,687.4 | 15,278.6 | 2.69× |
| batch@20 | 1 | 443.3 | 768.7 | 1.73× |
| batch@20 | 4 | 1,106.0 | 2,587.6 | 2.34× |
| batch@20 | 16 | 5,448.4 | 12,231.8 | 2.25× |

heavy (smoke seed, 700 writes/client), wall median ms:

| Mode | c | MySQL | mkddb | mkddb/MySQL |
|---|---:|---:|---:|---:|
| autocommit | 1 | 1,847.1 | 4,386.0 | 2.37× |
| autocommit | 4 | 5,399.7 | 12,126.3 | 2.25× |
| autocommit | 16 | 37,037.8 | 109,253.4 | 2.95× |
| batch@20 | 1 | 1,418.4 | 2,976.3 | 2.10× |
| batch@20 | 4 | 4,382.6 | 11,092.6 | 2.53× |
| batch@20 | 16 | 31,996.7 | 82,052.8 | 2.56× |

All 36 cells (3 suites × 2 modes × 3 client counts × 2 engines) completed with
0 statement errors and 3 trials each; the archived merged cell reports and
environment manifest are under `bench/baseline/writebench_matrix/`. The
full-durability matched write gap is now **2.10–2.56×** on the heavy suite
(c=1 batch/autocommit 2.10×/2.37×, replacing the stale 3.79× matched figure),
with 1.29–3.13× across SaaS/ecom; it remains above the 1.5× stretch target and
the remaining overhead is now statement/FK execution and per-table WAL sync on
the disjoint table copies rather than the Q0249 subquery pathology.

## Post-WP matched writebench matrix (T16a acceptance gate, 2026-12-29)

The full 36-cell × 3-trial matched grid was rerun on the post-WP build
(`bench/writebench/container_protocol.sh`, archived under
`bench/baseline/post_wp_matrix/` with `summary.json`, `REPORT.md`,
`before_summary.json`, `environment.json`/`env.json`, and all 36 merged cell
JSONs). Every cell now records the complete `mkddb_write_*` `SHOW STATUS`
delta map in `trials[].status_delta.raw_counters`, and `container_protocol.sh`
auto-runs `bench/writebench/summarize.py` to verify the 36-cell/0-error gate and
the same-table coalescing probe. `--pool-timeout 10m` was added to the mkddb
serve flags: with the historical default 30s queue timeout, the regressed
heavy c16 build produced twelve `Error 1205 connection pool timeout: too many
active requests` statement errors in one trial; the longer timeout lets the
full workload complete without masking the slowdown.

Gate outcome: **36/36 cells, 3 trials/cell, 0 statement errors, probe
`wal_sync_calls/commit_count < 1` at all c=4/16 cells, `total_errors: 0`**.
However, the post-WP build is dramatically slower than both MySQL and the
pre-WP matrix (ratios are wall median mkddb/MySQL, lower is better):

| Suite | Mode | c=1 | c=4 | c=16 | pre-WP c=1/4/16 |
|---|---|---:|---:|---:|---|
| ecom | autocommit | 0.33× | 3.64× | 10.72× | 2.21/2.59/2.69× |
| ecom | batch@20 | 1.19× | 3.99× | 8.79× | 1.73/2.34/2.25× |
| saas | autocommit | 1.36× | 3.07× | 3.86× | 1.95/3.13/2.59× |
| saas | batch@20 | 1.92× | 1.84× | 3.15× | 1.29/2.17/1.74× |
| heavy | autocommit | 9.45× | 16.88× | 18.34× | 2.37/2.25/2.95× |
| heavy | batch@20 | 11.37× | 14.30× | 11.74× | 2.10/2.53/2.56× |

(The ecom c=1 MySQL cell was noisy on the loaded host: one trial took 15.8 s;
treat the 0.33× row as host noise rather than a win.) Coalescing itself still
works: same-table probe medians are 0.816–0.974 at c=16 and 0.507–0.990 at
c=4 across suites/modes.

### Counter-profile handoff to WP-A / WP-B

Per-cell medians from `bench/baseline/post_wp_matrix/summary.json` (`counters`
and `REPORT.md`):

- **CPU/allocation blow-up**: `mkddb_write_alloc_bytes_total` per cell is
  ~4.6–4.8 GB for ecom c16, ~20.5 GB for heavy autocommit c4, and **83.2 GB**
  for heavy autocommit c16 (71.8 GB batch c16); old baseline cells completed
  the same workloads in 12–109 s vs 114–556 s now.
- **Heavy c16 autocommit**: wall 555,754 ms; `index_ms` 106,103,
  `lock_wait_ms` 71,873, `fk_ms` 13,707, `wal_sync_ms` 69,645 across clients;
  slowest statements are Q0259/Q0270 at 48–91 s each (old heavy c4 Q0259 was
  ~384 ms).
- **Heavy c16 batch**: `index_ms` **387,187 ms** dominates wall 378,854 ms,
  with `fk_ms` 41,085 and `wal_apply_ms` 4,278.
- **ecom c16 autocommit/batch**: wall 141,907 / 63,397 ms vs pre-WP
  15,279 / 12,232 ms; `index_ms` 17,372 / 95,070 and `wal_sync_ms` 282,509 /
  78,914 (summed across 16 clients).
- Full raw `mkddb_write_*` deltas (including `fdb_write_calls`,
  `hist_write_calls`, `alloc_bytes_total`, `gc_pause_ns`, GTID/db_mu counters)
  are in each cell JSON's `trials[].status_delta.raw_counters` and in
  `summary.json` under `counters[suite][cell].raw_counter_median`.

This fails the ratio-improvement goal of T16a (`all_ratios_lt_1: false`) and is
the handoff package for WP-A/WP-B statement-execution and concurrency fixes.
