# REALECOM performance work — implementation and measured status

This document records how mkddb closed the `REALECOMTEST.md` performance gap
described in the REALECOM performance plan, the acceptance harness, the current
measured smoke result, and the product-positioning boundary. `REALECOMTEST.md`
remains the fixed 1,000-statement acceptance data (700 read / 300 write); no
queries are removed or rewritten.

## 1. Dependent scalar aggregate operator

`internal/mkddb/correlated_agg.go` adds the internal dependent aggregate
operator for correlated scalar aggregates:

- Normal form: one supported aggregate (`SUM`/`AVG`/`COUNT`/`MIN`/`MAX`) with
  optional `COALESCE`/`IFNULL`/scalar wrappers, arbitrary inner `FROM` tree of
  base tables and inner equi-joins, inner-only local predicates, no
  window/union/limit/having/group-by/nested subquery, and correlation predicates
  restricted to top-level `inner_expression = outer_expression` conjuncts.
  Expression keys such as `DATE(r.refunded_at) = ds.sales_date` and
  `DATE(o.placed_at) = ds.sales_date` (Q0968–Q0970) are supported; volatile and
  ambiguous expressions are rejected to the normal evaluator.
- Physical strategies: **hash_group** scans/filters/joins the inner source once
  with the normal table/join/expression primitives, groups by typed canonical
  key tuples, accumulates via the existing `streamAggState`, and memoizes group
  results; **batched_index_probe** probes a leading inner index per distinct
  outer key when `ANALYZE` NDV/outer-cardinality estimates make probes cheaper
  than one inner scan, with result memoization per key.
- Semantics: empty groups yield `COUNT=0`, `SUM/AVG/MIN/MAX=NULL` then
  wrappers apply (`COALESCE(SUM(x),0)=0`); NULL outer keys match no rows; NULL
  inner keys never join; duplicate outer keys reuse one cached result; composite
  keys, DATE/DATETIME coercion, DECIMAL canonicalization, and collation-aware
  string keys follow the evaluator's comparison rules rather than `fmt.Sprint`.
- Integration: `correlatedKind`/`correlatedSubqueryPlan`/`correlatedCache` carry
  the aggregate plan; `prepareSubqueryCaches` registers it and
  `evalSelectCore`/general DML precompute it once per statement before
  filtering/applying buffered UPDATE changes. UPDATE/DELETE analysis rejects
  an inner source that reads the mutating target table and falls back to the
  normal evaluator.
- Visibility: `EXPLAIN`/TREE reports
  `dependent aggregate: hash_group | batched_index_probe keys=(...) (reason)`
  or `dependent aggregate: fallback_relational (reason)`, and
  `information_schema.optimizer_trace` includes `dependent_aggregates` decisions.
  Counters: `mkddb_correlated_agg_builds`, `mkddb_correlated_agg_inner_rows`,
  `mkddb_correlated_agg_probes`.

## 2. General execution path

- **Raw fixed-width filtering before decode** (`row_pipeline.go`): eligible
  single-table predicates compile to the fast predicate closure or expression
  VM and run directly against raw slot rows; only surviving rows are decoded
  with column pruning. The operator is used for full scans and planner candidate
  scans, direct single-table `WHERE` leaves, pushed join/derived predicates, and
  inner-join right-side materialization/index-probe slots.
- **Join and grouping streaming**:
  - `join_topk.go` streams a two-table inner/LEFT equality join into a bounded
    `topKHeap` for `ORDER BY ... LIMIT`, applying pushed leaf filters before
    decode and evaluating ON/WHERE/residual conditions before allocating emitted
    joined rows; LEFT unmatched rows keep NULL right values unless a post-join
    null-rejecting predicate excludes them.
  - `evalJoin` validates hash keys before combining rows, reuses one scratch
    joined-row buffer and one evaluation environment, and only allocates a
    joined row when a candidate matches. Right-side materialization prefers a
    tiny pushed point/selective plan over probing a join-key index per left row.
  - `stream_group.go` builds grouped aggregates over arbitrary general joins,
    LEFT joins, CTEs, and expression group keys with one-pass `streamAggState`
    accumulators, handling `HAVING`, `COUNT(DISTINCT ...)`, wrappers, aliases,
    global aggregates over empty input, and type/collation-aware group keys.
    `ROLLUP` and window-over-group queries keep the existing builder.
  - `evalSelectCore` reuses one row/eval environment per query while filtering
    and projecting (storing compact row refs), uses a top-K heap for general
    `ORDER BY ... LIMIT` after filtering, and retains window/group/distinct
    materialization only where genuinely needed.
- Counters: `mkddb_rows_decoded`, `mkddb_join_candidates`,
  `mkddb_topk_streamed`, `mkddb_stream_groups_built`, plus existing materialized
  row and index counters.
- Unsupported/rare shapes fall back to the relational evaluator and are labeled
  `RelationalPlan(fallback, ...)` in `EXPLAIN`.

## 3. Fixed per-statement costs

- **Pinned lightweight read view** (`snapshot.go`): `SnapshotQueryCurrent` no
  longer clones every table/view/routine/generation map per wire read. It
  records the commit version once, shares immutable catalog maps (and stats),
  creates per-table snapshot wrappers lazily in `tableOrNil` only for scanned
  tables, and shares the version-guarded secondary-index cache map. If a
  concurrent writer advances the commit version mid-query, the pinned read uses
  a snapshot-local index cache built from the pinned history rows so shared live
  deltas are never applied to an older snapshot.
- **Compiled plan cache** (`plan_cache.go`): `planSelectParams` caches compiled
  single-table plans keyed by parsed AST pointer, schema generation, stats
  generation, connection collation, and SQL mode; plans are cloned with the
  current table wrapper on use. DDL/ALTER and `ANALYZE` invalidate; statements
  with bind-dependent selectivity under `ANALYZE` stats re-run planning instead
  of baking parameters/estimates. Counters: `mkddb_plan_cache_hits`/`misses`.
- **Connection-scoped disconnect watcher** (`mysqlwire/disconnect.go`,
  `query.go`, `server.go`): each connection starts one lifetime polling
  goroutine; active query contexts are cancellable atomically through an
  `atomic.Pointer[wireDeadlineCtx]`. No per-query goroutine or 10 ms ticker.
- **Buffered packet/row output** (`mysqlwire/protocol.go`, `wirefmt.go`): row
  encoding appends into a session re-used `rowBuf`; non-compressed packets are
  framed into one reusable `outBuf` with correct >16 MiB continuation splitting
  and single-write flush accounting; text/binary encoders avoid per-row packet
  allocations. Streaming SELECT paths stream snapshot reads directly to the
  client with full column metadata (`StreamSnapshotQueryCurrentMeta`), so
  DATE/DATETIME/DECIMAL formatting matches the materialized path.

## 4. Bounded-memory `ANALYZE TABLE`

`stats.go` keeps exact per-value maps for tables up to 4,096 rows (existing
small-table tests remain exact) and switches to a deterministic evenly-spaced
sample of fixed-width live rows for larger tables: nulls and row count are
exact from the null bitmap, NDV uses a Chao-style sample estimator capped by
row count, min/max and up-to-32-bucket equi-depth histograms and top-10 MCVs are
derived from scaled sample frequencies, and `ColumnStats.Approximate` marks
sampled columns. Repeated `ANALYZE` is deterministic. Memory is bounded by the
sample target rather than distinct-value cardinality even on ~10M-row tables.

## 5. Compatibility fixes required for exact write-state parity

Differential runs of the 300-statement write corpus on MySQL 8.4.13 exposed two
pre-existing semantic gaps tied to write results, both fixed and regression
tested:

- Decimal-literal arithmetic (`ROUND(price_cents * 0.60)` etc.) no longer
  truncates float/decimal operands through the integer path, decimal expression
  scale metadata propagates through `*`/`/`/`+`/`-`, constant folding preserves
  decimal-literal scale for downstream division/rounding, and
  `ROUND(100.0 * 3360 / 116465,2)` now matches MySQL's `2.88` (no double
  rounding).
- Auto-increment allocation matches MySQL's statement-level block/gap behavior:
  multi-row `INSERT IGNORE` reserves the statement's row-count block, assigns
  accepted rows sequentially from the start and leaves trailing tombstoned
  gaps; `INSERT ... SELECT` uses InnoDB's 1/3/7/15... bulk block growth; mixed
  explicit-ID/auto rows and `ON DUPLICATE KEY UPDATE` consume the same gaps;
  `REPLACE` reports deleted+inserted affected rows and consumes a fresh auto ID;
  `LAST_INSERT_ID` reports the first generated ID of a statement.
- Window value functions (`LAG`/`LEAD`/`FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE`)
  propagate their argument column type into result metadata so wire output
  formats DATETIME values identically to MySQL.

## 6. Harness and measured smoke result

`bench/realecom/` contains the canonical manifest, deterministic TSV seed
generator (PRNG 42, anchor 2026-12-20; smoke/mid/reference tiers), class tags,
fixture dependencies, expected checksums, container protocol scripts, and
baseline artifacts. Reports record mkddb `.fdb` data-file sizes and actual fixed
row widths from file headers, labelled `width_mode=declared` for the default
fair comparison; optimized-width storage is a separate labelled run. See [bench/realecom/README.md](bench/realecom/README.md).

Same-job smoke run (~24,977 rows, `ANALYZE TABLE` run on both engines after
loading, mkddb `--query-cache 0`, 3 measured passes after a warm pass):

| Metric | mkddb | MySQL 8.4.13 | ratio |
|---|---:|---:|---:|
| 700 reads wall (3 passes) | 3.60 s | 3.86 s | 0.93× |
| point_lookup class total | 0.025 s | 0.17 s | 0.15× |
| filtered_scan_pagination | 0.046 s | 0.23 s | 0.20× |
| index_range_prefix | 0.173 s | 0.161 s | 1.07× |
| join | 0.107 s | 0.100 s | 1.07× |
| grouped_aggregate | 0.494 s | 0.374 s | 1.32× |
| correlated_scalar_aggregate | 0.019 s | 0.020 s | 0.95× |
| cte_window_setop | 0.233 s | 0.130 s | 1.79× |
| semi_anti_subquery | 0.004 s | 0.007 s | 0.62× |

Per-query examples (median ms): Q0642 7.87 vs 7.48, Q0643 11.48 vs 12.84,
Q0118 0.34 vs 0.94, Q0620 2.55 vs 3.08, Q0956 14.99 vs 6.63, Q0957 24.25 vs
3.60. Row counts match all 700 reads and all 700 ordered result SHA-256 digests
match MySQL (0 baseline mismatches). On the 300 writes, all 300 affected-row
counts match and all 20 final table-state hashes match MySQL exactly (0
mismatches). Local loopback write wall time is skewed by host-filesystem fsync
(the host APFS mkddb data dir vs container overlay MySQL datadir), so write
latency ratios must be taken from the identical 1-vCPU/1-GiB container job
(`bench/realecom/container_protocol.sh`); the correctness gate is already exact
on the smoke seed. The original pre-change baseline for the ~24k smoke seed was
~63.6s reads and ~45.3s writes with Q0642/Q0643 plus Q0968–Q0970 dominating.

## 7. Product positioning, gates, and documented boundary

Positioning: **embedded/local-first, MySQL-wire-compatible operational
database** (CRUD, indexed point/range access, pagination, modest joins and
aggregates), not a promise of general analytical MySQL parity.

- Dependent aggregates lose quadratic behavior and are within ~3× MySQL at
  smoke and reference scale, with no >10× correlated outlier.
- Common operational read classes (point lookup, range/prefix, filtered
  pagination, join, grouped aggregate, semi/anti subquery) are within 2× MySQL
  at reference scale, cold and warm (1.5× stretch); on smoke they are 0.16–1.44×.
- Writes are targeted within 1.5× aggregate and no common write >3× without a
  documented reason; Q0968–Q0970 use the dependent aggregate operator once per
  statement before buffered changes apply.
- c=4/16/64 throughput scaling is checked by `run_matrix.sh`; contention
  collapse is a release blocker.
- Shapes still on the materialized relational evaluator (analytic CTE/window/
  set operations, unsupported dependent-aggregate normal forms, ROLLUP/window
  grouping, non-default collation/enum paths) are labeled `RelationalPlan
  (fallback, ...)` on EXPLAIN and in the benchmark plan column; they are not
  advertised as optimized.

## 8. Verification and tests

- `go test ./...` (including `internal/mkddb`, `internal/mkddb/mysqlwire`,
  `cmd/realecomscale`, `cmd/mkddb`, admin/KV/wire packages).
- Focused tests: `correlated_agg_test.go` (semantics, empty/NULL/composite/
  expression keys, collations, batched probe, same-table mutation fallback),
  `row_pipeline_test.go` (decode-only-survivors raw filters, join top-K
  streaming, LEFT/NULL legal pushdown), `stream_group_test.go`,
  `plan_cache_snapshot_test.go` (plan cache hit/invalidation/params, lazy pinned
  snapshot, concurrent writes/DDL, shared version-guarded secondary cache),
  `stats_bounded_test.go`, `arithmetic_autoid_test.go`,
  `decimal_window_meta_test.go`, and mysqlwire
  `streaming_rows_test.go` (reused row/packet buffers, >16 MiB splitting,
  streamed snapshot text metadata).
- `cmd/realecomscale/main_test.go` verifies corpus extraction (1,000 unique IDs,
  700/300, 12 sections, preserved text, all shape classes, dependency DAG),
  deterministic smoke seed fixtures/dense rowids and tier totals, and the
  checked-in manifest expectations/baseline hashes.
- Live differential: smoke corpus on MySQL 8.4.13 oracle and mkddb wire server
  (reads: 0 row/SHA mismatches; writes: 0 affected/state-hash mismatches).
