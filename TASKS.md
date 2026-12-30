# mkddb — Remaining Performance TASK List (file-grouped)

**Purpose:** one actionable list for the **remaining** work after the WP-1…WP-4 write-path implementation. Tasks are grouped by **exclusive file ownership**: no two work packages edit the same file, so agents can run in parallel without conflicts.

**Repo root:** `/Users/ryanwong/projects/world_model/methodology/playground`
**Current baseline:** `bench/baseline/20261229_002419/` (post-WP-1…4 pinned three-suite run, `matched: true`, 0 errors, 0 parity mismatches).
**Status legend:** ✅ fixed · ⚠️ partial · ⬜ open · ⛔ do not redo

## Ground rules (violating any fails review)

1. `.fdb` stays exactly `4096 + slot_count × row_width`, `SlotOffset(slot) = 4096 + slot × row_width`, `row_width = 1 + null_bitmap + Σ widths`; no overflow pages, page-ID indirection, or LSM on the read path.
2. Reads stay direct `mmap` slot addressing with column pruning and raw-slot predicate kernels; every new structure is a rebuildable sidecar (`.wal`, `.hist`, `.used`, `.btree`, dirty-range log).
3. WAL durability is the commit point; `Open()` history default stays `on` (`--history auto` opt-in unless explicitly certified); `TEXT`/`BLOB` 65,535-byte inline default and `SchemaHash` are unchanged.
4. **File ownership is exclusive.** If a task needs a file owned by another WP, coordinate through that WP's interface — do not edit it directly.
5. Do not redo completed WP-1…WP-4 work (summary below).

## Standard commands (from repo root)

```bash
go build ./...
go test ./internal/mkddb/... -count=1
go test -race ./internal/mkddb/... -count=1
bash scripts/pin_baseline.sh          # env: SAAS_SEED_DIR, HEAVY_SEED_DIR, CMP_BIN, MYSQL_ADDR, MYSQL_PW
bash bench/writebench/container_protocol.sh
mkddb --db DIR doctor
```

---

# 0. Status snapshot — what is already done (⛔ do not redo)

| Previous WP | Tasks | State |
|---|---|---|
| WP-1 | T00 counters, T01 in-memory staged commit (no WAL readback), T02 writable `MAP_SHARED` mmap + dirty-range `msync` + batched `.hist` v2 + crash recovery, T04 `walTxCommit` single barrier, T07 `WithRawRow`/`ReadRowInto` helpers, T08 `HistoryMode`, T10a first-committer-wins, T12a `VacuumTombstones` engine method, T13a `madvise`, T15a buffer pools | ✅ done (T07w SQL read-path wiring completed in WP-A) |
| WP-2 | T03 catalog epoch (`catMu`), T05 per-table `applyMu`, T06 short `walMu`/`commitSeq`/`publishSeq`, T09 FIFO locks + range gap keys, T10b isolation read views | ✅ done (T06 step 6 `stmtMu` removal completed by WP-B) |
| WP-3 | T11 512-entry background index compaction, T13b batched composite `IN` probes, T14 B+tree repack/tombstone cleanup | ✅ done (prefix compression still open → WP-D) |
| WP-4 | T08-cli `--history on\|auto\|off` + doctor v1/v2, T12-cli serve checkpoint defaults `60s`/`64 MiB`, T15-cli `--gc-percent`/`--mem-limit` | ✅ done (space lifecycle/CLI surfaces → WP-C) |
| Earlier plan steps 1/5/6 | `scripts/pin_baseline.sh`, `cmd/writebench` shared topology, `cte_fast.go` Q0959/Q0314 paths, matched Q0490 A/B | ✅ done (T16 full OLTP scorecard still open → WP-E) |
| WP-A | T17a, T17b, T17c, T17d, T07w | ✅ done with unit tests |
| WP-B | T06-final (`stmtMu` removal + per-slot autocommit locks) | ✅ done with unit tests |

**Current weak classes on `bench/baseline/20261229_002419` (mkddb / MySQL, lower is better):**

| Class | Queries | Ratio | Target task |
|---|---:|---:|---|
| `cte_window_setop` (ecom read) | 53 | **1.27×** | WP-A / T17a |
| `correlated_scalar_aggregate` (ecom read) | 2 | **1.15×** | WP-A / T17b |
| `correlated_subquery_dml` (ecom write) | 8 | **1.28×** | WP-A / T17c ✅ |
| `join_multitable_dml` (ecom write) | 30 | **1.91×** | WP-A / T17d ✅ |
| `predicate_multirow_update_delete` (ecom write) | 99 | **1.43×** | WP-A / T17d ✅ |
| Matched durable writes (1 vCPU/1 GiB, c=1/4/16) | 3 suites | **1.29×–3.13×** | WP-E gate (WP-B T06-final ✅) |

**WP-A T17c update:** fresh smoke ecom write run reproduces 0 errors, 0 parity mismatches and the pinned baseline state hash; `correlated_subquery_dml` total is ~22.8 ms median (24.1 ms single fresh run) vs 32.7 ms pinned baseline / 25.6 ms MySQL (≈0.89–0.94×). SaaS Q0627–Q0629 replay at 0.58 / 2.12 / 2.23 ms vs MySQL 0.81 / 2.49 / 2.09 ms.

**WP-A T17d update:** fresh smoke ecom writes reproduce 0 errors, 0 parity mismatches and the pinned state hash; clean runs show `join_multitable_dml` ~40–44 ms vs 63.1 ms MySQL (≈0.63–0.70×) and `predicate_multirow_update_delete` ~174–190 ms vs 264.1 ms MySQL (≈0.66–0.72×); 3-run medians including host stalls are 62.6 ms / 189.5 ms. `correlated_subquery_dml` medians ~19.0 ms (0.74×). Read check: 0 mismatches, `point_lookup` 0.19× and `filtered_scan_pagination` 0.27× vs baseline. Social write outliers replay at Q0259 38.0 ms (pinned 386.9), Q0596 7.9 ms (133.6), Q0568/Q0569 1.7/1.3 ms (97.1/88.4 vs MySQL 2.5/2.3).

**WP-A T07w update:** zero-copy wiring added for point/range/rowid-list/secondary/composite/full-scan single-table reads plus relational raw-filter point scans; `WithRawRow` avoids fixed-row copies, typed decoders feed projection/order/VM paths, and `[]any` decode scratch slices use the per-table decode pool. Unit `AllocsPerRun` comparison of fast vs legacy executor paths: point 14.0 vs 20.0, rowid range 88.0 vs 163.0, filtered scan+top-K 533.0 vs 1481.0; public `Query` checks measured point 42 vs 51 and filtered LIMIT 125 vs 1590. Fresh smoke ecom read run: 0 errors, 0 baseline mismatches; same-host A/B vs the prior T17d build: total 505.2 ms vs 522.3 ms (-3.3%), point_lookup 17.95 vs 19.98 ms, filtered_scan_pagination 45.15 vs 46.64 ms, all measured read classes improved or flat (host pinned-run clock is slower today; pinned reference was 464.8 ms / 0.58×). Full `go test ./internal/mkddb/... -count=1` and full `go test -race ./internal/mkddb/... -count=1` passed; the latter also uncovered and fixed a pre-existing parallel top-K race on the shared scalar-subquery type cache.

---

# 1. Work-package ownership map (no shared files)

| WP | Focus | Exclusive files (repo-relative) | Tasks | Priority | Parallel with |
|---|---|---|---|---|---|
| **WP-A** | Query execution, weak E-com classes, read-path zero-copy wiring | `internal/mkddb/{fastwindow.go, cte_fast.go, relational.go, planner.go, fastpred.go, exprvm.go, colprune.go, correlated_agg.go, subquery_cache.go, dml_update_delete.go, fkactions.go, row.go}` + tests `{fastpaths_test.go, cte_fast_test.go, correlated_agg_test.go, subquery_cache_test.go, dml_pushdown_test.go, fk_actions_test.go, zerocopy_read_test.go}` | T17a → T17b → T17c → T17d → T07w ✅ | **P0** | WP-B, WP-C, WP-D, WP-E |
| **WP-B** | Autocommit same-table concurrency (`stmtMu` removal) | `internal/mkddb/{executor.go, lockmgr.go, table.go, db.go, transaction.go}` + tests `{catalog_epoch_test.go, concurrent_wal_apply_test.go, fifo_locks_test.go, isolation_test.go}` | T06-final ✅ (optional T09b open) | **P0** | WP-A, WP-C, WP-D, WP-E |
| **WP-C** | Space lifecycle, CLI/SQL surfaces, defaults | `cmd/mkddb/{main.go, cli_extra.go, vacuum.go (new)}`, `internal/mkddb/{maintenance.go, servervars.go}`, `install.md`, `HOW_IT_WORKS.md` + tests `{cmd/mkddb/wp4_cli_test.go (extend), internal/mkddb/tombstone_vacuum_test.go}` | T12b, T08b, T14b, T15b | **P1** | WP-A, WP-B, WP-D, WP-E |
| **WP-D** | Index sidecar space (conditional) | `internal/mkddb/{btree.go, secondary_delta.go, secondary_index.go, index.go, composite_index.go}` + tests `{incremental_index_test.go, composite_ordered_test.go, index_opt_test.go, secondary_index_test.go}` | T14c | **P2** | WP-A, WP-B, WP-C, WP-E |
| **WP-E** | Matched matrix + real OLTP scorecard | `bench/**`, `scripts/pin_baseline.sh`, `cmd/writebench/**` | T16a → T16b | **P0 gate / P2 expansion** | WP-A, WP-B, WP-C, WP-D |

**Merge order:** WP-A + WP-B can land in either order (disjoint files), then run full `-race` + `pin_baseline.sh`, then WP-E's T16a as the acceptance gate. WP-C and WP-D are independent and can be merged anytime.

---

# 2. WP-A — Query execution + zero-copy read wiring (P0)

**Owner files:** see ownership map. **Do not edit `executor.go`, `table.go`, `db.go`, `lockmgr.go`, `transaction.go`** (WP-B owns them).

## T17a — `cte_window_setop` (1.27×, 53 ecom read queries) ✅ fixed

**Call sites:** [fastwindow.go:151](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/fastwindow.go:151) (`tryFastWindowSelect` rejects `sel.With != nil` at line 155, `len(sel.OrderBy) > 0`, and non-`ROW_NUMBER`/`RANK`/`DENSE_RANK` at line 223); [relational.go:589](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/relational.go:589); existing partial CTE fast paths in [cte_fast.go:1171](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/cte_fast.go:1171) (`tryFastCTEWindowSelect`), [cte_fast.go:1340](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/cte_fast.go:1340).

**Change:**
1. Inline non-recursive single-SELECT CTEs into the outer select before `tryFastWindowSelect` (reuse/extend `cte_fast.go` synthesis rather than adding another materialization path).
2. Extend the streaming window kernel to `LAG`, `LEAD`, `NTILE`, and outer `ORDER BY ... LIMIT` top-K over ranked candidates with pushed `rn <= N` / `rn = 1` filters.
3. Push partition/anchor filters into index access paths where a leading index exists.

**Representative outliers:** Q0051 (12.95 vs 9.14 ms), Q0052 (15.78 vs 2.57 ms), Q0410 (4.42 vs 0.93), Q0637 (4.05 vs 1.13), Q0709 (5.45 vs 1.03), Q0797 (4.61 vs 0.99), Q0864 (4.41 vs 0.94), Q0865 (3.73 vs 1.99).

**Tests:** `fastpaths_test.go`, `cte_fast_test.go` — null/empty groups, duplicate CTE rows, ties, `LAG`/`DENSE_RANK`, top-K with outer `ORDER BY`, exact row parity vs MySQL.

**Exit criteria:** `cte_window_setop` ≤ 1.0× vs MySQL; `point_lookup`, `filtered_scan_pagination`, `rollup_recompute` unchanged or better; 0 parity mismatches.

## T17b — `correlated_scalar_aggregate` (1.15×, 2 ecom read queries) ✅ fixed

**Call sites:** [correlated_agg.go:407](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/correlated_agg.go:407) (`analyzeCorrelatedAggregate` rejects `len(sub.GroupBy) > 0` and requires a single scalar aggregate; ungrouped `AVG` with correlation predicate is not normalized), [correlated_agg.go:624](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/correlated_agg.go:624) (`precomputeCorrelatedAggregates`), [subquery_cache.go:407](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/subquery_cache.go:407) (`prepareSubqueryCaches`).

**Change:** extend `corrAggPlan` to ungrouped `AVG`/`SUM`/`COUNT` with an equality correlation predicate (`o2.customer_id = o.customer_id`): one hash aggregation over the inner table keyed by the correlation column, O(1) probe per outer row; keep existing `hash_group` strategy, NULL semantics, and `EXPLAIN`/`optimizer_trace` labels.

**Representative queries:** Q0642 (6.27 vs 5.61 ms, still `RelationalPlan(fallback, ...)`), Q0643 (8.83 vs 7.49 ms, fallback).

**Tests:** `correlated_agg_test.go`, `subquery_cache_test.go` — empty groups, NULL keys, duplicate outer keys, `COALESCE` wrappers, baseline checksum parity.

**Exit criteria:** Q0642/Q0643 use `dependent aggregate: hash_group` and class ratio ≤ 1.0×.

## T17c — `correlated_subquery_dml` (1.28×, 8 ecom write queries) ✅ fixed

**Call sites:** [dml_update_delete.go:112](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/dml_update_delete.go:112) (`roots` from assignments), [dml_update_delete.go:124](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/dml_update_delete.go:124) (`prepareSubqueryCaches`), [dml_update_delete.go:183](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/dml_update_delete.go:183) (`precomputeCorrelatedAggregates`); same pattern for DELETE at lines 584/609.

**Change:**
1. Hoist target-invariant scalar subqueries (evaluate once per statement in `execUpdateGeneral`/`execDeleteGeneral`).
2. CSE identical subquery AST nodes across assignments (e.g. repeated `SUM(line_total_cents) WHERE cart_id = 1`).
3. Reuse the correlated-aggregate cache from T17b.

**Also covers:** SaaS `usage_daily` rollup spikes Q0628 (165 vs 2.5 ms), Q0629 (54 vs 2.1 ms), Q0627 (43 vs 0.81 ms).

**Tests:** `dml_pushdown_test.go`, `subquery_cache_test.go` — repeated/constant subqueries, NULL/empty results, affected-row and state-hash parity.

**Implemented:** statement-level hoist/CSE for deterministic uncorrelated scalar subqueries with structural AST canonical keys (`prepareHoistedScalarCaches`), target-invariance/volatile guards, `ROUND`/deterministic scalar wrappers in correlated aggregate validation, and compiled inner-row/aggregate/canonical-key/state-template optimizations in `buildCorrAggHash` with single-table predicate pushdown. Added `TestDMLCorrelatedSubqueryHoistCSEAndEmptyResults`, `TestDMLCorrelatedAggregateRoundAndJoinDate` (`dml_pushdown_test.go`) and `TestUncorrelatedScalarSubqueryHoistAndCSE` (`subquery_cache_test.go`).

**Exit criteria:** `correlated_subquery_dml` ≤ 1.0×; SaaS Q0627–Q0629 outliers reduced. ✅ verified (fresh smoke write: 22.8–24.1 ms vs 25.6 ms MySQL, 0 mismatches, state hash matched; SaaS 0.58/2.12/2.23 ms vs MySQL 0.81/2.49/2.09 ms — pinned spikes were transient and not reproducible on fresh replay).

## T17d — `join_multitable_dml` (1.91×) + `predicate_multirow_update_delete` (1.43×) ✅ fixed

**Call sites:** [dml_update_delete.go:112](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/dml_update_delete.go:112)–359, [dml_update_delete.go:360](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/dml_update_delete.go:360) and [fkactions.go:939](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/fkactions.go:939) (`applyFKPlan`).

**Change:**
1. Push PK/`IN` filters into join build/probe; dedup target slots before expression evaluation.
2. Avoid full `DecodeRow` on target slots where possible; operate on raw fixed-width slots for simple assignments.
3. Batch per-table changes for staged WAL apply; avoid per-row FK plan calls where the plan can be grouped.
4. **Do not edit `executor.go`** — WP-B owns catalog/table locking; make the interface ready for per-table locks instead.

**Representative outliers:** ecom Q0721 (94.9 vs 2.0 ms), Q0224 (79.2 vs 2.6), Q0072 (75.6 vs 2.2), Q0734 (41.9 vs 3.3); social Q0259 (386.9 vs 23.5), Q0596 (133.6 vs 3.9), Q0568/Q0569 (97/88 vs 2.5/2.3).

**Tests:** `dml_pushdown_test.go`, `fk_actions_test.go` — multi-table UPDATE/DELETE, FK cascades, duplicate target rows, `ORDER BY ... LIMIT`, state-hash parity.

**Implemented:** cost-based join reorder for multi-table DML FROM trees; pushed predicates applied in index-join probes and early empty-driver short-circuit; DML scans decode only after fast WHERE evaluation and skip redundant WHERE re-evaluation; cached per-statement schema/table lookups and reused decoded source rows for simple updates; subset row-prepare/equality checks and skip of unique-conflict probes when unique columns are unchanged; per-plan table-grouped FK ops/inbound/schema caches, unchanged-FK checks skipped unless parent touched; batched contiguous WAL frame writes per table in `applyFKPlan`; auto-ANALYZE limited to actually modified tables with faster stats keys; implicit FK indexes warmed at `ANALYZE TABLE`; DML/FK scans fall back to raw scans instead of synchronously rebuilding dropped secondary caches. Added `TestDMLMultiTableJoinPushdownAndStateParity`, `TestDMLPredicateMultirowOrderLimitParity`, `TestForeignKeyBatchCascadeStateParityAndRecovery`.

**Exit criteria:** both write classes ≤ 1.0×; social Q0259/Q0596/Q0568 outliers reduced; `point_lookup`/`filtered_scan/pagination`/`rollup_recompute` unchanged. ✅ verified (clean ecom write runs: join ~40–44 ms vs 63.1 ms MySQL, predicate ~174–190 ms vs 264.1 ms MySQL, 0 mismatches/state hash matched; read check 0 mismatches and read classes unchanged/better; social outliers reduced 5–10×).

## T07w — Wire zero-copy helpers into SQL read paths (part of #8) ✅ fixed

**Already exposed (⛔ do not redo):** `Table.WithRawRow` ([table.go:1445](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/table.go:1445)), `Table.ReadRowInto` ([table.go:1490](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/table.go:1490)), `DecodeInt64Column`/`DecodeFloat64Column`/`DecodeStringColumn`/`DecodeRowValues` ([row.go:126](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/row.go:126)).

**Change:** wire `WithRawRow` and typed column decoders into `planner.go`, `relational.go`, `fastpred.go`, `exprvm.go`, `colprune.go` point/range fast paths; pool `[]any` decode slices by column count.

**Implemented:** `planner.go` builds a pooled zero-copy select spec (pre-resolved decode kinds/order/limit); `relational.go` adds `scanPlanRowsWithRaw` with mmap `WithRawRow` reads for point/range/rowid-list/secondary/composite plans, top-K with contiguous value/key backing, typed full sort, and a relational zero-copy raw-filtered scan; the per-row subquery type cache is now concurrency-safe (`sync.Map`) so parallel top-K scans are race-free; `colprune.go` adds typed decode specs (int/float/string) using `DecodeInt64Column`/`DecodeFloat64Column`/`DecodeStringColumn`/`DecodeRowValues` plus pooled `[]any` scratch lease reusing `getDecodeSlice`/`putDecodeSlice`; `fastpred.go` uses allocation-free ASCII collated string comparison and typed decode for `MEDIUMINT`/`YEAR`; `exprvm.go` uses typed column decode and avoids per-eval map/row-reset allocations. Added/expanded `zerocopy_read_test.go`: `TestDecodeColumnSpecMatchesDecodeColumn`, `TestZeroCopyFastSelectParityAndRawWiring`, `TestZeroCopyReadAllocationReduction`, `TestFastPredicateASCIIStringZeroAlloc`, `TestRelationalZeroCopyPointFilter`.

**Exit criteria:** measurable `allocs/op` reduction on point lookups and filtered scans; ecom read ratios stay ≤ current (0.58×). ✅ verified (unit fast-vs-legacy allocs/op: point 14.0 vs 20.0, range 88.0 vs 163.0, filtered scan 533.0 vs 1481.0; public Query point 42 vs 51, filtered LIMIT 125 vs 1590; ecom read fresh run 0 errors/0 mismatches and same-host total 505.2 vs 522.3 ms T17d build, point 17.95 vs 19.98 ms, filtered 45.15 vs 46.64 ms; full `go test ./internal/mkddb/... -count=1` passed and full `go test -race ./internal/mkddb/... -count=1` passed).

---

# 3. WP-B — Autocommit concurrency: remove `stmtMu` (P0)

**Owner files:** `internal/mkddb/{executor.go, lockmgr.go, table.go, db.go, transaction.go}` + concurrency/isolation tests. **Do not edit `dml_update_delete.go` or query-engine files** (WP-A owns them).

**Lock hierarchy to preserve (documented at [executor.go:161](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/executor.go:161)):**
`catMu → db.mu (DDL/close) → applyMu (sorted table name) → row locks (lock manager) → t.mu → walMu → syncMu`; `waitForRowLock` releases all `applyMu`/`catMu` before waiting.

## T06-final — Per-slot autocommit locks, drop `stmtMu` (item #3) ✅ fixed

**Call sites:** [executor.go:224](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/executor.go:224) (`t.stmtMu.Lock()` for single-table autocommit DML), [executor.go:274](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/executor.go:274) (`splitT.stmtMu.Unlock()`), [executor.go:1027](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/executor.go:1027) (`execInsertLegacy`), [executor.go:2083](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/executor.go:2083) (`execUpdateLegacy`), [executor.go:2267](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/executor.go:2267) (`execDeleteLegacy`); lock manager [lockmgr.go:677](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/lockmgr.go:677) (`waitForRowLock`), [lockmgr.go:455](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/lockmgr.go:455) (`wait`).

**Change:**
1. For autocommit single-table DML, derive target slot/key set before reading old images; acquire per-slot row locks in **sorted slot order** via `lockManager.tryAcquire` + `waitForRowLock` conflict retry.
2. Remove `stmtMu` from `Table` and `execStmt` once all three legacy DML paths and general DML paths hold per-slot locks; verify no lost updates on `UPDATE t SET v = v + 1` from concurrent sessions.
3. Ensure `applyMu` is still held across row apply + index maintenance so `commitSeq` order equals apply order and publish is atomic.
4. **Optional (T09b, P3):** replace statement-retry with block-in-place waiter once transaction state is re-entrant; keep FIFO fairness and exact deadlock detection.

**Implemented:** `lockmgr.go` now sorts/deduplicates per-slot lock keys (`sortLockKeys`: table/index/slot order) and acquires real row locks for autocommit statements too via `tryAcquire`/`tryAcquireMode` (plus FIFO `waitForRowLock` retry); successful autocommit acquisitions are tracked by `DB.autocommitLocks` and released by `releaseAutocommitRowLocks` at statement end (including `ExecLoadDataWithBytes` and `QUERY ... FOR UPDATE/SHARE`), while explicit-transaction locks remain held until COMMIT/ROLLBACK. `table.go` and `executor.go` remove `stmtMu` and the split-table statement-lock path; `applyMu` stays held across row apply and index maintenance for atomic commitSeq/publish order. Legacy INSERT derives target slots before the live-row check; legacy UPDATE/DELETE now run two passes: derive the target slot set from plan+WHERE, acquire sorted per-slot locks, then read old row images/decode/apply only while those locks are held (re-evaluating WHERE on the locked image). General DML/FK paths inherit per-slot autocommit lock acquisition through `acquireRowLocksMulti` in `applyFKPlan`/`execInsertGeneral`. `WaitSyncedBytes` now adds a bounded grace window when other DML writers are in flight (`dbCore.activeWriters`) so concurrent autocommit commits reliably join one group-commit fsync barrier (no wait for c=1).

**Tests added/extended:** `TestConcurrentAutocommitIncrementNoLostUpdates` (8 goroutines × 50 `UPDATE t SET v = v + 1`; SUM matches, no leaked locks), `TestAutocommitRowLockConflictAndRelease` (explicit-tx row lock blocks overlapping autocommit update, disjoint update proceeds, retry succeeds after commit, locks released), `TestAutocommitLocksBeforeOldImageReads` (`ReadInstrumentation` hook proves legacy UPDATE/DELETE old-image reads occur with the target slot lock held and none leak), `TestRowLockKeysAcquireInSortedOrder` (`sortLockKeys` + atomic all-or-none multi-key conflict). Updated `runtime_features_test.go` to hold `applyMu` for the per-table independent-write test. Existing `TestConcurrentAutocommitDisjointSlots` (8×200 updates, `wal_sync_calls/commit_count < 1`), `catalog_epoch_test.go`, `fifo_locks_test.go`, `isolation_test.go`, and the 100× repeated `-race` targeted concurrency run pass.

**Exit criteria:** `-race` clean; no lost updates/deadlocks; `pin_baseline.sh` 0 errors/0 mismatches; matched writebench ratios improve vs pre-WP `bench/baseline/writebench_matrix/summary.json`. ✅ verified via full `go test ./internal/mkddb/... -count=1` and full `go test -race ./internal/mkddb/... -count=1` (both pass), 100× repeated `-race` targeted concurrency tests (pass, 314s), fresh smoke ecom read (0 errors/0 mismatches, total 455.5 ms = 0.567× MySQL) and write (0 errors/0 mismatches, 20/20 table state hashes match pinned baseline, total 699.2 ms vs pinned mkddb 938.1 ms). Same-host A/B write smoke vs prior T17d build: total 546.9 vs 598.1 ms (-8.6%), `single_row_insert` 106.0 vs 156.6 ms, `predicate_multirow_update_delete` 227.2 vs 235.4 ms, `correlated_subquery_dml` 18.0 vs 18.2 ms. Full `pin_baseline.sh`/container writebench matrix was not run in this environment (MySQL/seed env absent).

---

# 4. WP-C — Space lifecycle, CLI/SQL surfaces, defaults (P1)

**Owner files:** `cmd/mkddb/{main.go, cli_extra.go, vacuum.go (new)}`, `internal/mkddb/{maintenance.go, servervars.go}` + CLI/vacuum tests. No engine hot-path files.

## T12b — Expose `VacuumTombstones` (part of #14)

**Existing engine method (⛔ do not redo):** `DB.VacuumTombstones(table string) (int64, error)` at [maintenance.go:123](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/maintenance.go:123) — rewrites `StatusDeleted` slots to `StatusEmpty` without renumbering rowid PKs, rebuilds `.used`/indexes, respects active snapshots. Currently no CLI or SQL entry point.

**Change:** add `mkddb --db DIR vacuum [--table T] [--json]` in `cmd/mkddb/vacuum.go` plus optional SQL `VACUUM TOMBSTONES [TABLE t]` if dispatch is local to `main.go`/`cli_extra.go`; report reclaimed slots and `.fdb` size unchanged.

**Tests:** `tombstone_vacuum_test.go`, new `cmd/mkddb/vacuum_test.go` — rowid PKs unchanged, active-snapshot pre-images preserved, `.fdb` byte size unchanged, `doctor` clean.

## T08b — History default review (part of #12)

**Current state:** `--history on|auto|off` exists ([main.go:243](/Users/ryanwong/projects/world_model/methodology/playground/cmd/mkddb/main.go:243)), `Open()` default `on` ([db.go:385](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/db.go:385)), `serve` keeps `on`.

**Change:** certify `--history auto` with `SnapshotView`/`SnapshotAtVersion` across restart on `.hist` v2 delta records; if exact, make `serve` default `auto` while keeping `Open()` default `on` for API compatibility. Document the behavior in `install.md` and `HOW_IT_WORKS.md`.

**Exit criteria:** `lazy_history_test.go` + restart-snapshot certification 0 mismatches; `.hist` size materially smaller on wide-row update churn; `doctor` clean on v1/v2.

## T14b — Auto-optimize after bulk import (part of #14)

**Change:** after `LOAD DATA`/CSV import or `mkload`, optionally invoke `OptimizeTableWidths` dry-run and, when it reports a meaningful width reduction, offer/apply `--auto-optimize` (opt-in default, off for normal DML); keep the 65,535 inline `TEXT`/`BLOB` default intact.

## T15b — Decide GC / `backfill_row` serve defaults (parts of #14/#16)

**Current state:** `--gc-percent`/`--mem-limit` are opt-in (`main.go:260`); `backfill_row` is **OFF** by default ([servervars.go:80](/Users/ryanwong/projects/world_model/methodology/playground/internal/mkddb/servervars.go:80)) despite `backfillRowVal := true` at [main.go:108](/Users/ryanwong/projects/world_model/methodology/playground/cmd/mkddb/main.go:108) only applying when the flag is parsed.

**Change:** benchmark and decide whether `serve` should default `backfill_row=ON` and `GOGC`/`GOMEMLIMIT` knobs for 1 CPU / 1 GiB; record the decision and exposed `mkddb_write_*` counters in docs.

**Exit criteria:** `go test ./cmd/mkddb -count=1`, `-race`, `mkddb --help`, `doctor` on v1/v2 `.hist`; DB size after delete/reinsert churn measured.

---

# 5. WP-D — Index sidecar prefix compression (P2, conditional)

**Owner files:** `internal/mkddb/{btree.go, secondary_delta.go, secondary_index.go, index.go, composite_index.go}` + index tests. Only do this if WP-E's post-WP space measurements show index sidecars are still a material problem.

## T14c — Prefix/suffix compression behind `.btree` v2 (part of #15)

**Current state:** 512-entry background compaction, tombstone cleanup, and sparse-tree repack are done; no prefix compression.

**Change:** add prefix compression behind a new `.btree` format version with a prefix-aware comparator so `bytes.Compare` range scans stay exact; keep v1 reader compatibility; verify hash-index load-factor cleanup (~70% trigger).

**Exit criteria:** `incremental_index_test.go`, `composite_ordered_test.go`, `index_opt_test.go`, `secondary_index_test.go` pass, index files shrink on realistic key prefixes, `.fdb` unchanged byte for byte.

---

# 6. WP-E — Matched matrix gate + OLTP scorecard (P0 gate / P2)

**Owner files:** `bench/**`, `scripts/pin_baseline.sh`, `cmd/writebench/**`. No engine Go files.

## T16a — Post-WP matched writebench matrix (P0 gate, do first)

**Why:** the only existing matched 1-vCPU/1-GiB matrix ([writebench_matrix/summary.json](/Users/ryanwong/projects/world_model/methodology/playground/bench/baseline/writebench_matrix/summary.json), 1.29×–3.13× slower than MySQL) predates WP-1…WP-4. On the host smoke run ([20261229_002419/summary.json](/Users/ryanwong/projects/world_model/methodology/playground/bench/baseline/20261229_002419/summary.json)), mkddb absolute write time rose vs pre-WP `pin_final` (SaaS 430.6→636.7 ms, social 2127.1→2574.7 ms) — the new build has **no proven write win yet**.

**Change:** rerun `bench/writebench/container_protocol.sh` on the current build and archive under `bench/baseline/post_wp_matrix/`; record `mkddb_write_*` counters (`SHOW STATUS`) per cell; if ratios are still ≥1.0×, hand the counter profile to WP-B/WP-A.

**Exit criteria:** 36 cells (3 suites × {autocommit, batch@20} × {c=1,4,16} × 3 trials × 2 engines), 0 statement errors, `wal_sync_calls/commit_count < 1` at c=4/16; before/after JSON committed.

## T16b — Real OLTP scorecard (P2, item #17)

**Current state:** `bench/oltp/` has only `README.md`, `run_oltp.sh` (environment check), and `scorecard.py` (aggregator skeleton); no cell reports, no Postgres baseline.

**Change:** fill out `bench/oltp/`:
- Engines: MySQL 8.4 (`innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`), PostgreSQL 16+ (`fsync=on`, `synchronous_commit=on`), mkddb (1 CPU / 1 GiB, `--wal-sync full`).
- Workloads: YCSB A–F, sysbench `oltp_point_select`/`oltp_read_write`/`oltp_update_index`/`oltp_insert`, TPC-C via HammerDB where available.
- Dimensions: 1/4/8/16 cores, 1–256 connections, hot-row contention, p50/p99/p999, sustained throughput with checkpoints, DB size after delete/reinsert churn, peak RSS, allocs/op, GC pause, crash-recovery seconds.
- Keep `scripts/pin_baseline.sh` as the mandatory parity gate for every PR.

**Exit criteria:** before/after JSON under `bench/baseline/oltp/`; scorecard table readable via `bench/oltp/scorecard.py`; matrix ratios < 1.0× vs MySQL at c=1/4/16.

---

# 7. Global acceptance checklist (after each WP merge, and before release)

```bash
go build ./...
go test ./... -count=1
go test -race ./internal/mkddb/... -count=1
bash scripts/pin_baseline.sh          # 3 suites, 0 errors, 0 normalized read/state mismatches
bash bench/writebench/container_protocol.sh
mkddb --db DIR doctor                 # .fdb/.wal/.hist/.btree/used clean
# kill -9 during sustained write loop -> reopen matches pre-crash state + SnapshotView
```

**Note on test state:** WP-3 reported broad suites hitting timeouts/failures outside its files on the shared checkout; WP-2's full `-race` pass predated its last locking patches. Run the full integrated `go test -race` before treating the merged tree as green.

## Priority 3 — Write-path per-operation fast paths (implemented)

**Completion plan (latest pass):**
1. Keep the 1-vCPU/1-GiB container gate as the acceptance signal (ecom 12-cell: autocommit/batch x c=1/4/16, 3 trials, 0 errors, coalescing probe < 1 at c>=4).
2. Close remaining write-path gaps with counter/profile evidence: raw general DML for defaults/unique/FK schemas, LIKE/scalar-function predicates and assignments, RESTRICT-inbound raw DELETE, datetime literal fast parse, and deterministic same-table WAL coalescing without penalizing disjoint-table cells.
3. Remove per-statement CPU overhead exposed at c=1 batch: cache statement start time, trim redundant clocks/counters, reduce raw selector allocations, make the query-timeout clock interval scale with the timeout, and avoid case-folding allocations in column resolution.
4. Fix explicit-transaction batch DML scans: allow visibility-preserving rowid point/list/selective-range plans for DML leaves even while a transaction is active, so multi-table UPDATE/DELETE no longer full-scan under `BEGIN`.
5. Re-run unit/race tests, the container ecom matrix, and the host SAS/ecom/social pinned baseline after every change; record medians and counters.

- **One WAL WriteAt per statement + combined single-row frame:** `Txn` stages logical frame descriptors and encodes LSNs/CRCs into one contiguous buffer flushed at Commit. Simple autocommit single-row statements collapse begin + optional undo + row + commit into one `walSingleRow` frame (header flags carry full pre-image / empty pre-image / no pre-image), with `walUndoEmpty` markers for fresh inserts; crash recovery expands both forms to the same single-row statement group and history pre-images. `mkddb_write_wal_write_calls` exposes WAL `WriteAt` syscall counts.
- **Single pre-image capture:** undo/history capture reads the old row once (or uses a shared immutable zero row for new slots) and reuses it for the WAL undo frame and applied history entry; explicit transaction undo copies drop a redundant copy.
- **Raw fixed-width INSERT/UPDATE fast paths:** eligible single-row legacy INSERT/UPDATE statements evaluate assignments/constants against raw row bytes, encode only assigned columns, and skip full `DecodeRow`→map copy→`evalMapExpr`→`EncodeRow`; complex expressions, triggers, unique/composite constraints, partitions and FK-bearing general DML keep the general paths.
- **Per-statement batched secondary-index maintenance:** multi-row INSERT/UPDATE/DELETE, general INSERT, FK plan apply and CSV import collect `secondaryIndexChange` entries (values or raw bytes) and update every cached secondary index under one `secIdxMu`/cache-lock pass with one compaction-threshold check per cache.
- **Capacity mmap growth:** `.fdb` maps a power-of-two virtual capacity (≥ 1 MiB) and `growDataFileLocked` only `ftruncate`s + advances the logical `mmapLen` while inside capacity, avoiding per-insert `munmap`/`mmap`; file size remains exactly `4096 + slot_count × row_width`.
- **FK parent liveness fast path:** single-column rowid PK parent checks verify slot liveness via `WithRawRow` + visibility without decoding the full parent row.
- **Auto-analyze fast skip:** tables with known statistics (`db.stats`/`autoStatsKnown`) bypass per-statement pending counters and threshold window catalog locks; unknown tables still refresh synchronously at threshold.
- **General DML raw coverage:** single-table raw UPDATE/DELETE now also covers tables with defaults/unique/composite constraints and inbound RESTRICT/NO ACTION FKs (persisted child-index lookup with raw-scan fallback), raw WHERE LIKE/scalar-function predicates, and sequential scalar-function assignments. Fast datetime literal parsing avoids `time.Parse` in row comparisons.
- **Deterministic group commit:** the short commit grace window is scoped to same-table writers (`walWriters > 1`), so the coalescing probe stays < 1 at c=4/16 without delaying disjoint-table main cells; legacy single-row updates flag the same path for the probe.
- **Per-statement CPU trims:** statement start is shared with perf events, SQL digests are cached, raw selector dedupe/order keys are trimmed, hot scan/commit timing clocks are reduced while keeping counters non-zero, and the MySQL wire query-timeout clock interval scales with the configured timeout (5ms for short timeouts, up to 250ms for the default 30s instead of 200 wakeups/s).
- **Case-insensitive column lookup without folding allocations:** `findColumnInRel` compares exact names first and falls back to `strings.EqualFold` instead of calling `strings.ToLower` per column per expression.
- **Active-transaction DML rowid plans:** `evalFilteredTableSourceMode` now allows rowid point/list/selective-range plans for DML leaves while a transaction is active (visibility-preserving fixed slots), so batch multi-table UPDATE/DELETE with PK predicates avoid full table scans.

**Verification (2026-12-30):** `go test ./internal/mkddb -count=1` PASS + focused `-race` PASS. Container ecom matrix: 12/12 cells, 0 errors, coalescing probe < 1 at c=4/16, all ratios < 1.0x — autocommit c=1/4/16 = 0.85x/0.91x/0.81x, batch c=1/4/16 = 0.92x/0.76x/0.66x (see `/private/tmp/writebench-p3final4/results/REPORT.md`). Host pinned baseline `p3_final_20261230`: `matched: true`, 0 errors, 0 read/state mismatches across ecom/SaaS/social (archive `bench/baseline/p3_final_20261230/`).

Verification: `go test ./internal/mkddb -count=1` green; `-race` on new/concurrency/DML/FK tests green; new tests in `write_path_priority3_test.go` cover single-frame/one-WriteAt counts, crash recovery + held snapshot parity, raw INSERT/UPDATE parity + allocation reduction, batched index maintenance parity, auto-analyze skip/refresh, and mmap growth without remap; benchmarks in `write_path_priority3_bench_test.go`.

## Explicit non-goals (⛔)

- Columnar/vectorized storage, LSM, or page-ID indirection inside `.fdb`.
- Changing `TEXT`/`BLOB` 65,535-byte inline default or `row_width` formula.
- Changed-column delta WAL logging, or merging per-table WALs into one global WAL.
- Turning `--history off` by default in `Open()`.
- Re-implementing group commit, ordered WAL sync, WAL compression, io_uring, connection pooling, plan/result caches, deadlock detection, or `backfill_row`.
