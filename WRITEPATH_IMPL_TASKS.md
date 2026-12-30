# mkddb Fixed-Width Write-Path Optimization — Work Packages & Implementation Tasks

> **Historical/internal task list.** This is a snapshot from earlier development passes,
> kept for engineering history and not setup or onboarding documentation. Generated benchmark
> archives under `bench/baseline/` referenced below are local, gitignored, and not shipped.
> For current onboarding see [README.md](README.md) and [ONBOARDING.md](ONBOARDING.md).

**Purpose:** hand this file to implementation agents. Tasks are **grouped by the files they touch** into Work Packages (WP). One agent owns one WP, so agents can work in parallel without file conflicts.

**Repo root:** this checkout (paths below are relative to the repository root).

**Ground rules / invariants (violating any of these fails review):**
1. `.fdb` remains exactly `4096 + slot_count × row_width`, `SlotOffset(slot) = 4096 + slot×row_width`, `row_width = 1 + null_bitmap + Σ widths`. No overflow pages, no row pointers, no variable-length row encoding, no page-ID indirection, no LSM on the read path.
2. Reads remain direct `mmap` slot addressing (`t.mmap[off:off+RowWidth]`), with column pruning and raw-slot predicate kernels intact. Any new structure is a **rebuildable sidecar** (`.wal`, `.hist`, `.used`, `.idx`, `.cidx`, `.btree`, dirty-range log).
3. WAL durability is the commit point. Crash after WAL fsync recovers identical rows, explicit-tx commit decisions, and snapshot-visible history.
4. `Open()` default keeps `--history on` semantics so `SnapshotView` / `SnapshotAtVersion` work across restarts. New lax modes must be explicit flags.
5. Never change the `TEXT`/`BLOB` 65,535-byte inline default or `schema.SchemaHash` validation.
6. Do NOT re-implement already-present work: group-commit fsync barrier, ordered WAL sync, WAL compression (`--wal-compress`), io_uring fsync (`--io-uring`), per-table WALs, deadlock detection, pinned snapshot view, connection pooler, prepared/plan/result caches, `backfill_row` (already ON in `cmd/mkddb/main.go:101`), `ConfigureBackgroundCheckpoint` (`ops.go:12`).

**Standard commands (from repo root):**
```bash
go build ./...
go test ./internal/mkddb/... -count=1
go test -race ./internal/mkddb/... -count=1
bash scripts/pin_baseline.sh   # env: SAAS_SEED_DIR, HEAVY_SEED_DIR, CMP_BIN, MYSQL_ADDR, MYSQL_PW (bench/baseline/README.md)
```
Test helpers: `testDB`, `testExec`, `testQuery`, `cell`, `asI64` (`internal/mkddb/relational_test.go:8`), `mustExec`/`mustQuery` (`internal/mkddb/mkddb_test.go:26`), `WritePathCounters()` (`internal/mkddb/write_instrument.go:94`).

---

# 1. Work packages grouped by files

| WP | Agent focus | Exclusive files (repo-relative under `playground/`) | Tasks | Parallel with |
|---|---|---|---|---|
| **WP-1** | Core storage, WAL, durability, MVCC history, read buffer | `internal/mkddb/table.go`, `wal.go`, `write_instrument.go`, `db.go`, `transaction.go`, `maintenance.go`, `ops.go`, `row.go`, `visibility.go`, `slots.go`, `used_bitmap.go` | T00 → T01 → T02 → T04 → T07 → T08 → T10a → T12a → T13a → T15a | WP-3, WP-5, WP-6 |
| **WP-2** | Catalog epoch, concurrency, lock manager, isolation read views | `internal/mkddb/executor.go`, `lockmgr.go`, `snapshot.go`, `ddl_support.go`, `admin_sql.go`, `alter_impl.go`, `perf_schema.go`, `servervars.go` (+ small pre-agreed hooks in `table.go`/`db.go` supplied by WP-1) | T03 → T05 → T06 → T09 → T10b | **Starts after WP-1** (shares `table.go`/`db.go`) |
| **WP-3** | Secondary-index sidecars (B+tree, delta, hash, compactors) | `internal/mkddb/secondary_delta.go`, `secondary_index.go`, `btree.go`, `index.go`, `composite_index.go`, `indexjoin_exec.go`, `incremental_index_test.go`, `composite_ordered_test.go`, `index_opt_test.go` | T11 → T14, T13b | WP-1, WP-2, WP-4, WP-5, WP-6 |
| **WP-4** | CLI flags, server defaults, GC knobs | `cmd/mkddb/main.go`, `cmd/mkddb/cli_extra.go` | T08-cli, T12-cli, T15-cli | WP-1 (needs `OpenOptions` field names fixed first), WP-2, WP-3, WP-5, WP-6 |
| **WP-5** | E-com weak SQL classes (query engine) | `internal/mkddb/fastwindow.go`, `relational.go`, `correlated_agg.go`, `subquery_cache.go`, `dml_update_delete.go`, `fkactions.go`, `fastpaths_test.go`, `correlated_agg_test.go`, `subquery_cache_test.go`, `dml_pushdown_test.go`, `fk_actions_test.go` | T17a → T17b → T17c/d | WP-1, WP-2, WP-3, WP-4, WP-6 |
| **WP-6** | OLTP scorecard, Postgres/YCSB/sysbench/TPC-C | `bench/**`, `scripts/pin_baseline.sh` | T16 | All |

**Shared-file rule:** `table.go`, `db.go`, `transaction.go` are owned by **WP-1**. WP-2 must wait until WP-1 lands, then adds only the named hooks listed in each WP-2 task. If you want one-pass execution with zero integration cost, give **WP-1 then WP-2 to the same agent sequentially** and run WP-3 + WP-5 + WP-6 in parallel with them.

**Recommended launch order:**
1. Launch **WP-1**, **WP-3**, **WP-5**, **WP-6** simultaneously.
2. After WP-1 merges: launch **WP-2**.
3. After WP-1 fixes `OpenOptions` API: launch **WP-4**.

---

# 2. WP-1 — Core storage, WAL, durability, MVCC, read buffers

**Owner files:** `internal/mkddb/{table.go, wal.go, write_instrument.go, db.go, transaction.go, maintenance.go, ops.go, row.go, visibility.go, slots.go, used_bitmap.go}` + tests listed per task.
**Internal order:** T00 → T01 → T02 → T04 → T07 → T08 → T10a → T12a → T13a → T15a.

## T00 — Write-path counters and baseline gate

**Files:** `write_instrument.go` (`WritePathCounters` 10–28, `statusVals` 120–140), `db.go` (`dbCore` 135–151), `table.go` (call sites), new `write_path_impl_test.go`.

**Change:**
1. Add atomic counters to `dbCore` and fields to `WritePathCounters`: `walReadbackBytes`, `fdbWriteCalls`, `histWriteCalls`, `dbMuHoldNS`, plus `allocBytesTotal`/`gcPauseNS` sampled via `runtime.ReadMemStats` inside `WritePathCounters()`.
2. Expose as `mkddb_write_*` in `statusVals()`.
3. Add `TestWritePathCountersBaseline` (50 `mustExec` calls on a small table; assert `WALApplyNS > 0`, `WALSyncCalls > 0`).

**Exit criteria:** test passes; record current `bench/baseline/writebench_matrix/summary.json` and `pin_final/summary.json` as "before" numbers.

## T01 — Remove WAL readback and decode from `Txn.Commit()`

**Files:** `table.go` (`Txn` 955–974, `Put` 988, `PutWithUndo` 1011, `writeRowFrame` 1040, `Commit` 1053–1106, `applyCommittedFramesLocked` 1132–1253), `db.go` (`dbCore` row pool), new `wal_apply_inmemory_test.go`.

**Change:**
1. Add to `Txn`: `pending []pendingRow` where `type pendingRow struct { slot uint64; row []byte }`.
2. In `Put`/`PutWithUndo`, validate `len(row) == RowWidth`, copy into a `sync.Pool`-backed `RowWidth` buffer, append to `tx.pending`; keep WAL frame encoding unchanged (same `walRow`/`walRowCompressed`/`walUndo`).
3. In `Commit()` (1082–1100): delete `region := make([]byte, end-tx.start)`, `walFile.ReadAt`, and the old `applyCommittedFramesLocked(region, ...)` call; call new `applyCommittedRowsLocked(tx.pending, ...)` under `t.mu.Lock()`. Keep `tx.changedSlots`, `tx.t.walSize = end`, `tx.t.lsn = tx.lsn`, `tx.finish(true)`.
4. Refactor `applyCommittedFramesLocked` → `applyCommittedRowsLocked(rows []pendingRow, ...)`: keep `markSlotUsedLocked`, `rowHist` pre-image capture (`readRowLocked`), `appendHistoryLocked`/pendingID logic, `seenSlot` dedup, contiguous-slot batch buffer (`applyChunk = 4<<20`), `dataFile.WriteAt` flush, `maybeTrimHistoryLocked`; remove `decodeWalFrame`/`decompressRowPayload`.
5. **Remove per-commit `t.dataFile.Stat()`, `validateFileSize()`, `mapFile()`** (1233–1249). Track `maxSlot` from `rows`; only when `maxSlot+1 > t.slotCount`, call `growDataFileLocked(maxSlot+1)`: `ftruncate` to `HeaderSize + (maxSlot+1)*RowWidth` (row-aligned; zero-filled holes are `StatusEmpty=0`), update `slotCount`, call `mapFile()` only on growth. Keep `validateFileSize` at `Open`, `Checkpoint`, DDL.
6. Recycle `tx.pending` buffers in `tx.finish` (after apply or rollback). `decodeWalFrame` stays exclusively for `recoverWALWithCommits` (`wal.go:65`).

**Edge cases:** `--wal-compress` (staged row always uncompressed); rollback `Truncate(tx.start)` still valid here; empty commit (`pending` empty).

**Tests (`wal_apply_inmemory_test.go`):** `TestCommitDoesNotReadBackWAL` (`WALReadbackBytes == 0`, including compressed WAL); `TestApplyInMemoryMatchesWALRecovery` (100 rows, reopen, compare rows + file size `4096 + n*RowWidth`); `TestGrowDataFileOnlyOnNewHighSlot`.

**Exit criteria:** `wal_readback_bytes/commit = 0`; `-race` clean; zero `.fdb` format change.

## T02 — Writable fixed-width mmap + dirty-range write-behind + batched `.hist`

**Files:** `table.go` (`Table` 30–88, `mapFile` 272, `Close` 295, `Checkpoint` 430, `loadHistory` 564, `appendHistoryLocked` 600, `rewriteHistoryLocked` 660, `patchPendingHistory` 687, `readRowLocked` 771, `readRawAtLocked` 848, `applyCommittedRowsLocked`), `wal.go` (`recoverWALWithCommits` 182–334), `db.go` (`OpenWithOptions` 382–445, `Close` 950), `maintenance.go` (`ClearHistory` 59), new `writable_mmap_test.go`.

**Change:**
1. `mapFile()`: `PROT_READ` → `PROT_READ|PROT_WRITE, MAP_SHARED`. `validateHeader`/`validateFileSize` unchanged.
2. `applyCommittedRowsLocked`: replace `dataFile.WriteAt` with `copy(t.mmap[off:off+RowWidth], row)` under `t.mu.Lock`; append coalesced `dirtyRange{start,end}` (page-aligned 4 KiB bounds) to `t.dirty`, update `dirtyBytes`. `Checkpoint`'s `dataFile.WriteAt(cursorBuf[:], 88)` writes `t.mmap[88:96]` when `mmapOK` so header/slots share one coherent mapping.
3. Add `flushDirtyLocked()` performing `syscall.Msync(t.mmap, syscall.MS_SYNC)` over dirty spans (or `dataFile.Sync()` fallback), clearing `t.dirty`, incrementing `fdbWriteCalls`. Bounded per-table background flusher: flush when `dirtyBytes >= 8<<20` or `age >= 50ms`; stop in `Table.Close()`.
4. `Checkpoint()` (430): take `t.writeMu` + `t.mu.Lock`, call `flushDirtyLocked()` and `flushHistoryLocked()` **before** `dataFile.Sync()`, `saveUsedBitmap()`, and WAL `Truncate(0)`; reset sync watermarks as today (463–470).
5. `.hist` write-behind:
   - `appendHistoryLocked`: append `(version, slot, oldRow)` to `t.histBuf` (16-byte `histMagic` header when `histSize < histHeaderSize`), update `histSize`/`histMaxVersion`. `flushHistoryLocked()` writes `t.histBuf` in one `WriteAt` at the tracked offset and clears it; call from `flushDirtyLocked`, `Checkpoint`, `Close`, and 10 ms / 64 KiB timer.
   - `rewriteHistoryLocked()` (660) and `ClearHistory()` (`maintenance.go:59`): clear `histBuf` before truncating `.hist`.
   - `loadHistory()` (564): pass `persistedVersion` (`db.go:398`) into `openTableWithOptions`; skip records with `ver == 0` or `ver > persistedVersion`, truncate `.hist` to last valid offset so `doctor` alignment checks pass.
6. **Crash-recovery `.hist` completeness (required):** extend `recoverWALWithCommits` with `onApply func(slot uint64, oldRow, newRow []byte)` called around each `writeRow` to capture pre-images before replay; after recovery, `OpenWithOptions` appends missing `(version, slot, oldRow)` records to `.hist`. Alternative if callback is too invasive: flush `.hist` before every WAL truncate, and on crash rebuild `.hist` from WAL `walUndo`/after-image replay before `loadHistory`. Document chosen option in PR.

**Read contract:** `readRawAtLocked`/`readRowLocked` still read `t.mmap[off:off+RowWidth]`; document raw slices valid only while `t.mu.RLock` is held (`Scan`/`ScanRange` already comply). Add `ReadRowInto(slot, dst []byte) error` for callers needing ownership.

**Tests (`writable_mmap_test.go`):** `TestKillMidWriteRecoveryMatchesState`, `TestDirtyFlushBoundsSyscalls`, `TestSnapshotHistoryAcrossRestart`, `TestDoctorHistAlignmentAfterCrash`.

**Exit criteria:** `fdb_write_calls/commit ≈ 0`, `hist_write_calls/commit ≈ 0` during autocommit; `kill -9` during 10k-row write loop → identical rows, `SnapshotView` exact, `doctor` clean.

## T04 — Single durable barrier for explicit commits (`walTxCommit`)

**Depends:** T02 (lock-narrowing hooks from WP-2 are independent)
**Files:** `wal.go` (constants 15–28, `recoverWALWithCommits` 182–334, keep `appendCommitDecision` 145 for legacy), `table.go` (`Table.appendTxCommitFrame`, `Txn.writeFrame`, `Begin` 935), `transaction.go` (`CommitTransaction` 138–216, `syncPendingTxLocked` 125), `db.go` (`db.txPendingSync`), new `txcommit_wal_frame_test.go`.

**Change:**
1. Add `walTxCommit = byte(9)` in `wal.go`.
2. Add `Table.appendTxCommitFrame(txID string) (int64, error)`: write `walTxCommit` frame with `[]byte(txID)` under `t.walMu`/`t.writeMu`, advance `t.walSize` and `t.lsn`.
3. In `CommitTransaction()` (147–157): replace `appendCommitDecision(db.dir, db.txID)` + `f.Sync()` with a loop over `db.txPendingSync` calling `appendTxCommitFrame(db.txID)` and collecting end offsets, then one `syncPendingTxLocked()` over those offsets (`WaitSyncedBytes(end)`). Keep `txcommit.log` only in legacy compatibility mode (default off).
4. In `recoverWALWithCommits`: on `case walTxCommit:` add `string(fr.Payload)` to committed set without clearing `inStmt`/`txnRows`; union with `readCommitLog(dir)`.

**Edge cases:** multi-table tx (crash between frames → txID missing in one WAL → uncommitted groups revert there); legacy `txcommit.log`-only databases; `walCommit` frames remain durable before commit-decision frames.

**Tests (`txcommit_wal_frame_test.go`):** `TestWalTxCommitRecovery`, `TestWalTxUncommittedRevertWithNewFrame`, `TestLegacyCommitLogStillRecovered`, `TestExplicitCommitSingleBarrier`.

**Exit criteria:** `txcommit.log` not opened/fsynced on default explicit commit; all recovery tests pass.

## T07 — Zero-copy / pooled point-read path

**Depends:** T02
**Files:** `table.go` (`ReadRow` 743, `readRowLocked` 771, `readRawAtLocked` 848), `visibility.go` (`readVisibleRow` 59, `scanVisibleTable` 76), `db.go` (`dbCore` rowBufPool), `row.go` (`DecodeColumn` 63), new `zerocopy_read_test.go`.
*(Note: `planner.go`/`relational.go`/`fastpred.go`/`exprvm.go` call sites are WP-5/WP-2 territory — expose helpers here and leave wiring to those WPs or a follow-up.)*

**Change:**
1. Add `Table.WithRawRow(slot, fn func(raw []byte) error) error`: `t.mu.RLock`, `readRawAtLocked(slot, pooledBuf)`, invoke `fn(raw)` while lock held, return buffer to pool. Use in `readVisibleRow` and point-lookup fast paths.
2. Add typed zero-boxing helpers in `row.go`: `DecodeInt64Column`, `DecodeFloat64Column`, `DecodeStringColumn(s, colIdx, raw, dst []byte) ([]byte, bool, error)` reading `raw[col.Offset : col.Offset+col.Width]` directly.
3. Pool `[]any` decode slices by column count in `row.go`/`dbCore`; keep `ReadRow` returning caller-owned copies for `putRowUndoLocked` (`transaction.go:395`), triggers, binlog row events.

**Tests (`zerocopy_read_test.go`):** `TestWithRawRowZeroCopy` (`ReadInstrumentation.Hook` + `testing.AllocsPerRun`), `TestTypedDecodeMatchesDecodeColumn`.

**Exit criteria:** point-lookup `allocs/op` measurably down; fast read ratios in `pin_baseline.sh` ≤ current (0.17×/0.23×/0.07×).

## T08 — Lazy/bounded history + delta `.hist` records (sidecar only)

**Depends:** T02
**Files:** `table.go` (`loadHistory` 564, `appendHistoryLocked` 600, `maybeTrimHistoryLocked` 629, `pruneRowHistoryLocked` 534, `rewriteHistoryLocked` 660, history block in `applyCommittedRowsLocked`), `snapshot.go` (read-only use of `snapState.active`; WP-2 owns edits), `db.go` (`OpenOptions` 362, `dbCore` 169), `maintenance.go` (`configureTableHistory` 37), `cmd/mkddb/cli_extra.go` (`doctor` ~674 — coordinate with WP-4), new `lazy_history_test.go`.

**Change (two sequential PRs):**
- **T08a:** Add `HistoryMode` (`"on"` default, `"auto"`, `"off"`) to `OpenOptions`. `"auto"` records pre-images only when `snapState.active` non-empty or explicit tx active. Bound `rowHist` by `min(snapState.active)` **first** and `historyMaxBytes` second (currently reversed at `table.go:629`); prune on background history flush. Keep `Open()` default `"on"`.
- **T08b:** Bump `.hist` format version `hdr[8]` 1→2; record `version(8) | slot(8) | colMask(ceil(cols/8)) | changedBytes` (status + null bitmap always included); `loadHistory` reconstructs a full `rowWidth` pre-image into `rowVersionEntry.old`. Update `doctor` for v1/v2. Never alter `.fdb` or in-memory `rowVersionEntry.old`.

**Tests (`lazy_history_test.go`):** `TestHistoryAutoModeNoPreImageWithoutSnapshot`, `TestHistoryAutoSnapshotStillExact`, `TestDeltaHistRoundTripAcrossRestart`, `TestDoctorHistAlignmentV1V2`.

**Exit criteria:** `.hist` size drops on wide-row updates; `SnapshotView`/`SnapshotAtVersion` restart tests 0 mismatches; `doctor` clean.

## T10a — Commit-time first-committer-wins (storage half)

**Depends:** T08, T09 (WP-2)
**Files:** `transaction.go` (`CommitTransaction` 138–216, `BeginTransaction` 22), `visibility.go` (`readSnapshotVersion` 6, `visibleRawLocked` 33), `db.go` (`txHist`).
**Change:** before publishing `commitVersion` in `CommitTransaction`, for each `(table, slot)` in `db.txHist` compare latest committed version in `t.rowHist[slot]` against `db.txSnapVersion`; if newer, return 1213/40001 and roll back. Wire `transaction_isolation` read-view choice from `servervars.go` (WP-2) into `readSnapshotVersion`.
**Tests:** `isolation_test.go` (`TestFirstCommitterWinsAbortsStaleWriter`, `TestRepeatableReadStableSnapshot`).
**Exit criteria:** default semantics unchanged; new isolation tests pass.

## T12a — Engine-side tombstone vacuum + checkpoint hook

**Depends:** T02
**Files:** `maintenance.go` (`Compact` 82), `slots.go` (`TableSlotStats` 50), `used_bitmap.go`, `table.go`.
**Change:** add `DB.VacuumTombstones(table string) (int64, error)`: under `catMu.RLock` (WP-2) + `t.mu.Lock`, scan `usedWords`, rewrite `StatusDeleted` slots to `StatusEmpty` **without renumbering rowid PKs**, rebuild `<table>.used` and affected index sidecars; refuse or prune when an active snapshot needs the deleted row's pre-image.
**Tests:** `tombstone_vacuum_test.go` (`TestVacuumTombstonesKeepsRowIDs`, `TestVacuumTombstonesWithActiveSnapshot`).

## T13a — Table mmap `madvise` hints

**Depends:** T02
**Files:** `table.go` (`mapFile` 272, `ScanRange` 824), `ioprobe_linux.go` / `ioprobe_other.go`.
**Change:** `syscall.Madvise` helper with portable stub: `MADV_RANDOM` for table mmap, `MADV_SEQUENTIAL` for full scans, `MADV_WILLNEED` for probe windows.
**Exit criteria:** cold random point-read p99 improves; `.fdb` layout unchanged.

## T15a — Core buffer pools and memory counters

**Depends:** T07
**Files:** `db.go` (`dbCore` pools), `write_instrument.go`, `row.go`, `table.go`.
**Change:** pool commit/row/decode buffers via `sync.Pool`; `allocBytesTotal`/`gcPauseNS` in `WritePathCounters` (from T00). Server GC flag knobs are in WP-4 (T15-cli).
**Exit criteria:** RSS/allocs/op do not regress in 1 CPU / 1 GiB writebench matrix.

---

# 3. WP-2 — Catalog epoch, concurrency, lock manager, isolation read views

**Start after WP-1.** Owner files: `internal/mkddb/{executor.go, lockmgr.go, snapshot.go, ddl_support.go, admin_sql.go, alter_impl.go, perf_schema.go, servervars.go}`. Only small WP-1-provided hooks in `table.go`/`db.go` (`t.applyMu`, `t.walMu`, `db.catMu` field definitions supplied by WP-1 on request).
**Internal order:** T03 → T05 → T06 → T09 → T10b.

## T03 — Replace global query read lock with catalog epoch

**Files:** `executor.go` (`queryStmtCtx` 422–481, `execStmt` 160–282), `db.go` (`catMu` field — hook from WP-1), `snapshot.go` (`snapshotViewLocked` 45, `pinnedSnapshotViewLocked` 113, `SnapshotQueryCurrent` 221), `ddl_support.go`, `admin_sql.go`, `alter_impl.go`, new `catalog_epoch_test.go`.

**Change:**
1. Introduce `db.catMu sync.RWMutex` protecting only catalog/collection maps (`tables`, `indexes`, `views`, `routines`, `triggers`, `events`, `cat`, `stats`, `secIdx`, `ftIdx`, `spIdx`). Keep `db.mu` for DDL/close serialization and session state.
2. `queryStmtCtx`: replace `db.mu.RLock()` held across `queryStmtLockedCtx` (436→466) with short `catMu.RLock()` to capture `core`, generation, cache deps, `snapState`; release before executing. Execution holds `t.mu.RLock()` only on tables it reads; pinned views register in `snapState.active`. Record `dbMuHoldNS` (T00) only for short acquisitions.
3. `execStmt`: non-DDL takes `catMu.RLock()` to resolve `*Table`, then per-table `t.stmtMu`/row locks. DDL (`create/drop/alter/truncate/truncaterow/rename`) takes `db.mu.Lock()` + `catMu.Lock()` and waits for in-flight table readers (`t.closeMu` epoch drain) before unmapping.
4. `NewSession`/snapshot constructors take `catMu.RLock()` where they only copy map references. `db.Close()` remains exclusive.

**Tests (`catalog_epoch_test.go`):** `TestLongScanOverlapsWriteOnSameTable`, `TestReadDoesNotBlockUnrelatedTableWrite`.

**Exit criteria:** `-race` clean; `pin_baseline.sh` 0 mismatches; `dbMuHoldNS` during long scan bounded to microseconds.

## T05 — Move explicit-tx / multi-table apply off global `db.mu`

**Depends:** T03
**Files:** `executor.go` (`execStmt` 203–281), `transaction.go` (WP-1 hook), `table.go` (`t.applyMu` — WP-1 hook), `catalog_epoch_test.go`.

**Change:**
1. In `execStmt`, when `db.txActive` and `canSplit == false`, replace `db.mu.Lock()` (224) with `catMu.RLock()` to resolve tables + per-table `t.applyMu.Lock()` in **sorted table-name order**; row locks from `lockManager` remain conflict arbiter.
2. `CommitTransaction` version publish/history patch uses `db.core.versionMu` + per-table `t.mu` (already largely true at `transaction.go:160–179`).
3. Keep `db.mu.Lock()` for DDL, `Close`, group-replication state transitions.
4. Lock hierarchy (document in code): `catMu → applyMu(sorted) → row locks → t.mu → walMu → syncMu`. Ensure `waitForRowLock` releases all `applyMu` before waiting.

**Tests:** `catalog_epoch_test.go` → `TestExplicitTxTwoSessionsDisjointTablesOverlap`, `TestMultiTableDMLNoGlobalLock`.

## T06 — Short WAL-append latch + concurrent same-table apply with ordered publish

**Depends:** T05, T01, T02, T04
**Files:** `executor.go` (`execStmt` 203–281, `singleTableWriteName` 125), `table.go` (`Begin` 935–953, `Txn` 955–974, `writeFrame` 976, `Commit` 1053–1106, `Rollback` 1109–1120, `finish` 1122, `applyCommittedRowsLocked`), `wal.go` (`walAbort` 23, `decodeWalFrame`), new `concurrent_wal_apply_test.go`.
*(Coordinate `table.go` edits with WP-1 owner; same agent is recommended for WP-1+WP-2.)*

**Change:**
1. Add `t.walMu sync.Mutex`, `t.commitSeq atomic.Uint64`, `t.publishSeq` on `Table`. `Begin()` stops taking `t.writeMu` for the whole tx; under `walMu` set `tx.start = t.walSize`, `tx.seq = t.commitSeq.Add(1)`, `tx.lsn = t.lsn`; remove `bufio.NewWriterSize` (cannot interleave buffered writes). Keep `t.writeMu` for `Checkpoint`/`Close`/DDL.
2. `writeFrame`: encode, then under `walMu` do `tx.lsn++`, `off := t.walSize`, `walFile.WriteAt(frameBuf, off)`, `t.walSize = off+n`, `t.lsn = tx.lsn`, `tx.bytesWritten += n`. WAL byte order == LSN order == `commitSeq` order.
3. `Commit()`: write `walCommit` via `writeFrame`; call `WaitSyncedBytes(tx.end)` unless `deferSync`; acquire `t.applyMu` in `commitSeq` order, then `t.mu.Lock()`, apply `tx.pending` to mmap + `rowHist` + `usedWords`, publish `t.publishSeq = tx.seq`, unlock, bump `writeSeq`. **Index maintenance (`updateIndexesForChangeLocked`, `dml_general.go:237`, `executor.go:1100,2136,2229`) must stay in the same critical section as row apply** — hold `t.applyMu` across those calls.
4. `Rollback()`: **do not `Truncate(tx.start)`** when other txns may have appended beyond it; write `walAbort` frame (handled at `wal.go:254`) under `walMu`, discard `tx.pending`. Truncate only when `tx.start == t.walSize` (sole tail txn).
5. Readers keep using `t.mu.RLock()` + `visibleRawLocked` (`visibility.go:33`) for older `readSeq`.
6. **Only after T06 is green:** drop `stmtMu` (`executor.go:213`) together with per-slot autocommit row-lock acquisition (sorted slot order) before reading old images in `execInsertLegacy`/`execUpdateLegacy`/`execDeleteLegacy`/`execUpdateGeneral`, with `waitForRowLock` retry. Otherwise keep `stmtMu` to prevent lost updates.

**Tests (`concurrent_wal_apply_test.go`):** `TestConcurrentAutocommitDisjointSlots` (8 goroutines × 200 UPDATEs, `wal_sync_calls/commit_count < 1` at c>=4, WAL CRC valid), `TestConcurrentRollbackWritesWalAbort`, `TestPublishOrderAtomicMultiRow`.

**Exit criteria:** `-race` clean, 100 repeated runs, `writebench_matrix` ratios improve vs T00.

## T09 — FIFO per-row wait queues + range-scoped gap locks

**Depends:** T06
**Files:** `lockmgr.go` (`lockManager` 52–72, `gapConflictLocked` 74, `wait` 237–284, `release` 287, `releaseAll` 324, `acquireGapLock` 409, `snapshotLockRows` 460), `executor.go` (retry loop 255–260, 467–472), `perf_schema.go` (`data_locks`/`data_lock_waits`).
**Change:**
1. Replace `notify chan struct{}` broadcast with per-key FIFO `waiters map[rowLockKey][]*lockWaiter` (`owner, shared, gapMode, granted func(), seq`); on `release`/`releaseAll`, hand ownership directly to compatible head waiter(s); keep `lm.waits` wait-for edges for `wouldCycleLocked` deadlock detection, `ErrDeadlock`/`ErrLockWaitTimeout` semantics.
2. Replace table-wide gap key `slot = ^uint64(0)` (`lockmgr.go:413`) with `rowLockKey{table, index, lo, hi}` (encoded tuple bounds); insert-intention conflicts only with overlapping ranges.
3. Keep `waitForRowLock` statement-retry loop here; block-in-place is optional later.

**Tests (`fifo_locks_test.go`):** `TestFIFOWaitOrder`, `TestDeadlockStillDetected`, `TestGapLockDoesNotBlockDisjointRangeInsert`, `TestSnapshotLockRowsStillPopulated`.

## T10b — Isolation read views and session variable wiring

**Depends:** T09, T10a
**Files:** `servervars.go` (`transaction_isolation`), `visibility.go` (`readSnapshotVersion` 6), `snapshot.go`, `executor.go` (`SET TRANSACTION` / first-consistent-read pinning), `isolation_test.go`.
**Change:** default `READ-COMMITTED` keeps current behavior; `REPEATABLE-READ` pins `txSnapVersion` at first consistent read + first-committer-wins (T10a); `SERIALIZABLE` additionally takes range gap locks on scanned ranges.
**Tests:** `TestSerializableRangeConflict` plus T10a tests.
**Exit criteria:** all existing transaction/parity tests pass under default isolation.

---

# 4. WP-3 — Secondary-index sidecars (B+tree, delta, hash, compaction)

**Owner files:** `internal/mkddb/{secondary_delta.go, secondary_index.go, btree.go, index.go, composite_index.go, indexjoin_exec.go}` + `incremental_index_test.go`, `composite_ordered_test.go`, `index_opt_test.go`, `secondary_index_test.go`.
**Can start immediately in parallel with WP-1** (read-only use of `Table`/`writeSeq`/`versionSnapshot` APIs).

## T11 — Background incremental secondary-index compaction

**Files:** `secondary_delta.go` (`maintainSecondaryIndexesForChangeLocked` 261–356, `secondaryIndexQueryEntries` 403, `compactSecondaryIndexesForTable` 536), `btree.go`, `secondary_index.go`, `incremental_index_test.go`.

**Change:**
1. Trigger `backgroundCompactSecondaryIndexes` at `len(delta) > threshold/2` or `deltaBytes > limit/2` instead of dropping the base at threshold.
2. In bounded batches (512 delta entries/pass) under `c.mu.Lock` with `writeSeq` validation, apply delta entries to persisted `.btree` via `btree.go` primitives, trim applied delta prefix, update `c.baseVersion`/`c.writeSeq`.
3. Keep existing drop-and-rebuild path (`secondary_delta.go:333`) as emergency backstop.
4. Verify pinned snapshot views with captured `writeSeq` fall back to snapshot-local cache on compaction advance.

**Tests:** `TestSecondaryDeltaBackgroundCompactionNoSpike`, `TestSecondaryIndexSnapshotDuringCompaction`.
**Exit criteria:** `indexCompactions` no longer increments from full rebuilds under sustained writes; p99 read latency during write load has no periodic spikes.

## T13b — Index probe prefetch and batched multi-point `IN` reads

**Depends:** T11
**Files:** `secondary_index.go`, `indexjoin_exec.go`, `btree.go`, `ioprobe_linux.go`, `iou_linux.go`, `ioprobe_other.go`, `iou_other.go`.
**Change:** `MADV_WILLNEED` on index probe windows; Linux-only batched `preadv`/`io_uring` for multi-point `IN` lookups; portable stubs elsewhere.
**Exit criteria:** cold `IN` lookup p99 improves; `.fdb` unchanged.

## T14 — B+tree tombstone cleanup and optional prefix compression

**Depends:** T11
**Files:** `btree.go`, `index.go`, `composite_index.go`, `secondary_delta.go` (`tupleIndexCondMatches` 360).
**Change:** add tombstone cleanup pass to `.btree` and load-factor cleanup to hash indexes (keep ~70% trigger). Prefix/suffix compression only behind a new `.btree` format version with a prefix-aware comparator so `bytes.Compare` range scans stay exact.
**Exit criteria:** `incremental_index_test.go`, `composite_ordered_test.go`, `index_opt_test.go` pass; index files shrink; `.fdb` unchanged.

---

# 5. WP-4 — CLI flags, server defaults, GC knobs

**Owner files:** `cmd/mkddb/{main.go, cli_extra.go}`.
**Start after WP-1 fixes `OpenOptions` field names.** No other WP touches `cmd/mkddb/`.

## T08-cli — `--history on|auto|off` and `--history-max-bytes` wiring
**Files:** `main.go` flags 210–251, 859–874, 1153; `cli_extra.go` `doctor` `.hist` alignment ~674.
**Change:** expose `HistoryMode` from WP-1's `OpenOptions`; `doctor` validates `.hist` v1 and v2 records; keep `--no-history` alias.

## T12-cli — Serve-mode checkpoint defaults
**Files:** `main.go` defaults 72–101, `serve` config wiring 1121–1122.
**Change:** in `serve` mode default `checkpointInterval = 60s`, `walCheckpointBytes = 64<<20` (keep 0 for `import`/`load`/`exec` one-shot modes); verify `ConfigureBackgroundCheckpoint` is called on root DB.

## T15-cli — Server GC knobs
**Files:** `main.go` serve startup.
**Change:** add opt-in `--gc-percent` / `--mem-limit` mapping to `runtime/debug.SetGCPercent` / `SetMemoryLimit`; leave defaults unset until verified against 1 CPU / 1 GiB writebench matrix.

**Exit criteria (`WP-4`):** `mkddb --help`, `doctor`, and `serve` startup tests pass; `WAL` stays bounded under sustained serve writes.

---

# 6. WP-5 — E-com weak SQL classes (query engine)

**Owner files:** `internal/mkddb/{fastwindow.go, relational.go, correlated_agg.go, subquery_cache.go, dml_update_delete.go, fkactions.go}` + `fastpaths_test.go`, `correlated_agg_test.go`, `subquery_cache_test.go`, `dml_pushdown_test.go`, `fk_actions_test.go`.
**Fully disjoint from WP-1/2/3/4/6 — can start immediately.** Internal order: T17a → T17b → T17c → T17d.

## T17a — `cte_window_setop` (1.30× slower; 53 queries)
**Files:** `fastwindow.go` (`tryFastWindowSelect` 150: rejects `sel.With != nil`, CTE refs 175, `len(sel.OrderBy)>0` 156, only `ROW_NUMBER`/`RANK`), `relational.go` (call site 584, `ctx.ctes`), `fastpaths_test.go`.
**Change:** inline non-recursive single-SELECT CTEs into outer plan before `tryFastWindowSelect`; extend streaming window kernel to `DENSE_RANK` and `LAG` over the same partition/order; keep bounded top-K for `WHERE rn <= 3 ORDER BY ... LIMIT 50`.

## T17b — `correlated_scalar_aggregate` (1.25× slower; 2 queries)
**Files:** `correlated_agg.go` (`precomputeCorrelatedAggregates` 624, `corrAggPlan`, `prepareCorrAggCache`), `subquery_cache.go` (`prepareSubqueryCaches` 407), `correlated_agg_test.go`, `subquery_cache_test.go`.
**Change:** support ungrouped `AVG`/`SUM`/`COUNT` with correlation predicate (`o2.customer_id = o.customer_id`) via one hash aggregation over inner table keyed on correlation column, O(1) probe per outer row.

## T17c — `correlated_subquery_dml` (3.24× slower; 8 queries)
**Files:** `dml_update_delete.go` (`execUpdateGeneral` 107, `roots` 110–118, `prepareSubqueryCaches` 119, `precomputeCorrelatedAggregates` 178), `subquery_cache.go`, `dml_pushdown_test.go`.
**Change:** hoist target-invariant scalar subqueries (evaluate once per statement) and CSE identical subquery AST nodes (e.g. repeated `SUM(line_total_cents) ... cart_id = 1`).

## T17d — `join_multitable_dml` (1.49× slower; 30 queries)
**Files:** `dml_update_delete.go` (107–359), `fkactions.go` (`applyFKPlan`), `dml_pushdown_test.go`, `fk_actions_test.go`.
**Change:** push PK/`IN` filters into join build/probe, dedup target slots before expression evaluation, avoid full `DecodeRow` on target slots where possible, batch per-table changes for staged WAL apply, replace global `db.mu.Lock()` with WP-2 per-table locks (interface-ready; do not edit `executor.go`).

**Exit criteria (WP-5):** all four class ratios ≤ 1.0× vs MySQL on `pin_baseline.sh`; 0 parity mismatches; `point_lookup`/`filtered_scan/pagination`/`rollup_recompute` unchanged or better.

---

# 7. WP-6 — OLTP scorecard and expanded benchmarks

**Owner files:** `bench/**`, `scripts/pin_baseline.sh`.
**Can start immediately; no Go engine edits.**

## T16 — Postgres + multi-core + tail-latency scorecard
**Files:** `bench/baseline/writebench_matrix/` (existing JSON + `env.json`), `bench/writebench/container_protocol.sh`, `scripts/pin_baseline.sh`, new `bench/oltp/` (YCSB A–F, sysbench `oltp_point_select`/`oltp_read_write`/`oltp_update_index`/`oltp_insert`, TPC-C via HammerDB where available).
**Change:** add Postgres 16+ baseline alongside MySQL 8.4; report p50/p99/p999, sustained throughput with checkpoints enabled, DB size after delete/reinsert churn, peak RSS, allocs/op, GC pause, crash-recovery seconds at 1/4/8/16 cores and 1–256 connections. Keep `pin_baseline.sh` as mandatory parity gate per PR.
**Exit criteria:** before/after JSON under `bench/baseline/`; `writebench_matrix` ratios < 1.0× vs MySQL at c=1/4/16.

---

# 8. Do NOT implement (explicit non-goals)

- Columnar/vectorized storage, LSM, or page-ID indirection inside `.fdb`.
- Changing `TEXT`/`BLOB` 65,535-byte inline default or `row_width` formula.
- Changed-column delta WAL logging (keep full-row WAL; `--wal-compress` exists).
- Merging per-table WALs into one global WAL.
- Turning `--history off` on by default in `Open()`.
- Re-implementing group commit, ordered WAL fsync, io_uring, connection pooling, plan/result caches, deadlock detection, or `backfill_row`.

# 9. Final acceptance checklist

```bash
go build ./...
go test ./... -count=1
go test -race ./internal/mkddb/... -count=1
bash scripts/pin_baseline.sh           # 3 suites, 0 errors, 0 read/state mismatches
# bench/writebench/container_protocol.sh -> all ratios < 1.0x vs MySQL at c=1/4/16
# mkddb doctor -> no errors on .fdb/.wal/.hist/.btree/used
# kill -9 during sustained write loop -> reopen matches pre-crash state + SnapshotView
```
