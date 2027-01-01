# mkdocument performance improvement plan (handoff)

## 0. Context and decisions

**Goal:** make mkdocument match or beat MongoDB 7.0 on application-shaped workloads `cms`, `reddit`, `logging_analytics` at a realistic 1 vCPU / 1 GiB container load, on **both** durability tiers (`fast` and `balanced`), at concurrency c=1/16/64, with statistically defensible committed results.

**User decisions (confirmed):**
1. Benchmark and optimize **both** `fast` (no journal, ↔ MongoDB `w:1, j:false`) and `balanced` (journaled, ↔ MongoDB `w:1, j:true`).
2. Fresh full re-seeds (3–5 min on mkdocument, ~1 min on MongoDB per workload) are acceptable for correctness/recovery proofs.
3. **`retention_expiry_sweep` stays skipped with a reason** — do NOT implement the retention job. It must be reported as `skipped: true` + `skip_reason`, never silently dropped.

**Repo / branch:** `https://gitea.personalsoftware.space/mkdlabs/mkddb.git`, branch `feature/mkdoc-superior-nosql-skeleton`, HEAD `1aeada4`. Company Gitea only — never use GitHub / `gh`. Default org is `mkdlabs`.

**Module:** `mkdocument/` (Go module `github.com/techwithryanwong/mkddb/mkdocument`). All commands below run from `mkdocument/` unless stated otherwise.

---

## 1. Current state — what already works

### Runnable benchmark harness
- CLI: `bench/workloads/cmd/workloadbench`, built with `go build -o /tmp/wb ./bench/workloads/cmd/workloadbench`.
- Files: `seed.go`, `seed_{cms,reddit,logging}.go`, `state.go` (`LoadSeedState` reconstructs deterministic lookup tables when `--skip-seed` is used), `params.go`, `executor.go`, `mongo.go`, `runner.go`, `workloads.go`.
- Flags: `--workload`, `--deployment`, `--scale`, `--max-docs`, `--mix`, `--seed`, `--concurrency`, `--warmup`, `--runs`, `--uri`, `--db`, `--out`, `--seed-only`, `--skip-seed`, `--durability`, `--ignore-index-errors`.
- `--scale 0.04` produces a ~1 GiB-fit dataset: cms ~114k docs, reddit ~100k docs, logging ~500k docs.
- All 22 ops of `reddit` and `logging_analytics`, and all 23 ops of `cms`, execute cleanly on both engines; only `retention_expiry_sweep` is skipped with a reason.
- `bench/RUNBOOK.md` §6 has the exact runnable commands. `bench/results/2027-01-01-cms-comparison.json` is the committed 5-run baseline (schema-validated).

### Engine features already implemented (do not regress)
- `internal/doc/indexquery.go` + `internal/server/indexquery.go`: index-aware `Find`/`first`/`FindAll` — equality, `$in`, full-tuple ranges with skipped/unconstrained middle keys (MinKey..MaxKey), descending-bound encoding, partial index usability check, text index BM25 with bounded candidate limit, `$text` stripped from residual filter.
- `internal/protocol/dispatch.go` + `handlers_crud.go` + `handlers_txn.go`: `dropDatabase`, `distinct`, `afterClusterTime` BSON Timestamp parsing, `admin` db allowed for commit/abort.
- `internal/server/engine.go` + `transactions.go`: standalone session-scoped write buffering + atomic replay at `commitTransaction`; `findAndModify` (`cmdFindAndModify`); leading `$match` pushdown in `cmdAggregate`; `NoCloneInput` option in `internal/query/aggregate.go`.
- `internal/index/manager.go` + `inverted.go`: `KindText` full-text index support; `flushThreshold=4096`, `textMaxSegments=32`.
- `internal/storage/disk.go` + `hot.go` + `history.go`: per-collection write batches (`BeginWriteBatchFor`/`EndWriteBatchFor`), dirty-tier syncing, `EndWriteBatchNoSync`, `SetFastDurability(true)` wired from `--durability fast`.
- `internal/wal/wal.go` + `segment.go`: unique temp filenames for index writes, `indexDirty` coalescing, active-segment corrupt-tail truncation scoped to `WAL.Open` only (`repairCorruptTail`).

### Server startup commands used for benchmarks
```bash
# MongoDB 7.0 single-node replica set (required for transactions)
rm -rf /tmp/cf-rs-mg && mkdir -p /tmp/cf-rs-mg
mongod --dbpath /tmp/cf-rs-mg --bind_ip 127.0.0.1 --port 27017 \
  --replSet rs0 --wiredTigerCacheSizeGB 0.25 \
  --logpath /tmp/cf-rs-mg.log --fork
# initiate with Go driver: replSetInitiate {_id:"rs0", members:[{_id:0,host:"127.0.0.1:27017"}]}, wait for PRIMARY

# mkdocument standalone (fast tier)
/tmp/mkdocumentd --data-dir /tmp/final-mk --bind 127.0.0.1:27018 \
  --mode standalone --auth disabled --durability fast \
  --background-maintenance=false

# mkdocument standalone (balanced tier, once group commit is implemented)
# same with --durability balanced
```
**Startup note:** restarting mkdocument with a large WAL (~238 MB) currently takes ~2.5 min; poll log for `waiting for connections` before running clients. Stale `.mkdocumentd.lock` / `.catalog.lock` after a hard kill must be removed.

### Baseline numbers to beat (5 runs × 1000 ops, `--scale 0.04`, fast durability, `cms/balanced`)

| Concurrency | Median mk/Mongo throughput | mkdocument wins | mkdocument loses |
|---|---:|---|---|
| c=1 | **1.194×** | `tenant_status_counts` 6.41×, `search_content_text` 4.73×, `list_by_tag` 4.23×, `revision_history_list` 1.56×, `assets_by_content` 1.36× | `aggregate_top_tags` 0.02×, `aggregate_author_publish_counts` 0.12×, `view_counter_increment` 0.18×, `archive_content` 0.26×, `scheduled_publish_due` 0.33× |
| c=16 | **0.244×** | `search_content_text` 10.81×, `comment_thread_replies` 4.98×, `revision_history_list` 4.04×, `revision_get` 3.81×, `add_comment` 1.38× | `view_counter_increment` 0.02×, `archive_content` 0.03×, `content_edit_save` 0.03×, `create_content_draft` 0.05×, `aggregate_top_tags` 0.05× |

Other measured baselines (`--scale 0.04`, fast, c=1, before the non-prefix range planner fix): `reddit/mixed_session` 0.19× (worst `user_profile_comments` 0.001× — full scan of 72k comments, likely index-selection issue to re-verify after planner fix), `logging_analytics/balanced_observability` 0.03× (aggregation memory/GC bound; c=16 did not finish 1000 ops).

---

## 2. Remaining issues and exact fixes

### Phase 1 — Write concurrency (highest ROI: c=16 0.244× → ≥1.0×)

**Root cause:** `internal/doc/crud.go` `CollectionHandle.mu` (`sync.RWMutex`) is held across `h.write()` — which calls `h.Commit` (`n.walMu` + `WAL.Append`), `Store.PutDoc` (`cp.mu` + disk writes), and `h.notify` (`index.Manager.ApplyChange` holding `m.mu` across all indexes). A single ~2–5 ms write blocks 15 concurrent readers and writers. `n.walMu` also serializes all WAL appends globally.

**Exact changes**
1. `internal/doc/crud.go`: replace the single write lock with **striped per-document locks** (e.g. 64 stripes keyed by hash of `_id`/`DocID`). Keep `h.mu` only for `initialize`, `version`/`nextID`, and `h.primary` map updates (short critical sections). Reads use `h.mu.RLock()` briefly; no read blocks on disk I/O.
2. Move `h.Commit` (WAL append) and `h.notify` (index update) out of the long critical section where MVCC ordering permits; use `h.version` (monotonic) as commit sequence.
3. `internal/server/engine.go`: replace `n.walMu` + `WAL.Append` with a **single-appender group-commit queue**: a goroutine batches records, calls `WAL.Append` + one `WAL.Sync()` per batch (or ~1 ms timer in `fast`, immediate fsync in `balanced`). This is what makes `balanced` write latency competitive — currently single writes are ~100 ms because each triggers multiple fsyncs (WAL, hot tier ×3 files, history, locator).
4. `internal/index/manager.go`: make `ApplyChange` lock per-index instead of holding `m.mu` across all indexes; compute `documentKeys` outside the lock.

**Proof**
- `cms/balanced` c=16: `archive_content`, `content_edit_save`, `view_counter_increment`, `create_content_draft` each ≥0.8× MongoDB; **median c=16 ≥1.0×** for both `fast` and `balanced`.
- `go test -race ./internal/doc ./internal/server ./internal/index ./internal/storage -count=1` passes.
- 5 runs with zero duplicate-key or OCC errors.

### Phase 2 — Streaming aggregation + index-only group (unblocks `logging_analytics`)

**Root cause:** `internal/server/engine.go:cmdAggregate` calls `h.FindAll` (materializes all matched docs into `[]core.Document`), then `query.ExecutePipeline` clones that slice. On 400k `logs_metrics` docs this is GC-bound (12 cores busy) and cannot finish 1000 ops at c=16. Also `aggregate_top_tags` and `aggregate_author_publish_counts` scan full 6 KB documents when only a few fields are needed.

**Exact changes**
1. `internal/query/aggregate.go`: add `ExecutePipelineStream(ctx, stages, next func() (core.Document, bool, error), opts)` consuming documents lazily from a `doc.Cursor`. Streaming stages (`$match`, `$project`, `$unwind`, `$limit`, `$skip`) process one doc at a time; blocking stages (`$group`, `$sort`) accumulate only their state with `AllowDiskUse` spill via existing `SpillManager`. Stop iteration early on terminal `$limit`.
2. `internal/server/engine.go:cmdAggregate`: use `h.Find` cursor + `ExecutePipelineStream`, removing `FindAll` and `NoCloneInput`. Keep leading `$match` pushdown.
3. Add an **index-only `$group` fast path** for `$match` on an indexed prefix + `$group` with `count: {$sum: 1}` and/or `$sum`/`$avg` of fields present in the index key: iterate index entries via `index.Manager` without fetching full documents. Targets `aggregate_top_tags` (0.02×), `aggregate_author_publish_counts` (0.12×), `tenant_status_counts` (already 6.41× — preserve).

**Proof**
- `logging_analytics/balanced_observability` c=1 median ≥0.8× MongoDB; c=16 completes 5 runs × 1000 ops without GC saturation.
- `cms/balanced` `aggregate_top_tags` and `aggregate_author_publish_counts` ≥0.7×.
- `go test ./internal/query -count=1` passes, including differential tests vs. materialized pipeline.

### Phase 3 — WAL correctness, crash recovery, fast restarts

**Root cause:** intermittent `invalid WAL frame length 0 / 1886415208 / 538976288` during sustained bulk seeding on fresh data dirs; ~2.5 min startup replay of a 238 MB WAL because `fast` durability skips checkpoints/WAL truncation.

**Exact changes**
1. `internal/wal/`: full append/rotation audit — every frame `WriteAt` at exact monotonic offset with one writer, header + payload CRC verified on append, `reopenWAL()` (bootstrap.go) never closes a segment with in-flight writes. Dedicated stress test: 10 concurrent appenders × 100k records, simulated crash, recovery, assert zero frame corruption and exact LSN continuity.
2. Add **periodic checkpoint + WAL truncation** even in `fast` mode (every 30 s or 64 MB WAL): flush storage, advance checkpoint LSN, call `WAL.DeleteThrough(checkpoint)`. Target restart <10 s after full `--scale 0.04` seed.
3. Group commit (Phase 1) delivers `balanced` durability with ~1 fsync per batch.

**Proof**
- Seed `cms`, `reddit`, `logging_analytics` at `--scale 0.04` on **3 fresh data dirs** on mkdocument: 0 WAL corruption errors.
- Restart after seed with 238 MB+ written: recovery <10 s, exact pre-restart document counts for every collection.
- `balanced` single-write p99 <5 ms on 1 vCPU/1 GiB profile.

### Phase 4 — Measurement rigor and full-matrix committed baselines

**Exact changes**
1. `bench/workloads/cmd/workloadbench/main.go`: emit true offered-load throughput (fixed-duration runs), separate warmup vs measured phases in JSON, add process RSS + `collStats` disk bytes, record server version/config in `environment`. Keep `skipped`/`skip_reason` reporting for `retention_expiry_sweep`.
2. Commit 5-run result JSONs under `bench/results/` for all 3 workloads × all mixes × c=1/16/64 × both durability tiers, plus a side-by-side summary (runbook §7B).
3. Update `bench/RESULTS.md`, `bench/RUNBOOK.md`, `docs/BENCHMARKS.md`.

**Proof**
- `./scripts/bench-compare.sh --validate` passes on every emitted JSON.
- `bench/RESULTS.md` contains reproducible throughput ratio, p50/p95/p99 ratio, RSS, disk bytes, and 5-run significance.

---

## 3. Execution order, commands, and pitfalls

**Order:** Phase 1 → Phase 2 → Phase 3 → Phase 4.

**Standard verification after each phase:**
```bash
go build ./...
go test ./bench/... ./internal/... -count=1
go test -race ./internal/doc ./internal/server ./internal/index ./internal/storage -count=1
```

**Standard benchmark command (one workload/mix/concurrency/engine):**
```bash
# seed once per engine
/tmp/wb --workload cms --deployment container --scale 0.04 --seed-only \
  --seed 42 --durability fast --uri mongodb://127.0.0.1:27018/ --db final_cms
/tmp/wb --workload cms --deployment container --scale 0.04 --seed-only \
  --seed 42 --durability fast --uri mongodb://127.0.0.1:27017/ --db final_cms

# 1000 measured ops + 50 warmup; --skip-seed reconstructs lookup state deterministically
/tmp/wb --workload cms --deployment container --mix balanced --seed 42 \
  --concurrency 16 --warmup 50 --runs 1000 --skip-seed --durability fast \
  --uri mongodb://127.0.0.1:27018/ --db final_cms --out /tmp/cmp/cms-mk-c16.json
```

**Pitfalls learned — do not repeat these mistakes:**
1. **Never build compound `bson.D` index keys from a Go map** — `workloads.Parse` must use `IndexKeyOrder` parsed from spec JSON. Key order was scrambled before this was fixed.
2. **`--skip-seed` must call `LoadSeedState`** — otherwise all lookup params (`contentId`, `revisionId`, etc.) are nil and inserts hit duplicate `_id: null`.
3. **Seed text bodies must be word-based prose** (`textVocab` in `seed_cms.go`) — random character noise creates millions of unique tokens and makes `InvertedIndex` backfill intractable.
4. **Multi-key `sort` must be `bson.D`**, not `map[string]any` (mongo-driver v2 rejects multi-key maps).
5. **Pipeline `$match` stages with stray top-level fields** (e.g. `{"$match": {...}, "env": "prod"}`) are folded by `normalizePipeline` in `executor.go`.
6. **`revisionId` and `version`** must be fresh/monotonic per op to avoid `content_version_unique` duplicate keys; `newSlug` includes `UnixNano`.
7. **Do not set `BackgroundMaintenance` during benchmarks** — `MigrateDocTier` holds `cp.mu.Lock()` across fsyncs and stalls foreground queries; pass `--background-maintenance=false`.
8. **Always check server readiness** (`waiting for connections` in log) before running clients; mkdocument restart with a large WAL takes minutes until Phase 3 fixes it.
9. **Kill stale `.mkdocumentd.lock` / `.catalog.lock`** after hard kills; remove leftover process before starting a new server on the same `--data-dir`.
10. **Only use `AXMenuBarItem` / Apple menu when target frontmost** if any GUI work is needed; cua-driver skill rules apply.

---

## 4. Definition of done

1. `go test ./... -count=1` and `-race` on modified packages pass.
2. Zero WAL corruption across 3 fresh full seeds; restart <10 s.
3. `cms`, `reddit`, `logging_analytics` all benchmarked on both engines, both durability tiers, c=1/16/64, 5 runs each, with ≥95% ops passing and only `retention_expiry_sweep` skipped.
4. Median mk/Mongo throughput ratio ≥1.0× for all three workloads at c=1 and c=16 on both durability tiers (or an explicit, measured gap report with root cause if any workload misses).
5. Committed JSONs under `bench/results/` validate with `./scripts/bench-compare.sh --validate`, and `bench/RESULTS.md` / `RUNBOOK.md` are updated.
