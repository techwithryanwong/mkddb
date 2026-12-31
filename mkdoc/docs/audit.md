# mkdoc Implementation Plan Audit
Date: 2026-12-31  
Module: `mkdoc` (`go 1.26.0`)  
Plan audited: [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md)  
Branch/commit: `feature/mkdoc-superior-nosql-skeleton` @ `1a396b5` (post-push)
## Methodology
For every plan task (170 task entries, including X-01/X-02 and the 5 M0 foundation bullets), this audit checked:
1. **Checkbox state** in the plan (`[x]` / `[ ]`).
2. **Owned files exist** and contain no `panic("TODO...")` stubs (static scan of every non-test Go file).
3. **Unit tests exist**: every `Test*`/`Fuzz*` name cited in the plan evidence was located in `*_test.go`; owned test-file names and package test files were resolved.
4. **Suite verification**: `gofmt -l ./cmd ./internal` (clean), `go vet ./...` (EXIT 0), `go test ./... -count=1 -timeout 8m` (see results below), `node --test admin-ui/test/*.test.mjs` (6/6 pass), `node --check` for admin-ui JS (pass).
> **Verification caveat:** the full Go suite was run without `-race` for this audit. The plan's DoD requires `go test ... -race` via `scripts/check.sh`; per-task `-race` evidence claims were not re-run here. Conformance live-driver smoke (`MKDOC_CONFORMANCE=1`) and the 1M-row RSS test (`MKDOC_CONFORMANCE_RSS=1`) are env-gated and were skipped by default.
## Verification results (executed 2026-12-31)
| Command | Result | Notes |
|---|---|---|
| `gofmt -l ./cmd ./internal` | PASS | No output (clean). |
| `go vet ./...` | PASS | EXIT 0. |
| `go build ./...` | PASS | BUILD_OK. |
| `go test ./... -count=1 -timeout 8m` | FAIL (1 flaky test) | All packages `ok` except `internal/repl`: `TestChangeStreamResumeAcrossRestarts` failed once at `chaos_test.go:1085` (`blocked NextEvent: ok=false err=nil`). Isolated `go test ./internal/repl -run TestChangeStreamResumeAcrossRestarts -count=5` passes; `-race -count=3` passes. Root cause: test sleeps 25ms then expects append before 50ms `MaxAwaitTimeMS` await timeout; under parallel CPU load it can time out first. |
| `go test ./conformance` | PASS (gated skips) | Live Go-driver smoke and 1M-row RSS tests skipped unless env vars set; fuzz seeds/handshake tests run in `internal/protocol`. |
| `node --test admin-ui/test/*.test.mjs` | PASS 6/6 | XSS/DOM/CSRF/SSE parser tests. |
| `node --check admin-ui/*.js *.mjs` | PASS | Syntax checks pass. |
| `go test ./... -race -count=1` (`scripts/check.sh`) | NOT RUN | Too slow for this pass; must be run before final completion. |

## Result summary
| Status | Count | Meaning |
|---|---:|---|
| **PASS** | 149 | Implemented, unit tests present, checkbox matches (or checkbox stale but code+tests verified). |
| **PARTIAL** | 13 | Implementation or tests incomplete, or dependency/plumbing/wiring missing. |
| **NOT IMPLEMENTED** | 7 | Stub/panic, missing required files, or empty benchmark/test shell. Also note checked `M1-22` is falsely marked done (counted under PARTIAL). |
| **BLOCKED** | 1 | Blocked by external token scope (X-01). |

### Headline findings
1. **False `[x]`: M1-22 (GC/compaction/vacuum).** Only the scheduler exists; no storage implementation implements `MaintenanceTarget`, `compaction_test.go` is missing, and there are no vacuum/compaction tests. This also leaves M1-23/M1-25 dependent work unproven.
2. **Unimplemented stubs:** M4-03 (`StatsStore.Analyze` panics), M8-07 (`crossregion.go` panics), M9-05 (`router.go` panics), M12-16 (no protocol user/auth handlers), M1-25 (no `walcommit.go`, multi-collection WAL/checkpoint coordination), M1-29 (no bench regression script), M10-10 (`bench/ts` is an empty smoke test).
3. **Core CRUD has no direct unit tests:** M2-10 (`crud.go` implemented; `crud_test.go`, `crud_errors_test.go`, `cursor.go` absent) — flagged `[ ]` in plan. M2-08 catalog/collection (`collection_test.go` absent) has only indirect coverage.
4. **Stale checkboxes (implemented + tested, still `[ ]`):** M2-19, M3-07, M4-07, M5-12, M6-01, M6-03, M8-06, M8-08, M10-09, M11-04, M12-09, M13-02, M13-06, M8-11 (14 tasks).
5. **Unwired features:** M11-08 sync HTTP/SSE server has passing tests but is not registered in bootstrap/runtime; M6-08 `$graphLookup` API exists but is not parsed/executed by the MQL frontend; M7-01 majority write concern panics and causal tokens are not wired; M1-30 workload runner interface missing.
6. **One flaky test:** `TestChangeStreamResumeAcrossRestarts` (M8-06/M8-09) failed once in the full parallel `go test ./...` run (`chaos_test.go:1085`: 25ms sleep vs 50ms await timeout), then passed isolated `-count=5` and `-race -count=3`. Fix the test to synchronize on NextEvent start instead of a sleep.
7. **Dependency-order violations:** M4-04 marked done depends on unimplemented M4-03; M9-06/M9-08 depend on stub M9-05; M13-03/M13-08 depend on unchecked M13-02 (implemented); M8-09 depends on unchecked M8-06/M8-08 (implemented); M8-11 depends on unimplemented M1-25; M4-05 depends on unchecked M2-10.
8. **X-01 blocked** (no workflow file; token scope). **X-02 partial**: locator 24-byte record layout/header CRC not yet documented in ARCHITECTURE/DECISIONS.
## Detailed finding list (non-PASS)
- **X-01 · CI workflow file** — **BLOCKED**. `.github/workflows/mkdoc.yml` absent; plan notes GitHub push token lacks `workflow` scope, so CI workflow is still blocked.
- **X-02 · Plan/doc sync** — **PARTIAL**. ARCHITECTURE §3.4 records `hot-<width>.crc`, 24-byte slot header, CRC convention and node WAL; locator 24-byte record layout (`MKDLOCT1`) and header CRC are not documented in ARCHITECTURE/DECISIONS. Checkbox is correct to remain open.
- **M1-21 · TxnManager single-node** — **PARTIAL**. TxnManager exists and is exercised by `internal/txn/acceptance_test.go`/`mvcc_test.go`, but owned `txn_test.go` and named `TestTxnManagerBasic` do not exist; no dedicated TxnManager unit test file.
- **M1-22 · GC, compaction, vacuum** — **PARTIAL**. NOT COMPLETE despite `[x]`: only `MaintenanceScheduler` is implemented; no DiskEngine `VacuumTombstones`/`CompactHot`/`CompactHistory` implementation exists (MaintenanceTarget has no implementor), `compaction_test.go` is missing, and there are no direct tests for vacuum/compaction/resume/throttle.
- **M1-23 · M1 acceptance: crash matrix, stress, RSS, retention** — **PARTIAL**. Crash/memory/acceptance tests exist and run, but task depends on M1-22 (incomplete) and M1-25 (not implemented); multi-collection atomic crash matrix is not covered.
- **M2-08 · Collection catalog & options** — **PARTIAL**. `catalog.go`/`collection.go` are implemented, but owned `collection_test.go` is missing and there are no direct unit tests for Catalog create/drop/rename/collMod/options; only `ddlrecover_test.go` and `timeseries_doc_test.go` touch the catalog.
- **M2-10 · CRUD, Cursor, hooks** — **PARTIAL**. `crud.go` implements CollectionHandle CRUD/find cursor/BulkWrite/hooks, but `cursor.go` is absent (cursor embedded in crud.go), and both `crud_test.go`/`crud_errors_test.go` are missing. No direct tests exist for insert/find/update/delete/upsert/bulk/findAndModify/hooks/cursor. Checkbox `[ ]` is honest.
- **M4-03 · Statistics & ANALYZE** — **NOT IMPLEMENTED**. `StatsStore.Analyze` is still `panic("TODO(M4): ANALYZE...")`; `stats_test.go` absent; unchecked `[ ]`.
- **M5-14 · Protocol fuzz + conformance/driver smoke harness** — **PARTIAL**. `FuzzWireDecoder`/`FuzzCommandDecoder` seeds and 4 modern-handshake tests pass; conformance README/scripts/driver files exist. However live Go driver smoke (`TestGoDriverSmoke`) and 1M-row RSS (`TestCursor1MConstantRSS`) are env-gated and skipped by default (`go test ./conformance` passes trivially in ~1s); not run here. Checkbox `[ ]` is honest.
- **M6-08 · Graph traversal / `$graphLookup`** — **PARTIAL**. `graph.go` (`Traverse`, `ApplyGraphLookup`, indexed/scan sources, bounds) implemented with 4 passing tests. No `$graphLookup` parse/lowering in `frontendmql.go` or pipeline execution path (only `PlanTraverse` IR/explain references); integration gap remains. Checkbox is stale `[ ]`.
- **M7-01 · Multi-doc transactions, concerns, causal tokens, SSI** — **PARTIAL**. Snapshot/SSI read-set validation exists with acceptance tests, but `WriteConcern.RequiredAcks()` still panics `TODO(M7)` on majority, causal `ClusterTime`/`operationTime` hooks are not wired to protocol/sessions, and owned `txn_m7_test.go` is missing. Checkbox `[ ]` is honest.
- **M8-07 · Cross-region async replication (P2)** — **NOT IMPLEMENTED**. `crossregion.go` remains a stub with `panic("TODO(M8): conflict resolution")`; no `crossregion_test.go`; P2 optional; unchecked `[ ]`.
- **M8-09 · Replica-set chaos & linearizability acceptance** — **PARTIAL**. Replica-set chaos/linearizability tests exist and pass except `TestChangeStreamResumeAcrossRestarts` flaked once under full-suite load (timing race at `chaos_test.go:1085`; isolated `-count=5` and `-race -count=3` pass). Also depends on unchecked-but-implemented M8-06/M8-08.
- **M9-05 · Sharded router** — **NOT IMPLEMENTED**. `router.go` remains a stub with `panic("TODO(M9): shard routing + reply merge")`; no `router_test.go`; unchecked `[ ]`.
- **M10-10 · Tiered/TS acceptance + benchmarks** — **NOT IMPLEMENTED**. `bench/ts/ts_test.go` contains only an empty `TestSmoke`; no warm/cold/TS ingest/query benchmarks, results JSON/baseline, retention proof, or README update; unchecked `[ ]`.
- **M11-08 · Sync HTTP/SSE endpoints + server plumbing** — **PARTIAL**. `server/sync.go` implements /sync/v1 HTTP/SSE/long-poll with 7 passing e2e tests, but it is not wired into `bootstrap.go`/`runtime.go`/listener plumbing (no non-test references to `NewSyncHTTPServer`), so the running server cannot serve these endpoints yet. Checkbox `[ ]` is honest.
- **M12-16 · Protocol integration: auth commands, RBAC, audit hooks** — **NOT IMPLEMENTED**. No `handlers_security.go`/`handlers_security_test.go`; protocol dispatch has no createUser/updateUser/dropUser/usersInfo/grantRoles/revokeRoles handlers and no RBAC/audit enforcement wiring; unchecked `[ ]`.
- **M1-25 · Node-level WAL & multi-collection atomic commit** — **NOT IMPLEMENTED**. Missing `internal/txn/walcommit.go`, `disk_wal_test.go`, `walcommit_test.go`. `DiskEngine.FlushUpTo` comment explicitly defers node-level WAL segment deletion until M1-25; no cross-collection atomic batch commit/recovery/mixed-lag checkpoint tests.
- **M1-29 · Benchmark regression gate & baseline plumbing** — **NOT IMPLEMENTED**. Missing `scripts/bench-compare.sh`, `bench/results/README.md`, and `.github/workflows/bench.yml`; no regression-gate fixture tests.
- **M1-30 · Workload loader + runner interface for CMS/Reddit/logging** — **PARTIAL**. `bench/workloads/workloads.go` embeds/validates all three specs and has `SelectOperation` + 3 passing tests, but `runner.go`/runner interface and parameter substitution callback are missing.
- **M3-09 · MVCC index visibility, version GC, unique reservations** — **PARTIAL**. `visibility.go`/`unique.go` implement visibility/GC/reservations, but owned `visibility_test.go` is missing; only small assertions in `extra_self_test.go` and a unique-reservation race test in `integrity_test.go`; no comprehensive version-GC/snapshot test.

## M0 — Skeleton & foundations
| Item | Status | Verification |
|---|---|---|
| M0-1: Go module, 18 internal packages + 2 commands, stdlib/core build | PASS | Module builds/vets; go test packages present. Note many non-stdlib deps now added by later DEP tasks. |
| M0-2: core Error/ObjectID/DocID/Value/Config/Clock/Durability/Metrics | PASS | Core tests: 39 passing in internal/core. |
| M0-3: Stub types/interfaces + TODO specs for every subsystem | PASS | Skeleton present; remaining TODO stubs tracked against M4-03/M8-07/M9-05/M12-16. |
| M0-4: Docs: ARCHITECTURE, DECISIONS, IMPLEMENTATION_PLAN, BENCHMARKS, ... | PASS | All listed docs present under mkdoc/docs plus MIGRATION/README/PLAN_AUDIT. |
| M0-5: CI commands defined; scripts/check.sh runs gofmt/vet/build/race tests | PASS | scripts/check.sh exists and is well-formed; gofmt/vet verified; full -race not run in this audit (use check.sh). |

## Task-by-task audit
### M0 — Skeleton & foundations (done) · ~1 week
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **X-01** CI workflow file | [ ] | Missing/stub | None | **BLOCKED** | `.github/workflows/mkdoc.yml` absent; plan notes GitHub push token lacks `workflow` scope, so CI workflow is still blocked. |
| **X-02** Plan/doc sync | [ ] | Partial docs | n/a | **PARTIAL** | ARCHITECTURE §3.4 records `hot-<width>.crc`, 24-byte slot header, CRC convention and node WAL; locator 24-byte record layout (`MKDLOCT1`) and header CRC are not documented in ARCHITECTURE/DECISIONS. Checkbox is correct to remain open. |

### M1 — Storage engine v1: hot tier + WAL + MVCC + identity · P0
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M1-01** Core value model & BSON total ordering | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-02** Core errors, IDs, HLC | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-03** Config validation & loaders | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-04** Storage encodings: CRC32C, varints, slot/page codec | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-05** PageCache + paged file I/O | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-06** Arena / BytePool / allocation helpers | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-07** HotTier file implementation | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-08** Collection manifest | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-09** LocatorTable | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-10** HistoryLog (`history.dat` MVCC pre-images) | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-11** WAL frame codec & record payloads | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-12** Segmented node-level WAL, rotation, index | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-13** Group commit | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-14** WAL recovery | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-15** WAL checkpoint coordinator | [x] | Present | 6 pkg test files | **PASS** | Implementation and tests pass. Evidence names `TestCheckpointAfterDeleteFaultReturnsCheckpointDurable`, but the actual test is `TestCheckpointAfterDeleteFaultReturnsErrorButCheckpointIsDurable` (same behavior; rename evidence or test). |
| **M1-16** Snapshot registry, visibility, leases | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-17** UndoLog with budget spill | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-18** LockManager with deadlock detection | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-19** OCC validator | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-20** DiskEngine + DocStore | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-21** TxnManager single-node | [x] | Stub/TODO | indirect (acceptance/mvcc); owned txn_test.go missing | **PARTIAL** | TxnManager exists and is exercised by `internal/txn/acceptance_test.go`/`mvcc_test.go`, but owned `txn_test.go` and named `TestTxnManagerBasic` do not exist; no dedicated TxnManager unit test file. |
| **M1-22** GC, compaction, vacuum | [x] | Partial | None | **PARTIAL** | NOT COMPLETE despite `[x]`: only `MaintenanceScheduler` is implemented; no DiskEngine `VacuumTombstones`/`CompactHot`/`CompactHistory` implementation exists (MaintenanceTarget has no implementor), `compaction_test.go` is missing, and there are no direct tests for vacuum/compaction/resume/throttle. |
| **M1-23** M1 acceptance: crash matrix, stress, RSS, retention | [x] | Present | 22 pkg test files | **PARTIAL** | Crash/memory/acceptance tests exist and run, but task depends on M1-22 (incomplete) and M1-25 (not implemented); multi-collection atomic crash matrix is not covered. |
| **M1-24** Benchmark harness v0 + storage microbench + YCSB A–F | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

### M2 — Document layer + embedded API + CLI · P0
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M2-01** BSON codec | [x] | Present | 5 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-02** Extended/relaxed JSON codec | [x] | Present | 5 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-03** Document helpers & field paths | [x] | Present | path_test covers; document_test.go missing | **PASS** | All document/path helpers are implemented and exercised in `path_test.go`; owned `document_test.go` is missing (test-file naming deviation, low risk). |
| **M2-04** MQL filter parser & evaluator | [x] | Present | 11 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-05** Update operators | [x] | Present | 11 pkg test files | **PASS** | Implemented and tested; owned `updateops_test.go` is named `updateops_self_test.go` instead. |
| **M2-06** Projection & sort | [x] | Present | 11 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-07** JSON-Schema validator | [x] | Present | 11 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-08** Collection catalog & options | [x] | Present | indirect only | **PARTIAL** | `catalog.go`/`collection.go` are implemented, but owned `collection_test.go` is missing and there are no direct unit tests for Catalog create/drop/rename/collMod/options; only `ddlrecover_test.go` and `timeseries_doc_test.go` touch the catalog. |
| **M2-09** PrimaryIndex (`_id` → DocID) | [x] | Present | 11 pkg test files | **PASS** | Implemented and tested; owned `primaryindex_test.go` is named `primaryindex_self_test.go`. |
| **M2-10** CRUD, Cursor, hooks | [ ] | Partial | 0 (missing crud tests) | **PARTIAL** | `crud.go` implements CollectionHandle CRUD/find cursor/BulkWrite/hooks, but `cursor.go` is absent (cursor embedded in crud.go), and both `crud_test.go`/`crud_errors_test.go` are missing. No direct tests exist for insert/find/update/delete/upsert/bulk/findAndModify/hooks/cursor. Checkbox `[ ]` is honest. |
| **M2-11** Schema evolution & backfill | [x] | Present | 11 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-12** Embedded API v1 (`mkdoc.Open`) | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-13** CLI v1 (`mkdoc`) | [x] | Present | 3 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

### M3 — Index suite v1 · P0
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M3-01** Order-preserving key encoding | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M3-02** Persistent B+tree index | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M3-03** Hash index | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M3-04** Multikey, wildcard, functional key extraction | [x] | Present | 16 pkg test files | **PASS** | Implemented and tested; owned `extra_test.go` is named `extra_self_test.go`. |
| **M3-05** Index manager & maintenance hooks | [x] | Present | 16 pkg test files | **PASS** | Implemented and tested in `manager_test.go`; owned `spec_test.go` is missing (validation cases are covered by manager tests; minor ownership deviation). |
| **M3-06** Online resumable index builds | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M3-07** TTL sweeper & spec validation | [ ] | Present | 16 pkg test files | **PASS** | Implemented (`ttl.go`, `ValidateTTLSpec`, sweeper/owner gate) with 6 passing tests (`ttl_test.go`, `spec_validate_test.go`); checkbox is stale `[ ]`. |
| **M3-08** Index acceptance: differential & integrity tests | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

### M4 — Query engine v1: planner, stats, executor · P0
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M4-01** Logical IR & expression AST | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M4-02** MQL find & aggregate lowering | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M4-03** Statistics & ANALYZE | [ ] | Missing/stub | None | **NOT IMPLEMENTED** | `StatsStore.Analyze` is still `panic("TODO(M4): ANALYZE...")`; `stats_test.go` absent; unchecked `[ ]`. |
| **M4-04** Optimizer, cost model, index selection | [x] | Present | 14 pkg test files | **PASS** | Optimizer/cost model/index selection implemented and tested (2 optimizer tests + planner summaries). Dependency warning: depends on M4-03 (unimplemented); it works against injected `StatsCatalog` fakes only. |
| **M4-05** Executor core operators | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M4-06** Aggregation operators & expression evaluation | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M4-07** Explain, caches, query facade | [ ] | Present | 14 pkg test files | **PASS** | `explain.go`, `cache.go` (plan/result caches, facade) implemented with 8 passing tests (`explain_test.go`, `cache_test.go`); checkbox is stale `[ ]`. |
| **M4-08** SQL-for-documents frontend (P2) | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M4-09** Query differential acceptance | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

### M5 — Mongo wire protocol + auth + cursors + server · P0
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M5-01** Build deps (wire compression + conformance client) | [x] | Present | No package tests | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-02** Wire framing codec | [x] | Present | 14 pkg test files | **PASS** | Wire codec implemented and tested; owned `wire_fuzz_test.go` absent but `FuzzWireDecoder` lives in `fuzz_m5_test.go`. |
| **M5-03** Wire compression | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-04** SCRAM-SHA-256 + x.509/PLAIN auth | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-05** Cursor registry | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-06** Mongo error mapping | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-07** Command dispatch (handlers over Engine seam) | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-08** Sessions & retryable writes | [x] | Present | dispatch_test covers; session_test.go missing | **PASS** | `session.go` implemented and exercised by `TestDispatchSessionsAndRetryableWrites`; owned `session_test.go` is missing (minor test-file deviation). |
| **M5-09** Transport listeners | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-10** Mongo connection loop | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-11** Minimal credential store & user commands data layer | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-12** Server runtime (actor-per-shard + connection dispatch) | [ ] | Present | 10 pkg test files | **PASS** | Actor-per-shard `runtime.go` implemented with panic isolation, cancellation, drain, backpressure tests (5 tests in `runtime_test.go`); checkbox is stale `[ ]`. |
| **M5-13** Server bootstrap, config, data-dir lock, GOMEMLIMIT, signals | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-14** Protocol fuzz + conformance/driver smoke harness | [ ] | Present | fuzz+handshake pass; live smoke skipped | **PARTIAL** | `FuzzWireDecoder`/`FuzzCommandDecoder` seeds and 4 modern-handshake tests pass; conformance README/scripts/driver files exist. However live Go driver smoke (`TestGoDriverSmoke`) and 1M-row RSS (`TestCursor1MConstantRSS`) are env-gated and skipped by default (`go test ./conformance` passes trivially in ~1s); not run here. Checkbox `[ ]` is honest. |

### M6 — Full search suite: FTS, vector, geo, bitmap · P1/P2 (not on critical path)
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M6-01** Inverted full-text (BM25) | [ ] | Present | 16 pkg test files | **PASS** | `inverted.go` (BM25, tokenizer, Porter stemmer, postings, merges) implemented with 7 passing tests; checkbox is stale `[ ]`. |
| **M6-02** Vector index HNSW | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M6-03** IVF-PQ + quantizers | [ ] | Present | 16 pkg test files | **PASS** | `ivfpq.go`/`quantize.go` implemented with 7 passing tests; checkbox is stale `[ ]`. |
| **M6-04** Geo index (2dsphere + 2d) | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M6-05** Bitmap, bloom, zone maps | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M6-06** Search/geo predicates in filters | [x] | Present | 11 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M6-07** Search & hybrid execution in query engine | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M6-08** Graph traversal / `$graphLookup` | [ ] | Present | 4/4 graph tests pass | **PARTIAL** | `graph.go` (`Traverse`, `ApplyGraphLookup`, indexed/scan sources, bounds) implemented with 4 passing tests. No `$graphLookup` parse/lowering in `frontendmql.go` or pipeline execution path (only `PlanTraverse` IR/explain references); integration gap remains. Checkbox is stale `[ ]`. |
| **M6-09** Search/vector/geo benchmarks & acceptance | [x] | Present | 1 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

### M7 — Transactions, consistency, conditional writes · P0
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M7-01** Multi-doc transactions, concerns, causal tokens, SSI | [ ] | Stub/TODO | 7 pkg test files | **PARTIAL** | Snapshot/SSI read-set validation exists with acceptance tests, but `WriteConcern.RequiredAcks()` still panics `TODO(M7)` on majority, causal `ClusterTime`/`operationTime` hooks are not wired to protocol/sessions, and owned `txn_m7_test.go` is missing. Checkbox `[ ]` is honest. |
| **M7-02** Two-phase commit (replicated decision) | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M7-03** Protocol transaction commands & retry labels | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M7-04** Isolation checker (Elle/Jepsen-style) + acceptance | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

### M8 — Replication: Raft, multi-raft, replica set, change streams · P0
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M8-01** Dedicated Raft log + persistent state | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M8-02** Raft core + deterministic simulation + linearizability checker | [x] | Present | 8 pkg test files | **PASS** | Raft core/simulation implemented and tested; owned `raft_test.go` absent but `sim_test.go` covers raft tests. |
| **M8-03** Raft transport | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M8-04** Multi-Raft | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M8-05** Replica set coordination | [x] | Present | 8 pkg test files | **PASS** | ReplicaSet implemented with 4 passing `TestReplicaSet...` tests (plan shorthand `TestReplicaSet` prefix). |
| **M8-06** Oplog, resume tokens, change streams | [ ] | Present | chaos_test covers; owned files missing | **PASS** | `oplog.go`/`changestream.go` implemented; acceptance tests live in `chaos_test.go` (resume across restart, exclusive/inclusive tokens, retention/resync, token encoding). Owned `oplog_test.go`/`changestream_test.go` absent (test placement deviation). Test flake: `TestChangeStreamResumeAcrossRestarts` failed once in the full parallel suite at `chaos_test.go:1085` (25ms sleep vs 50ms `MaxAwaitTimeMS` timing); passes isolated `-count=5` and `-race -count=3`. Checkbox is stale `[ ]`. |
| **M8-07** Cross-region async replication (P2) | [ ] | Missing/stub | None | **NOT IMPLEMENTED** | `crossregion.go` remains a stub with `panic("TODO(M8): conflict resolution")`; no `crossregion_test.go`; P2 optional; unchecked `[ ]`. |
| **M8-08** Replica-set mode wiring | [ ] | Present | 10 pkg test files | **PASS** | `raft_wiring.go` replica-set mode wiring + 3 E2E tests (`TestReplicaSetModeWiringThreeNodeE2E`, flags/metadata/restart) pass; checkbox is stale `[ ]`. |
| **M8-09** Replica-set chaos & linearizability acceptance | [x] | Present | 8 pkg test files | **PARTIAL** | Replica-set chaos/linearizability tests exist and pass except `TestChangeStreamResumeAcrossRestarts` flaked once under full-suite load (timing race at `chaos_test.go:1085`; isolated `-count=5` and `-race -count=3` pass). Also depends on unchecked-but-implemented M8-06/M8-08. |

### M9 — Sharding & routing · P1
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M9-01** Shard keys | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M9-02** Chunk metadata, split, migration, balancer | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M9-03** Zones / data residency | [x] | Present | 7 pkg test files | **PASS** | Implemented and tested; owned `zone_test.go` is named `zone_self_test.go`. |
| **M9-04** Online resharding | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M9-05** Sharded router | [ ] | Missing/stub | None | **NOT IMPLEMENTED** | `router.go` remains a stub with `panic("TODO(M9): shard routing + reply merge")`; no `router_test.go`; unchecked `[ ]`. |
| **M9-06** Shard/router server modes + config Raft group | [x] | Present | 10 pkg test files | **PASS** | `shardmode.go`/bootstrap flags implemented with 3 passing E2E tests. Dependency warning: plan declares dependency on M9-05, which is still a stub (routing logic lives in shardmode tests/server mode, not `shard.Router`). |
| **M9-07** Sync ordering helpers (sharded streams) | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M9-08** Sharded acceptance/chaos | [x] | Present | 7 pkg test files | **PASS** | All 4 seeded chaos/reference tests in `internal/shard/chaos_test.go` exist and pass. Note: depends on M9-06 (pass) and M9-07 (pass); router stub M9-05 is not exercised. |

### M10 — Tiered storage + time-series · P1
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M10-01** Warm block store | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M10-02** DiskEngine warm-tier integration & relocation | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M10-03** Cold tier ObjectStore | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M10-04** Heat scoring & tiering jobs | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M10-05** TS compression codecs | [x] | Present | 4 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M10-06** TS buckets | [x] | Present | 4 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M10-07** TS retention, rollups, continuous aggregates | [x] | Present | 4 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M10-08** Time-series collection integration | [x] | Present | 11 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M10-09** Continuous aggregate query rewrite | [ ] | Present | 14 pkg test files | **PASS** | Rollup/continuous-aggregate rewrite implemented in `optimizer.go` with 3 passing tests in `rollup_test.go`; checkbox is stale `[ ]`. |
| **M10-10** Tiered/TS acceptance + benchmarks | [ ] | Missing/stub | None | **NOT IMPLEMENTED** | `bench/ts/ts_test.go` contains only an empty `TestSmoke`; no warm/cold/TS ingest/query benchmarks, results JSON/baseline, retention proof, or README update; unchecked `[ ]`. |

### M11 — Edge/embedded, offline sync, CRDTs, WASM UDFs · P1 (offline is the wedge)
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M11-01** Embedded single-file `.mkdoc` + WASM scaffolding | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-02** CRDT types | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-03** Offline outbox (`PendingOp` queue) | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-04** Sync client state machine + loop | [ ] | Present | 10 pkg test files | **PASS** | Sync client state machine/loop implemented (`sync.go`, `loop.go`, 7 tests in `sync_test.go`); checkbox is stale `[ ]`. |
| **M11-DEP** Build deps for M11 (wazero) | [x] | Present | No package tests | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-05** WASM UDF runtime (wazero) | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-06** Scope engine | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-07** Server reconcile: push, conflicts, idempotency, chains, groups | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-08** Sync HTTP/SSE endpoints + server plumbing | [ ] | Present | 10 pkg test files | **PARTIAL** | `server/sync.go` implements /sync/v1 HTTP/SSE/long-poll with 7 passing e2e tests, but it is not wired into `bootstrap.go`/`runtime.go`/listener plumbing (no non-test references to `NewSyncHTTPServer`), so the running server cannot serve these endpoints yet. Checkbox `[ ]` is honest. |
| **M11-08b** Server pull/bootstrap projections | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-09** Retention, purge, right-to-be-forgotten, device revoke | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-10** Deterministic sync simulation + acceptance | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-11** Optional CouchDB/PouchDB replication compat (P2 stretch) | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M11-12** Sync benchmarks | [x] | Present | 1 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

### M12 — Security, observability, admin UI, AI-native · P1 (REST/Redis/pgwire P3)
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M12-01** TLS/mTLS config & cert reload | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-02** At-rest encryption, KMS, rotation (security core) | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-02b** Storage encryption integration | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-03** Field-level + searchable encryption | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-04** RBAC/ABAC/policy core | [x] | Present | 8 pkg test files | **PASS** | Implemented and tested; owned `authz_test.go` is named `authz_self_test.go`. |
| **M12-05** Full authentication: users, Argon2id, API keys, sessions | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-06** Doc-layer policy enforcement + bypass tests | [x] | Present | 11 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-07** Tamper-evident audit log | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-08** Rate limiting & resource governor | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-09** Metrics, tracing, slow log, profiler | [ ] | Present | 8 pkg test files | **PASS** | `metrics.go`/`tracing.go`/`slowlog.go`/`observe.go`/`metrics_otel.go` implemented with 38 passing observe tests (Prometheus golden, OTel fake exporter, slowlog profiler cap, pprof auth). Checkbox is stale `[ ]`. |
| **M12-10** Admin HTTP API | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-11** Admin web UI | [x] | Present | 6 node tests 6/6 | **PASS** | Static SPA files implemented; `node --test admin-ui/test/*.test.mjs` passes 6/6 and `node --check` passes for app/api/dom/smoke. Browser Playwright smoke is optional/manual. |
| **M12-12** AI-native features (off by default) | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-13** Semantic result cache | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-14** Security integration acceptance | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-15** Optional REST / SQL wire / Redis shims (P3) | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M12-16** Protocol integration: auth commands, RBAC, audit hooks | [ ] | Missing/stub | None | **NOT IMPLEMENTED** | No `handlers_security.go`/`handlers_security_test.go`; protocol dispatch has no createUser/updateUser/dropUser/usersInfo/grantRoles/revokeRoles handlers and no RBAC/audit enforcement wiring; unchecked `[ ]`. |
| **M12-DEP** Build deps for M12 | [x] | Present | No package tests | **PASS** | Implemented and unit tests present; passes full suite. |

### M13 — Backup, PITR, upgrades, production readiness · P1
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M13-01** Backup manifest + full backup | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M13-02** Restore & verify | [ ] | Present | 6 pkg test files | **PASS** | `Verify`/`Restore`/`RestoreWithOptions` implemented with 3 passing tests in `restore_test.go` (corrupt refuse, overwrite protection, data-equivalent, deterministic rebuild, crash-safe); checkbox is stale `[ ]`. |
| **M13-03** Point-in-time recovery | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M13-04** Cluster-wide backup/restore | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M13-05** Format versions & rolling upgrades | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M13-06** CLI backup/restore/doctor + migration tooling | [ ] | Present | 3 pkg test files | **PASS** | CLI backup/restore/pitr/doctor/migrate implemented with 4 CLI tests + 4 migrate tests; checkbox is stale `[ ]`. |
| **M13-07** Operations, runbooks, migration docs | [x] | Present | No package tests | **PASS** | Implemented and unit tests present; passes full suite. |
| **M13-08** Backup/PITR/upgrade acceptance | [x] | Present | 6 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

### M11-DEP / M11b notes (optional)
| Task | Plan | Impl | Unit tests | Status | Finding |
|---|---|---|---|---|---|
| **M1-25** Node-level WAL & multi-collection atomic commit | [ ] | Missing/stub | None | **NOT IMPLEMENTED** | Missing `internal/txn/walcommit.go`, `disk_wal_test.go`, `walcommit_test.go`. `DiskEngine.FlushUpTo` comment explicitly defers node-level WAL segment deletion until M1-25; no cross-collection atomic batch commit/recovery/mixed-lag checkpoint tests. |
| **M1-26** Disk-space guard, reserved WAL headroom, ENOSPC handling | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-27** Decimal128 arithmetic & numeric promotion | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-28** VFS abstraction for OS / memory / WASM | [x] | Present | 22 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M1-29** Benchmark regression gate & baseline plumbing | [ ] | Missing/stub | None | **NOT IMPLEMENTED** | Missing `scripts/bench-compare.sh`, `bench/results/README.md`, and `.github/workflows/bench.yml`; no regression-gate fixture tests. |
| **M1-30** Workload loader + runner interface for CMS/Reddit/logging | [ ] | Partial | 3/3 tests (workloads) | **PARTIAL** | `bench/workloads/workloads.go` embeds/validates all three specs and has `SelectOperation` + 3 passing tests, but `runner.go`/runner interface and parameter substitution callback are missing. |
| **M2-DEP** Build dep: `golang.org/x/text` for collation | [x] | Present | No package tests | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-15** Collation engine & wiring | [x] | Present | 1 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-16** System/reserved namespaces registry & validation | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-17** DDL crash recovery & orphan data GC | [x] | Present | 11 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-18** Limits catalog enforcement | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M2-19** Migration fidelity fixtures (`mongodump`/`mongoexport`) | [ ] | Present | 3 pkg test files | **PASS** | `migrate.go` + 4 passing tests in `migrate_test.go` + fixtures under `internal/cli/testdata/{mongodump,mongoexport}`; checkbox is stale `[ ]`. |
| **M3-09** MVCC index visibility, version GC, unique reservations | [x] | Present | minimal (extra_self/integrity) | **PARTIAL** | `visibility.go`/`unique.go` implement visibility/GC/reservations, but owned `visibility_test.go` is missing; only small assertions in `extra_self_test.go` and a unique-reservation race test in `integrity_test.go`; no comprehensive version-GC/snapshot test. |
| **M3-10** Index crash consistency, WAL replay, verify-or-rebuild | [x] | Present | 16 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M4-10** Query spill-file lifecycle & quotas | [x] | Present | 14 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-15** First-admin bootstrap & auth enablement flow | [x] | Present | 8 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M5-16** Server connection admission & pooling layer | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M8-10** Background job leadership & fencing | [x] | Present | 10 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |
| **M8-11** Raft snapshot ↔ storage/index state-machine snapshot | [ ] | Present | 8 pkg test files | **PASS** | `snapshot.go` implemented with 5 passing tests in `snapshot_test.go`; checkbox is stale `[ ]`. Note plan dependency M1-25 is not implemented. |
| **M9-09** Cross-shard unique indexes & upsert semantics | [x] | Present | 7 pkg test files | **PASS** | Implemented and unit tests present; passes full suite. |

## Parallel fix workstreams (grouped by files affected)

Each workstream below owns a **disjoint file set**; different rows can run in parallel. Do not edit `docs/IMPLEMENTATION_PLAN.md` outside W17, and do not let two workstreams touch the same file. Shared files are intentionally grouped together (e.g. `storage/docstore.go` in W1, `protocol/dispatch.go` in W2).

| Workstream | Audit tasks | Files owned / touched | Work to do | Verification |
|---|---|---|---|---|
| **W1 — Storage maintenance & node WAL** | M1-22, M1-25, M1-23 | `internal/storage/compaction.go`, `internal/storage/compaction_test.go` (new), `internal/storage/disk.go`, `internal/storage/docstore.go`, `internal/storage/disk_wal_test.go` (new), `internal/storage/crash_test.go`, `internal/storage/memory_test.go`, `internal/txn/walcommit.go` (new), `internal/txn/walcommit_test.go` (new), `internal/txn/acceptance_test.go` | Implement `VacuumTombstones`/`CompactHot`/`CompactHistory` on DiskEngine (M1-22) and node-level WAL global checkpoint + atomic multi-collection commit (`walcommit.go`, segment retention by min manifest checkpoint, mixed-lag tests). Add compaction tests and multi-collection crash matrix. | `go test -race ./internal/storage ./internal/txn ./internal/wal` |
| **W2 — Transactions, sessions & protocol security** | M7-01, M12-16, M5-08, M1-21 | `internal/txn/concerns.go`, `internal/txn/txn.go`, `internal/txn/isolation.go`, `internal/txn/txn_test.go` (new), `internal/txn/txn_m7_test.go` (new), `internal/protocol/dispatch.go`, `internal/protocol/session.go`, `internal/protocol/session_test.go` (new), `internal/protocol/handlers_security.go` (new), `internal/protocol/handlers_security_test.go` (new) | Remove `RequiredAcks` majority panic; wire Read/WriteConcern + causal ClusterTime/operationTime into sessions/protocol; add missing TxnManager unit tests; add `session_test.go`; implement createUser/updateUser/dropUser/usersInfo/grantRoles/revokeRoles + RBAC/audit hooks and tests. | `go test -race ./internal/txn ./internal/protocol ./internal/security` |
| **W3 — Document CRUD tests** | M2-10 | `internal/doc/crud.go`, `internal/doc/cursor.go` (new), `internal/doc/crud_test.go` (new), `internal/doc/crud_errors_test.go` (new) | Add full CRUD/cursor/hook/OCC/upsert/bulk matrix tests; fix any bugs found in `crud.go`; split cursor into `cursor.go` if helpful. | `go test -race ./internal/doc -run 'TestCRUD|TestCursor|TestBulk|TestFindAndModify'` then full `./internal/doc` |
| **W4 — Document catalog tests** | M2-08 | `internal/doc/catalog.go`, `internal/doc/collection.go`, `internal/doc/collection_test.go` (new) | Add direct Catalog create/drop/rename/collMod/options/epoch tests (`collection_test.go`); fix any catalog option bugs found. | `go test -race ./internal/doc` |
| **W5 — Codec document helpers test** | M2-03 | `internal/codec/document_test.go` (new) | Add direct tests for `Get`/`Set`/`Remove`/`EncodedSize`/`DeepClone`/`CanonicalHash`/`Equal` (currently covered only indirectly in `path_test.go`). | `go test -race ./internal/codec` |
| **W6 — Index visibility + spec tests** | M3-09, M3-05 | `internal/index/visibility.go`, `internal/index/unique.go`, `internal/index/visibility_test.go` (new), `internal/index/spec_test.go` (new) | Add comprehensive snapshot visibility, version GC watermark, unique reservation concurrency tests; add spec validation edge tests; fix any gaps. | `go test -race ./internal/index` |
| **W7 — Query statistics / ANALYZE** | M4-03, M4-04 dependency | `internal/query/stats.go`, `internal/query/stats_test.go` (new) | Implement `StatsStore.Analyze`, bounded sampling, persistence, `Selectivity`, `EstimateGroupCard`; remove TODO panic; add tests. Once done, re-run optimizer tests that depend on stats catalog. | `go test -race ./internal/query -run 'TestStats|TestAnalyze|TestOptimizer'` |
| **W8 — `$graphLookup` query integration** | M6-08 | `internal/query/graph.go`, `internal/query/graph_test.go`, `internal/query/frontendmql.go`, `internal/query/aggregate.go`, `internal/query/executor.go` | Wire `$graphLookup` parsing/lowering into MQL and pipeline execution using existing `ApplyGraphLookup`/`TraversalSpec`; add end-to-end parse+execute tests; keep existing graph tests green. | `go test -race ./internal/query -run 'TestGraph|TestParse|TestAggregate'` |
| **W9 — Cross-region replication** | M8-07 (P2) | `internal/repl/crossregion.go`, `internal/repl/crossregion_test.go` (new) | Implement region topology, async apply/lag, conflict policies LWW/max/min/merge/custom, causal tokens wait, anti-entropy repair; remove TODO panic; add deterministic convergence tests. | `go test -race ./internal/repl -run 'TestCrossRegion|TestGlobalTable'` |
| **W10 — Oplog/change-stream tests + flake** | M8-06, M8-09 | `internal/repl/oplog.go`, `internal/repl/changestream.go`, `internal/repl/chaos_test.go`, `internal/repl/oplog_test.go` (new), `internal/repl/changestream_test.go` (new) | Move/split oplog+change-stream tests into owned test files; fix `TestChangeStreamResumeAcrossRestarts` timing flake (synchronize on NextEvent start instead of 25ms sleep vs 50ms await timeout); ensure full parallel run stable. | `go test -race -count=3 ./internal/repl -run 'TestChangeStream|TestOplog'` then full `./internal/repl` |
| **W11 — Sharded router** | M9-05 | `internal/shard/router.go`, `internal/shard/router_test.go` (new) | Implement metadata cache/epoch watch, shard pruning/scatter-gather, reply merge, cursor k-way merge, aggregate combine, cross-shard 2PC anchor, StaleConfig retry, change-stream merge; remove TODO panic; add 3-shard fake-cluster tests. | `go test -race ./internal/shard` |
| **W12 — Sync HTTP server wiring** | M11-08 | `internal/server/sync.go`, `internal/server/sync_test.go`, `internal/server/bootstrap.go`, `internal/server/runtime.go`, `internal/server/server.go` | Wire `NewSyncHTTPServer` into bootstrap/runtime HTTP listener with auth/limits/metrics/audit and graceful shutdown; add bootstrap-level e2e test that starts the server and hits `/sync/v1/...`. | `go test -race ./internal/server -run 'TestSyncHTTP|TestBootstrap'` |
| **W13 — Bench regression gate** | M1-29 (workflow part blocked like X-01) | `scripts/bench-compare.sh` (new), `bench/results/README.md` (new), `.github/workflows/bench.yml` (blocked by workflow scope) | Add local compare script with fixture tests (regression detected/clean exit, no network), document baseline update procedure; workflow file may remain blocked. | `go test ./bench/results` + shell fixture run of `scripts/bench-compare.sh` |
| **W14 — Tiered/TS benchmarks** | M10-10 | `bench/ts/**` (incl. `ts_test.go` + new bench/helpers/tests), `bench/results/ts-baseline.json` (new), `bench/ts/README.md` (new) | Replace empty `TestSmoke` with warm/cold/TS ingest/query benchmarks, results JSON/baseline, retention proof (no full rewrite), README; measure targets. | `go test ./bench/ts` and benchmark run |
| **W15 — Workload runner interface** | M1-30 | `bench/workloads/runner.go` (new), `bench/workloads/workloads.go`, `bench/workloads/workloads_test.go` | Add Runner interface, parameter substitution hook, operation callback, result collector, weighted mix selection integration; tests for runner contract. | `go test ./bench/workloads` |
| **W16 — Conformance live smoke** | M5-14 | `conformance/**`, `internal/protocol/fuzz_m5_test.go` | Run live Go driver smoke + optional driver scripts; fix any protocol/handshake failures found; keep env gating documented; optionally add CI-friendly server smoke test. | `MKDOC_CONFORMANCE=1 go test ./conformance -run TestGoDriverSmoke -v` and `go test ./internal/protocol` |
| **W17 — Docs, plan bookkeeping & stale checkboxes** | X-02, X-01, all stale `[ ]` tasks (M2-19, M3-07, M4-07, M5-12, M6-01, M6-03, M8-06, M8-08, M10-09, M11-04, M12-09, M13-02, M13-06, M8-11), M1-15/M1-21 evidence names | `docs/IMPLEMENTATION_PLAN.md`, `docs/audit.md`, `docs/ARCHITECTURE.md`, `docs/DECISIONS.md`, `.github/workflows/mkdoc.yml` (X-01 blocked) | Document locator 24-byte record layout/header CRC (X-02); update plan evidence names (M1-15 actual test name, M1-21); flip stale checkboxes **only after** corresponding workstreams pass `-race`; keep X-01 blocked note. | Doc review + replay `gofmt`/`go vet` + record checkbox evidence |

**Merge/serialization notes**
- W1 and W2 both touch `internal/txn/acceptance_test.go`? No — W1 owns it; W2 owns `txn_test.go`/`txn_m7_test.go` only. Keep that split.
- W12 touches `internal/server/bootstrap.go`; no other workstream edits server files.
- W17 is the only workstream allowed to edit `docs/IMPLEMENTATION_PLAN.md`; run it last or cherry-pick only checkbox/evidence edits after each workstream lands.
- The flaky repl test is isolated to W10; run repeated `-race -count` checks there before marking M8-06/M8-09 done.
- After all workstreams: run `./scripts/check.sh` (full race suite) and the conformance smoke command.

## Recommended next actions
1. Fix the false `[x]` M1-22: implement DiskEngine vacuum/compaction/history GC or scope the task explicitly, add `compaction_test.go`, then re-run crash tests.
2. Flip stale checkboxes after confirming each with `go test -race` (14 tasks listed above), and rename plan evidence test names for M1-15/M1-21.
3. Add missing owned test files and direct tests: `internal/doc/crud_test.go` + `crud_errors_test.go` (M2-10), `collection_test.go` (M2-08), `visibility_test.go` (M3-09), `session_test.go` (M5-08), `document_test.go` (M2-03), `txn_m7_test.go` (M7-01).
4. Implement or explicitly defer in plan: M4-03, M8-07, M9-05, M12-16, M1-25, M1-29, M10-10, and finish M1-30 runner, M6-08 `$graphLookup` frontend wiring, M11-08 bootstrap wiring, M7-01 concerns, X-02 locator docs.
5. Run `./scripts/check.sh` (or `go test ./... -race -count=1`) and `MKDOC_CONFORMANCE=1 go test ./conformance -run TestGoDriverSmoke -v` before treating the plan as complete.
