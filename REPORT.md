# Methodology Test Report — Change 001 (`mkddb` v0)

> **Historical snapshot (Change 001).** This report records an earlier methodology run.
> `.world/` runtime/evidence artifacts and the external `../spec/...` documents referenced
> below are not included in this repository. For current setup and onboarding see
> [README.md](README.md), [ONBOARDING.md](ONBOARDING.md), and [install.md](install.md).

**Non-canonical summary.** Canonical workflow state lives in the append-only ledger at `.world/ledger.sqlite` (gitignored runtime state) and immutable evidence at `.world/evidence/`; this report summarizes what happened and maps the methodology criteria to results and gaps.

## 1. Outcome

- **Project:** `mkddb` v0 — a new fixed-width SQL database with MySQL-flavored syntax, implemented in Go 1.26.3 using **only the Go standard library**.
- **Methodology slice exercised:** Phase 0 (constitution) → Phase 1 (kernel) → Phase 2 (manual IdeaFSM/ChangeFSM) → Phase 3 (evidence store) → Phase 4 (deterministic validators) + local Phase 5 chokepoint (local git + protected paths).
- **Final canonical state:** `change_001` = **`ReadyForDeployment` v9**; `idea_001` = **`Accepted` v3**. **Not `Closed`** — deployment controller and reconciler were deliberately deferred per the approved scope.
- **Ledger verification:** `worldd verify` passes: `{ "ok": true, "events": 12, "entities": 2, "law_version": "law-v1", "guard_set_hash": "9c84b79f..." }`.
- **Rejected diagnostics:** 2 rejected proposals recorded in `rejected_proposals` with **zero canonical events appended**:
  - LLM actor attempting `ApproveReview` → rejected (`LLM actor may not append canonical events`).
  - Illegal `CloseChange` from `Reviewing` → rejected (`illegal transition`).
- **Benchmark:** all AC-006/007/008 checks passed against Docker `mysql:8.4` (server 8.4.13): point lookup p50 **405.6×** faster, full scan **29.1×** faster, bulk load **8.3×** faster, dedicated datadir footprint **0.269×** (smaller).
- **Human review gate:** human approval of the bound review packet (an external historical artifact, not included in this repository; sha256 `436bd3aa...`) was explicit before `ApproveReview`; review packet hashes and verification evidence hash are bound in the event payloads.

## 2. What was built

### Methodology kernel (`worldd`) and evidence
- `migrations/001_events.sql`: methodology §6.2 append-only SQLite WAL ledger schema + `rejected_proposals` (§6.6).
- `internal/world/`: typed FSM registry (`law-v1`), canonical event hashing (`sha256("world-event-v1\n" || canonical_json)`), per-entity + global hash chains, `BEGIN IMMEDIATE` atomic append, idempotency, expected-version concurrency, guards, separation of duties, rejected-proposal diagnostics, replay/verify.
- `internal/evidence/`: content-addressed immutable evidence store (`sha256`), structured records per methodology §7.2, self-digest verification, freshness checks.
- `cmd/worldd`: `init`, `apply`, `state`, `ledger`, `verify`.
- `cmd/worldci`: deterministic validator runner; runs the 11-validator bundle, stores log blobs + evidence records bound to commit/diff/artifact hashes, writes manifest `.world/runs/worldci-9c83394.json`.

### `mkddb` database
- **Files:** `internal/mkddb/` (types, schema, row encoding, WAL, table, mmap reads, hash index, catalog, SQL parser/planner/executor, CSV import, fast predicate), `cmd/mkddb` CLI/REPL/import, `cmd/mkbench` benchmark harness, `bench/` generator + helper scripts.
- **Fixed-width format:** 4 KiB `.fdb` header, packed fixed-width rows, `row_width = 1 status + ceil(cols/8) null bitmap + Σ width`, `offset(slot) = 4096 + slot * row_width`; integer PK aliases `slot = id - 1`; `.fdb` size exactly `4096 + slot_count * row_width`.
- **Types:** BOOL/TINYINT/SMALLINT/INT/BIGINT/FLOAT/DOUBLE/DECIMAL(p,s)/DATE/DATETIME/CHAR(n)/VARCHAR(n)/BINARY(n)/VARBINARY(n); strict inline fixed slots, oversized values rejected (no overflow).
- **SQL surface:** MySQL-flavored `CREATE TABLE`/`DROP TABLE`/`INSERT`/`SELECT` (`WHERE`, `AND/OR/NOT`, comparisons, `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, `LIMIT/OFFSET`, `COUNT(*)`)/`UPDATE`/`DELETE`/`EXPLAIN`, prepared `?` parameters via Go API. No joins/subqueries/wire protocol/daemon at Change 001 (documented non-goals; a basic wire server was added post-verification in §9).
- **Durability:** per-table CRC32C WAL with `BEGIN/ROW/COMMIT/ABORT`, full-row after-images, fsync on commit, chunked apply to `.fdb`, recovery drops corrupt/uncommitted tail and replays committed rows, checkpoint on close.
- **Performance engineering:** direct offset math, read-only mmap with `ReadAt` fallback and one row read per point lookup, compiled fast WHERE predicates, chunked WAL apply, allocation-free row/frame buffers for bulk CSV import, fixed-width open-addressing hash index for non-rowid PK/UNIQUE.
- **Dependency boundary:** `cmd/mkddb` imports **only Go stdlib + own packages** (verified by `dependencies` validator `go list -deps` check). SQLite (`modernc.org/sqlite`) is used **only** by the methodology ledger (`cmd/worldd`/`cmd/worldci`), as mandated by methodology §2.2/§6.2. `go-sql-driver/mysql` was benchmark-only at Change 001; post-verification it is also used by the wire-protocol integration tests (§9), still never linked into `cmd/mkddb`.

## 3. Workflow trace (canonical events, all verified)

| Entity | v | Event | From → To | Event hash (prefix) |
|---|---|---|---|---|
| idea_001 | 1 | CaptureIdea | None → Captured | `75fdd82be011` |
| idea_001 | 2 | ClarifyIdea | Captured → Clarifying | `0712aaf30b4e` |
| idea_001 | 3 | AcceptIdea | Clarifying → Accepted | `01cceb044c62` |
| change_001 | 1 | ProposeChange | None → Proposed | `6bd4b62494fd` |
| change_001 | 2 | LockSpec | Proposed → SpecLocked | `2259558667ff` |
| change_001 | 3 | LockAcceptanceCriteria | SpecLocked → AcceptanceLocked | `d7be1b269f92` |
| change_001 | 4 | BeginImplementation | AcceptanceLocked → Implementing | `709b1011fe43` |
| change_001 | 5 | SubmitForVerification | Implementing → Verifying | `086d7b834bdc` |
| change_001 | 6 | VerificationPassed | Verifying → Verified | `01e11b69258b` |
| change_001 | 7 | RequestReview | Verified → Reviewing | `ff45083ec665` |
| change_001 | 8 | ApproveReview | Reviewing → Reviewed | `c9855783fcc4` |
| change_001 | 9 | RequestDeploy | Reviewed → ReadyForDeployment | `ad64c94f78f9` |

Bound anchors: base commit `main` `81aaf0ed4886d36a9dfafb7290ef81b1fb64278a`; change commit `change-001-fixdb` `9c8339450297b89a7bea27154344e1d36e3bf4b6`; diff hash `16950234...`; artifact hash `0ec69e95...`; spec hash `77d3407e...`; AC hash `1117f24b...`; review packet hash `436bd3aa...`.

## 4. Deterministic validator evidence (worldci manifest `.world/runs/worldci-9c83394.json`)

All 11 validators passed at entity version 5, bound to the change commit/diff/artifact:

`gofmt`, `govet`, `gobuild`, `gotest`, `acceptance`, `dependencies`, `stacklaw`, `templates` (explicit v0 pass/no templates), `protected_paths`, `artifact_hash`, `benchmark`.

Evidence records (id / sha256 prefix): `ev_2907696d78289b2c`, `ev_7977b463bdb50640`, `ev_db8d7ad532f96cf9`, `ev_cc0fa517462f657a`, `ev_87e0ecfb4048322b`, `ev_c16cb893738a680c`, `ev_f0bc3e5f25c9a32b`, `ev_e5c1d1af881178a6`, `ev_0abe7193dcf209f0`, `ev_cec77d9d2c6af6bc`, `ev_2f95b53d6628c1e0`. Full hashes and logs are in the manifest, the review packet, and `.world/evidence/`.

## 5. Benchmark results (AC-006 / AC-007 / AC-008)

**Setup:** 1,000,000 deterministic rows, seed 42, shared CSV (59,003,138 bytes), warm page cache, same machine. Mkddb measured in-process through prepared Go API; baseline **Docker `mysql:8.4` (MySQL 8.4.13, InnoDB defaults)** measured through `go-sql-driver/mysql` over TCP. Full details were recorded in the local (gitignored, not shipped) `.world/bench/results.json` and the external Change 001 review packet (not included in this repository).

| Metric | mkddb | MySQL 8.4.13 baseline | Result |
|---|---:|---:|---|
| Point lookup p50 (20,000 random ids) | 2.10 µs | 853.47 µs | **405.6× faster** (target ≥ 5×) PASS |
| Point lookup p99 | 8.93 µs | 2,363.63 µs | **≤ 500 µs** PASS |
| `COUNT(*) WHERE score > 0.5` | 0.0194 s | 0.5645 s | **29.1× faster** (target ≥ 2×) PASS |
| Bulk CSV load 1M rows | 0.6666 s | 5.5461 s | **8.32× faster** (target ≥ 2×) PASS |
| Database footprint | 126,005,372 B dir | 469,171,759 B dedicated datadir | **0.2686×** (target ≤ 0.5×) PASS |
| `.fdb` exact row math | 126,004,096 B | — | = 4096 + 1,000,000 × 126 PASS |
| Binary size / deps | 4,078,992 B, stdlib-only | — | ≤ 10 MB PASS |
| Startup / max RSS | 5.59 ms / 2,580 KiB | — | recorded |

**Honesty notes:** The MySQL baseline includes TCP/client driver overhead into a Docker container on macOS; mkddb is in-process. The dedicated-datadir footprint includes MySQL's system tables/redo/undo files (~200 MB base), not just table data. Both sides received identical CSV data and warm-cache treatment. Claims are scoped to this workload/schema; they are not a universal "all SQL faster than MySQL" claim.

## 6. Acceptance criteria status

| AC | Status | Evidence / notes |
|---|---|---|
| AC-001 fixed math/file size/type round-trip | PASS | `TestRowWidthFormula`, `TestFileSizeFormula`, `TestTypeRoundTrip`; benchmark exact `.fdb` formula |
| AC-002 direct jump / one read / EXPLAIN | PASS | `TestDirectJumpSingleRead` instrumented hook (1 read at `4096 + 41*row_width`), `TestExplainPointLookup` |
| AC-003 strict fixed slots/NULL/status | PASS | `TestOversizeRejectedNoMutation`, `TestNullHandling`, `TestStatusTransitions`, `TestTypeRoundTrip` |
| AC-004 SQL subset semantics | PASS | `TestSQLAcceptanceSuite`, `TestUnsupportedSQLRejected`, `TestImportCSVAndRollback` |
| AC-005 WAL durability/recovery | PASS | `TestWALRecoveryTruncatedTail`, `TestWALRecoveryCorruptTail`, `TestUncommittedInvisible`, `TestHeaderCorruptionDetected`, import rollback test |
| AC-006 speed thresholds | PASS | benchmark validator evidence (`ev_2f95b53d6628c1e0`), numbers above |
| AC-007 footprint threshold | PASS | benchmark evidence; dir ratio 0.2686; `.fdb` exact formula |
| AC-008 lean/cheap | PASS | `dependencies` + `artifact_hash` + benchmark; binary 4.08 MB, stdlib-only, measured startup/RSS |
| AC-009 kernel correctness | PASS | `go test ./internal/world` (invalid transition, stale version, tamper, missing/stale evidence, failed validator, LLM/self-approval, concurrent apply, idempotency, replay, evidence-store tamper) + 2 rejected CLI proposals |
| AC-010 methodology workflow | PASS | 12 verified events; `worldd verify` OK; review packet + manifest + this report; final state `ReadyForDeployment`, **not `Closed`** |

## 7. Methodology conformance and gaps

**Exercised:** Phase 0 constitution (`WORLD.md`, pinned stack, roles, states/events/guards, risk tiers, DoD, correction/exception/amendment policy, protected paths); Phase 1 kernel (`Apply`, hash chains, projections, verify, CLI); Phase 2 manual `IdeaFSM`/`ChangeFSM` incl. loop-back support and guard tests; Phase 3 content-addressed evidence + freshness/binding; Phase 4 deterministic validators; local Phase 5 git/protected-paths chokepoint and CI-runner evidence.

**Deferred / not claimed:**
- HTMX UI (Phases 6–7), deployment controller (Phase 8), reconciler (Phase 9), LLM proposal adapter (Phase 10), repair loop (Phase 11), IncidentFSM/ExceptionFSM/AmendmentFSM (Phase 12).
- `Closed` is unreachable in this slice by design (no deployment/confirmation/reconciliation). Change 001 stops at `ReadyForDeployment`; AC-010 checks this explicitly.
- Actor identity is asserted via local `policies/roles.json`, not cryptographically authenticated; the local `ci:local-runner` simulates a trusted CI runner; no remote CI or external chain anchoring. These are known conformance gaps per methodology §3.1/§10.
- Exception/amendment paths are documented in `WORLD.md` but not implemented; protected paths were untouched by the change (validated by `protected_paths`).
- The benchmark fallback to local MariaDB 11.7.2 exists in code but was not needed (Docker MySQL 8.4.13 used).

## 8. Reproduce / inspect

From the repository root:

```bash
go test ./... -count=1
.world/bin/worldd verify --root . --db .world/ledger.sqlite
.world/bin/worldd state --root . --db .world/ledger.sqlite --entity-type change --entity-id change_001
.world/bin/worldd ledger --root . --db .world/ledger.sqlite --entity-type change --entity-id change_001
go build -o .world/bin/mkddb ./cmd/mkddb
.world/bin/mkddb --db .world/mkddb-demo --exec "CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(16), age INT)"
.world/bin/mkddb --db .world/mkddb-demo --exec "INSERT INTO t (name, age) VALUES ('alice', 30)"
.world/bin/mkddb --db .world/mkddb-demo --exec "SELECT name, age FROM t WHERE id = 1"
.world/bin/mkddb --db .world/mkddb-demo --exec "EXPLAIN SELECT name FROM t WHERE id = 1"
# Wire server (then connect from another terminal with a mysql client)
.world/bin/mkddb --db .world/mkddb-demo serve --listen 127.0.0.1:3306
bench/run.sh --root . --out .world/bench/results.json
```

Artifacts: the historical external review packet, spec, and acceptance criteria (not included in this repository), plus [WORLD.md](WORLD.md). Git: branch `change-001-fixdb`, base `main` commit `81aaf0e`, change commit `9c83394`.

## 9. Post-verification supplementary work (outside Change 001's frozen evidence)

> **Historical snapshot note:** Sections 1–8 record the frozen Change 001 evidence and are intentionally not updated; the addendum and bullets below describe later passes, with current status tracked in [HANDOFF.md](HANDOFF.md) and [HOW_IT_WORKS.md](HOW_IT_WORKS.md).

> **Addendum (later gap passes, 2026-12-27):** the bullets below record earlier snapshots. Later passes added fixed-width SQL support for `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/geometry as inline slots with explicit/default widths (no overflow sidecar), MySQL row-event binlog dump/decode/replica apply + GTID/semi-sync, Group Replication/InnoDB Cluster metadata surface, CJK charset tables, tablespaces, `mysql.*`/`sys` schemas, XA, `LOAD DATA`, query attributes, zstd compressed-block encoding, real `performance_schema` instrumentation, KV sharding/incremental rehash/skiplist/listpacks/Lua 5.1/blocking commands/cluster topology, and the extended differential corpus (now 243 statements, 243/243 passing). Latest syntax execution-smoke rerun (post geometry/regexp parity fixes): **1,518 executed + 27 expected parity errors / 1,614** (69 synthetic-fixture failures; `testdata/mysql_syntax/results.json` and [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) refreshed 2026-12-28). A later row-reclamation pass added `backfill_row` (global/PERSIST, CLI `--backfill-row`, per-table `BACKFILL_ROW` option, persisted `.fdb` header free cursor) and `TRUNCATEROW`/`truncaterow_on_compact` (row/ID compaction with FK remap, `.fdb` truncation, CLI/SQL/admin Settings/Table settings), with fixed-width proofs in `backfill_truncaterow_test.go`. See [HANDOFF.md](HANDOFF.md) for the current state. Historical fixed-width/type-rejection, single-writer, and 1,523/1,545 smoke statements in the bullets below are superseded.

- **External MySQL syntax corpus:** vendored Vitess `go/vt/sqlparser/parse_test.go` at commit `f86cb7d25683c9b94b185552301cd03fee6dc5c1` (Apache-2.0) with provenance in `testdata/mysql_syntax/SOURCE.md`; 1,614 valid + 65 invalid MySQL statements. Runner in `cmd/mysqlsyntax`.
- **Syntax conformance result:** **1,614/1,614 valid statements parsed (100%) and 65/65 invalid statements rejected (100%)** on the Vitess corpus, locked in by `TestVitessCorpusConformance` in `cmd/mysqlsyntax`. Execution smoke (synthetic-schema executable check, not a MySQL result oracle) improved from 64/1,614 to **1,523/1,614** after the execution-compatibility work below. The 91 remaining smoke failures are mostly intentional fixed-width type rejections (42) and parser-only cases lacking schema/FROM context (35 unknown column/table refs, 6 INSERT value/type mismatches, 4 column-less CREATE TABLE, 4 other parser-only cases). Full results and breakdown in [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) and `testdata/mysql_syntax/results.json`.
- **Docs added:** [install.md](install.md) (install, usage, internals) and [WHYUS.md](WHYUS.md) (measured performance/size/cost rationale and trade-offs). These were added after the `ReadyForDeployment` workflow evidence and do not alter the Change 001 bound commit `9c83394` or ledger state.
- **Product rename:** the product/CLI/binary/active docs were renamed from `fixdb` to `mkddb` (benchmark command `cmd/mkbench`), with Go packages moved to `internal/mkddb` and `cmd/mkddb`. Historical Change 001 bound artifacts (the external fixdb spec/review artifacts, `WORLD.md`, branch `change-001-fixdb`, old commits/evidence) retain the historical `fixdb` name and are unchanged; active docs note that rename.
- **MySQL wire-protocol milestone:** added `internal/mkddb/mysqlwire` and `mkddb --db DIR serve [--listen HOST:PORT]` (default `127.0.0.1:3306`). Implements MySQL handshake v10 + `mysql_native_password` response parsing (any username/password accepted; plaintext, no TLS), `COM_QUERY` text result sets, `COM_STMT_PREPARE`/`COM_STMT_EXECUTE` binary result sets with `?` params, `COM_PING`/`COM_INIT_DB`/`COM_FIELD_LIST`/`COM_STMT_CLOSE`/`COM_STMT_RESET`/`COM_RESET_CONNECTION`/`COM_STATISTICS`/`COM_QUIT`, and routes the expanded SQL/DDL/DML/admin/transaction surface through the engine. Verified by `go test ./internal/mkddb/mysqlwire` (including `-race`) against the real `go-sql-driver/mysql` driver plus raw protocol tests (`server_test.go`, `protocol_test.go`): prepared statement reuse, binary `[]byte` params, `Begin`/`Commit`/`Rollback`, joins+`GROUP BY`/`HAVING`, `ALTER TABLE`, views, routines/CALL, transaction rollback/commit, SHOW/SET/USE, DDL/DML, and error boundaries. Manually verified with the local MariaDB 11.7.2 `mysql` CLI 15.2 and `mysqladmin ping` over TCP (joins + aggregates, ALTER defaults, transaction rollback, views, SHOW CREATE TABLE, and rejection of `TEXT`/`LOAD DATA`).
- **Execution compatibility expansion:** added a fixed-width relational engine (`relational.go`, `funceval.go`, `scalarfuncs.go`, `window.go`, `json_table.go`) covering joins (`INNER/LEFT/RIGHT/CROSS/NATURAL/USING`, aliases), derived/lateral tables, recursive CTEs, scalar/`IN`/`EXISTS`/`ANY`/`ALL` subqueries, `UNION`/`INTERSECT`/`EXCEPT`, `GROUP BY`/`HAVING`/aggregates, `DISTINCT`, window functions, broad scalar/JSON/date/string/numeric/WKT geometry helper library, `JSON_VALUE`/`JSON_TABLE`, quoted identifiers with spaces/dots. Added DDL/DML/admin support: broadened fixed-width type mappings (`MEDIUMINT`, `YEAR`, `TIME`, `FLOAT4/8`, aliases), defaults/generated columns/`ON UPDATE`/`CHECK`, composite PK/UNIQUE, FK enforcement, `ALTER TABLE` (`ADD/DROP/MODIFY/CHANGE/RENAME COLUMN`, constraints/indexes/defaults, rename table, metadata/partition no-ops), `CREATE/DROP INDEX`, persistent views (`CREATE/ALTER/DROP VIEW`), `TRUNCATE`, atomic multi-table `RENAME TABLE`, general `INSERT`/`SELECT`/`SET`/`REPLACE`/`ON DUPLICATE KEY UPDATE`, joined/multi-table `UPDATE`/`DELETE` with order/limit/subqueries, and required live-row filtering in generic scans. Added single-writer undo transactions (`BEGIN`/`COMMIT`/`ROLLBACK`, savepoints, WAL-backed row undo, index rebuild on rollback, DDL implicit commit), persistent routines with simple `CALL`, SQL-level `PREPARE`/`EXECUTE`/`DEALLOCATE`, `SET @var`, `DO`, and broader `SHOW`/`DESCRIBE`/admin handling (`admin_sql.go`, `admin_exec.go`, `transaction.go`, `dml_general.go`, `dml_update_delete.go`, `views.go`, `routines.go`, `prepare_sql.go`, `alter_impl.go`, `index_sql.go`). New tests in `internal/mkddb/relational_test.go` and `ddl_dml_test.go`; all `gofmt`, `go vet`, `go build`, `go test ./...`, and wire race tests pass. Still not a fully certified drop-in: complex stored-routine procedural bodies, full partition/DDL semantic parity/result-coercion/collation edge cases, `LOAD DATA`, full SQL-level prepared statements, multi-writer MVCC isolation/connection-drop rollback, TLS/auth verification, and remaining wire protocol features are incomplete; variable-length storage remains intentionally rejected.
- **Fixed-width boundary held:** variable-length storage was deliberately not added. `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/`GEOMETRY` column types and oversized fixed-slot values are rejected (42 of the 91 remaining execution-smoke failures are these intentional type rejections); `VARCHAR(n)`/`VARBINARY(n)` remain fixed `n`-byte inline slots. Scalar WKT geometry helpers operate on strings only; geometry columns are not storable. The wire server exposes the same fixed-width engine and returns MySQL `ERR` packets for parsed-but-unsupported execution; execution smoke is now 1,523/1,614, still a broad-compatibility milestone rather than a certified full drop-in. Docs updated: [install.md](install.md) (wire-server section, expanded SQL surface, transactions, types, tests, limits), [WHYUS.md](WHYUS.md) (scope/trade-offs updated), [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) (§1/§5–§6 and files table updated).
