# mkddb handoff / full context breakdown

Snapshot taken: **2026-12-27** after the post-handoff compatibility pass and the
fixed-width text-family pass; **resolved and re-verified 2026-12-28** in
`/Users/ryanwong/projects/world_model/methodology/playground`

> **Working tree is uncommitted.** `git status --short` shows legacy `internal/fixdb`,
> `cmd/fixdb`, `cmd/fixbench` deleted; new untracked `internal/mkddb/`, `internal/mkadmin/`,
> `cmd/mkddb/`, `cmd/mkload/`, `cmd/mkbench/`, `cmd/mysqlcompat/`, new docs/tests/data;
> modified scripts/docs. Re-check `git status` / file mtimes before editing, and do not reset
> or overwrite another chat's work.

**Latest resolution pass (2026-12-28, race/parity residuals):**
- **Races fixed:** event scheduler warning/diagnostic locking + shared core event-loop lifecycle (`db.go`, `sqlmode.go`, `diagnostics.go`, `procedural.go`, `perf_schema.go`, `perf_instrument.go`, `loaddata.go`); kv clock hook atomic (`kv/store.go`); rediswire `nextConnID` atomic (`rediswire/server.go`, `ops_redis.go`); mysqlwire filtered-streaming test batches inserts and uses a longer deadline. `go test -race` on the four core packages (`internal/mkddb`, `kv`, `rediswire`, `mysqlwire`) passes.
- **Parser smoke restored:** geometry parity fixed — `0x...` literals decode to binary bytes and binary-string numeric coercion is big-endian (`query/expr.go`, `funceval.go`), `ST_GeomCollFromText` accepts MULTI*/GEOMETRYCOLLECTION, wrong-type WKT/WKB constructors return 3516/22S01, invalid GIS returns 3037/22023 (`scalarfuncs.go`, `spatial_srid.go`, wire/writecheck state maps). Harness classifies 27 expected MySQL-parity errors per ID (geometry/JSON-default/partition/routine/REGEXP match_type) with code+SQLSTATE; final smoke is **1,518 executed + 27 expected + 69 synthetic-fixture failures = 1,545 non-failing / 1,614** (baseline 1,545/69 restored); `testdata/mysql_syntax/results.json` regenerated.
- **ENUM/SET & system variables:** ENUM/SET ORDER BY/comparison/arithmetic/cast/aggregate/intermediate secondary indexes use ordinal/bitmask ordering (`enum.go`, `btree.go` encoding v2, `secondary_index.go`, planner/enum guards; MIN/MAX keep label compare as MySQL); `local_infile` and `performance_schema` reflect live server state (`SHOW VARIABLES` ON/OFF, `@@` 1/0), with corrected Boolean defaults/version/runtime strings.
- **Residual SQL/DDL/runtime:** Oracle-derived weight tables for all 18 CJK `_ci` collations + collation-aware REGEXP family; NO_DIR_IN_CREATE ignores DATA/INDEX DIRECTORY + path validation/SHOW CREATE/LIKE clearing; SQL SECURITY DEFINER/INVOKER privilege context with EXECUTE/definer/DDL/nested-body/view checks and routine-object grants; UDF external helper protocol/aggregate support + optional cgo `cmd/mkddb-udf` + library-keyed registry; general persisted plugin registry (auth/group plugins, unified metadata, group-var gating); embedded IANA timezone/DST support (`mysql.time_zone_*`, `CONVERT_TZ`, session/global `time_zone`, session-zone date/time functions); static partition pruning + MAXVALUE fix + real tablespace datafiles; optimizer hints (`MAX_EXECUTION_TIME`, `SET_VAR`, `JOIN_ORDER`/`NO_JOIN_REORDER`, index hints, `NO_SEMIJOIN`/`SEMIJOIN`), SQL resource groups, hash semi-join/correlated subquery caches; persisted group consensus log (`group_replication.log`, async writer, restart reload), multi-source channels (`SHOW REPLICATION CHANNELS`, display casing, per-channel server id, `replication_applier_status`), local Router/fencing protocol certification + env-gated real Router case; expanded `mysql.*`/`sys` virtual tables/views, `USE` virtual-schema unqualified resolution, offset-aware parser syntax errors and extended error/SQLSTATE catalog. See new tests: `enum_index_test.go`, `collation_cjk_test.go`, `regexp_test.go`, `directory_options_test.go`, `security_test.go`, `udf_helper_test.go`, `plugins_test.go`, `timezone_test.go`, `resourcegroup_test.go`, `partition_tablespace_test.go`, `replication_residual_test.go`, `virtual_catalog_test.go`, `mysqlwire/local_infile_var_test.go`, `mysqlwire/syntax_offset_test.go`, `cmd/mysqlreplcert/router_case.go`.
- **Honest residuals:** real external MySQL InnoDB Cluster/MySQL Router certificate remains env-gated (`MKDD_EXTERNAL_MYSQL_ROUTER_ADDR`; local Router/fencing model passes; historical external MySQL repl record 3/3 remains historical), simultaneous full-cluster restart bootstrap, per-partition datafiles (pruning/slot operations are implemented within the single fixed-width `.fdb`), native UDF `.so` ABI validation needs a real library, and exhaustive byte-for-byte MySQL error-message parity outside the mapped catalog.

**Previous pass (REALTEST engine fixes, 2026-12-28):** fixed the three gaps exposed by the
SaaS `REALTEST.md` smoke corpus: (1) `DATE`/`DATETIME` columns compared to string literals now
coerce on full-scan fast predicates (`fastpred.go`), the expression VM (`exprvm.go`), and the
legacy/relational evaluators (`eval.go`, `funceval.go`) including `BETWEEN`/`IN`/prepared
params; (2) unqualified SELECT aliases resolve in `GROUP BY` and ONLY_FULL_GROUP_BY validation
(`relational.go`, `sqlmode.go`); (3) `INSERT IGNORE` is now parsed (`query.Insert.Ignore`) and
skips duplicate-key rows in the general insert path, including composite PK/unique conflicts,
same-batch duplicates, auto-increment slot release, and single-column pending-index checks
(`dml_general.go`, `writecheck.go`). Regression tests: `internal/mkddb/realtest_fixes_test.go`.
The 1,000-statement smoke corpus runs 1000/1000 without errors on mkddb after the fixes.

**Previous pass (strict fixed-width text-family types):** `TEXT`/`TINYTEXT`/`MEDIUMTEXT`/
`LONGTEXT`, blob families, `JSON`, `ENUM`, `SET`, geometry subtypes, `LONG VARCHAR`/
`VARCHAR(MAX)` are supported as **strictly fixed-width inline columns** — no descriptors,
overflow pages or sidecar files. `TEXT(n)`/`BLOB(n)`/`JSON(n)`/geometry `(n)` set the exact
fixed slot width (1..16,777,216); defaults are 255 for `TINY*` and 65,535 otherwise; `ENUM`
width = longest label bytes; `SET` width = comma-joined member bytes. Values are zero-padded
inline; decoded values trim trailing NUL padding; oversized values return 1406 (non-strict
`TEXT`/`BLOB` truncates with warning). Fixed widths flow through validation, JSON/ENUM/SET/
geometry canonicalization, charset/collation metadata, `information_schema`/`SHOW`, wire
protocol, fixed-width hash/B+tree indexes, binlog capture/encode/decode/replica apply,
DDL/ALTER/rebuild/backup/CSV import and FULLTEXT/SPATIAL indexes. `TestFixedWidthProofForTextFamily`
proves row-width math, exact `.fdb` size, raw inline offsets, oversize rejection without file
growth, and absence of `.ovf` files (previous overflow implementation removed). Also fixed
`X'...'`/`B'...'` literals to decode to binary bytes and updated docs.

**Table width optimizer CLI:** `mkddb --db DIR optimize [--table TABLE] [--apply] [--slack N] [--json]`
(dry-run by default) scans a table's live rows and shrinks fixed-width columns to the data
actually used: `CHAR`/`VARCHAR`/`BINARY`/`VARBINARY`/`TEXT`/`BLOB`/`JSON`/`GEOMETRY`
lengths become max observed/default byte length + optional slack, and integer columns downcast
to the smallest fitting `TINYINT`/`SMALLINT`/`INT`/`BIGINT` preserving `UNSIGNED`. `ENUM`/`SET`,
`AUTO_INCREMENT`, generated/on-update columns, fixed-width numerics/temporals and empty tables
are reported as skipped. `--apply` rebuilds via the table rebuild path (preserving rows and
metadata) and clears stale secondary-index sidecars/caches; implementation is `cmd/mkddb/optimize.go`
+ engine `internal/mkddb/width_optimize.go` (`DB.OptimizeTableWidths`); tests
`width_optimize_test.go`, `cmd/mkddb/optimize_test.go`; docs `WIDTH_OPTIMIZE.md`.

**Row backfill + `TRUNCATEROW` pass:**
- `backfill_row` global boolean server variable (default OFF; `SET GLOBAL`/`SET PERSIST` in
  `mysqld-auto.json`, `SHOW VARIABLES`, CLI `--backfill-row [on|off]`) plus per-table
  `Schema.BackfillRow` override via `CREATE TABLE ... BACKFILL_ROW=1|0`,
  `ALTER TABLE ... BACKFILL_ROW=1|0|DEFAULT`, `SHOW CREATE TABLE`, and admin Structure →
  **Table settings** / alter action `set_backfill_row`. When effective ON, INSERT/REPLACE/
  LOAD DATA/CSV import reuse the lowest `StatusDeleted`/`StatusEmpty` slot (`slotAllocator` in
  `internal/mkddb/slots.go`) before appending; rowid auto-increment IDs become `slot+1` (IDs
  can be reused), explicit integer IDs stay `slot=id-1`; deletes/rollbacks reset the cursor.
  Free-slot cursor hint persisted in `.fdb` header bytes `88..95` (uint64 LE, written at
  checkpoint/close, clamped on open; 4 KiB header/row math unchanged).
- `TRUNCATEROW TABLE t` / `TRUNCATEROW t` / `TRUNCATEROW(t)` / `TRUNCATEROW('t')`
  (`internal/mkddb/truncate_row.go`: `DB.TruncateRow`; implicit-commit DDL-like, DROP
  privilege) compacts live rows in slot order into `0..N-1`, renumbers rowid PKs `1..N`,
  remaps inbound/self FK columns (recursive propagation via rebuilt child tables), rebuilds
  indexes/caches/stale sidecars, and truncates `.fdb` to `4096 + N*row_width` (empty → 4096 B,
  dense → no-op; rejects temp/active-tx/read-only). CLI `mkddb --db DIR truncaterow
  [--table TABLE] [--json]` (`cmd/mkddb/truncaterow.go`); admin
  `POST /api/v1/tables/{name}/truncaterow`, alter action `truncaterow`, Structure button and
  slot stats (`mkadmin.TableStructure`); recursive `truncaterow_on_compact` global variable /
  `--truncaterow-on-compact` / `compact --truncaterow` runs it over all non-temp tables during
  `DB.Compact`/`COMPACT`.
- Admin global **Settings** page + `GET/POST /api/v1/settings`
  (`handlers_settings.go`, `mkadmin.GetGlobalSettings`/`SetGlobalSetting`, admin+write,
  optional `SET PERSIST`); `marshal`/query-cache/binlog/group-write/authz/perf mappings updated
  for `truncaterow`. Tests: `internal/mkddb/backfill_truncaterow_test.go`,
  `cmd/mkddb/truncaterow_test.go`, `internal/mkadmin/http/settings_truncaterow_test.go`.
  Docs updated: `WIDTH_OPTIMIZE.md`, `HOW_IT_WORKS.md`, `install.md`, `ADMIN.md`,
  `ONBOARDING.md`, `WHYUS.md`, `OPTIMIZATION_TECHNIQUES.md`, `HANDOFF.md`.

**Replication/HA network pass:** Group Replication now uses a real TCP transport
(`group_network.go`) with term/view consensus log replication, majority quorum commits,
join/recovery snapshots, heartbeats/failure detection, leader election, log reconciliation,
graceful leave/expel, persistent member marker for restart rejoin, leader-granted write permits
for multi-primary ordering, write-set conflict certification, flow control, and InnoDB Cluster
metadata updates across members. Cross-process tests spawn 3 separate processes
(`internal/mkddb/mysqlwire/group_network_test.go`) and certify join, replication, promotion,
abrupt failover, UNREACHABLE marking, recovery after restart, multi-primary conflicts, and
quorum loss/recovery. External MySQL 8.4.13 certification (`cmd/mysqlreplcert`) passes 3/3:
MySQL replica of mkddb (GTID auto-position, broad types incl. JSON/ENUM/SET/GEOMETRY/TIMESTAMP),
mkddb replica of MySQL (file/pos binlog, caching_sha2 auth), and networked 3-member InnoDB
Cluster metadata/failover. See `MYSQL_REPL_CERT.md` and `testdata/mysql_repl_cert/results.json`.

**Latest verified pass (2026-12-28):** generated MySQL 8.4.13 UCA/ICU collation weight
tables (286 collation specs, `collation_tables.go` + `collation_weights.go`, WEIGHT_STRING/
LIKE weight paths, 0900 locale overrides/contractions/expansions); routine characteristics/
DEFINER/`SHOW CREATE FUNCTION|PROCEDURE`/`ALTER FUNCTION|PROCEDURE` and UDF `SONAME`
metadata (`routines_ddl.go`); partition management operations and MySQL errors
(`partition.go`, `alter_impl.go`); JSON type/structural comparison, `JSON_PRETTY`/
`JSON_SEARCH`/`JSON_STORAGE_SIZE`/`JSON_SCHEMA_VALID`/`JSON_SCHEMA_VALIDATION_REPORT` and
`[last]` paths (`json_semantics.go`); geometry SRID/WGS84/3857 metadata, column `SRID`
enforcement, WKB/GeoJSON/geodesic `ST_Distance` (`spatial_srid.go`, `srid_tables.go`);
functional-expression and prefix online index builds (`online_index.go`,
`functional_index_exec_test.go`); exhaustive join reorder + EXPLAIN FORMAT=JSON/TREE +
`optimizer_trace` (`join_reorder.go`, `optimizer_trace_test.go`); real buffer-pool and wire
socket/byte counters (`runtime_stats_test.go`, `mysqlwire/wire_counters_test.go`); expanded
`mysql.*`/`sys` virtual tables and routine metadata in `information_schema`. Tests:
`remaining_breadth_test.go`, `functional_index_exec_test.go`, `optimizer_trace_test.go`,
`runtime_stats_test.go`, `maintenance_test.go`, `mysql_mtr_test.go`,
`soak_certification_test.go`, `error_catalog_test.go`, wire `tls_matrix_test.go`/
`replication_failover_test.go`/`optional_metadata_test.go`/`error_catalog_test.go`.
**Verification on 2026-12-28 (final resolution pass):** `go test ./... -count=1` PASS
(exit 0); `go vet`/`gofmt` clean; differential corpora 1000/1000 + 243/243 live-verified
against MySQL 8.4.13; **`go test -race` on the four core packages PASSES**; parser
execution smoke is **1,518 executed + 27 expected MySQL-parity errors + 69 remaining
failures (1,545 non-failing / 1,614)** after geometry/regexp parity fixes and allowlist
classification, matching the 1,545/69 baseline. Historical pre-resolution findings are
retained below in §2/§13 with dates; see the resolution-pass note above and §7 for the
remaining honest gaps.

---

## 0. Paste-ready prompt for the next chat

> You are continuing work on `mkddb` at
> `/Users/ryanwong/projects/world_model/methodology/playground`.
> Read `HANDOFF.md` first (2026-12-28 verification record is §13). Completed passes cover:
> FK actions/diagnostics/modes/collations/charsets/subpartitions/DECIMAL-date-JSON edges/
> broader ALTER-DDL, online index builds, compressed sidecars, join/vector/JIT, real
> performance_schema, zstd decode+compressed-block encode, error/auth/protocol/query-attribute
> fidelity, KV sharding/incremental-rehash/skiplist/listpacks/Lua 5.1/blocking/cluster/
> commands, binlog row-event dump/decode/replica apply + GTID/semi-sync, Group Replication/
> InnoDB Cluster surfaces, CJK charsets, tablespaces, mysql/sys virtual schemas, XA/LOAD DATA/
> programmability, stress/fuzz/external-client tests, differential certification
> (1000/1000 + 243/243), **fixed-width text-family types** (`TEXT`/`BLOB`/`JSON`/`ENUM`/
> `SET`/geometry with explicit/default fixed slot widths inline), **the `mkddb optimize`
> width-shrinking CLI** (`WIDTH_OPTIMIZE.md`), **row backfill/TRUNCATEROW** (`backfill_row`
> global/table option + persisted `.fdb` header free cursor; `TRUNCATEROW` compaction/ID+FK
> remap/`.fdb` truncation; `truncaterow_on_compact`; CLI/admin/SQL + Settings/Table settings),
> and the **latest verified pass**: MySQL
> 8.4.13 ICU collation weight tables, routine/UDF metadata + SHOW CREATE/ALTER routine,
> partition management ops, JSON type/structural comparison + JSON_SCHEMA_VALID, geometry
> SRID/WKB/WGS84, functional/prefix online index builds, exhaustive join reorder +
> optimizer_trace + EXPLAIN JSON/TREE, real runtime buffer-pool and wire byte counters,
> expanded mysql.*/sys virtual tables.
>
> Current state (2026-12-28 final resolution pass): **all Go tests pass**
> (`go test ./... -count=1`, exit 0), `gofmt`/`go vet` are clean, original differential
> corpus is 1000/1000 and extended corpus is 243/243 against MySQL 8.4.13;
> **`go test -race` on the four core packages PASSES**; parser execution smoke is
> **1,518 executed + 27 expected MySQL-parity errors / 1,614** (69 remaining
> synthetic-fixture failures; 1,545 non-failing matches the prior 1,545/69 baseline;
> `testdata/mysql_syntax/results.json` regenerated). The earlier 1,515/99 snapshot was
> superseded by geometry fixes (V0061–63, V0092), V0084→3516/22S01, V1480→1210 allowlist,
> and 26 other expected-parity classifications. Honest residuals remain: real external
> MySQL Router/InnoDB Cluster deployment cert (local protocol model passes; real case
> env-gated), simultaneous full-cluster restart bootstrap, per-partition datafiles
> (pruning/slot ops implemented inside the single fixed-width table file), native UDF
> `.so` validation needs a real library, and exhaustive byte-for-byte error parity.
**Heavy-write next-phase implementation (2026-12-28, points 1–6):** derived
fixed-width sidecars are allowed (never row overflow or variable-length rows):
`<table>.used` persistent used-slot bitmap (`used_bitmap.go`; lazy rebuild on
missing/stale/WAL-dirty open, conservative ever-used bits so deleted/MVCC rows
remain visible; Scan/ScanRange/parallel morsels skip empty ranges);
streaming single-table UPDATE/DELETE (`dml_scan.go`) with WHERE/ORDER/LIMIT
top-K early stop; alias-aware predicate pushdown into join/derived leaves and
INNER ON pushdown (`predicate_pushdown.go`) with generalized uncorrelated
subquery scope walking; fast vector/grouped aggregate, top-K (index-order
streaming) and window paths consume candidate secondary/composite access paths;
incremental secondary indexes use persisted B-tree base + per-index delta
overlay with write-sequence validation, explicit numeric/temporal/string
covering scans, bounded delta compaction (`max(4096,liveRows/50)`/16 MiB,
ANALYZE threshold compaction, clean-close compaction) in
`secondary_delta.go`/`secondary_index.go`; composite ordered B+tree indexes
(`composite_ordered.go`) with prefix/range planner `planCompositeIndex`, join
lookup and FK child lookup (composite-prefix, metadata-leading-prefix, implicit
managed FK index `fkChildIndexSlotsLocked`); covering `COUNT(*)` and fast
aggregate/top-K zero-row-read paths (`covering_index.go`); `optimize` report
adds `estimated_data_bytes_after`/`estimated_file_bytes_saved` and preserves
composite metadata/sidecars; `cmd/heavywrite` + `scripts/heavywrite/` +
`HEAVYWRITE_BENCH.md` provide §6 query extraction, dense seed generation,
checksums, EXPLAIN/plan labels, matrix runner and counter export. New tests:
`used_bitmap_test.go`, `dml_streaming_test.go`, `predicate_pushdown_test.go`,
`fast_path_access_test.go`, `incremental_index_test.go`,
`composite_ordered_test.go`, `covering_index_test.go`,
`width_composite_optimize_test.go`, `engine_counters_test.go`,
`cmd/heavywrite/main_test.go`.
>
> Do **not** reimplement completed work blindly. Keep `cmd/mkddb` stdlib + repo-local
> packages only. **Do not introduce variable-length storage, overflow pages, row
> descriptors or row-overflow/variable-length storage** — every column keeps an inline
> fixed byte width and `row_width = 1 + null_bitmap + Σ widths`; derived fixed-width
> sidecars (`.used`, `.idx`, `.cidx`, `.btree`, `.hist`, `.wal`) are permitted. Implement remaining items with tests
> and honest reporting; never claim universal drop-in readiness while §7 blockers remain.

---

## 1. Project / repo basics

- Workspace root: `/Users/ryanwong/projects/world_model`
- Engine repo: `/Users/ryanwong/projects/world_model/methodology/playground` (own `.git`)
- Git HEAD: `00323ea feat: full MySQL syntax parser conformance (1614/1614 valid, 65/65 invalid)`
- Module: `world.local/playground` (`go.mod`)
- `mkddb` is:
  1. Fixed-width SQL relational engine speaking MySQL wire (`--engine mysql`, default).
  2. Fixed-width Redis-wire-compatible KV engine (`--engine redis`), or both (`--engine both`).
- Do not describe mkddb as a literal universal drop-in MySQL replacement (see §2/§8). Its
  compatibility scope is wire/SQL; the custom storage format is an accepted expected choice (§1).

### Storage layout (current decision — strict fixed width)

- All SQL columns occupy fixed inline slots (`row_width = 1 + ceil(cols/8) + Σ column widths`;
  `offset = 4096 + slot*row_width`).
- `TEXT`/`BLOB` families, `JSON`, `ENUM`, `SET`, geometry subtypes, `LONG VARCHAR`/
  `VARCHAR(MAX)` are fixed-width inline columns. `TYPE(n)` sets exact width (1..16,777,216);
  defaults are 255 for `TINYTEXT`/`TINYBLOB`, 65,535 for other text/blob/JSON/geometry types;
  `ENUM` width = longest label bytes, `SET` width = comma-joined member bytes. Inline values
  are zero-padded; oversized values fail 1406 (non-strict TEXT/BLOB truncate with warning).
  There is no `.ovf`/overflow sidecar, descriptor or variable-length row allocation.
- KV keys/strings still fit configured widths; collections serialized and split across chained
  fixed-width slots up to 64 MiB.
- The SQL storage engine remains custom `.fdb/.wal/.hist` (not InnoDB-compatible).
- **Accepted expected compatibility choice (decided):** mkddb's MySQL compatibility is
  wire/SQL-level only; the custom fixed-width `.fdb/.wal/.hist` layout is intentional and is
  **not InnoDB-compatible at the data-directory level**. It cannot open an existing MySQL
  datadir, and a mkddb datadir cannot be handed to `mysqld`. Migrating an existing MySQL
  database requires a logical export/import path; InnoDB-compatible storage is out of scope
  unless this decision is revisited. This is not a remaining blocker.

### Dependency rule (verified)

```bash
go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' ./cmd/mkddb | grep -v '^$' | sort -u
```

Current output:
```text
world.local/playground/cmd/mkddb
world.local/playground/internal/mkddb
world.local/playground/internal/mkddb/kv
world.local/playground/internal/mkddb/mysqlwire
world.local/playground/internal/mkddb/query
world.local/playground/internal/mkddb/rediswire
```

---

## 2. Current validation / readiness (snapshot 2026-12-27; re-verified 2026-12-28)

### Latest verification (2026-12-28)

```bash
gofmt -l internal cmd      # no output (error_catalog_test.go formatted during verification)
go vet ./...               # exit 0
go test ./... -count=1     # PASS (exit 0)
go test -race ./internal/mkddb ./internal/mkddb/kv ./internal/mkddb/rediswire ./internal/mkddb/mysqlwire -count=1
                           # FAIL (exit 1): 7 DATA RACE warnings + 1 context deadline
```

Latest full test run (2026-12-28):

| Package | Result |
|---|---|
| `cmd/mkadmin` | ok (0.451s) |
| `cmd/mkddb` | ok (7.239s) |
| `cmd/mysqlcompat` | ok (0.464s) |
| `cmd/mysqlreplcert` | ok (1.204s) |
| `cmd/mysqlsyntax` | ok (0.903s) |
| `internal/mkadmin` | ok (7.958s) |
| `internal/mkadmin/http` | ok (24.744s) |
| `internal/mkddb` | ok (231.689s) |
| `internal/mkddb/kv` | ok (14.387s) |
| `internal/mkddb/mysqlwire` | ok (66.636s) |
| `internal/mkddb/query` | ok (1.550s) |
| `internal/mkddb/rediswire` | ok (12.401s) |
| `internal/world` | ok (26.604s) |

Other packages have no test files. `internal/fixdb`/`cmd/fixdb`/`cmd/fixbench` are deleted.
`cmd/mysqlreplcert`'s external certification test is gated by `MKDD_EXTERNAL_MYSQL_CERT` and
skips without a disposable `gtid_mode=ON` oracle.

**Race-run failures (verified 2026-12-28):**
- `internal/mkddb` (FAIL, 567s): `TestEventSchedulerClausesAndAlter` and
  `TestScheduledEvents` — event-loop goroutines race with query/DDL paths:
  `DB.clearWarnings` in `routineExec.execSimpleSQL` vs `recordPerfStatement` reading warnings,
  and `runDueEvents` map access vs `execTriggerEventSQL` map delete (`procedural.go`).
- `internal/mkddb/kv` (FAIL): `TestKVActiveExpireAndMaxMemory` — `(*Store).nowMs` read
  (`store.go:503`) races the test clock write (`store_test.go:322`).
- `internal/mkddb/rediswire` (FAIL): `TestRedisSlowlogCommandStatsClientAndMonitor` —
  `(*Server).lastConnID` read (`ops_redis.go:432`) races test `atomic.AddUint64`
  (`server_test.go:36`).
- `internal/mkddb/mysqlwire` (FAIL): `TestWireSQLModeCollationAndFilteredStreaming`
  exceeded its 20s context deadline under race (20.39s; passes in non-race suite).

Differential MySQL 8.4.13 results (re-run live 2026-12-28 against oracle 127.0.0.1:33062,
db `compat`, user root/password `mkddb`):
- Original SELECT corpus `testdata/mysql_compat/queries.sql`: **1000/1000** pass,
  0 mkddb errors, 0 MySQL errors, 0 mismatches (`testdata/mysql_compat/results.json`,
  `MYSQL_COMPAT_1000.md`).
- Extended corpus `testdata/mysql_compat/extended.sql`: **243/243** pass across DML (53/53),
  DDL (47/47), errors (52/52), collations (30/30), transactions (31/31), wire (30/30), including
  fixed-width text-family DML/DDL/error parity;
  `testdata/mysql_compat/extended_results.json`, `MYSQL_COMPAT_EXTENDED.md`. Note: fresh
  engines are required (see §13 cleanup note — the corpus drops `ext_parent2` before
  `ext_child2`, so stale tables from a prior run make both engines report matching errors).
- Parser corpus test (`cmd/mysqlsyntax`) passes via `go test` (1,614/1,614 valid parsed,
  65/65 invalid rejected). Separate execution-smoke rerun on the freshly built binary
  (2026-12-28): **1,515/1,614** pass, **99 failures**. `testdata/mysql_syntax/results.json` was
  refreshed to this run and `MYSQL_SYNTAX_TEST.md` updated during the doc audit; the earlier
  1,545/69 baseline was stale. Breakdown in §13.

### Is it a drop-in MySQL replacement yet?

**No — not as a literal universal drop-in.** Drop-in scope is wire/SQL compatibility: clients
connect over the MySQL protocol and run SQL, but the data directory uses the custom fixed-width
`.fdb/.wal/.hist` layout rather than InnoDB files. That storage difference is an accepted
expected compatibility choice (see §1), not a blocker — existing MySQL datadirs require a
logical export/import rather than file-level swapping.

The tree is green and much broader than the previous snapshot, but drop-in blockers remain:

1. **Text-family fixed-width semantic gaps:** JSON is canonicalized fixed-width text rather
   than on-disk binary JSON (JSON functions now match MySQL type/structural comparison,
   ordering, schema validation and pretty/search/storage semantics per
   `TestJSONBinaryTypeAndSchemaSemantics`); ENUM/SET ordering remains label-based — verified
   live: `ORDER BY enum_col` gives label order (`a,b`) vs MySQL index order (`b,a`) and
   `v+0` returns NULL vs MySQL index `1/2`; geometry now has SRID metadata/enforcement/WKB/
   GeoJSON/geodesic functions (`TestGeometrySRIDAndWKB`) but still wrongly rejects
   `ST_GeomCollFromText('MULTILINESTRING(...)')` and valid `ST_MultiLineStringFromWKB(...)`
   WKB (verified live vs MySQL 8.4.13) and returns generic 1416 instead of MySQL 3516 for a
   wrong-type `ST_GeomCollFromWKB`; bare text-family defaults reserve 255/65,535-byte inline
   slots (`mkddb optimize` mitigates); trailing NUL padding is indistinguishable in
   binary/geometry slots.
2. **Replication/HA ecosystem is much closer but not certified against a full MySQL cluster.**
   Binlog file rotation/index/CRC, GTID/semi-sync, row-event dump/decode (including JSON binary,
   ENUM/SET native metadata, GEOMETRY SRID+WKB, TIMESTAMP2), replica applier (caching_sha2 auth),
   TCP network-transport Group Replication (consensus log, majority quorum, membership/recovery,
   election/failure detection, write permits/conflict certification, flow control), cross-process
   tests, InnoDB Cluster metadata, and `cmd/mysqlreplcert` (3/3 recorded on MySQL 8.4.13 GTID ON:
   MySQL replica of mkddb, mkddb replica of MySQL, networked 3-member cluster metadata/failover)
   exist. Residual gaps: no certification against a multi-node external MySQL InnoDB Cluster /
   MySQL Router deployment with fencing/AdminAPI; group consensus log is in-memory per member
   (`group_replication.state` holds only group+uuid marker; `node.log` not persisted), so a
   simultaneous full-cluster restart loses the log; multi-source channels absent (`FOR CHANNEL`
   not implemented); additional binlog event/edge metadata untested.
3. **Residual SQL/DDL/runtime breadth:** 18 CJK collations (`big5_*`, `cp932_*`, `eucjpms_*`,
   `euckr_*`, `gb18030_*`, `gb2312_*`, `gbk_*`, `sjis_*`, `ujis_*`) still use legacy fallback
   comparison instead of generated weights; `REGEXP`/`REGEXP_LIKE`/`REGEXP_REPLACE`/`SUBSTR`/
   `INSTR` use Go regexp and are collation-unaware; `NO_DIR_IN_CREATE` is accepted in the
   sql_mode list only (DATA/INDEX DIRECTORY syntax is unimplemented); `SQL SECURITY`
   DEFINER/INVOKER is metadata-only (no definer/invoker privilege switch or EXECUTE check);
   UDF `SONAME` only registers in-process functions (`RegisterUDF`), no shared-library loading;
   `INSTALL PLUGIN` only special-cases GROUP_REPLICATION; named timezones/DST unsupported
   (`mysql.time_zone_name`/`time_zone` contain only UTC); partitions/tablespaces remain
   logical/catalog-metadata only (no per-partition datafiles or physical exchange/tablespace
   storage); `mysql.*`/`sys` (~16 mysql tables, ~14 sys views) and `SHOW`/`INFORMATION_SCHEMA`
   remain subsets; `LOAD DATA`/XA/backup/restore have implementations/tests but remaining
   edge semantics and MySQL-format physical import are not covered; full DECIMAL temporal/
   JSON_TABLE matrices not exhaustively MySQL-diffed; optimizer hints/`/*+ ... */` and
   resource groups are absent; no explicit semi/anti join transform optimization; EXPLAIN/
   optimizer_trace are custom simplified formats, not byte-identical MySQL output.
4. **Wire/security/protocol fidelity** is broad (zstd decode+compressed-block encode, query
   attributes/session tracking, bulk execute, TLS/X509 client-cert policy, caching_sha2/
   sha256/native/clear/auth_socket plus PAM/LDAP-simple/PLAIN-SASL/Kerberos plugin flows with
   documented limits, TLS matrix tests, optional resultset metadata, JSON 3141/3143/3140 +
   selected error/warning mappings, basic `COM_CHANGE_USER`, LOCAL INFILE toggle/1148, raw
   LOCAL INFILE test) but not exhaustively byte-identical across every MySQL error/warning
   variant and syntax `near '...'` snippet; Kerberos crypto is delegated to a configured
   verifier command and LDAP SASL is PLAIN-only (no old_password plugin); `COM_CHANGE_USER` is
   minimal (no plugin/auth-switch renegotiation); compression+TLS combination untested;
   `SHOW VARIABLES local_infile` is hardcoded `"0"` in `mysqlwire/query.go` even when
   `--local-infile` is enabled (`performance_schema` is also hardcoded `"0"`); prepared/cursor
   edge matrix partial.
5. **performance_schema/ops depth:** buffer-pool and wire network byte/socket counters are now
   real and tested (`TestRuntimeBufferPoolCounters`, `TestWireNetworkSocketAndBufferCounters`);
   statement/transaction/waits/stages event rings, digests, setup consumers/instruments,
   memory summaries and perf_schema virtual tables exist (`perf_schema.go` 69 virtual cases),
   with expanded `mysql.*`/`sys` views. Residual: not full MySQL instrumentation parity
   (setup-consumer effects, long histories, memory accuracy, all instrumentation points
   unverified); sys schema subset; cold storage only compresses index sidecars (`MKZ1`), no
   general tiering; backup/restore/export/import use custom formats (no production upgrade or
   MySQL physical import tooling).
6. **Certification:** `go test ./...` green, differential 1000/1000 + 243/243 live-re-verified,
   MTR-style suite (4 checked-in `.result` files), external replication certification recorded
   3/3, TLS matrix, external CLI, LOCAL INFILE and soak/fuzz tests exist. But `go test -race`
   currently **FAILS** (above); parser execution smoke is 1,515/1,614 (99 failures); MySQL's
   full `mysql-test` suite, sysbench/TPC-C workloads, multi-node external InnoDB Cluster/MySQL
   Router fencing, and exhaustive long-running crash/race matrices were not run.

---

## 3. Current source architecture / file map

### 3.1 SQL engine: `internal/mkddb/`

Core/storage/transactions:
- `db.go` — `DB`, shared `dbCore` (`version`, `schemaGen`, owner/history IDs, version file,
  group-replication state), shared pointer `mu *sync.RWMutex`, per-session views (`NewSession`),
  Open/Close, async WAL, compression, table/index setup.
- `table.go` — fixed-width `.fdb` layout (`4096 + slot * row_width`), mmap/read/scan, WAL `Txn`,
  `.hist` persisted row-version history, compressed WAL writes, snapshot-aware scans,
  `WaitSyncedBytes` group-commit fsync coalescing.
- `varlen.go` — fixed-width inline slot codec (`encodeFixedVarSlot`/`decodeFixedVarSlot`,
  zero-pad/trim, width enforcement) plus JSON validation/MySQL formatting, ENUM label/index
  lookup, SET label/bitmask normalization, geometry WKT/subtype validation and raw WKB acceptance.
- No overflow sidecar exists (`overflow.go`/.ovf removed).
- `wal.go` — CRC32C frames (`BEGIN/ROW/COMMIT/ABORT/TX_BEGIN/TX_COMMIT/UNDO/ROW_COMPRESSED`),
  zlib row compression, `txcommit.log` commit-decision log, crash recovery.
- `transaction.go` — Begin/Commit/Rollback/Savepoint, undo replay + index rebuild, version
  assignment, pending history patch, deferred group sync, commit decision ordering, version file.
- `lockmgr.go` — exclusive/shared row locks, multi-row atomic acquire, deadlock victim rollback,
  lock timeout, wait-for graph.
- `snapshot.go` — MVCC snapshot API + shared snapshot registry + GC pruning.
- `selectlock.go`, `xa.go`, `visibility.go`, `temp_tables.go`, `updatable_views.go` — locking,
  XA surface, visibility, temp tables, updatable views.

SQL/parser/planning/execution:
- `query/` — parser/AST (MySQL syntax corpus support).
- `executor.go`, `dml_general.go`, `dml_update_delete.go`, `fkactions.go` — Exec/Query entrypoints,
  DML paths, FK referential actions, constraints, row locks, undo.
- `relational.go`, `eval.go`, `exprsql.go`, `funceval.go`, `scalarfuncs.go`, `window.go`,
  `json_table.go`, `json_path.go`, `fastpred.go`, `fastjoinagg.go`, `hashjoin.go`, `fastagg.go`,
  `fastwindow.go`, `topk.go`, `stream.go`, `vector.go`, `exprvm.go`, `join_reorder.go`,
  `querycache.go`, `querytimeout.go`, `constfold.go`.
- `ddl_support.go`, `alter_impl.go`, `index_sql.go`, `table_rebuild.go`, `online_index.go`,
  `partition.go`, `import.go`, `loaddata.go`, `select_into.go`, `spill.go`, `spill_test.go`.
- `btree.go`, `fulltext.go`, `spatial.go`, `indexjoin.go`, `planner.go`, `stats.go`,
  `secondary_index.go`, `cold_storage.go` — persisted B+tree/fulltext/spatial indexes, optimizer
  cost/stats, compressed (`MKZ1` zlib) cold-storage sidecars.
- `procedural.go`, `routines.go`, `diagnostics.go`, `views.go` — procedural routines, triggers,
  events, SIGNAL/RESIGNAL/GET DIAGNOSTICS diagnostics area, views.
- `collation.go`, `charset.go`, `mysql_metadata.go`, `sqlmode.go`, `decimal.go`, `coltypes.go`,
  `writecheck.go`, `session_api.go`, `admin_sql.go`, `admin_exec.go`, `admin_show_extra.go`,
  `virtual_tables.go`, `perf_schema.go`, `authz.go`, `backup.go`, `iou_linux.go`, `iou_other.go`.
- `binlog.go`, `repl_client.go`, `replication.go`, `mysqlbinlog.go`, `group_replication.go`,
  `innodb_cluster.go` — SQL binlog/GTID + MySQL row-event builder/dump, replication control,
  Group Replication surface, InnoDB Cluster metadata virtual tables.

- Later-pass additions: `charset.go` CJK tables (`charset_cjk.go`, `charset_cjk_tables.go`),
  `binlog_decode.go`, `semisync.go`, `gtid.go`, `group_registry.go`, `repl_client.go`,
  `tablespace.go`, `system_schemas.go`, `servervars.go`, `perf_instrument.go`,
  `queryattrs.go`, `model_diff_test.go`-covered paths, and `width_optimize.go`
  (`DB.OptimizeTableWidths`: per-column width/range analysis + rebuild; tests
  `width_optimize_test.go`).
- Replication/HA network pass: `group_network.go` (TCP RPC transport, consensus log,
  membership/recovery/election/heartbeats/permits/flow control), rewritten node-backed
  `group_registry.go`/`group_replication.go`, `json_binary_encode.go`/`json_binary_decode.go`
  (MySQL binary JSON), `geometry_wkb.go` (SRID+WKB conversion), `repl_client.go` caching_sha2
  auth, `cmd/mysqlreplcert/` (external certification harness), `testdata/mysql_repl_cert/results.json`,
  `MYSQL_REPL_CERT.md`; tests `group_network_test.go`,
  `mysqlwire/group_network_test.go`.
- Latest verified pass (2026-12-28): `collation_tables.go` (1.4 MB generated MySQL 8.4.13
  UCA/ICU weight tables, 286 collation specs), `collation_weights.go` (weight plans,
  contractions/locale overrides, PAD/NO PAD, `WEIGHT_STRING`, weighted `LIKE`);
  `routines_ddl.go` (routine characteristics/DEFINER/SHOW CREATE/ALTER routine + UDF
  `SONAME` parsing/persistence/errors); `json_semantics.go` (JSON typed numbers,
  structural compare/ordering, `JSON_PRETTY`/`JSON_SEARCH`/`JSON_STORAGE_SIZE`/
  `JSON_SCHEMA_VALID(_REPORT)`, `[last]` path support); `spatial_srid.go` +
  `srid_tables.go` (SRID prefix storage, WKT/WKB SRID handling, WGS84/3857 transforms,
  GeoJSON, geodesic distance, SRS validation); updated `partition.go`/`alter_impl.go`
  (TRUNCATE/DROP/REBUILD/EXCHANGE/REORGANIZE partition, INSERT/UPDATE/DELETE PARTITION
  clauses, RANGE/LIST COLUMNS tuples, partition errors); updated `online_index.go`/
  `index_sql.go` (functional-expression + prefix online index builds); updated
  `join_reorder.go`/`relational.go`/`window.go` (exhaustive join reorder, EXPLAIN JSON/TREE,
  `optimizer_trace` + `information_schema.optimizer_trace`); updated `perf_schema.go`/
  `perf_instrument.go` (real buffer-pool/memory/wire counters); updated `system_schemas.go`/
  `virtual_tables.go`/`admin_sql.go`/`admin_show_extra.go` (mysql.*/sys tables, routine
  metadata in ROUTINES/PARAMETERS/statistics/SRS columns); updated `funceval.go`/
  `scalarfuncs.go`/`query/ast.go`/`query/expr.go` (WEIGHT_STRING, JSON/ST functions, UDF
  parser support). New tests: `remaining_breadth_test.go`, `functional_index_exec_test.go`,
  `optimizer_trace_test.go`, `runtime_stats_test.go`, `maintenance_test.go`,
  `mysql_mtr_test.go`, `soak_certification_test.go`.

Tests:
- Existing: `mkddb_test.go`, `ddl_dml_test.go`, `relational_test.go`, `fastpaths_test.go`,
  `parallel_test.go`, `querycache_test.go`, `secondary_index_test.go`, `stats_cost_test.go`,
  `snapshot_test.go`, `write_arch_test.go`, `runtime_features_test.go`, `index_opt_test.go`,
  `kernel_opt_test.go`, `semantic_parity_test.go`.
- Added/changed in gap passes: `fk_actions_test.go`, `diagnostics_test.go`,
  `sql_modes_charsets_test.go`, `partition_advanced_test.go`, `decimal_date_json_test.go`,
  `ddl_alter_options_test.go`, `online_index_test.go`, `optimizer_ops_test.go`,
  `group_replication_test.go`, `select_into_test.go`, `spill_test.go`, `charset_cjk_test.go`,
  `binlog_advanced_test.go`, `binlog_rot_test.go`, `group_replication_multi_test.go`,
  `perf_schema_real_test.go`, `sql_breadth_test.go`, `programmability_test.go`,
  `stress_certification_test.go`, `model_diff_test.go`, **`variable_types_test.go`** (parsing,
  fixed-width inline proof (`row_width`/exact `.fdb` size/raw offsets/no sidecar/oversize 1406),
  validation/error codes, DDL/ALTER/index metadata, transactions, CSV import, backup/restore,
  FULLTEXT/SPATIAL, binlog row roundtrip, replica apply), and the 2026-12-28 verified-pass
  tests: `remaining_breadth_test.go`, `functional_index_exec_test.go`, `optimizer_trace_test.go`,
  `runtime_stats_test.go`, `maintenance_test.go`, `mysql_mtr_test.go`,
  `soak_certification_test.go`, `error_catalog_test.go`.

### 3.2 MySQL wire: `internal/mkddb/mysqlwire/`

- `server.go` — handshake, capabilities, per-connection `sess.db = s.db.NewSession()`, command
  loop, pool/slot gating, command dispatch, response status, cursor fetch dispatch.
- `protocol.go`, `wirefmt.go`, `query.go` — packet framing, column defs, OK/ERR/EOF, text/binary
  rows, multi-statement splitting, transaction commands, snapshot reads, trivial SELECT, admin/
  SHOW/DESCRIBE, `USE`.
- `prepared.go`, `cursor_test.go`, `longdata_test.go` — prepare/execute/long-data/close,
  read-only server cursors + fetch.
- `auth.go`, `authz.go`, `changeuser.go`, `disconnect.go`, `tls_auth_test.go` — handshake auth,
  per-user plugins, full caching_sha2/sha256/native/clear/auth_socket flows, RBAC, disconnect
  cancellation.
- `errors.go` — error-code/SQLSTATE mapping + canonical message normalization for common MySQL
  errors/warnings.
- `zstd.go`, `zstd_decode.go`, `zstd_encode.go` — zstd wire compression: full standard-frame
  compressed-block decoder (Huffman/FSE/sequences/repeat offsets/multi-block/treeless) and
  compressed-block encoder.
- `queryattrs.go` — query attributes/session tracking helpers; `prepared.go` includes
  `COM_STMT_BULK_EXECUTE` and long-data/prepared flows.
- `replication.go`, `binlog_dump.go` — `COM_REGISTER_SLAVE`/`COM_BINLOG_DUMP`/
  `COM_BINLOG_DUMP_GTID` stream + DB binlog row-event export (text-family row values decoded
  via `OldVals`/`NewVals` capture).
- `loadlocal.go`, `reuseport_unix.go`, `reuseport_other.go`, `server_test.go`, `protocol_test.go`,
  `errors_test.go`, `pool_test.go`, `snapshot_test.go`.
- Added tests: `auth_full_test.go`, `zstd_decode_test.go`, `zstd_encode_test.go`,
  `binlog_dump_test.go`, `binlog_extended_test.go`, `advanced_protocol_test.go`,
  `wire_extensions_test.go`, `external_client_test.go`, `fuzz_test.go`,
  `select_into_wire_test.go`, `rbac_compress_test.go`, `runtime_wire_test.go`, plus updated
  existing tests (wire smoke now covers TEXT/BLOB/JSON/ENUM/SET/POINT metadata and round trips).

### 3.3 KV / Redis wire

`internal/mkddb/kv/`:
- `store.go` — fixed-width snapshot/AOF/persistence, expiry, LRU/LFU, versions, eviction,
  sharded Store wrapper entrypoints, collection commands.
- `store_shards.go` — per-shard data-map ownership (`Options.Shards`, default 64) with
  per-shard `incHashMap[*Entry]` + per-shard version map; global lifecycle locks only,
  no per-key store mutex.
- `inc_hash.go` — incremental-rehash hash map (`rehashStep` migration, grow/shrink, ForEach).
- `zset_skiplist.go` — skiplist-backed `ZSet` (dict + ordered skiplist, rank/range/count).
- `inmem_listpack.go` — in-memory compact listpack ownership/encoding for small lists/hashes/sets
  with conversion thresholds + object encoding reporting.
- `encoding.go`, `entry_clone.go`, `list_extra.go`, `stream.go`, `bitfield.go` — compact
  persistence encoding, cloning, extra list ops, streams, BITFIELD core.
- Tests: `store_test.go`, `compact_encoding_test.go`, `architecture_test.go` (shard isolation,
  incremental rehash progress, skiplist ordering/ranks, listpack thresholds/OBJECT ENCODING).

`internal/mkddb/rediswire/`:
- `server.go`, `commands.go`, `protocol.go` — RESP2/basic RESP3, pipelining, core commands,
  MULTI/EXEC/DISCARD, WATCH/UNWATCH, pub/sub, locks.
- `commands_extra.go`, `commands_more.go`, `datastructs.go`, `geo_extra.go`, `ops_redis.go` —
  extended datatype/admin/geo/zset/string commands; SORT/SORT_RO, BITFIELD/BITFIELD_RO,
  zset lex/combined/random/range-store/diff/inter/union/intercard, ZMPOP/LMPOP, geo store forms.
- `streams_cmds.go`, `streams_groups.go`, `lua.go`, `lua_stdlib.go` —
  streams/groups/blocking reads, Lua 5.1-feature runtime (metatables, coroutines, multi-return,
  varargs, repeat, pcall/xpcall, patterns subset, math/table/string/bit/os/loadstring).
- `blocking_list.go`, `cluster.go`, `replication.go`, `locks.go`, `notifications.go` —
  BLPOP/BRPOP/BLMOVE/BRPOPLPUSH/BLMPOP/BZPOPMIN/BZPOPMAX/BZMPOP; cluster slots/nodes/shards/
  epochs/migration/importing/migrating/ASK/MOVED/CROSSSLOT, MEET peer sync, REPLICATE/FAILOVER,
  resharding, blocking list/zset wakeups, keyspace notifications.
- Tests: `server_test.go`, `kv_features_test.go`, `kv_advanced_test.go`,
  `kv_datastructs_ops_test.go`, `commands_extra_test.go`, `kv_more_test.go`,
  `lua51_features_test.go`.

### 3.4 CLI / tools / docs

- `cmd/mkddb/main.go` flags/modes listed in previous handoff: `--db`, `--exec`, `--out`, `--from`,
  `--wal-compress`, `--io-uring`, `--listen/--addr`, `--engine`, `--redis-listen`, KV width/
  expire/save/AOF flags, pool/client/result limits, `--tls-cert`, `--tls-key`, `--auth-user`,
  `--auth-password`, `--auth-plugin`, `--wal-sync`, `--query-timeout`, `--query-cache`, etc.
- `mkddb --db DIR optimize [--table TABLE] [--apply] [--slack N] [--json]` (`cmd/mkddb/optimize.go`) —
  table column width optimizer: dry-run plan by default, interactive table picker on a terminal
  when `--table` is omitted, `--apply` rebuilds; see `WIDTH_OPTIMIZE.md`.
- `mkddb --db DIR truncaterow [--table TABLE] [--json]` (`cmd/mkddb/truncaterow.go`) —
  compact live rows to contiguous slots, renumber rowid IDs 1..N with FK remap, truncate
  `.fdb`; plus global flags `--backfill-row [on|off]`, `--truncaterow-on-compact [on|off]`,
  `compact --truncaterow`, and server variables `backfill_row`/`truncaterow_on_compact`.
- `cmd/mysqlsyntax/`, `cmd/mysqlcompat/`, `cmd/mkload/`, `cmd/mkbench/`.
- `cmd/mkadmin/` + `internal/mkadmin/` — admin web UI/CLI with password auth, CSRF, local/wire
  engine workflows, table/row/query/import/export/backup/restore/compact endpoints; `ADMIN.md`.
- `testdata/mysql_compat/{queries.sql,seed.sql,results.json,extended.sql,extended_results.json}`
  (extended corpus now 243 statements incl. fixed-width text-family DML/DDL/error/information_schema).
- `testdata/mysql_syntax/`, `bench/`, `cmd/worldci/`.
- Docs: `HANDOFF.md` (this file, updated 2026-12-27), `MYSQL_COMPAT_EXTENDED.md`,
  `HOW_IT_WORKS.md`, `KV_ENGINE.md`, `WIDTH_OPTIMIZE.md`, `install.md`, `OPTIMIZATION_TECHNIQUES.md`,
  `MYSQL_COMPAT_1000.md`, `MYSQL_SYNTAX_TEST.md`, `LOADTEST*.md`, `WHYUS.md`, `REPORT.md`,
  `WORLD.md`, `ADMIN.md`. See §6 for reconciliation status.

---

## 4. Write architecture (implemented and green)

1. **Concurrent multi-writer transactions** — per-session `NewSession()` views; per-session wire
   transactions (no global txGate); disconnect rollback; per-table statement locks for split
   autocommit DML; tests in `write_arch_test.go`, `parallel_test.go`, pool tests.
2. **Row locks / deadlock detection** — `lockmgr.go`, exclusive/share locks, multi-row acquire,
   wait-for graph cycle victim rollback, wait timeout; SELECT FOR UPDATE/SHARE/SKIP LOCKED/NOWAIT
   in `semantic_parity_test.go` now passes.
3. **Persisted/open-pruned MVCC history** — `.hist`, version file, snapshot APIs/registry/GC;
   `snapshot_test.go`, wire snapshot tests.
4. **Crash-atomic multi-statement transactions** — WAL TX frames + `txcommit.log` commit decision;
   `TestCrashAtomicMultiStatementTransaction`.
5. **Group commit behind DB.mu** — `deferGroupSync`/`WaitSyncedBytes`; `TestGroupCommit...`.
6. **Ordered WAL barrier + append-only GTID journal** — macOS `F_BARRIERFSYNC` per commit with periodic full `F_FULLFSYNC` (`--wal-sync strict` restores per-commit full sync), and `gtid_executed` append-only journal replacing per-statement `atomicWriteFile`; `write_durability_test.go`.
7. **WAL compression / io_uring fallback / per-table statement locks** — implemented + tested.
8. **Statement/select locks** — `selectlock.go` integration, semantic parity tests green.

---

## 5. Gap-list work completed in this pass

### 5.1 MySQL replication ecosystem
- Wire commands `COM_REGISTER_SLAVE`, `COM_BINLOG_DUMP`, `COM_BINLOG_DUMP_GTID` implemented in
  `mysqlwire/binlog_dump.go`; server streams `0x00`+MySQL binlog-event packets.
- SQL row capture in `putRowUndoLocked`/binlog entries (`binlogEntry.Rows/Tables`); `mysqlbinlog.go`
  builds Rotate, FormatDescription, GTID, Query, TableMap, WriteRows/UpdateRows/DeleteRows v2,
  and XID events; row events decode fixed-width rows into MySQL row images for fixed-width numeric/
  string/date values (some non-plain types fall back to VARCHAR encoding — see §8).
- Group Replication surface (`group_replication.go`): `INSTALL/UNINSTALL PLUGIN group_replication`,
  `START/STOP GROUP_REPLICATION`, group_replication_* system variables/status, UDFs
  (`group_replication_set_as_primary`, switch single/multi-primary, get/set communication
  protocol/write concurrency, primary UUID), `performance_schema.replication_group_members` and
  `replication_group_member_stats`.
- InnoDB Cluster metadata virtual schema (`innodb_cluster.go`) for
  `mysql_innodb_cluster_metadata.{clusters,clustersets,replicasets,instances,...}` queries;
  `SHOW REPLICAS`, `SHOW BINARY LOG STATUS`; existing `CHANGE REPLICATION SOURCE`/replica control.
- Tests: `mysqlwire/binlog_dump_test.go`, `internal/mkddb/group_replication_test.go`.

### 5.2 SQL completeness
- **Foreign keys**: parser/AST/schema `ON DELETE`/`ON UPDATE` actions (`fkactions.go`), CASCADE /
  SET NULL / SET DEFAULT / RESTRICT / NO ACTION enforcement for DELETE and UPDATE, recursive/
  multi-level and self-reference cascades, pending-row FK visibility, canonical 1451/1452
  messages with action suffixes. Tests: `fk_actions_test.go`.
- **SQL modes/collations/charsets**:
  - `sqlmode.go` canonical MySQL ordering/validation/expansion (ANSI/TRADITIONAL), explicit
    `sqlModeExplicit`, `HIGH_NOT_PRECEDENCE`/`PIPES_AS_CONCAT` parser options in `query`, lexical
    `NO_BACKSLASH_ESCAPES`, `NO_UNSIGNED_SUBTRACTION`, `PAD_CHAR_TO_FULL_LENGTH`,
    `REAL_AS_FLOAT`, pragma/session charset vars.
  - `collation.go` + `mysql_metadata.go`: MySQL 8.4 collation/charset metadata generated from
    oracle; case/accent/PAD/NO PAD behavior, 0900 UCA-style primary/secondary/tertiary levels,
    LIKE collation folding, `CHARSET()`/`COLLATION()`/`COERCIBILITY()`, COLLATE/BINARY overrides.
  - `charset.go`: utf8mb4/utf8mb3/latin1/ascii/binary conversion support for CONVERT USING/CAST,
    column/table charset+collation defaults, validation errors 1115/1253/1273.
  - `information_schema.CHARACTER_SETS`, `COLLATIONS`, `COLLATION_CHARACTER_SET_APPLICABILITY`;
    SHOW COLLATION/CHARACTER SET metadata.
  - Tests: `sql_modes_charsets_test.go`.
- **Subpartitions / advanced partition DDL**: `partition.go` parses SUBPARTITION BY/subpartition
  entry lists/HASH auto naming, matching for `SELECT ... PARTITION(subpartition)`,
  `information_schema.PARTITIONS` subpartition columns; ALTER ADD/DROP/REORGANIZE/COALESCE/
  REMOVE PARTITIONING/PARTITION BY; error validation 1481/1507; partition queries forced off
  legacy planner. Tests: `partition_advanced_test.go`.
- **Stored-program diagnostics**: `diagnostics.go` current/stacked diagnostics areas; `SIGNAL`,
  `RESIGNAL` (with SQLSTATE/condition names/MESSAGE_TEXT/MYSQL_ERRNO overrides), `GET CURRENT|
  STACKED DIAGNOSTICS` NUMBER/ROW_COUNT/condition items; active-handler stack prevents handler
  self-recatch; handler propagation fixed. Tests: `diagnostics_test.go`.
- **DECIMAL/date/JSON edges**:
  - `decimal.go` exact decimal quantize/round/truncate/division (div_precision_increment),
    DIV/MOD, decimal AVG/SUM/CAST/ROUND/TRUNCATE paths; fast aggregate/vector decimal fallbacks.
  - Date semantics: week modes, end-of-month clamping, composite intervals, TIMESTAMPDIFF signed
    month/year adjustment, DATE_FORMAT specifiers (`%D/%W/%U/%u/%V/%v/%X/%x/...`), STR_TO_DATE
    layouts, fractional UNIX_TIMESTAMP/FROM_UNIXTIME, parser TIMESTAMPADD unit keywords,
    compact/T-separated date parsing.
  - `json_path.go`: quoted keys, nested objects/arrays, wildcards/recursive steps, JSON path
    mutations (SET/INSERT/REPLACE/REMOVE/ARRAY_APPEND/ARRAY_INSERT), MySQL JSON spacing/key-order
    serialization, CONTAINS/KEYS paths, JSON document arg handling vs string args.
  - Tests: `decimal_date_json_test.go`.
- **Broader ALTER/DDL**: column/table charset+collation defaults, table option parsing, MODIFY/
  CHANGE position preservation, RENAME COLUMN reference propagation, DROP COLUMN index/unique/PK
  cleanup, FK 1828 inbound/own checks, DROP TABLE FK 3730 and missing-table 1051, RENAME INDEX,
  ALTER INDEX VISIBLE/INVISIBLE, named CHECK/CheckNames and DROP CHECK/CONSTRAINT, enhanced
  SHOW CREATE TABLE output (collations/indexes/FKs/checks/partitions/subpartitions).
  Tests: `ddl_alter_options_test.go`.

### 5.3 DDL / optimizer / ops
- **Online index builds**: `online_index.go` snapshot scan + active-build changed-slot capture,
  delta merge under exclusive lock, unique validation, in-place table header schema hash update,
  catalog persistence, prebuilt secondary B-tree cache / unique hash index, catalog reload safe;
  `SetOnlineIndexBuildHook` test hook. Tests `online_index_test.go` cover concurrent writes during
  build, reopen persistence, unique enforcement, CREATE INDEX and ALTER ADD INDEX; unsupported
  expression/prefix/special index shapes fall back to the blocking path.
- **Compressed cold-storage sidecars**: `cold_storage.go` `MKZ1` zlib wrapper with backward
  compatible reads; applied to secondary B-tree, fulltext and spatial sidecars.
- **Join/vector/JIT coverage**: `exprvm.go` extended with BETWEEN/IN/LIKE/CASE/bitwise/DIV/XOR/
  IS [NOT] NULL/TRUE/FALSE/COLLATE; `vector.go` expression aggregate arguments, VM WHERE fallback,
  LIMIT/OFFSET, COUNT(expr), exact integer MIN/MAX; correlated-subquery fast-aggregate bug fixed
  by routing outer-context plans off fast paths; join/VM/vector tests in `optimizer_ops_test.go`
  and existing `kernel_opt_test.go`/`fastpaths_test.go`.
- **performance_schema/information_schema depth**: `perf_schema.go` statement/transaction event
  rings + digest aggregation, threads/current/history/long events, statement summaries, waits/
  stages, setup_instruments/consumers/actors/objects, global/session variables/status, files,
  table IO, memory summary, mutex/Data_locks/data_lock_waits, processlist, prepared statements,
  user variables, replication connection/applier/group tables, error summary; information_schema
  constraints/key usage/referential constraints/check constraints/views/routines/parameters/
  triggers/events. `optimizer_ops_test.go` covers these.

### 5.4 Wire / security fidelity
- **zstd decoding**: `mysqlwire/zstd_decode.go` full frame/block decoder: raw/RLE, compressed
  literals (Huffman weights FSE/raw, 1/4 streams), treeless reuse, FSE sequence tables
  (predefined/RLE/FSE/repeat), repeat offsets, multi-block/multi-frame, checksum flag skip;
  tested against standard zstd CLI vectors in `zstd_decode_test.go` (raw/RLE encoder remains).
- **Errors/warnings**: `mysqlwire/errors.go` canonical MySQL error code/SQLSTATE/message mapping
  with SQL context; engine typed errors for duplicates (`table.key`, PRIMARY), CHECK 3819, FK
  actions, missing defaults 1364 vs 1048, 1051/1828/3730, 1406/1266 etc; warning clearing/
  `@@warning_count`/SHOW WARNINGS timing aligned with MySQL; `sql_mode` canonical order;
  `CAST(... AS SIGNED)` half-away rounding; syntax near-EOF canonicalization.
- **Auth-plugin ecosystem**: `auth.go`/`authz.go` full interactive caching_sha2_password
  (fast token + full auth request; RSA OAEP/pubkey over TCP; cleartext over TLS/Unix; first-use
  cache to force full auth), sha256_password (request-key/RSA/TLS), native, clear, auth_socket;
  per-user `IDENTIFIED WITH` plugin metadata/validation, auth switch sequence handling, RSA key
  cache; tests `auth_full_test.go`.
- **Protocol edge cases**: registered COM_REFRESH/COM_PROCESS_INFO/COM_PROCESS_KILL/COM_DEBUG/
  COM_SET_OPTION/COM_SHUTDOWN/COM_RESET_CONNECTION improvements; COM_FIELD_LIST wildcard filter;
  connection-ID registration for kill; USE/database validation; warnings/auth sequence fixes;
  tests in `advanced_protocol_test.go` and existing protocol/errors tests.

### 5.5 KV architecture / performance
- **Per-shard data ownership**: `store_shards.go` (`kvShard` owns `incHashMap[*Entry]` +
  `incHashMap[uint64]` versions; default 64 shards via `Options.Shards`), single-key operations
  lock only the owning shard; multi-key/global operations lock unique shards ordered/all shards;
  lifecycle locks separate; no global store mutex on per-key command paths. `architecture_test.go`
  verifies shard isolation (locking one shard doesn't block another), concurrent writes/reopen.
- **Incremental rehashing**: `inc_hash.go` generic `incHashMap[V]` with old/new tables, one-bucket
  rehash steps per operation, grow/shrink, delete/update during rehash; used for Store shard
  entries, version maps, and ZSet dict; `architecture_test.go` verifies migration progress.
- **Sorted-set skiplist storage**: `zset_skiplist.go` `ZSet` with dict + skiplist spans/backward
  links, rank/range/count/insert/delete/clone; `zset.go` and encodings/clone converted.
- **In-memory compact listpack ownership**: `inmem_listpack.go` compact hash/set + listDeque
  listpack mode with Redis-like thresholds (128 entries, 64-byte values), conversion on growth,
  `OBJECT ENCODING` listpack/hashtable/quicklist/skiplist/embstr/int/raw; tests in
  `architecture_test.go`/`compact_encoding_test.go`.
- **Fuller Lua 5.1**: `lua.go`/`lua_stdlib.go` metatables (`__index`, `__newindex`, `__call`,
  `__tostring`, arithmetic/comparison/concat/eq/lt/le), coroutines
  (create/resume/yield/status/wrap/running + abort cleanup), multi-return/varargs/select/unpack,
  repeat loops, dotted function statements, generic iterator protocol, pcall/xpcall/error/assert,
  `loadstring`, richer string/table/math/os/bit libraries, Lua-pattern find/match/gmatch/gsub
  subset; tests `lua51_features_test.go`.
- **Blocking list/zset**: `blocking_list.go` BLPOP/BRPOP/BLMOVE/BRPOPLPUSH/BLMPOP/BZPOPMIN/
  BZPOPMAX/BZMPOP + immediate LMPOP/ZMPOP path; timeout parsing, wakeup notify from mutating
  commands, non-blocking behavior inside MULTI/EXEC/Lua, persistence/propagation, tests in
  `kv_more_test.go`.
- **Multi-node cluster topology/resharding**: `cluster.go`/`replication.go` node table, slots/
  shards/nodes/info, slot owners/epochs, ADDSLOTS/ADDSLOTSRANGE/DELSLOTS/DELSLOTSRANGE/MYID/
  SETSLOT (NODE/IMPORTING/MIGRATING/STABLE)/BUMPEPOCH/RESET/FLUSHSLOTS/COUNTKEYSINSLOT/
  GETKEYSINSLOT/KEYSLOT/SLOTS/SHARDS/NODES/INFO, MEET with RESP peer discovery/sync,
  MOVED/ASK/CROSSSLOT/CLUSTERDOWN decisions, ASKING, CLUSTER REPLICATE/FAILOVER orchestration;
  tests in `kv_more_test.go`.

### 5.6 KV command surface
- `commands_more.go`: SORT (`BY`, hash `->field`, `GET`/`#`, `LIMIT`, `ALPHA`, `STORE`),
  SORT_RO, BITFIELD/BITFIELD_RO (GET/SET/INCRBY, i/u types, `#` offsets, OVERFLOW WRAP/SAT/FAIL)
  backed by `kv/bitfield.go`; ZSET lex/range-store/combined/random families (`ZLEXCOUNT`,
  `ZRANGEBYLEX`, `ZREVRANGEBYLEX`, `ZREMRANGEBYLEX`, `ZRANGESTORE`, `ZDIFF`, `ZDIFFSTORE`,
  `ZINTER`, `ZINTERSTORE`, `ZUNION`, `ZUNIONSTORE`, `ZINTERCARD`, `ZMPOP`, weighted/aggregate/
  WITHSCORES, improved `ZRANDMEMBER` positive/negative/withscores).
- `geo_extra.go`: GEOSEARCHSTORE, GEORADIUS STORE/STOREDIST, GEORADIUSBYMEMBER(_RO), capture/
  parse across existing geo search engine; tests in `kv_more_test.go`.
- Existing extra command families from prior run (HLL/bitmaps/geo base/streams/groups/config/
  monitor/slowlog/notifications/etc.) remain; see `commands_extra.go`, `commands_more.go`,
  `datastructs.go`, `commands_extra_test.go`, `kv_datastructs_ops_test.go`.

### 5.7 Certification
- `cmd/mysqlcompat/main.go` extended to run both row-returning queries and Exec statements on a
  single connection, compare affected rows for DML, compare error code + SQLSTATE + canonical
  message (with database-name normalization), report per-category and JSON; `CMD`/test updates.
- `testdata/mysql_compat/extended.sql` (243 statements, 6 categories, including fixed-width text-family type cases) +
  `extended_results.json` + `MYSQL_COMPAT_EXTENDED.md`; `cmd/mysqlcompat` tests validate the
  extended corpus/report.
- `cmd/mysqlsyntax` parser corpus test still passes; stress/fuzz/external-client tests added
  (`stress_certification_test.go`, `mysqlwire/fuzz_test.go`, `mysqlwire/external_client_test.go`,
  `query/fuzz_test.go`).
- `results.json` regenerated after final binary: 1000/1000; `extended_results.json` regenerated after adding variable-type cases: 243/243.

### 5.8 Post-handoff compatibility pass + fixed-width text-family types
- **Fixed-width text-family SQL storage (this pass)**: `types.go` adds `TypeText`/`TypeBlob`/
  `TypeJSON`/`TypeEnum`/`TypeSet`/`TypeGeometry` with explicit/default fixed widths
  (`TYPE(n)` 1..16,777,216; defaults 255 TINY* / 65,535 others; ENUM longest label; SET joined
  label bytes) and canonical `String()` width rendering; `varlen.go` encodes/decodes zero-padded
  inline fixed slots and canonicalizes JSON/ENUM/SET/geometry; `coltypes.go`/`row.go` encode/
  decode inline with no schema/overflow dependency; `writecheck.go` enforces fixed widths
  (1406 strict / truncate+warning non-strict for TEXT/BLOB; 1406 for oversized JSON/geometry),
  JSON validation (3140), ENUM/SET truncation (1265), geometry validation (1416); `ddl_support.go`/
  `alter_impl.go` integrate widths, charset/collation defaults, SHOW CREATE, ALTER metadata/copy;
  `virtual_tables.go`/`admin_sql.go` expose `DATA_TYPE`/`COLUMN_TYPE`; `mysqlwire` maps fixed
  column widths; `mysqlbinlog.go`/`binlog.go`/`binlog_decode.go` capture/encode/decode text-family
  values; `import.go` handles CSV fields; fixed-width hash/B+tree indexes include all new types
  (`btree.go` canonical key encoding); `query/expr.go` decodes `X'...'`/`B'...'` to bytes.
  **Proof test** `TestFixedWidthProofForTextFamily`: `fixed_proof` row_width=554
  (1 status + 2 null bitmap + 551 column widths), `.fdb` size=5204 = 4096 + 2×554, raw inline
  bytes verified at computed offsets, oversized inserts return 1406 without file growth, no
  `.ovf`/sidecar files exist; default bare `TEXT` resolves to 65,535 bytes and exact file size.
  Tests: `variable_types_test.go`; wire smoke test updated.
- **Table width optimizer CLI (`mkddb optimize`)**: `internal/mkddb/width_optimize.go`
  (`DB.OptimizeTableWidths`) scans live rows and proposes/rebuilds minimal fixed widths for
  length-bearing columns (observed/default max bytes + `--slack`) and the smallest integer type
  for the observed/default range (preserving `UNSIGNED`); skips `ENUM`/`SET`, `AUTO_INCREMENT`,
  generated/on-update columns, fixed-width numerics/temporals and empty tables with reasons.
  `--apply` reuses `rebuildTableWithSchemaLocked`, fires pending triggers, invalidates table
  caches/query-cache generations, removes stale `.btree`/fulltext/spatial sidecars, and persisted
  B-tree validation now checks `keyLen` against the current column widths. CLI
  `cmd/mkddb/optimize.go` (`runOptimize`, interactive table picker, `--json`, tabwriter report);
  docs `WIDTH_OPTIMIZE.md`; tests `width_optimize_test.go`, `cmd/mkddb/optimize_test.go`.
- **Row backfill / `TRUNCATEROW`**: `slots.go` (free-slot `slotAllocator`, `TableSlotStats`,
  `TableBackfillRowInfo`, header cursor helpers), `truncate_row.go` (`DB.TruncateRow`,
  `TableCompactReport`, FK remap propagation, self-FK remap, rebuild/truncate, empty/dense
  cases), `schema.go` (`Schema.BackfillRow` + parser/ALTER/SHOW CREATE support in
  `query/ddl.go`, `tablespace.go`, `alter_impl.go`, `admin_sql.go`), `servervars.go`
  (`backfill_row`, `truncaterow_on_compact`), insert/delete/rollback wiring
  (`dml_general.go`, `executor.go`, `import.go`, `fkactions.go`, `transaction.go`),
  compaction in `maintenance.go` (`Compact`), SQL statement `truncaterow` (`query/parser.go`,
  `admin_exec.go`, `authz.go`, `querycache.go`, `binlog.go`, group write kinds, `perf_schema.go`),
  `cmd/mkddb` flags/subcommand (`main.go`, `truncaterow.go`, `cli_extra.go` completion), and
  admin Settings/Table settings/TRUNCATEROW (`mkadmin` services/LocalEngine,
  `handlers_settings.go`, `handlers_schema.go`, `server.go`, `assets/app.js`/`index.html`).
  Tests `backfill_truncaterow_test.go`, `cmd/mkddb/truncaterow_test.go`,
  `internal/mkadmin/http/settings_truncaterow_test.go`; docs listed above + `WIDTH_OPTIMIZE.md`.
- **Later post-handoff pass files**: CJK charset tables (`charset_cjk.go`,
  `charset_cjk_tables.go`), binlog decode/rotation/semisync/GTID (`binlog_decode.go`,
  `semisync.go`, `gtid.go`, `repl_client.go`), Group Replication registry
  (`group_registry.go`), tablespace/system schemas (`tablespace.go`, `system_schemas.go`),
  server variables (`servervars.go`), real `performance_schema` instrumentation
  (`perf_instrument.go`), query attributes (`queryattrs.go`, `mysqlwire/queryattrs.go`), zstd
  compressed-block encoder (`mysqlwire/zstd_encode.go`), and tests listed in §3.1.

### 5.9 P1–P4 reverification pass (2026-12-28)

Live-verified against the current tree (not just test claims):
- **Passed checks:** `go test ./... -count=1` exit 0 (table in §2); `go vet ./...` exit 0;
  `gofmt -l internal cmd` empty after formatting `internal/mkddb/error_catalog_test.go`;
  focused latest-pass tests pass (`TestICUCollationWeightsAndLocales` 0.59s,
  `TestRoutineAndUDFMetadata` 0.44s, `TestPhysicalPartitionOperationsErrors` 1.87s,
  `TestJSONBinaryTypeAndSchemaSemantics` 0.31s, `TestGeometrySRIDAndWKB` 0.58s);
  differential 1000/1000 + 243/243 against live MySQL 8.4.13 oracle (clean state);
  `cmd/mysqlsyntax` parser corpus test green.
- **Failed checks:** `go test -race` on `internal/mkddb`, `kv`, `rediswire`, `mysqlwire`
  exits 1 with 7 DATA RACE warnings + 1 timeout (details in §2); parser execution smoke on
  freshly built binary is 1,515/1,614 (99 failures) — see §13 for old-vs-new failure diff.
- **Newly confirmed parity bugs:** ENUM index ordering/numeric index (`ORDER BY` / `v+0`
  mismatch vs MySQL, probed live); `ST_GeomCollFromText('MULTILINESTRING(...)')` and
  `ST_MultiLineStringFromWKB(<valid WKB>)` rejected while MySQL accepts (`ST_GeomCollFromWKB`
  wrong-type also wrong error code 1416 vs 3516); `SHOW VARIABLES local_infile` hardcoded
  "0" even with `--local-infile`.
- **Claims that held up:** ICU collation weight generation (286 specs, real 0900/locale/
  expansion results verified by test), routine/UDF metadata + SHOW CREATE/ALTER, partition
  management DDL/errors, JSON type/structural/schema semantics, geometry SRID/WKB/WGS84
  (core pieces), functional/prefix online index builds, join reorder/EXPLAIN JSON/TREE/
  optimizer_trace, real buffer-pool and wire network counters, expanded mysql.*/sys views.
- **Claims that did NOT fully hold:** P1 SQL collation still has 18 CJK fallback collations
  + collation-unaware REGEXP; SQL mode `NO_DIR_IN_CREATE` unimplemented; routine
  DEFINER/SQL SECURITY not privilege-enforced; UDF only in-process `RegisterUDF`;
  `INSTALL PLUGIN` only GROUP_REPLICATION; named timezone/DST absent; partitions/
  tablespaces logical/metadata-only; optimizer hints/resource groups/semi-join transforms
  absent; P2 consensus log not persisted, multi-source channels absent, external real
  InnoDB Cluster/MySQL Router fencing not certified, error catalog/wire edges partial;
  P4 race suite red and parser smoke regressed. Details and updated §7 list below.

### 5.10 REALHEAVYWRITETEST correctness/performance fix pass (2026-12-28)

Implemented in `internal/mkddb/` (fixed-width-only row invariant unchanged):

- **DATETIME/DATE index coercion:** shared `coerceIndexKeyForColumn` normalization applied to
  secondary-index comparison (`secondary_index.go`), ordered tuple encoding (`btree.go`),
  tuple bounds/range/filter paths, covering-index predicates, and MCV/histogram estimates
  (`planner.go`, `index_func.go`). `MIN/MAX` projection metadata preserves temporal argument
  types across general/fast/join/top-K/window result builders; CLI `--exec` formatting now uses
  `ResultSet.ColMeta` (`cmd/mkddb/main.go`).
- **Correlated subqueries:** new `subquery_cache.go` generalizes subquery cache preparation
  for SELECT and UPDATE/DELETE expressions: equality-correlated EXISTS/NOT EXISTS hash-set
  cache, scalar `COUNT(*)` grouped map, and scalar `ORDER BY ... LIMIT 1` top-1 map; small outer
  sources use typed constant-pushdown through the planner when an inner index covers the
  correlation column. Uncorrelated IN/EXISTS caches use `evalIndependentSubquery` instead of
  forcing the materialized relational path.
- **DML pushdown:** single-table UPDATE/DELETE stream through planner point/range/secondary
  plans (`dml_scan.go`); new rowid PK `IN (...)` planner kind (`planRowidList`) and DML rowid
  IN-list/subquery direct slot resolution. FK parent validation uses rowid/hash/composite
  lookups; inbound FK cascade/update child lookups use a lazy ordered index on FK columns
  (`fkactions.go`).
- **Composite PK/UNIQUE index:** mmap-backed fixed-key open-addressing hash index
  (`composite_index.go`, `<table>.<hash>.cidx`) built lazily and maintained through
  insert/update/delete/FK/IGNORE/REPLACE/ON DUPLICATE/CSV import/DDL lifecycle; uniqueness
  checks now O(1) instead of scanning the whole table per inserted row. `perfTableIOStat` gained
  `RowsRead` so tests prove point DML/index lookups do not full-scan.
- **Tests added:** `temporal_index_test.go`, `subquery_cache_test.go`, `dml_pushdown_test.go`,
  `composite_index_test.go`, `cmd/mkddb/print_format_test.go`.

Verification on 2026-12-28:
- `go test ./... -count=1` PASS (exit 0): `internal/mkddb` 303.164s; all other packages ok;
  focused new tests pass.
- Fresh validation dataset (123,218 rows, 23 tables; identical CSVs/SQL seed in
  `--cpus=1 --memory=1g --memory-swap=1g` containers; mkddb with
  `GOMAXPROCS=1 GOMEMLIMIT=650MiB GOGC=50`, MySQL 8.4.13 defaults):
  - **Reads (300): mkddb 300/300, 0 row-count mismatches vs MySQL** (was 291/300 under 3s with
    9 correlated-subquery timeouts, 33/291 mismatches); total 111.37s, p50 56.2ms,
    p95 1700.3ms, max 5405.9ms. MySQL 300/300 in 0.63s (p50 1.23ms, p95 6.65ms).
  - **Writes (700): mkddb 700/700, 0 errors, completes** (was 156/700 then stalled on Q0249);
    total 240.47s, p50 5.97ms, p95 1697.6ms, max 44.47s (`Q0348` derived-join bounded update).
    MySQL 700/700 in 2.43s (p50 2.88ms, p95 6.44ms, max 42.1ms).
  - Residual gap is dominated by fixed-width full scans of large/sparse `.fdb` files
    (messages/notifications/posts/comments) in full-scan reads/updates and the derived-join
    `Q0348`; fixed-width footprint unchanged (7.7 GB at reference scale), as expected.
  - Host runs (unconstrained) were much faster (300 reads 18.0s; 700 writes 67.4s); container
    timings above are authoritative under the 1-CPU/1-GiB target and shared-host noise applies.

---

## 6. Docs status

- `HANDOFF.md` — updated 2026-12-28 with the P1–P4 reverification results (§2, §5.9, §7, §13) and the doc-audit reconciliation.
- `MYSQL_COMPAT_EXTENDED.md` / `MYSQL_COMPAT_1000.md` / `testdata/mysql_compat/README.md` —
  reports show 1000/1000 and 243/243; the README was corrected from 215 to the actual 243-statement
  extended corpus, and durations match the checked-in result JSON.
- `HOW_IT_WORKS.md` — reconciled during the 2026-12-28 doc audit: SRID/geometry metadata,
  JSON type/structural comparison, functional/prefix indexes + online builds, exhaustive join
  reorder/optimizer_trace, PAM/LDAP/Kerberos auth, optional resultset metadata,
  `backfill_row`/`TRUNCATEROW`; ENUM/SET label-order gap and other residuals remain explicitly
  noted in §6–§7.
- `WIDTH_OPTIMIZE.md` — usage/rules/caveats for `mkddb optimize` (dry-run vs `--apply`, `--slack`,
  integer downcasts, skipped columns, binary padding behavior, exact-fit trade-off) plus
  `backfill_row`/`TRUNCATEROW`/`truncaterow_on_compact` slot reclamation behavior.
- `MYSQL_SYNTAX_TEST.md` / `testdata/mysql_syntax/results.json` — refreshed to the latest
  2026-12-28 execution-smoke run: **1,515/1,614 pass (99 failures)**, parser 1,614/1,614 +
  65/65; §5 has the current per-kind/failure breakdown.
- `KV_ENGINE.md` — updated for 64-way per-shard data maps/mutexes, incremental rehashing,
  in-memory listpacks, skiplist sorted sets, and current residual limits.
- `MYSQL_COMPAT_1000.md` / `MYSQL_COMPAT_EXTENDED.md` durations now match the checked-in JSON.
- `MYSQL_REPL_CERT.md` / `testdata/mysql_repl_cert/results.json` — 3/3 recorded 2026-12-27
  23:47 UTC on disposable MySQL 8.4.13 gtid_mode=ON (`127.0.0.1:33064`, currently stopped).
- `LOADTEST.md` and `LOADTEST_1CPU_1GB.md` are explicitly labeled historical measurement
  snapshots; their numbers are preserved and superseded gaps point to current docs.
- `install.md`, `ADMIN.md`, `ONBOARDING.md`, `WHYUS.md`, `OPTIMIZATION_TECHNIQUES.md`,
  `WIDTH_OPTIMIZE.md`, `REPORT.md` — reconciled row-reclamation/feature/gap statements and
  historical banners.
- Historical `world` docs/bench reports and frozen Change 001 artifacts are unrelated to the
  engine gap pass and remain intentionally unchanged.

---

## 7. Prioritized remaining work for MySQL drop-in

### P0 — non-negotiable blockers

**Accepted compatibility choice (not a blocker):** custom `.fdb/.wal/.hist` files are
intentionally not InnoDB-compatible at the data-directory level. mkddb's drop-in scope is
wire/SQL compatibility; migrating an existing MySQL datadir requires a logical export/import
path (or a converter), and InnoDB-compatible storage is out of scope unless this decision is
revisited.

1. **Text-family fixed-width semantic gaps (verified 2026-12-28):**
   - JSON is stored as canonicalized fixed-width text, not MySQL's binary JSON on disk;
     JSON functions/comparison match MySQL for tested type/structural ordering/schema/pretty/
     search/storage cases (`TestJSONBinaryTypeAndSchemaSemantics`), and binlog uses MySQL
     binary JSON.
   - **ENUM/SET ordering remains label-based** — live probe vs MySQL 8.4.13: `ENUM('b','a')`
     `ORDER BY v` returned `a,b` (MySQL `b,a`) and `v+0` returned NULL (MySQL index `1,2`).
   - Geometry SRID is now implemented (column `POINT SRID 4326`, metadata/enforcement,
     `ST_SRID`, `ST_GeomFromText(...,srid)`, WGS84/3857 transform, ST_AsGeoJSON, geodesic
     `ST_Distance`, SRS validation per `TestGeometrySRIDAndWKB`), but **live parity bugs
     remain:** `ST_GeomCollFromText('MULTILINESTRING(...)')` and
     `ST_MultiLineStringFromWKB(<valid WKB>)` fail while MySQL returns the geometry; wrong-type
     `ST_GeomCollFromWKB` returns generic 1416 vs MySQL 3516. Internal storage is
     `SRID=<id>;<WKT>` text prefix + WKT/WKB, not MySQL 4-byte SRID+WKB.
   - Bare text-family defaults reserve 255/65,535-byte inline slots (pick `(n)` widths for
     compact rows; `mkddb --db DIR optimize --table T [--apply]` right-sizes existing tables);
     trailing NUL bytes in binary/geometry cannot be distinguished from fixed-slot padding.

### P1 — functional/semantic parity gaps (highest impact next)
- **SQL collation/charset (largely closed 2026-12-28):** generated MySQL 8.4.13 UCA/ICU
  weight tables cover 286 collation specs (`collation_tables.go` + `collation_weights.go`):
  62 0900 collations incl. locale overrides/contractions/expansions (sv/da/cs/de/tr/pl,
  ß/æ/œ/ø), 129 legacy (unicode/general/unicode_520/locale), 58 single-byte charset tables,
  latin1/ascii PAD/NO PAD, WEIGHT_STRING hex, weighted LIKE — verified by
  `TestICUCollationWeightsAndLocales`. **Residual:** 18 CJK collations (`big5_*`, `cp932_*`,
  `eucjpms_*`, `euckr_*`, `gb18030_*`, `gb2312_*`, `gbk_*`, `sjis_*`, `ujis_*`) remain
  `fallback` legacy comparison; REGEXP/REGEXP_LIKE/REGEXP_REPLACE/REGEXP_SUBSTR/REGEXP_INSTR
  use Go regexp (not ICU/collation-aware); full coercibility/word-boundary edge semantics not
  exhaustively MySQL-diffed.
- **SQL modes (mostly closed 2026-12-28):** verified behavior for IGNORE_SPACE,
  NO_AUTO_VALUE_ON_ZERO, ALLOW_INVALID_DATES, TIME_TRUNCATE_FRACTIONAL,
  NO_ENGINE_SUBSTITUTION, PAD_CHAR_TO_FULL_LENGTH, NO_ZERO_DATE/NO_ZERO_IN_DATE,
  NO_UNSIGNED_SUBTRACTION, ANSI_QUOTES/PIPES_AS_CONCAT/HIGH_NOT_PRECEDENCE/
  NO_BACKSLASH_ESCAPES, PERSIST/PERSIST_ONLY/RESET PERSIST persistence across reopen
  (`TestSQLModeEffectsAndPersist`, `TestSQLModesExpansionAndEffects`), plus default
  validation 1067. **Residual:** `NO_DIR_IN_CREATE` is only accepted in the mode whitelist —
  DATA/INDEX DIRECTORY syntax is not implemented at all; remaining error/warning aggregation
  vs MySQL MTR not tested.
- **Stored programs/triggers/events/views/UDF (largely closed 2026-12-28):** routine
  characteristics/COMMENT/SQL SECURITY/`DEFINER` metadata, `SHOW CREATE FUNCTION|PROCEDURE`,
  `SHOW FUNCTION|PROCEDURE STATUS`, information_schema.ROUTINES/PARAMETERS, ALTER routine
  COMMENT/SECURITY, wrong-kind DROP/SHOW CREATE errors 1304/1305, duplicate 1304, definer
  metadata; UDF `CREATE [AGGREGATE] FUNCTION ... SONAME` persists mysql.func, SHOW CREATE,
  1125/1126/1064 errors, `RegisterUDF` callable (`TestRoutineAndUDFMetadata`); cursors/
  handlers/dynamic SQL/OUT-INOUT, BEFORE trigger `NEW` mutation/SIGNAL, event scheduler and
  event DDL, updatable views/temp tables/XA (`programmability_test.go`,
  `runtime_features_test.go`). **Residual:** SQL SECURITY DEFINER/INVOKER is metadata-only —
  no definer/invoker privilege switch or routine `EXECUTE` privilege enforcement in code;
  `SONAME` does not load native libraries (only in-process `RegisterUDF`); `INSTALL PLUGIN`
  only handles GROUP_REPLICATION (no general plugin ecosystem); event scheduler has verified
  `-race` data races (§2) and long-run behavior not stress-certified; exotic handler/cursor/
  view edge matrix not MySQL-diffed.
- **Type/function edge semantics (much improved; residual edges):**
  - JSON: type labels (INTEGER/UNSIGNED INTEGER/DOUBLE/DECIMAL/BOOLEAN/NULL), DOUBLE
    normalization (`1e2`→`100.0`, `1e-7`→`0.0000001`), structural equality/ordering/type
    precedence, ORDER BY JSON, JSON_PRETTY/JSON_SEARCH ordering+patterns/JSON_STORAGE_SIZE/
    JSON_SCHEMA_VALID/JSON_SCHEMA_VALIDATION_REPORT, `[last]`/`[last-n]` paths, JSON path
    errors 3141/3143/3140 (`TestJSONBinaryTypeAndSchemaSemantics`,
    `TestJSONErrorCatalogParity`, `TestJSONEdgeSemantics`).
  - Geometry SRID/WKB/WGS84 as above, with the listed `ST_GeomCollFromText`/
    `ST_MultiLineStringFromWKB` failures and 3516 error-code gap.
  - **Residual:** ENUM index ordering/numeric index still wrong; named timezone/DST is
    unsupported (`mysql.time_zone_name`/`time_zone` contain only a UTC row); full DECIMAL
    precision/scale/overflow/rounding matrix and temporal zero-date/TIME/TIMESTAMP/fsp edges
    not exhaustively MySQL-diffed; JSON_TABLE full grammar/edge semantics, on-disk binary JSON
    storage, and full JSON path error message parity remain; SET bitmask/index ordering limited
    to normalization.
- **DDL/physical features (improved; residual):**
  - **Fixed/closed:** partition management operations — TRUNCATE/DROP/REBUILD/EXCHANGE/
    REORGANIZE PARTITION, INSERT/UPDATE/DELETE `PARTITION(...)` clauses, RANGE/LIST COLUMNS
    multi-column tuples, partition errors 1505/1507/1508/1509/1512/1526/1732/1735/1736/1737/
    1747/1748, SHOW CREATE partition formatting (`TestPhysicalPartitionOperationsErrors`);
    functional-expression + prefix index execution and online builds incl. SHOW INDEX
    EXPRESSION/SUB_PART, information_schema.STATISTICS, DML invalidation, join lookup
    (`TestFunctionalAndPrefixIndexExecution`, `TestOnlineFunctionalAndPrefixIndexBuilds`);
    expanded mysql.* tables (user/db/tables_priv/columns_priv/procs_priv/proc/func/event/
    servers/tablespaces/plugin/role_edges/default_roles/global_grants/time_zone*/
    user_attributes) and sys views (schema_table_statistics, schema_index_statistics,
    statements_with_errors_or_warnings, schema_object_overview, io_global_by_file_by_bytes,
    user/host_summary, sys_config, session, innodb_buffer_pool_stats,
    memory_global_by_current_bytes); `TestTablespaceAndEngineDDL`,
    `TestXAFormatIDAndCrossSession`, `TestLoadDataIgnoreStartingByCharsetAndDefaults`,
    `TestBackupRestoreAndIOUringFallback`.
  - **Residual:** partitions remain logical (single table storage; no per-partition files or
    physical exchange); tablespaces store catalog metadata only (no `.ibd`/datafile creation);
    storage engine/row-format/compression/encryption options are validated/metadata-level, not
    physical engine behavior; online DDL beyond fixed-width/functional/prefix index builds is
    blocking; MySQL data-dictionary depth, full `mysql.*`/`sys` (subsets ~16/~14), and
    SHOW/INFORMATION_SCHEMA breadth remain; LOAD DATA/XA/backup-restore edge semantics and
    MySQL-format physical import not covered.
- **Optimizer/execution depth (improved; residual):**
  - **Fixed/closed:** exhaustive join reorder with statistics, EXPLAIN text `JoinPlan(...)`,
    FORMAT=JSON, FORMAT=TREE, session `optimizer_trace` + `information_schema.optimizer_trace`
    recording/disable (`TestExhaustiveJoinReorderAndExplainTrace`,
    `TestJoinReorderWithOnlyWherePredicates`); LEFT/RIGHT/NATURAL/USING outer joins
    (`TestJoinCoverageLeftRightNaturalAndReorder`); window frames/groups/exclude/range/parallel
    windows; vectorized aggregate/expression kernels, expression VM breadth; query result
    cache, query timeout, spill-to-disk, parallel scan/aggregate/topK, session tracking/query
    attributes, ANALYZE statistics/cost-based index choice.
  - **Residual:** no optimizer hints (`/*+ ... */`), no resource groups; no explicit
    semi/anti join transform optimization (EXISTS/IN derives execute via subquery paths);
    EXPLAIN/optimizer_trace schema/format is custom-simplified, not byte-identical MySQL;
    join reorder exhaustive only on bounded join sets; JIT/VM and vector paths do not cover
    all functions/subqueries/aggregates; no full cost-model parity.

### P2 — replication, HA, wire, ops
- **Replication**:
  - **Verified implemented:** external MySQL 8.4.13 replica of mkddb over
    `COM_BINLOG_DUMP_GTID` (GTID auto-position) with native ENUM/SET, binary JSON,
    GEOMETRY SRID+WKB, TIMESTAMP2 metadata (DDL/DML/types verified); mkddb replica of
    external MySQL 8.4.13 via file/pos binlog with caching_sha2 auth; TCP
    network-transport Group Replication with term/view consensus log, majority quorum,
    membership join/recovery, heartbeats/elections/failure detection/log reconciliation,
    write permits + conflict certification, flow control, and 3-process failover/recovery/
    multi-primary/quorum-loss tests; InnoDB Cluster metadata + failover (`cmd/mysqlreplcert`
    3/3 recorded 2026-12-27 23:47 UTC on disposable gtid oracle 127.0.0.1:33064 — not re-run on
    2026-12-28 because that oracle is stopped; `go test ./cmd/mysqlreplcert` skips without
    env). See `MYSQL_REPL_CERT.md`. `TestExternalReplicaFailoverToPromotedCopy` passes in
    normal suite.
  - **Verified remaining:** certify against a real multi-node external MySQL InnoDB
    Cluster/MySQL Router deployment with fencing/AdminAPI orchestration (cert case 3 is a
    mkddb-internal TCP group, not external MySQL); persist the group consensus log across a
    simultaneous full-cluster restart — verified `group_replication.state` stores only
    group+uuid and `groupNode.log` is in-memory only; multi-source replication channels
    (`FOR CHANNEL` absent; only `SOURCE_CHANNEL_BINDING` is in a skipped-options list);
    additional binlog event/edge metadata beyond tested corpus.
- **Wire/security**:
  - **Verified implemented:** PAM/LDAP-simple/PLAIN-SASL/Kerberos external auth
    (`auth_external.go`, `auth_pam.go`, `auth_ldap.go`, `auth_kerberos.go`) with CLI flags,
    `IDENTIFIED WITH`/ALTER USER/mysql.plugin listing; limits: Kerberos crypto delegated to
    configured verifier/command, LDAP SASL PLAIN only; optional resultset metadata
    (`optional_metadata_test.go`); JSON 3141/3143/3140 + selected wire mappings/warnings
    (`error_catalog_test.go` engine+wire); TLS matrix (Go driver CA-verified, mysql/mariadb
    CLI `--ssl-ca`/verify, clear-password auth over TLS; client-cert policy in `auth.go`);
    LOCAL INFILE toggle + 1148 + raw non-local path (`TestRawLoadDataLocalInfile`); basic
    `COM_CHANGE_USER`; zstd decode+compressed-block encode; prepared/cursor/bulk execute
    paths; `TestExternalMySQLClientCLI`.
  - **Verified remaining:** exhaustive byte-identical MySQL error/warning catalog and syntax
    `near '...' at line N` snippets/diagnostics stacks; old_password plugin absent;
    `COM_CHANGE_USER` minimal (no plugin/auth-switch renegotiation, charset/attrs handling);
    LOCAL INFILE policy edges and `SHOW VARIABLES local_infile` hardcoded "0" in
    `mysqlwire/query.go:876` even when `--local-infile` (`performance_schema` also hardcoded
    "0"); compression+TLS combination untested; prepared/cursor protocol edge matrix partial;
    TLS policy/auth-cache edges not exhaustive.
- **Ops/performance**:
  - **Verified implemented:** real buffer-pool counters (`Innodb_buffer_pool_read_requests/
    write_requests/pages_total/pages_dirty/pages_data/pages_flushed`, checkpoint flush,
    `information_schema.INNODB_BUFFER_POOL_STATS`, `sys.innodb_buffer_pool_stats`,
    `performance_schema.memory_summary_global_by_event_name`,
    `TestRuntimeBufferPoolCounters`); real wire `Bytes_received/sent`/`Connections` counters
    (`TestWireNetworkSocketAndBufferCounters`); perf_schema 69 virtual-table cases
    (statement/transaction/waits/stages rings+digests, setup instruments/consumers,
    global/session vars, user variables, file instances, memory summary, preparation,
    replication/group tables, error summary); history auto-prune/compact
    (`TestHistoryMaxBytesAutoPrune`, `TestDisableHistoryAndCompact`); CLI `--metrics-addr`/
    `--pprof`/`--metrics-token-file`, `--auto-analyze-threshold`, slow-query log, query digest
    capture in perf_schema.
  - **Verified remaining:** full MySQL performance_schema instrumentation parity (all
    consumers/instruments/fields, long histories, memory accuracy, buffer/network
    approximations not exhaustively audited); `sys` schema subset (~14 views); cold-storage
    tiering only compressed sidecars (`MKZ1`) for secondary/fulltext/spatial indexes — no data
    tiering; backup/restore/export/import use custom formats, no MySQL-format physical
    import/upgrade production tooling; metrics/observability minimal.

### P3 — KV/Redis residual (tracked separately, not MySQL drop-in)
- Thread-per-core command workers (per-shard data-map ownership + per-shard mutex + incremental
  rehash + skiplist ZSets + in-memory listpacks exist; commands still execute on caller/wire
  goroutines with command-lock striping).
- Incremental rehash for every collection map (store shards/version maps/ZSet dict done;
  hash/set/stream Go maps when unpacked); small-ZSet listpack mode + configurable listpack
  thresholds/OBJECT FREQ/IDLETIME details.
- Full Lua 5.1/Redis Lua parity: complete pattern engine (`%b`, `%f`, backrefs, position
  captures), `string.dump`, `debug`/`io`/`os` edge semantics, coroutine stack traces/errors,
  Redis helpers (`cmsgpack`/`struct`/full `cjson`, `redis.setresp`, replication flags/errors/
  replies), exact 5.1 coercions/formatting/gc.
- Real Redis Cluster bus/gossip/failure detection/epoch voting/automatic resharding/cluster TLS
  beyond RESP peer sync/manual migration/FAILOVER; remaining niche commands, full RESP3/ACL/
  CLIENT/COMMAND metadata/keyspace-notification coverage, slowlog/stats/MONITOR depth, blocking
  command edge semantics under disconnect/MULTI/scripts.

### P4 — certification before any drop-in claim
- **Verified PASS (2026-12-28 final resolution pass):** `go test ./... -count=1` (exit 0,
  all packages ok; table in §2); `gofmt -l internal cmd` clean; `go vet ./...` clean;
  differential 1000/1000 + 243/243 live-verified against MySQL 8.4.13 oracle (clean
  state); parser corpus test 1,614/1,614 valid parsed + 65/65 invalid rejected; MTR-style
  suite (4 `.result` files) passes in `go test`; **`go test -race ./internal/mkddb
  ./internal/mkddb/kv ./internal/mkddb/rediswire ./internal/mkddb/mysqlwire -count=1`
  exits 0**; parser execution smoke is **1,518 executed + 27 expected MySQL-parity errors
  + 69 remaining failures (1,545 non-failing / 1,614)** with `testdata/mysql_syntax/results.json`
  regenerated; expected error codes/SQLSTATEs pinned per ID in `cmd/mysqlsyntax/exec_smoke.go`.
  Local Router/fencing protocol model passes (`go test ./cmd/mysqlreplcert -run TestLocalRouterFencingModel`).
- **Verified not run / honest residuals:**
  - External MySQL replication cert remains recorded **3/3 historical** (MySQL 8.4.13
    disposable GTID oracle 127.0.0.1:33064, 2026-12-27 23:47 UTC, now stopped); not re-run
    2026-12-28. Real external InnoDB Cluster/MySQL Router fencing cert is env-gated
    (`MKDD_EXTERNAL_MYSQL_ROUTER_ADDR`, optional `MKDD_EXTERNAL_MYSQL_OLD_PRIMARY_ADDR`) and
    not run in this environment; only the local 3-member Router/fencing model ran.
  - Simultaneous full-cluster restart bootstrap is not implemented (single-node/seedless
    restart reloads persisted `group_replication.log`; members rejoining a live quorum
    recover via join snapshot); per-partition storage remains inside the single fixed-width
    table file (static pruning/MAXVALUE fixes/slot operations implemented, no separate
    partition datafiles); native MySQL UDF `.so` ABI needs a real shared library to
    validate (helper protocol/aggregate tests use a fake helper); LDAP SASL is PLAIN-only
    / Kerberos crypto delegated to verifier command; `COM_CHANGE_USER` renegotiation and
    compression+TLS combination coverage remain partial.
  - Long-running soak (normal test uses `MKDB_SOAK_SECONDS` default 300ms only), full MySQL
    `mysql-test` suite, sysbench/TPC-C, exhaustive crash/race matrices, multi-driver
    matrix beyond Go driver/mysql/mariadb CLI, and large-packet/result benchmarks not run.
  - Docs reconciled in this pass: `HANDOFF.md`, `HOW_IT_WORKS.md`, `MYSQL_SYNTAX_TEST.md`,
    `testdata/mysql_syntax/results.json`, `MYSQL_REPL_CERT.md`, `LOADTEST.md`, `REPORT.md`,
    `WHYUS.md`, `install.md`; remaining historical snapshots remain labeled historical.

---

## 8. Key pitfalls / verification notes

- Always inspect `git status`/mtimes before editing; preserve uncommitted/untracked work from
  other chats.
- **Storage format compatibility is an accepted expected choice:** do not re-open custom
  `.fdb/.wal/.hist` / non-InnoDB-compatibility as a blocker. Scope is wire/SQL compatibility;
  existing MySQL datadirs require logical export/import, not a file-level swap (see §1/§2/§7).
- **Strict fixed-width invariant:** every column is inline fixed width; never add overflow pages,
  row descriptors or variable-length row allocation. Derived fixed-width sidecars (`.used`
  bitset, `.idx` hash, `.cidx` composite hash, `.btree` ordered/covering indexes, `.hist`,
  `.wal`) are allowed and do not change the `.fdb` row layout. `row_width = 1 + ceil(cols/8) + Σ
  column widths`, `offset = 4096 + slot*row_width`, `.fdb` size = `4096 + rows*row_width`.
  `TEXT`/`BLOB`/`JSON`/geometry accept `TYPE(n)` fixed widths (defaults 255 TINY*, 65,535
  otherwise); ENUM/SET widths derive from members. Values are inline zero-padded/trimmed;
  oversized values return 1406 (non-strict TEXT/BLOB truncate with warning). `TestFixedWidthProofForTextFamily`
  enforces this invariant (row_width 554, file size 5204 for 2 rows, raw offsets, no `.ovf`).
- Schema/Column backrefs (`Column.schema`) are used for qualified JSON error messages and are
  attached by `BuildSchema`/`Validate`/`recomputeSchema`/`cloneSchema`.
- All types are fixed width: `indexedColumns`/hash indexes and persisted B+tree secondary
  indexes cover text-family columns; `btree.go` encodes text/enum/set lowercased and
  JSON/blob/geometry raw. Do not reintroduce variable-length index skips.
- Binlog row capture encodes text-family columns through `binlogRowChange.OldVals/NewVals`
  (`map[string]string`, binary kinds base64-encoded); keep `captureVarVals`/
  `encodeRowImageFromMeta`/`binlog_decode` in sync when adding types.
- `X'...'`/`B'...'` literals decode to binary bytes in `query/expr.go`.
- `cmd/mkddb` dependency boundary must stay stdlib + local packages (verified above).
- MySQL oracle container used for differential runs on `127.0.0.1:33062` (db `compat`,
  password documented in reports/commands; use `-password` in runner when password is set).
  Alternative disposable oracle `127.0.0.1:33064` with `gtid_mode=ON` was used for
  `cmd/mysqlreplcert` and is currently stopped.
- **ENUM/SET ordering:** stored/enforced by labels, not ENUM index ordering. Verified live
  2026-12-28: `ENUM('b','a')` sorts `a,b` (MySQL `b,a`) and `v+0` returns NULL (MySQL `1,2`).
  Do not claim ENUM semantic parity until fixed.
- **Geometry parity bugs (verified 2026-12-28):** `ST_GeomCollFromText('MULTILINESTRING(...)')`
  and `ST_MultiLineStringFromWKB(<valid WKB>)` fail while MySQL 8.4.13 accepts; wrong-type
  `ST_GeomCollFromWKB` returns generic 1416 vs MySQL 3516. Fix before geometry parity claims.
- **Race traps (verified 2026-12-28):** event-scheduler goroutines race with query/DDL paths
  (`clearWarnings` vs `recordPerfStatement`; `runDueEvents` map vs `execTriggerEventSQL`),
  kv `(*Store).nowMs` races test clock hook (`store_test.go:322`), rediswire `lastConnID`
  read races test atomic (`server_test.go:36`), mysqlwire `TestWireSQLModeCollationAndFilteredStreaming`
  times out under race. `go test -race` on the four core packages currently exits 1 (§2).
- **Extended differential corpus is not idempotent on dirty state:** it drops `ext_parent2`
  before `ext_child2`; clear leftover `ext_child2`/`ext_parent2` on BOTH engines (or start
  fresh mkddb) before re-running, otherwise both report matching errors (241/243) until
  cleared. `SHOW VARIABLES local_infile` and `performance_schema` are hardcoded "0" in
  `mysqlwire/query.go` even when enabled (wire fidelity bug).
- Differential runner compares error code/SQLSTATE/message with only selected database name
  normalization; keep canonical messages in engine/wire when adding corpus cases.
- `putRowUndoLocked` row capture feeds MySQL binlog row events; if adjusting write paths keep
  `stmtRowChanges`/tx binlog behavior and WAL/recovery ordering intact.
- Warning semantics are statement-scoped with MySQL timing: `SHOW WARNINGS` preserves warnings,
  `SELECT @@warning_count` reads previous count then clears; preserve when touching diagnostics.
- Online index build mutates table schema hash in-place (header + catalog) after snapshot delta
  merge; only catalog-reloadable paths are safe for online builds (fallback for unsupported
  index shapes).
- KV Store operations lock store shards; wire layer still has 64-way command-lock sharding;
  avoid nesting wire mutation into Store global locks in a way that reintroduces deadlock.
- KV `store.entries` is gone; use `s.shards` / `shardForKey` / `incHashMap` (existing tests were
  updated; hidden/older tests accessing `st.entries` would need adaptation).
- `perf_schema.go` virtual tables read shared core rings under locks; keep lock ordering with DB.mu.
- MySQL bins/scripts under `cmd/mysqlcompat`/`testdata/mysql_compat`; testdata reports should be
  regenerated when corpus/final binary changes.

---

## 9. Quick commands

```bash
cd /Users/ryanwong/projects/world_model/methodology/playground

git status --short
gofmt -l internal cmd
go vet ./...
go build ./...
go test ./... -count=1
go test -race ./internal/mkddb ./internal/mkddb/kv ./internal/mkddb/rediswire ./internal/mkddb/mysqlwire -count=1
go test ./cmd/mysqlsyntax -count=1 -v
go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' ./cmd/mkddb | grep -v '^$' | sort -u

# focused new-feature tests
go test ./internal/mkddb -count=1 -v -run 'TestForeignKey|TestStoredProgramDiagnostics|TestSQLModes|TestPartition|TestDecimal|TestOnlineIndex|TestGroupReplication|TestDDL|TestOptimizeTableWidths'
go test ./cmd/mkddb -count=1 -v -run 'TestRunOptimize|TestChooseOptimizeTable|TestNormalizeOptimizeTable'
go test ./internal/mkddb/mysqlwire -count=1 -v -run 'TestZstd|TestAuth|TestBinlogDump|TestProtocol|TestError'
go test ./internal/mkddb/kv ./internal/mkddb/rediswire -count=1 -v

# MySQL differential (start mkddb wire server + MySQL 8.4 oracle independently)
go run ./cmd/mysqlcompat -queries testdata/mysql_compat/extended.sql \
  -mkddb-addr 127.0.0.1:33071 -mysql-addr 127.0.0.1:33062 \
  -mkddb-db compat -mysql-db compat -user root -password <pw> \
  -show 10 -out testdata/mysql_compat/extended_results.json
go run ./cmd/mysqlcompat -queries testdata/mysql_compat/queries.sql \
  -mkddb-addr 127.0.0.1:33071 -mysql-addr 127.0.0.1:33062 \
  -mkddb-db mkddb -mysql-db compat -user root -password <pw> \
  -show 5 -out testdata/mysql_compat/results.json
```

---

## 10. Bottom line for next chat

- The user's remaining gap list has been implemented across SQL, wire, KV, replication, and
  storage surfaces. `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/`GEOMETRY`/`VARCHAR(MAX)` are supported
  as **strictly fixed-width inline columns** with explicit/default widths (no overflow sidecar,
  descriptor or variable-length allocation), proven by `TestFixedWidthProofForTextFamily`
  (row_width=554, `.fdb` size=4096+2×554, raw inline bytes, no `.ovf`, oversize 1406).
- Table width optimizer CLI: `mkddb --db DIR optimize [--table TABLE] [--apply] [--slack N] [--json]`
  (`internal/mkddb/width_optimize.go`, `cmd/mkddb/optimize.go`, `WIDTH_OPTIMIZE.md`) shrinks
  length-bearing fixed widths and downcasts integer columns to live/default data; dry-run by
  default, `--apply` rebuilds and refreshes index sidecars/caches.
- Row reclamation: `backfill_row` (global `SET GLOBAL`/`PERSIST`, CLI `--backfill-row`, table option
  `BACKFILL_ROW=1|0`/ALTER, admin Settings/Table settings) reuses deleted/empty slots on insert
  with a header-persisted free cursor; `TRUNCATEROW` (SQL statement, CLI `truncaterow`, admin
  endpoint/button, `truncaterow_on_compact` on `COMPACT`) packs live rows, renumbers rowid IDs
  `1..N` with FK remap, and truncates `.fdb` to `4096 + N*row_width`; tests
  `backfill_truncaterow_test.go`, `cmd/mkddb/truncaterow_test.go`,
  `internal/mkadmin/http/settings_truncaterow_test.go`.
- **2026-12-28 reverification:** `go test ./... -count=1` (exit 0), `gofmt`, `go vet` are green;
  differential certifications remain 1000/1000 + 243/243 (live-re-verified against MySQL
  8.4.13); latest-pass focused tests pass (ICU collations, routine/UDF metadata, partition
  ops/errors, JSON type/schema semantics, geometry SRID/WKB). **However P1–P4 are NOT all
  fixed:** `go test -race` on the four core packages FAILS (7 data races + 1 timeout — §2/§13),
  parser execution smoke is 1,515/1,614 (99 failures; previous baseline 1,545/69, refreshed results.json matches 1,515/99), and verified
  residuals remain: ENUM/SET label ordering, `ST_GeomCollFromText`/`ST_MultiLineStringFromWKB`
  parity bugs, 18 CJK fallback collations + collation-unaware REGEXP, `NO_DIR_IN_CREATE`
  unimplemented, routine SQL SECURITY not enforced, UDF in-process only, named timezone/DST
  absent, logical-only partitions/metadata-only tablespaces, no optimizer hints/resource
  groups/semi-join transforms, consensus log in-memory only, no multi-source channels, no
  external real InnoDB Cluster/MySQL Router certification, partial error catalog/protocol
  edges, perf_schema/mysql/sys subsets. See §7 (updated verified status) and §13.
- **Drop-in readiness is still NO for a literal universal MySQL replacement**: scope is
  wire/SQL compatibility; the custom `.fdb/.wal/.hist` storage format is an accepted expected
  choice and intentionally not InnoDB-compatible at the data-directory level (existing MySQL
  datadirs require logical export/import, not file-level swapping). Remaining true gaps are
  the verified §7 items above. Replication/HA includes TCP network-transport Group Replication
  consensus + 3-process failover/recovery tests and recorded external MySQL 8.4.13 cert 3/3
  (`cmd/mysqlreplcert`, `MYSQL_REPL_CERT.md`); remaining there is multi-node external MySQL
  InnoDB Cluster/MySQL Router fencing certification, persisting consensus log across
  simultaneous full-cluster restart, and multi-source channels.
- Do not reimplement completed work without checking code/tests; next work should target the
  verified P0/P1/P2/P4 residuals above, fix the `-race` failures and geometry/ENUM bugs, and
  reconcile stale docs/execution-smoke results.

---

## 11. Addendum (latest pass): auth plugins, optional resultset metadata, error/warning catalog, certification

- **External auth plugins** (`internal/mkddb/mysqlwire/auth_external.go`, `auth_pam.go`,
  `auth_ldap.go`, `auth_kerberos.go`):
  - `authentication_pam`: cleartext client flow (`mysql_clear_password`), host callback or static
    PAM accounts, SQL-account fallback; CLI `--pam-service` / `--pam-accounts-file`.
  - `authentication_ldap_simple` / `authentication_ldap_sasl`: minimal BER LDAP v3 client with
    direct DN bind, search+bind, SASL PLAIN, `ldaps://`, StartTLS, DN/filter escaping and
    timeouts; CLI `--ldap-*` flags.
  - `authentication_kerberos`: GSSAPI/SPNEGO/AP-REQ parser (`ParseGSSAPIToken`) extracting client
    and service principals; pluggable `Verify` callback or `VerifyCommand` helper; service
    principal/realm enforcement; CLI `--kerberos-*` flags.
  - Handshake negotiates client-side plugin names (`mysql_clear_password` for PAM/LDAP); SQL
    `IDENTIFIED WITH`/`ALTER USER` accept all four plugins; `mysql.plugin` and
    `performance_schema.plugins` list them. Tests: `auth_external_test.go`,
    `TestTLSMatrixAuthPluginClearPassword`, CLI helper test.
  - Honest limits: Kerberos cryptographic verification is delegated to the configured
    verifier/command (no pure-stdlib keytab GSSAPI crypto); LDAP SASL supports PLAIN only.
- **Optional resultset metadata** (`CLIENT_OPTIONAL_RESULTSET_METADATA`, `resultset_metadata`):
  - Server capability `0x02000000`; session-only system variable (`FULL` default / `NONE`, exact
    MySQL errors 1228/1231/1238/3640); column-count packet carries the metadata flag when
    negotiated; omitted metadata skips result column defs and prepare param/result defs while
    preserving legacy EOF block terminators; binary execute and cursor paths covered.
  - Tests: `optional_metadata_test.go` (text, legacy EOF, prepared, param omission, cursor,
    errors/scope).
- **Error/warning catalog parity**:
  - JSON document/path validation now raises MySQL 3141/3143 with Go-to-MySQL message/position
    mapping (`json_errors.go`) across JSON functions, `CAST(... AS JSON)`, `JSON_TABLE`, and
    column writes (3140 message/position); valid/missing-path/JSON_UNQUOTE/JSON_VALUE semantics
    preserved.
  - Wire mappings/canonicalization added for 1054 (qualified column preserved), 1067, 1093, 1292,
    1504, 3141, 3143; warning parity for `IF [NOT] EXISTS` notes 1050/1051, CAST truncated-integer
    1292, and DECIMAL fractional truncation Note 1265.
  - Tests: `internal/mkddb/error_catalog_test.go`,
    `internal/mkddb/mysqlwire/error_catalog_test.go` (expectations verified against MySQL 8.4.13).
- **Certification additions**:
  - `testdata/mysql_mtr/*.test` + `internal/mkddb/mysql_mtr_test.go`: MySQL-Test-Framework-style
    suite runner (`--echo`, `--error`, `--sorted_result`, `--skip`, `--disable/enable_warnings`)
    covering DDL/DML/FK/JSON/transactions/warnings with 4 checked-in `.result` files.
  - `internal/mkddb/mysqlwire/replication_failover_test.go`: external replica failover over TCP
    to a promoted data-directory copy, verifying continuity and new writes.
  - `internal/mkddb/mysqlwire/tls_matrix_test.go`: Go driver CA-verified TLS, mysql/mariadb CLI
    TLS with `--ssl-ca/--ssl-verify-server-cert`, and clear-password auth plugin over TLS.
  - `internal/mkddb/soak_certification_test.go`: env-tunable concurrent txn/rollback soak
    (`MKDB_SOAK_SECONDS`) and crash-snapshot loop (`MKDB_CRASH_SOAK_ITERS`).
  - Race runs of the new engine/wire tests passed at that pass; **2026-12-28 reverification
    supersedes this**: `go test -race` on the four core packages now fails (7 data races +
    1 timeout — see §2/§13), and the earlier in-progress
    `TestGroupReplicationCrossProcess*` / `TestReplicaAutoPositionAndSemiSync` failures are
    resolved (network group consensus + semisync/auto-position fixes in §12) and
    `go test ./internal/mkddb/mysqlwire -count=1` is green.

---

## 12. Addendum: network-transport Group Replication + external MySQL certification

- **Network transport** (`internal/mkddb/group_network.go`): per-member TCP listener on
  `group_replication_local_address`, framed JSON RPCs; term/view consensus log with
  majority quorum append/commit, leader election with jitter and log up-to-date votes,
  membership join/recovery snapshots, heartbeats, failure detection (`member_expel_timeout`),
  UNREACHABLE/expel, graceful leave, log repair on heartbeat lag, persisted
  `group_replication.state` marker so restarted members rejoin/recover rather than fork a
  solo group.
- **Ordering/conflict/flow control:** leader-granted write permits serialize multi-primary
  write statements and wait for local applier catch-up; leader write-set certification from
  PK metadata (`binlogTableMeta.PrimaryCols`) rejects overlapping in-flight keys (ERR 3101,
  `COUNT_CONFLICTS_DETECTED`); bounded apply queues + leader pause on applied lag/queue
  backlog (`groupFlowHighWater`).
- **Tests:** `internal/mkddb/mysqlwire/group_network_test.go` spawns 3 separate processes
  (`TestGroupReplicationCrossProcessFailoverAndRecovery`,
  `TestGroupReplicationCrossProcessMultiPrimaryConflict`,
  `TestGroupReplicationCrossProcessQuorumLoss`) exercising join, wire DDL/DML replication,
  secondary 1290 rejection, UDF promotion, abrupt kill + survivor election + UNREACHABLE
  marking, InnoDB Cluster metadata, restart recovery, multi-primary conflict serialization,
  and quorum loss/restore. `internal/mkddb/group_network_test.go` covers conflict
  certification keys, PK write-key extraction, and deterministic flow-control pause/resume.
- **External MySQL replication/HA certification:** `cmd/mysqlreplcert` passes **3/3** on
  MySQL 8.4.13 (`gtid_mode=ON`): (1) real MySQL replica of mkddb via GTID auto-position with
  native ENUM/SET, MySQL binary JSON, GEOMETRY SRID+WKB, TIMESTAMP2 DDL/DML verification;
  (2) mkddb replica of real MySQL via file/pos binlog with caching_sha2 auth; (3) networked
  3-member mkddb InnoDB Cluster metadata + promotion + failover. Report:
  `testdata/mysql_repl_cert/results.json`; docs: `MYSQL_REPL_CERT.md`; gated Go test:
  `MKDD_EXTERNAL_MYSQL_CERT=1 go test ./cmd/mysqlreplcert -v`.
- **Wire/binlog fidelity fixes:** engine global system vars over wire (`server_uuid`,
  `gtid_mode`, `server_id`; previously NULL/hardcoded OFF), multi-assignment user vars
  (`SET @a=..., @b=...`), TableMap byte-length charset metadata, native ENUM/SET metadata +
  labels, MySQL binary JSON codec, TIMESTAMP2 flag/storage, GEOMETRY SRID+WKB codec, DDL
  QueryEvents no longer emit spurious XID, replica records DDL QueryEvent GTIDs for
  auto-position, semisync ACK sent before apply, and snapshot views use an independent
  mutex to avoid recursive RLock deadlock with concurrent apply writers.
- **Residual limits:** group consensus log is in-memory per member (restart recovery relies
  on surviving members; simultaneous full-cluster restart is not yet persisted); external
  certification does not run a real multi-node MySQL InnoDB Cluster/MySQL Router with
  fencing; multi-source replication channels remain unexercised.

---

## 13. Verification record (2026-12-28): P1–P4 reverified

This pass re-ran validation and probed disputed claims live. The other agent's
"accepted compatibility choice" decision (custom `.fdb/.wal/.hist` storage is wire/SQL-scope,
not an InnoDB data-directory replacement) was preserved in §1/§2/§7. Its "P1–P4 are fixed"
claim is **partially true only** — many P1 items did land, P2/P4 residuals and new parity
bugs remain.

### Commands run / outcomes

```bash
# in /Users/ryanwong/projects/world_model/methodology/playground
go test ./... -count=1
# PASS exit 0: cmd/mkadmin(0.451s) cmd/mkddb(7.239s) cmd/mysqlcompat(0.464s)
# cmd/mysqlreplcert(1.204s) cmd/mysqlsyntax(0.903s) internal/mkadmin(7.958s)
# internal/mkadmin/http(24.744s) internal/mkddb(231.689s) internal/mkddb/kv(14.387s)
# internal/mkddb/mysqlwire(66.636s) internal/mkddb/query(1.550s)
# internal/mkddb/rediswire(12.401s) internal/world(26.604s)

gofmt -l internal cmd       # initially flagged internal/mkddb/error_catalog_test.go;
                            # fixed (struct-field alignment); now empty
go vet ./...                # exit 0

go test -race ./internal/mkddb ./internal/mkddb/kv ./internal/mkddb/rediswire ./internal/mkddb/mysqlwire -count=1
# FAIL exit 1: 7 "WARNING: DATA RACE" blocks + 1 context-deadline failure
# internal/mkddb FAIL 567.199s: TestEventSchedulerClausesAndAlter, TestScheduledEvents
#   - write DB.clearWarnings (routineExec.execSimpleSQL, event loop) vs read recordPerfStatement
#     (procedural.go/perf_schema.go)
#   - read runDueEvents map vs write execTriggerEventSQL map delete (procedural.go:2187/1897/1972)
# internal/mkddb/kv FAIL: TestKVActiveExpireAndMaxMemory
#   - (*Store).nowMs read store.go:503 vs test write store_test.go:322
# internal/mkddb/rediswire FAIL: TestRedisSlowlogCommandStatsClientAndMonitor
#   - (*Server).lastConnID read ops_redis.go:432 vs test atomic.AddUint64 server_test.go:36
# internal/mkddb/mysqlwire FAIL: TestWireSQLModeCollationAndFilteredStreaming
#   - runtime_wire_test.go:86 context deadline exceeded (20.39s, test budget 20s)

go test ./internal/mkddb -run 'TestICUCollationWeightsAndLocales|TestRoutineAndUDFMetadata|TestPhysicalPartitionOperationsErrors|TestJSONBinaryTypeAndSchemaSemantics|TestGeometrySRIDAndWKB' -count=1 -v
# PASS (0.59s / 0.44s / 1.87s / 0.31s / 0.58s)

# Live differential against MySQL 8.4.13 oracle 127.0.0.1:33062 (root/mkddb, db compat)
go run ./cmd/mysqlcompat -queries testdata/mysql_compat/extended.sql ... -out <scratch>/extended_results.json
# 243/243 pass, 0 mkddb errors, 0 mysql errors, 0 mismatches (clean state)
go run ./cmd/mysqlcompat -queries testdata/mysql_compat/queries.sql ... -out <scratch>/queries_results.json
# 1000/1000 pass, 0 errors, 0 mismatches

# Parser execution smoke with freshly built cmd/mysqlsyntax binary
go build -o <scratch>/mysqlsyntax ./cmd/mysqlsyntax && <scratch>/mysqlsyntax -run -out <scratch>/syntax_results.json
# validSQL: 1614 accepted=1614 execution_smoke_ok=1515 execution_smoke_fail=99
# invalidSQL: 65 rejected_as_expected=65 accepted_unexpected=0
```

### Parser execution-smoke regression detail (1,545/69 → 1,515/99)

All 69 old failures remain failing (0 fixed); **30 newly failing** cases (ID diff):
- **25 stricter MySQL-parity rejections** now correctly error where the synthetic smoke
  harness expects success: `V0040`,`V0041` invalid JSON DEFAULT (`1067`); `V0594` invalid
  default; `V0632`,`V0633`,`V0639`–`V0644`,`V0672` partition management on non-partitioned
  table (`1505`); `V0901`,`V0902` `SHOW CREATE FUNCTION|PROCEDURE` missing (`1305` SMP);
  `V1209`,`V1210`,`V1213`–`V1217` `PARTITION(...)` clause on non-partitioned table (`1747`);
  `V1379` `JSON_OVERLAPS` invalid JSON arg; `V1448`,`V1455`,`V1461` `JSON_MERGE*` invalid
  JSON arg (`3141`).
- **5 genuine geometry parity bugs/edge mismatches (verified live against MySQL 8.4.13):**
  - `V0061`,`V0062`,`V0063`: `ST_GeomCollFromText('MULTILINESTRING((10 10, 11 11), (9 9, 10 10))')`
    (with optional SRID/axis-order) fails mkddb with "Invalid GIS data provided..." while
    MySQL returns `MULTILINESTRING(...)`.
  - `V0092`: `ST_MultiLineStringFromWKB(0x010500000002...)` (with SRID/axis-order) fails
    mkddb "Cannot get geometry object..." while MySQL returns `MULTILINESTRING(...)`.
  - `V0084`: `ST_GeomCollFromWKB(POINT WKB)` both error, but mkddb returns generic 1416
    "Cannot get geometry object..." vs MySQL 3516 "WKB value is a geometry of unexpected type
    POINT in st_geomcollfromwkb".
- Note: `testdata/mysql_syntax/results.json` and `MYSQL_SYNTAX_TEST.md` were refreshed to the
  1,515/99 run during the 2026-12-28 doc audit (`/tmp/mysqlsyntax-audit --run` equivalent).

### Live-probed semantic mismatches

- **ENUM ordering / numeric index:** `CREATE TABLE e (id INT PRIMARY KEY, v ENUM('b','a'));
  INSERT (1,'b'),(2,'a'); SELECT id,v FROM e ORDER BY v,id; SELECT v+0, v FROM e ORDER BY id`
  → mkddb `ORDER BY` returns `2 a` then `1 b` and `v+0` returns NULL; MySQL 8.4 returns
  `1 b` then `2 a` and `v+0` = `1 b`, `2 a` (index order). Confirms ENUM/SET label-order gap.
- **JSON comparison:** `CAST('1' AS JSON) < CAST('"a"' AS JSON)` returns true in both
  (matches latest pass).
- **Geometry:** confirmed `ST_GeomCollFromText` and `ST_MultiLineStringFromWKB` mismatches
  above, plus the `ST_GeomCollFromWKB` error-code gap.

### Differential clean-state caveat

Re-running extended corpus on stale engines gives 241/243 with **matching errors on both
engines** (not mismatches): first Oracle had leftover `ext_child2` referencing `ext_parent2`
so `DROP TABLE IF EXISTS ext_parent2` (corpus line order parent-before-child) gave MySQL 3730
+ CREATE 1050; then the same stale pair on the reused mkddb server gave mkddb 3730/1050.
Clearing `ext_child2`/`ext_parent2` on both engines yields 243/243. This is a corpus
idempotence artifact, not an mkddb correctness mismatch.

### Status summary of the other agent's P1–P4 claim

| Area | Verified status |
|---|---|
| Collation weights/locales | **Landed** (286 specs, real 0900/locale tests pass); residual 18 CJK fallback + Go-regexp collation-unaware |
| SQL modes | **Mostly landed** (IGNORE_SPACE/NO_AUTO_VALUE_ON_ZERO/ALLOW_INVALID_DATES/TIME_TRUNCATE_FRACTIONAL/NO_ENGINE_SUBSTITUTION/PAD/PERSIST etc. verified); `NO_DIR_IN_CREATE` unimplemented |
| Routines/UDF | **Metadata/persistence landed** (SHOW CREATE/ALTER/ROUTINES/PARAMETERS/mysql.func/SONAME errors/RegisterUDF); SQL SECURITY privilege enforcement absent, no shared-lib load, INSTALL PLUGIN only GR, event-loop `-race` races |
| JSON type/schema semantics | **Landed** (JSON_TYPE/number formatting/structural compare/ORDER BY/JSON_PRETTY/SEARCH/STORAGE_SIZE/SCHEMA_VALID/REPORT/`[last]` paths pass); on-disk JSON still canonicalized text |
| Geometry SRID/WKB/WGS84 | **Core landed** (TestGeometrySRIDAndWKB passes); `ST_GeomCollFromText(MULTILINESTRING)` + `ST_MultiLineStringFromWKB` bugs and 3516 code gap remain |
| Partition management | **Landed** (physical/logical partition DDL/ops/errors test passes; storage is logical only) |
| Online functional/prefix indexes | **Landed** (execution + online build tests pass) |
| mysql.* / sys / information_schema | **Expanded subset** (~16 mysql tables, ~14 sys views, ROUTINES/PARAMETERS/STATISTICS/SRS); not full MySQL schemas |
| Optimizer trace / join reorder | **Landed** (exhaustive reorder + EXPLAIN JSON/TREE + optimizer_trace test passes); custom simplified format; no hints/resource groups/semi-join transforms |
| Buffer-pool / wire counters | **Landed** (real counters tests pass) |
| Replication/HA | **Largely implemented, residual** (external cert recorded 3/3; consensus log in-memory, multi-source absent, real external InnoDB Cluster/Router fencing not certified) |
| Wire/auth/errors/protocol | **Partial** (PAM/LDAP/Kerberos flows + optional metadata + TLS matrix + JSON error mappings landed; exhaustive catalog, COM_CHANGE_USER full reauth, local_infile var value, compression+TLS combo remain) |
| Race certification | **FAIL** on core 4 packages (7 data races + 1 timeout) |
| Parser execution smoke | **FAIL / regressed** 1,515/1,614 (99 failures; 30 new vs recorded 1,545/69) |
| Full tests / differential | **PASS** (go test exit 0; 1000/1000 + 243/243 live-re-verified; MTR-style suite green) |
| External MySQL repl cert | Recorded 3/3 on 2026-12-27 23:47 UTC; not re-run 2026-12-28 (gtid oracle 33064 stopped) |


## 14. Addendum (2026-12-28): REALECOM performance plan implementation

Implemented the REALECOM performance plan against the fixed `REALECOMTEST.md`
1,000-statement corpus (700 read / 300 write):

- **Dependent scalar aggregate operator** (`internal/mkddb/correlated_agg.go`):
  correlated scalar SUM/AVG/COUNT/MIN/MAX aggregates with COALESCE/IFNULL
  wrappers, joined inner FROM trees, local predicates and expression/composite
  correlation keys (`DATE(inner) = outer_date`, Q0968–Q0970) execute once as a
  typed-key hash-grouped inner pass (`hash_group`) or per-distinct-key leading
  index probes (`batched_index_probe`) chosen from ANALYZE statistics. Empty/NULL
  group semantics, collation/DECIMAL/DATE coercion, same-table mutation fallback,
  EXPLAIN/TREE, optimizer_trace `dependent_aggregates`, and execution counters are
  wired in. Q0642/Q0643 and Q0968–Q0970 are no longer quadratic.
- **General path**: raw fixed-width predicate filters before decoding survivors
  (`row_pipeline.go`), join hash-key validation before row combination and
  scratch/env reuse in `evalJoin`, tiny pushed right-plan preference over
  per-left index probes, streaming two-table inner/LEFT join top-K (`join_topk.go`),
  streaming grouped aggregates over general joins/LEFT joins/CTEs/expression
  keys (`stream_group.go`), reusable row/eval environments and projection top-K
  in `evalSelectCore`. Fallback shapes are labeled `RelationalPlan(fallback, ...)`
  in EXPLAIN.
- **Fixed per-statement costs**: `SnapshotQueryCurrent` now uses a pinned
  lightweight read view (lazy per-table wrappers, shared catalog maps, lazy
  shared secondary-index cache guarded by captured commit version/writeSeq with
  snapshot-local fallback if writes race); `planSelectParams` caches compiled
  plans by AST/schema/stats/session settings and re-plans bind-dependent
  selectivity under stats; one lifetime per-connection disconnect watcher cancels
  the active query context atomically (no per-query goroutine/ticker); wire output
  uses reusable row buffers and batched framed packet buffers with >16 MiB packet
  splitting, and pinned snapshot SELECTs stream directly with column metadata.
- **Bounded `ANALYZE TABLE`**: small tables stay exact; large tables use a
  deterministic fixed-width row sample with exact row/null counts, Chao NDV,
  scaled MCV counts and sampled histograms, marked `Approximate`.
- **Compatibility fixes found by differential smoke writes**: decimal-literal
  arithmetic and division scale propagation before ROUND, MySQL-compatible
  auto-increment block/gap allocation for multi-row/INSERT IGNORE/INSERT SELECT/
  ON DUP/REPLACE and first-ID LAST_INSERT_ID, REPLACE deleted+inserted affected
  count, and DATETIME metadata propagation for LAG/LEAD/FIRST_VALUE/LAST_VALUE/
  NTH_VALUE window expressions.
- **Harness/corpus**: `bench/realecom/manifest.json` (canonical extraction, 12
  sections, 15 shape classes, fixture keys/dependency DAG, expected read SHA-256,
  write affected rows, 20 final table-state hashes), `cmd/realecomscale`
  (extract, deterministic smoke/mid/reference TSV seed generation, wire loader,
  benchmark driver with class summaries/ratios, baseline comparison, manifest
  updater), `bench/realecom/` fair 1-vCPU/1-GiB container protocol, cold/warm
  scripts, summary tool, and checked-in smoke baselines.

Verification: `go test ./...` green (including new dependent-aggregate,
raw-pipeline/join-topK, stream-group, plan-cache/pinned-snapshot/race,
bounded-stats, arithmetic/auto-inc, decimal-division/window-meta, wire
buffering/streaming/meta, and `cmd/realecomscale` corpus/seed/manifest tests).
Live smoke differential against MySQL 8.4.13 oracle (127.0.0.1:33062) and
mkddb wire server (127.0.0.1:33071, `--query-cache 0`) after ANALYZE TABLE:
700/700 reads match rows and ordered result SHA-256 (0 mismatches); 300/300
writes match affected rows and all 20 final table-state hashes (0 mismatches);
same-job smoke read wall 3.60s mkddb vs 3.86s MySQL (0.93×; class ratios
0.15–1.32× except analytic cte/window/set 1.79×). Q0642 (7.87ms vs 7.48ms) and
Q0643 (11.48ms vs 12.84ms); Q0968–Q0970 use the dependent aggregate operator once
per statement. Host loopback write wall is fsync-skewed vs the Docker MySQL
datadir, so reference write latency ratios come from the identical-container
protocol. See [REALECOM_PERF.md](REALECOM_PERF.md) and
[bench/realecom/README.md](bench/realecom/README.md).

## 15. Addendum (2026-12-30): Priority 3 write-path fast paths

Implemented the per-operation write-path improvements (see [TASKS.md](TASKS.md)
"Priority 3"):

- **WAL staging + single-row collapse:** `Txn` stages frame descriptors and
  flushes one contiguous `WriteAt` per statement (LSN/CRC assigned at flush);
  simple autocommit single-row statements collapse to one `walSingleRow` frame
  with flags for full / empty / absent pre-image, and fresh inserts use a
  compact `walUndoEmpty` marker. Recovery expands both to the same one-row
  statement group and history pre-images. Direct `Begin`/`Put`/`Rollback`
  semantics (frames visible after `Put`, sole-tail truncate vs concurrent-tail
  abort marker) are preserved. New `mkddb_write_wal_write_calls` counter
  exposes WAL `WriteAt` syscall counts.
- **Cheaper history/pre-image work:** pre-image is captured once (shared zero
  row for new slots) and reused for the WAL undo frame and applied history
  entry; explicit-tx undo no longer double-copies.
- **Raw fixed-width INSERT/UPDATE fast paths:** eligible single-row legacy
  INSERT/UPDATE statements encode/decode only changed columns on raw slot bytes
  instead of full `DecodeRow`→map→`evalMapExpr`→`EncodeRow`; triggers,
  unique/composite constraints, partitions, complex expressions and general/FK
  DML keep their existing paths.
- **Per-statement batched secondary-index maintenance:** multi-row DML, general
  INSERT, FK plan apply and CSV import append deltas for all rows under one
  `secIdxMu`/cache lock pass and one compaction-threshold check per cache.
- **Capacity mmap growth:** `.fdb` maps a power-of-two virtual capacity (≥1 MiB)
  and `growDataFileLocked` only `ftruncate`s + advances logical `mmapLen` while
  in capacity, eliminating per-new-slot `munmap`/`mmap` (file size remains exact
  `4096 + slot_count × row_width`).
- **FK parent liveness fast path:** rowid PK references verify slot liveness via
  `WithRawRow` + visibility without decoding the parent row; auto-analyze skips
  tables with known statistics without catalog write locks on threshold windows.

Verification: `go test ./internal/mkddb -count=1` green (351 tests),
`go test -race ./internal/mkddb` on new/concurrency/DML/FK tests green; new
tests/benchmarks in `internal/mkddb/write_path_priority3_{test,bench}_test.go`.
Current host async-WAL scratch benchmarks (2000 iterations, clean run):
YCSB-style single-row UPDATE 0.89 ms/op (125 allocs/op), indexed `k=k+1`
UPDATE 0.65 ms/op (118 allocs/op), new-slot INSERT 0.82 ms/op (149 allocs/op),
explicit-tx INSERT 0.83 ms/op (198 allocs/op). The raw UPDATE path reduced
allocations from 201 to 123 allocs/op versus the WAL-batched build before it,
and `TestRawInsertFastPathParityAndAllocations` /
`TestRawUpdateFastPathParityAndAllocations` assert the raw paths allocate fewer
than the decoded-map legacy paths.

### Continuation: container write-path gate and batch/c=4 margin

The first container ecom matrix exposed c=4 and batch-c=1 cells that needed
more margin. Additional fixes landed:

- Raw general UPDATE/DELETE coverage expanded to LIKE/scalar-function
  predicates and sequential scalar-function assignments; raw DELETE now
  handles inbound RESTRICT/NO ACTION FKs via persisted child indexes with a
  raw-scan fallback; fast datetime literal parsing avoids `time.Parse` in row
  comparisons.
- Commit grace is scoped to same-table WAL writers (`walWriters > 1`) and the
  legacy single-row update path flags the coalescing probe, making the
  same-table probe deterministic at c=4/16 without slowing disjoint-table
  cells.
- Statement timing overhead trimmed (shared statement start, cached SQL
  digests, fewer hot clocks while retaining non-zero counters); query-timeout
  clock wakeups scale with the timeout (5ms short timeouts, up to 250ms for the
  default 30s).
- `findColumnInRel` now avoids per-column `strings.ToLower` allocations.
- Explicit-transaction DML leaves may use visibility-preserving rowid point /
  `IN`-list / selective-range plans; batch multi-table UPDATE/DELETE with PK
  predicates no longer fall back to full table scans.
- New regression tests: `tx_dml_rowid_plan_test.go`
  (`TestFindColumnInRelCaseInsensitive`, `TestActiveTxMultiTableRowidDML`) plus
  the existing raw general-path and WAL group tests.

Final verification (2026-12-30):

- `go test ./internal/mkddb -count=1`: PASS (137.6s). Focused `-race`
  (`TestActiveTxMultiTableRowidDML`, `TestFindColumnInRelCaseInsensitive`,
  raw-general/WAL/concurrent tests): PASS.
- Container ecom writebench matrix (12/12 cells, 1 vCPU / 1 GiB, 3 trials,
  0 statement errors, coalescing probe < 1 at c=4/16):
  /private/tmp/writebench-p3final4/results/REPORT.md.
  Median ratios mkddb/MySQL: autocommit c=1 596.4/702.1 = **0.85x**,
  c=4 1489.3/1630.5 = **0.91x**, c=16 6306.5/7738.6 = **0.81x**;
  batch c=1 454.8/496.0 = **0.92x**, c=4 1088.7/1425.7 = **0.76x**,
  c=16 4614.8/6985.5 = **0.66x**. Same-table coalescing probes: 0.250/0.128
  (autocommit c=4/16), 0.252/0.129 (batch c=4/16).
- Host three-suite pinned baseline (`scripts/pin_baseline.sh` tag
  `p3_final_20261230`): `matched: true`, 0 errors, 0 normalized read/state
  mismatches in ecom/SaaS/social. Read/write totals: ecom 312.5/346.0 ms vs
  MySQL 796.5/884.6 ms; SaaS 155.6/304.4 ms vs MySQL 607.3/591.8 ms; social
  525.5/1147.5 ms vs MySQL 999.1/2097.5 ms. Archive:
  `bench/baseline/p3_final_20261230/` and
  `/private/tmp/world-model-rerun/p3_final_20261230/summary.json`.
