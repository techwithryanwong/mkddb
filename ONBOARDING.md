# New Contributor Guide — mkddb, mkadmin & mkdocument

This guide is for anyone joining the `mkddb` project: what the code does, how to build and
run it, how to test changes, how the admin app is structured, and what work is still open.

> **New here?** Start with [GETTING_STARTED.md](GETTING_STARTED.md), then this guide and [README.md](README.md). The guides linked from this page and the [Documentation](#12-where-to-read-more) section are the current setup and onboarding references.

## 1. What are we building?

- **`mkddb`** — an embedded SQL database written in Go. It has a CLI/REPL, an internal Go API
  (`internal/mkddb` in root module `world.local/playground`), an optional MySQL wire-protocol
  server (`mkddb serve`), and a Redis-compatible KV engine (`--engine redis|both`).
  - Storage is fixed-width row slots for O(1) offset math (no variable-length overflow sidecar;
    `TEXT`/`BLOB`/`JSON`/geometry families are stored as fixed-width inline slots in the engine,
    with explicit widths such as `TEXT(128)`).
  - **Admin UI policy:** the admin UI and its ALTER endpoint support all fixed-width inline
    types: numeric/date/time, `CHAR/VARCHAR(n)`, `BINARY/VARBINARY(n)`, `DECIMAL`,
    `TEXT`/`BLOB` families, `JSON`, geometry subtypes (optional `TYPE(n)`, defaults 255 for
    `TINY*` otherwise 65,535), and `ENUM`/`SET` with member labels (derived widths). Admin DSL
    validation lives in `internal/mkadmin/http/handlers_schema.go` and the `app.js` builder
    (optional fixed width `1..16,777,216`; `CHAR/BINARY` lengths `1..65,535`).
  - Writes go through per-table WALs; committed MVCC pre-images are persisted in `.hist` and
    binlogs/GTIDs are supported.
- **`mkadmin`** — the desktop & web management app (phpMyAdmin-style) for mkddb and any
  MySQL-protocol server. It is a separate Go binary with an embedded HTML/CSS/JS UI. Run it as
  `mkadmin serve` (web) or `mkadmin desktop` (local browser-based desktop app).
- **`mkdocument`** — a separate NoSQL document database in the nested Go module `mkdocument/`.
  It has its own binaries (`mkdocument` CLI, `mkdocumentd` MongoDB-wire server), own Go module
  `github.com/techwithryanwong/mkddb/mkdocument`, own docs under `mkdocument/docs/`, and its own
  admin SPA under `mkdocument/admin-ui/` (not `mkadmin`). The root `go test ./...` does not
  include it; run Go commands from inside `mkdocument/`. See
  [GETTING_STARTED.md](GETTING_STARTED.md) for quick starts for all three engines.

## 2. Prerequisites

- **Go 1.26.3** (matches `go.mod`).
- **macOS or Linux** (mkddb uses `syscall.Mmap`/`syscall.Flock`; Windows is not supported).
- Optional: `mysql`/`mariadb` CLI for wire-protocol smoke tests, Docker for `bench/run.sh`,
  `node` only if you want to syntax-check `app.js` (no Node build is needed).
- **Dependency policy:** `cmd/mkddb` may import only the Go standard library + own
  `world.local/playground/...` packages. `cmd/mkadmin` uses only stdlib +
  `github.com/go-sql-driver/mysql`. `mkdocument/` is a separate Go module with its own
  `go.mod`; avoid adding new dependencies there without a clear need.

## 3. Repository map

| Path | What lives there |
|---|---|
| `cmd/mkddb/` | CLI entry point (`main.go`: flags, REPL, serve, modes), extra CLI commands (`cli_extra.go`: export/status/doctor/compact), table width optimizer (`optimize.go`: interactive picker, dry-run/apply report, `--json`), row compaction CLI (`truncaterow.go`), tests (`cli_extra_test.go`, `optimize_test.go`, `truncaterow_test.go`) |
| `internal/mkddb/` | SQL engine: `db.go` (Open/sessions), `table.go` (fixed rows, WAL, `.hist`, free-cursor header), `row.go`, `wal.go`, `executor.go`, `relational.go`, `planner.go`, `schema.go`, `coltypes.go`, `width_optimize.go` (per-table width/range shrinking + rebuild), `slots.go` (free-slot allocator/stats/backfill cursor), `truncate_row.go` (`TRUNCATEROW` row compaction/ID+FK remap), `virtual_tables.go` (`information_schema`/`mysql`/`sys`), `backup.go`, `maintenance.go`, `binlog.go`, `replication.go`, `authz.go` |
| `internal/mkddb/query/` | SQL lexer/parser/AST |
| `internal/mkddb/mysqlwire/` | MySQL wire-protocol server (handshake, auth, TLS, prepared stmts, binlog dump, connection pool, lifetime disconnect watcher, reusable buffered packet/row output) |
| `internal/mkddb/correlated_agg.go`, `plan_cache.go`, `row_pipeline.go`, `stream_group.go`, `join_topk.go` | REALECOM performance pass: dependent scalar aggregates, compiled plan cache, raw-slot filtering, streaming general joins/grouped aggregates |
| `bench/realecom/`, `cmd/realecomscale` | Fixed REALECOM 1,000-query manifest/seed/benchmark harness and container protocol |
| `internal/mkddb/kv/`, `rediswire/` | Redis-compatible in-memory KV engine + RESP server |
| `cmd/mkadmin/` | Admin app entry point: `serve`, `desktop`, `account`, `hash-password`, `completion`, `version` (`main.go`), JSON config loader (`config.go`) |
| `internal/mkadmin/` | Admin core: `types.go` (`Engine` interface, capabilities, errors), `engine_local.go`, `engine_wire.go`, `services.go` (tables/structure/users/processlist), `sqlutil.go` (splitting/quoting/coercion), `auth.go` (PBKDF2), `users.go` (multi-user account store/roles), `limiter.go` (login lockout) |
| `internal/mkadmin/http/` | HTTP API server: `server.go` (config, routes, sessions, CSRF, auth middleware, roles), `handlers_data.go`, `handlers_export.go`, `handlers_ops.go`, `handlers_schema.go` (fixed-width ALTER endpoint + TRUNCATEROW/FK), `handlers_settings.go` (global settings + per-table TRUNCATEROW), `handlers_live.go` (SSE status, slowlog, replication), `handlers_admin.go` (admin accounts + audit viewer), `audit.go` (log + rotation), tests |
| `scripts/package-mkadmin.sh` | Desktop packaging helper (builds `mkadmin` + `mkddb`, tar.gz, Linux `.desktop` / macOS `.app`) |
| `internal/mkadmin/http/assets/` | Embedded UI: `index.html`, `app.js`, `style.css` (vanilla JS, no Node build) |
| `cmd/mkbench`, `cmd/mkload`, `cmd/mysqlcompat`, `cmd/mysqlsyntax` | Benchmarks, load-test harness, MySQL differential harness, Vitess parser smoke runner |
| `bench/`, `testdata/` | Benchmark scripts/data, MySQL compat/syntax corpora |
| `mkdocument/` | Separate Go module: NoSQL/MongoDB-wire engine (`internal/`), CLI/daemon (`cmd/`), docs (`docs/`), benchmarks (`bench/`), and admin SPA (`admin-ui/`) |

> Generated outputs and run archives under `.world/` and `bench/baseline/` are local, gitignored, and not shipped in this repository.
| Docs | `GETTING_STARTED.md` (three-engine guide), `README.md` (quick start/docs index), `ADMIN.md` / `MKADMIN_GUIDE.md` (admin app), `install.md` (build/CLI reference), `HOW_IT_WORKS.md` (SQL/KV internals), `WIDTH_OPTIMIZE.md`, `KV_ENGINE.md`, `WHY_US.md`, `WHY_US_NOSQL.md`, `mkdocument/README.md`, `mkdocument/docs/README.md` |

## 4. First 10 minutes

Run these commands from the repository root:

```bash
# Build both binaries (repo-root mkddb/mkadmin are build artifacts — rebuild after changes)
go build -o mkddb ./cmd/mkddb
go build -o mkadmin ./cmd/mkadmin

# Create and query a database
./mkddb --db ./data/demo --exec \
  "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32) NOT NULL, age INT)"
./mkddb --db ./data/demo --exec "INSERT INTO users (name, age) VALUES ('alice', 30), ('bob', 25)"
./mkddb --db ./data/demo --exec "SELECT * FROM users ORDER BY id"

# Optional MySQL wire server (foreground; Ctrl-C to stop)
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306

# Desktop admin UI (token auth, loopback only, opens browser; Ctrl-C or Quit stops it)
./mkadmin desktop --db ./data/demo

# Web admin UI against a running mkddb serve
./mkadmin hash-password > /tmp/mkadmin.passhash
./mkadmin serve --dsn 'root@tcp(127.0.0.1:3306)/' \
  --listen 127.0.0.1:8080 --admin-user admin \
  --admin-password-hash "$(cat /tmp/mkadmin.passhash)"

# Multi-user admin accounts + roles (admin/editor/readonly) + audit log
./mkadmin account add --users-file /tmp/mkadmin-users.json --username admin --role admin
./mkadmin serve --dsn 'root@tcp(127.0.0.1:3306)/' --listen 127.0.0.1:8080 \
  --users-file /tmp/mkadmin-users.json --audit-log /tmp/mkadmin-audit.jsonl

# Package desktop build for the current platform
./scripts/package-mkadmin.sh --out ./dist
```

Useful rule of thumb: **a data directory has a single writer process lock**. Do not run
`mkddb serve` and `mkadmin desktop --db DIR` against the same directory simultaneously — point
the admin app at the wire server (`--dsn 'root@tcp(127.0.0.1:3306)/'`) instead.

For mkdocument (separate nested module/binary), build and run from `mkdocument/`; see
[GETTING_STARTED.md](GETTING_STARTED.md#3-mkdocument-nosql-engine-nested-module).

## 5. CLI cheat sheet

```bash
# Import / export
./mkddb --db DIR import --table users --file users.csv       # CSV; first row = header; table must exist
./mkddb --db DIR import --format sql --file dump.sql          # replay SQL dump
./mkddb --db DIR export --table users --format csv --file users.csv   # csv|tsv|json|sql
./mkddb --db DIR export --query "SELECT * FROM users WHERE age > 21" --format csv --file older.csv
./mkddb --db DIR export --format sql --file all.sql           # whole DB (no --table)

# Backup / restore (directory copy + backup.json manifest + SHA256 checksums)
./mkddb --db DIR backup --out /backups/app-$(date +%F) --verify --archive /backups/app.tar.gz --keep 7
./mkddb verify-backup --from /backups/app-$(date +%F)
./mkddb --db NEWDIR restore --from /backups/app.tar.gz   # archive or backup dir; NEWDIR must be fresh

# Operations / maintenance
./mkddb --db DIR status [--json]        # sizes, row width, history, WAL/binlog files
./mkddb --db DIR doctor [--json]        # .fdb header/size math, .hist alignment, WAL state
./mkddb --db DIR compact [--reset-binlog] [--truncaterow]  # checkpoint WALs, clear .hist, optional binlog reset / row compaction
./mkddb --db DIR optimize --table users           # dry-run fixed-width shrink plan (widths/ints)
./mkddb --db DIR optimize --table users --apply   # rebuild with minimal fixed widths (--slack N for headroom)
./mkddb --db DIR truncaterow --table users        # compact rows to contiguous slots, renumber rowid IDs 1..N, shrink .fdb
./mkddb --db DIR --backfill-row --exec "INSERT ..."   # reuse deleted/empty slots for inserts (rowid IDs may be reused)
./mkddb --db DIR --truncaterow-on-compact compact     # compact all tables when compacting (or SET GLOBAL truncaterow_on_compact=1)

# History controls (see gotchas below)
./mkddb --db DIR --history off --exec "SELECT ..."
./mkddb --db DIR --history off serve --listen 127.0.0.1:3306
./mkddb --db DIR --history-max-bytes 67108864 serve --listen 127.0.0.1:3306  # auto-prune .hist

# Wire server auth/security/tuning
./mkddb --db DIR serve --listen 127.0.0.1:3306 \
  --auth-user app --auth-password-file /etc/mkddb.pass \
  --tls-cert cert.pem --tls-key key.pem \
  --metrics-addr 127.0.0.1:9100 --metrics-token-file /etc/mkddb-metrics.token [--pprof]

# Shell completions
source <(./mkddb completion bash)     # or zsh/fish; mkadmin completion bash|zsh|fish
```

Full flag list: `./mkddb help` and [install.md](install.md) §4.9; admin app flags:
`./mkadmin help` and [ADMIN.md](ADMIN.md).

## 6. Testing & validation

Fast feedback loop (run these while developing):

```bash
go test ./internal/mkadmin/... ./cmd/mkddb -count=1
go test ./internal/mkddb -run 'TestDisableHistoryAndCompact|TestSelectIntoVariablesAndFiles|TestDirectJumpSingleRead' -count=1
go test ./internal/mkddb/mysqlwire -count=1
go test ./internal/mkadmin/... -race -count=1
go test ./cmd/... -count=1
gofmt -l . && go vet ./...
node --check internal/mkadmin/http/assets/app.js   # only if node is installed
```

Notes:

- The full `go test ./... -count=1` includes very long `internal/mkddb` stress/certification
  suites (often several minutes or more). Run package subsets while iterating; run the full
  suite before a final handoff with a generous timeout.
- Tests use the real engine, not mocks:
  - Engine tests: `internal/mkddb/*_test.go` helpers `testDB`, `testExec`, `testQuery`.
  - Admin core tests (`internal/mkadmin/mkadmin_test.go`): local engine + real `mysqlwire`
    server on `127.0.0.1:0`.
  - HTTP tests (`internal/mkadmin/http/server_test.go`): `httptest.NewServer`, cookie-jar
    client (`establishNoAuth()` for `--no-auth`, `login()` for password auth), CSRF header,
    multipart CSV helper.
- Manual smoke: run the server and use `curl` / browser; `mysql --protocol=tcp -h 127.0.0.1 -P 3306 -u root --skip-ssl -e "SHOW TABLES"`.

## 7. How to make common changes

### Add a CLI flag or subcommand (`cmd/mkddb`)

1. Add the flag/subcommand case in `main.go`'s argument loop, then wire it into the mode
   switch (around the bottom of `main.go`).
2. Put reusable logic in `cmd/mkddb/cli_extra.go` (or a focused file such as `optimize.go`/`truncaterow.go`; keeps `main.go` readable; this package must remain stdlib-only + own packages).
3. Open the DB with `mkddb.OpenWithOptions(dir, mkddb.OpenOptions{DisableHistory: ...})`.
   For maintenance/export/status/doctor/compact/optimize/truncaterow modes, use `effectiveDisableHistory` so large
   `.hist` files are not loaded.
4. Update `printUsage()` and `install.md` CLI reference; add a test in
   `cmd/mkddb/cli_extra_test.go`.

### Change engine/storage behavior (`internal/mkddb`)

- Start at `db.go` (`Open`/`OpenWithOptions`, sessions), `table.go` (row slots, WAL, history,
  `OpenTable`/`openTableWithOptions`), `executor.go`/`relational.go` (SQL execution),
  `schema.go`/`coltypes.go` (types/widths), `virtual_tables.go` (information_schema).
- Respect invariants: fixed-row math `4096 + slot*row_width`, WAL durability/recovery, `.hist`
  record layout (`16 + 16 + row_width` bytes, `FMVCHIST` magic), and the single-writer flock.
- If you add table-opening call sites, preserve the `historyDisabled` flag
  (`db.core.historyDisabled` → `openTableWithOptions`).
- Add focused tests; verify both default history and `DisableHistory: true` paths, plus
  `mkddb status`/`doctor`/`compact`/`optimize` smoke where relevant. Update `HOW_IT_WORKS.md` and the relevant user guide.

### Add an admin API endpoint (`internal/mkadmin/http`)

1. Register a pattern in `Server.routes()` in `server.go` (Go 1.22+ method patterns such as
   `"POST /api/v1/..."`; path params via `r.PathValue("name")`).
2. Write the handler in `handlers_data.go`, `handlers_export.go`, or `handlers_ops.go`.
   - Decode bodies with `decodeJSON` (4 MiB limit, `UseNumber`) or `decodeOptionalJSON`.
   - Use `resolveTable`/`mkadmin.GetTableStructure` to validate tables/columns; quote
     identifiers with `mkadmin.QuoteIdent`; pass values through `?` bind args
     (`mkadmin.CoerceValue` for JSON values).
   - Enforce `s.cfg.ReadOnly` for any write path and call `setAuditDetail(r, ...)` so the
     audit log records SQL/targets.
   - Return `writeJSON` / `writeError`/`writeServerError` (MySQL codes/SQLSTATE come from
     `mkadmin.SQLAdminError`).
   - For local-only features, check `localEngine(w)` and hide/disable in the UI using
     `capabilities` from `/api/v1/me`.
3. Add an `httptest` test in `server_test.go` (remember CSRF token for POST/PATCH/DELETE).

### Add an admin UI screen (`internal/mkadmin/http/assets`)

- `index.html`: add a nav button (`data-view="..."`); `app.js`: add a `render<View>(root)`
  function, a `VIEW_TITLES` entry, and a `renderView` case. Handlers are wired with
  `addEventListener` (the CSP blocks inline scripts/handlers).
- Use the `api(path, opts)` helper (adds JSON headers + CSRF token + cookie credentials) and
  the `el(tag, props, ...children)` DOM builder with `textContent` for data — never build HTML
  with user data via `innerHTML`.
- Render only server data; escape cells through DOM text nodes; use `dataTable(...)` for grids
  and `card(...)`/`modal(...)` for layout. For downloads use `/api/v1/export?...` links.
- Check syntax with `node --check internal/mkadmin/http/assets/app.js`; test the endpoints via
  Go tests and curl.

### Add an engine capability (local + wire)

- Extend the `Engine` interface only if both backends should support it; otherwise put it on
  `*LocalEngine` and check the type in handlers.
- Update `Capabilities()` for both engines so the UI can hide unsupported actions.
- Add matching tests in `internal/mkadmin/mkadmin_test.go` (run the wire test against
  `mysqlwire.NewServer(db, "127.0.0.1:0")`).

## 8. Security & code conventions

- **Never expose `--no-auth` beyond loopback** (enforced in `cmd/mkadmin`).
- Web mode uses PBKDF2-SHA256 hashes (`crypto/pbkdf2`), random session cookies
  (`HttpOnly`, `SameSite=Strict`, `Secure` when TLS), per-session CSRF tokens in
  `X-CSRF-Token`, and security headers. Keep mutating API calls CSRF-protected.
- `--read-only` rejects writes/imports/row edits and only allows
  SELECT/SHOW/DESCRIBE/EXPLAIN/VEXPLAIN-style statements.
- Validate identifiers against the live schema before quoting with backticks; always bind
  values as parameters. Raw WHERE text in the browse view is an intentional admin feature.
- Local file actions (backup/restore) must stay inside `--backup-dir` / `--data-dir` roots
  (`withinRoot`), and restore must refuse the active database directory.
- `--audit-log FILE` appends JSON lines for mutating API requests (time, user, method, path,
  status, detail, remote); call `setAuditDetail` for new mutating handlers.
- Keep `cmd/mkddb` stdlib-only, keep `cmd/mkadmin` limited to stdlib + the allowed mysql
  driver, and keep the UI build-free (embedded assets, no Node toolchain).
- Match existing Go style: `gofmt`, small files/functions, table-driven tests, explicit error
  wrapping; avoid unrelated refactors.

## 9. Gotchas & troubleshooting

| Symptom | Cause / fix |
|---|---|
| `table X is locked by another process` | Another process (e.g. `mkddb serve`) owns the data directory's writer lock. Stop it or connect over the wire: `mkadmin desktop --dsn 'root@tcp(127.0.0.1:3306)/'`. |
| `admin password required: use --admin-password...` | `mkadmin serve` needs an admin password (`--admin-password`, `--admin-password-file`, `--admin-password-hash`, or `MKADMIN_PASSWORD`). `--no-auth` is only allowed with loopback `--listen`. |
| Idle RSS/disk huge on a large table | Persisted MVCC history `.hist` (e.g. ~142 MB / 1M rows) is loaded into memory on open. Use `--history off` / `--no-history`, or `mkddb compact` (clears `.hist`, checkpoints WALs); `mkadmin` local mode defaults history off. |
| CSV import rejected | First row must be a header matching table columns (case-insensitive); table must exist; missing non-null columns / unknown columns / bad row counts fail the whole transaction. Upload cap is `--max-upload-mb` (default 64). |
| `SELECT TABLES FROM information_schema...` oddities | `information_schema` is implemented as virtual tables (~30); `TABLE_ROWS` and index `CARDINALITY` are hardcoded 0. `SHOW TABLES FROM information_schema` may show user tables; query `information_schema.tables` directly. |
| `--db` vs `--dsn` confusion in `mkadmin desktop` | `--dsn` selects wire mode; if no target flags are given desktop defaults to `--db ./mkddb.db`. Both explicit together is an error. |
| Stale CLI behavior | Repo-root `mkddb`/`mkadmin` binaries are artifacts. Rebuild: `go build -o mkddb ./cmd/mkddb` / `go build -o mkadmin ./cmd/mkadmin`. |
| Linux static build fails | Use `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build ...`; `SO_REUSEPORT` constants live in `internal/mkddb/mysqlwire/reuseport_const_*.go`. |
| Full `go test ./...` seems hung | `internal/mkddb` contains long stress/certification tests; run package subsets (see §6) or allow a long timeout. |
| UI JS looks broken | No Node build; ensure no inline scripts/handlers (CSP `script-src 'self'`). Run `node --check internal/mkadmin/http/assets/app.js` if node exists. |
| Metrics/pprof exposure | `/metrics` on `--metrics-addr` requires `Authorization: Bearer <token>` when `--metrics-token-file` or `MKDDB_METRICS_TOKEN` is set; a non-loopback address without a token prints a warning. `/debug/pprof/` is only registered with `--pprof`. |
| Admin UI login/roles | Multi-user mode needs `--users-file FILE`; manage with `mkadmin account ...`. Single-admin flags (`--admin-password*`) still work. Failed logins hit a temporary HTTP 429 lockout (`--login-max-attempts`/`--login-window`/`--login-lockout`). |
| Admin UI TEXT/BLOB/JSON/ENUM/SET/geometry types | Supported as fixed-width inline columns: set `Length` for a fixed width (optional; defaults 255 for `TINY*`, 65,535 otherwise; max 16,777,216) and comma-separated `ENUM/SET` values (width derived from members). Values exceeding the fixed slot fail with 1406 (non-strict `TEXT`/`BLOB` truncates). |
| `.fdb` does not shrink after `DELETE` / sparse IDs | Deleted rows (`StatusDeleted`) and sparse holes (`StatusEmpty`) stay full-width slots. Use `backfill_row=1` (`SET GLOBAL`, `--backfill-row`, or table option `BACKFILL_ROW=1`) to reuse free slots on insert, or `TRUNCATEROW` (CLI `truncaterow`, admin Structure button, SQL `TRUNCATEROW TABLE t`, `truncaterow_on_compact=1`) to compact rows/renumber rowid IDs/remap FKs and truncate `.fdb` to `4096 + rows*row_width`. Rowid auto-increment IDs may be reused under backfill and are renumbered by TRUNCATEROW. |
| Wire defaults | mkddb `serve` defaults to plaintext/accept-any on loopback; configure `--auth-user/--auth-password-file`, SQL users/RBAC, TLS for remote use. Multi-database is not supported (one data directory = one database; `CREATE DATABASE` is a no-op). |

## 10. What's left in this scope (good first tasks)

The admin app (`internal/mkadmin`, `cmd/mkadmin`, `ADMIN.md`) and Phase 0 CLI/P2 work are
implemented and covered by unit/HTTP/wire tests. **Done recently:** ALTER TABLE structure editor
(fixed-width only), multi-user admin accounts/roles + login lockout, audit log viewer/rotation,
live SSE status dashboard with charts + slow-query-log and replication/binlog panels, desktop
app-window/single-instance/packaging helper, `--history-max-bytes` auto-prune, backup
verify/archive/retention, `export --query`, shell completions, JSON config file (mkadmin),
metrics bearer-token auth, per-table/global row reclamation settings (`backfill_row`,
`truncaterow_on_compact`, `TRUNCATEROW`, slot stats).

**Fixed-width type support:** the admin UI/ALTER API supports fixed-width `TEXT`/`BLOB`
families, `JSON`, `ENUM`/`SET`, and geometry subtypes (optional `TYPE(n)` widths, member values
for ENUM/SET). The engine stores every column as a fixed inline slot — there is no variable-length
overflow storage or sidecar; keep field-width validation aligned with `internal/mkddb/types.go`.

Remaining work, roughly in priority order:

**P1 — finish the admin product surface**
- [ ] **Progressive feedback / cancellation**: imports, exports, and heavy queries are
      synchronous requests with a busy state; add SSE progress events and a cancel/stop button
      (`handlers_export.go`/`handlers_data.go` + `app.js`; consider streaming upload to a temp
      file instead of reading up to `--max-upload-mb` into memory).
- [ ] **More schema/object management**: ALTER TABLE (columns/indexes/rename/truncate) is done;
      still missing UI to add/drop foreign keys/checks, and management screens for
      views/routines/triggers/events/partitions (SQL console only).
- [ ] **Wire-mode backup/restore**: local engine has native `BackupTo`/`RestoreBackup` +
      compact + verify/archive; wire connections only get SQL dump export. Add optional loopback
      `mkddb serve --admin-listen/--admin-token-file` hooks (backup/restore/metrics) or a
      documented agent endpoint, and surface them in the Backup view.
- [ ] **Database users & privileges UI**: admin-UI accounts/roles are done; database account
      management (`mysql.user`/GRANT) still uses forms that generate SQL. Add database role
      management, revoke/drop/alter user, privilege checkboxes, confirmation flows.
- [ ] **Query console polish**: saved queries/history/bookmarks, SQL syntax highlighting or
      autocomplete, query cancel, exporting arbitrary query results from the UI (CLI
      `export --query` exists), EXPLAIN visualization.
- [ ] **Import/export extras**: JSON/TSV import, explicit column mapping, gzip, SQL dump
      including views/routines/triggers/events/grants, configurable CSV NULL handling, and
      preview row-count/error sampling.

**P2 — remaining polish/hardening**
- [ ] **SSO / proxy hardening**: optional OIDC/SSO not started; reverse-proxy HTTPS redirect
      guidance; persistent lockout across restarts; audit log retention beyond a single `.1`.
- [ ] **Desktop polish**: app-mode window, single-instance lock, and packaging script/tar.gz +
      `.desktop`/`.app` bundle are implemented. A native Wails shell (native menus/file dialogs;
      requires Wails + CGO + allowlist update), `.deb`/AppImage/signing, and auto-update are not
      started.
- [ ] **UI accessibility/responsive polish**: dark-mode auto only (`prefers-color-scheme`), no
      theme toggle, no grid keyboard navigation, inline editing (modal only), copy buttons,
      loading skeletons.
- [ ] **CLI leftovers**: config file/env for all mkddb serve options (mkadmin has JSON config),
      `--version` flag alias, richer `doctor`, backup scheduling (use cron/systemd timer with
      `--keep N` retention for now); `export --query`/backup verify/archive/retention/metrics
      auth/completions/history auto-prune are done.
- [ ] **Validation/docs sweep**: run the full `go test ./...` (long), `go vet ./...`,
      focused `-race` runs, and keep the user guides and CLI reference current. Add browser
      e2e tests where available; current UI checks are `node --check`, Go `httptest`, and curl.
- [ ] **Broader engine/drop-in gaps** (not part of the admin scope; see `install.md` §6 and
      `HOW_IT_WORKS.md` §6–§7): MySQL compatibility edge cases, optimizer/DDL/replication
      parity, and KV residual work.

## 11. Deploying on a VPS (quick reference)

Recommended topology: `mkddb serve` bound to `127.0.0.1:3306`, `mkadmin serve` bound to
`127.0.0.1:8080` connecting with `--dsn 'user:pass@tcp(127.0.0.1:3306)/'`, and a TLS reverse
proxy (Caddy/nginx) or VPN in front of mkadmin. A systemd unit example, TLS flags, security
checklist, and backup guidance are in [ADMIN.md](ADMIN.md). Use `--audit-log FILE`, keep the
mkddb wire server authenticated/TLS-protected for remote clients, and monitor via
`--metrics-addr` on loopback.

## 12. Where to read more

- [GETTING_STARTED.md](GETTING_STARTED.md) — choose between SQL, Redis-KV, and mkdocument; quick starts and repository layout.
- [README.md](README.md) — quick start, credentials/fresh setup, examples, and docs index.
- [ADMIN.md](ADMIN.md) — admin features, flags, security, HTTP API, architecture, tests.
- [MKADMIN_GUIDE.md](MKADMIN_GUIDE.md) — practical walkthrough for mkadmin desktop and web UI.
- [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md) — `mkddb optimize` table width shrink CLI plus `backfill_row`/`TRUNCATEROW` slot reclamation, rules, trade-offs.
- [install.md](install.md) — build, CLI reference, server/wire options, tests/benchmarks.
- [HOW_IT_WORKS.md](HOW_IT_WORKS.md) — engine internals, fixed-width storage, WAL/history,
  error codes, default memory/disk measurements.
- [KV_ENGINE.md](KV_ENGINE.md) — Redis-compatible KV engine commands and benchmark comparison.
- [WHY_US.md](WHY_US.md) and [WHY_US_NOSQL.md](WHY_US_NOSQL.md) — SQL and NoSQL product stories.
- [mkdocument/README.md](mkdocument/README.md) — NoSQL engine build, docs index, and benchmark runbook.
- `bench/` and `testdata/` — reproducible benchmark harnesses, raw measurement JSON, and compatibility corpora.
