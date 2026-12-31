# mkadmin — Desktop & Web Management UI for mkddb

`mkadmin` is a phpMyAdmin-style management app for `mkddb` (and any MySQL-protocol
server), written in Go. One binary provides:

- **Web mode** (`mkadmin serve`): an HTTP server with login, sessions, CSRF protection and an
  embedded UI. Connect either directly to a local data directory (`--db DIR`) or to a running
  server over the MySQL wire protocol (`--dsn` / `--host ...`).
- **Desktop mode** (`mkadmin desktop`): a zero-dependency single binary that opens the same UI
  in your browser on a loopback ephemeral port with a one-time launch token, plus local
  data-directory access and lock detection.
- **Password helper** (`mkadmin hash-password`): generates PBKDF2-SHA256 hashes for
  `--admin-password-hash`.
- **Multi-user accounts** (`--users-file FILE` + `mkadmin account ...`): admin/editor/readonly
  roles stored in a 0600 JSON account store, login lockout after repeated failures, and an
  in-UI Admin Accounts + Audit Log viewer (admin role only).
- **Live dashboard**: SSE status stream with sparkline charts and live process list, slow query
  log viewer, and replication/binlog panels.
- **Row reclamation controls**: a global **Settings** page toggles `backfill_row` (reuse
  deleted/empty row slots on INSERT; rowid auto-increment IDs may be reused) and
  `truncaterow_on_compact` (run `TRUNCATEROW` on all tables during compact), with optional
  `SET PERSIST`; the table Structure tab has a **Table settings** card for the per-table
  `BACKFILL_ROW` override plus slot/live/deleted/empty/free stats and a **TRUNCATEROW** button
  (compacts rows/IDs and shrinks `.fdb`).

`cmd/mkddb` remains stdlib-only. `cmd/mkadmin` uses only the Go standard library plus the
already-allowlisted `github.com/go-sql-driver/mysql`; no Node build step is needed (the UI is
embedded HTML/CSS/vanilla JS).

**Fixed-width policy:** the admin UI and its ALTER/create-table builders support all fixed-width
inline types: numeric/date/time types, `CHAR/VARCHAR(n)`, `BINARY/VARBINARY(n)`, `DECIMAL`,
`TEXT`/`BLOB` families, `JSON` and geometry subtypes with optional fixed width `TYPE(n)`
(1..16,777,216 bytes; defaults 255 for `TINY*`, 65,535 otherwise), and `ENUM(...)`/`SET(...)`
with member labels (widths derived from members). There is no variable-length/overflow storage
in the engine; oversized values are rejected (or truncated for non-strict TEXT/BLOB).

## Quick start

Build:

From the repository root:

```bash
go build -o mkddb ./cmd/mkddb
go build -o mkadmin ./cmd/mkadmin
```

### Desktop (local database directory)

```bash
./mkadmin desktop --db ./data/demo
# prints: mkadmin desktop UI: http://127.0.0.1:PORT/?token=...
# opens your default browser; Ctrl-C or Quit in the UI stops it
```

- Opens the data directory in-process for full features (schema/data/SQL/import/export,
  native backup/restore, compact, metrics, users).
- If the directory is locked by a running `mkddb serve`, desktop mode explains the conflict
  and suggests connecting over the wire instead:

```bash
./mkadmin desktop --db ./data/demo --dsn 'root@tcp(127.0.0.1:3306)/'
# or simply
./mkadmin desktop --dsn 'root@tcp(127.0.0.1:3306)/'
```

- `--read-only` disables edits/writes; `--no-open` prints the URL without launching a browser;
  `--history on|off` controls whether local mode loads/records persisted MVCC `.hist`
  (default `off` for a lean admin process; pass `--history on` to keep history behavior).
- Desktop mode prefers an installed Chrome/Chromium/Edge/Brave in `--app=URL` window mode (no
  browser chrome); otherwise it opens the default browser. A per-target flock prevents running
  two desktop instances against the same local directory or wire target.
- Packaging helper: `scripts/package-mkadmin.sh [--out DIR]` cross-builds `mkadmin` + `mkddb`,
  produces a `.tar.gz`, adds a `.desktop` launcher on Linux or a `mkadmin.app` bundle on macOS.
- Optional flags: `--audit-log FILE --audit-log-max-mb 10`, `--slow-query-log FILE`,
  `--users-file FILE`, `--config FILE`.

### Web (VPS / remote administration)

Create a password hash and start the server bound to loopback:

```bash
./mkadmin hash-password > /etc/mkadmin.passhash       # prompts on stdin
./mkadmin serve --dsn 'root@tcp(127.0.0.1:3306)/' \
  --listen 127.0.0.1:8080 \
  --admin-user admin \
  --admin-password-hash "$(cat /etc/mkadmin.passhash)"
```

Multi-user accounts and roles (admin/editor/readonly) with an audit log:

```bash
./mkadmin account add --users-file /etc/mkadmin-users.json --username admin --role admin
./mkadmin serve --dsn 'root@tcp(127.0.0.1:3306)/' --listen 127.0.0.1:8080 \
  --users-file /etc/mkadmin-users.json \
  --audit-log /var/log/mkadmin-audit.jsonl --audit-log-max-mb 10 \
  --slow-query-log /var/log/mkddb-slow.log \
  --login-max-attempts 5 --login-lockout 5m --login-window 15m
```

- Roles: **admin** (everything incl. backup/restore/compact, accounts, audit), **editor**
  (browse + SQL writes/DDL/import), **readonly** (read/export only). `--read-only` still forces
  read-only for every role.
- `mkadmin account add|list|remove|passwd|role|enable|disable` manages the JSON users file.
  The last active admin cannot be removed/demoted; deleting the signed-in account is blocked;
  account updates invalidate that user's existing sessions.
- JSON config file example (`--config FILE` or `MKADMIN_CONFIG`; CLI flags win):

```json
{
  "listen": "127.0.0.1:8080",
  "dsn": "root@tcp(127.0.0.1:3306)/",
  "users_file": "/etc/mkadmin-users.json",
  "read_only": false,
  "backup_dir": "/var/backups/mkddb",
  "data_dir": "/var/lib/mkddb",
  "audit_log": "/var/log/mkadmin-audit.jsonl",
  "audit_log_max_mb": 10,
  "slow_query_log": "/var/log/mkddb-slow.log",
  "login_max_attempts": 5,
  "login_window": "15m",
  "login_lockout": "5m",
  "max_rows": 1000,
  "query_timeout": "30s",
  "max_upload_mb": 64
}
```

Or manage a local data directory directly (the admin process owns the directory; don't run
`mkddb serve` on it at the same time):

```bash
./mkadmin serve --db /var/lib/mkddb/app --listen 127.0.0.1:8080 \
  --admin-password-file /etc/mkadmin.pass
```

Recommended deployment on a VPS: keep `mkadmin` on `127.0.0.1` and expose it through a TLS
reverse proxy (Caddy/nginx) or WireGuard/Tailscale. TLS can also be terminated directly:

```bash
./mkadmin serve --dsn '...' --listen 127.0.0.1:8443 \
  --tls-cert /etc/ssl/mkadmin.crt --tls-key /etc/ssl/mkadmin.key \
  --admin-password-file /etc/mkadmin.pass
```

Example systemd unit:

```ini
[Unit]
Description=mkddb admin UI
After=network.target

[Service]
ExecStart=/usr/local/bin/mkadmin serve --dsn root@tcp(127.0.0.1:3306)/ --listen 127.0.0.1:8080 --admin-password-file /etc/mkadmin.pass
Restart=on-failure
User=mkddb

[Install]
WantedBy=multi-user.target
```

## Features

- **Connection modes**: local `*mkddb.DB` or MySQL wire protocol (mkddb serve, MySQL, MariaDB).
- **Overview**: server version, engine, table/view counts, capabilities, disk usage, metrics.
- **Tables**: list tables/views, create tables via a fixed-width type-aware builder, browse data
  with sorting/WHERE filter/pagination, insert/edit/delete rows by primary key, view columns,
  indexes, and `SHOW CREATE TABLE`, drop tables.
- **Structure editor (ALTER TABLE)**: add/modify/drop/rename columns, add/drop indexes (UNIQUE
  optional), rename/truncate tables, with a schema-aware preview and audit log. Supports fixed
  widths for `TEXT`/`BLOB`/`JSON`/geometry and `ENUM`/`SET` member values (widths derived from
  members); all columns are fixed inline slots. **Table settings** edits `BACKFILL_ROW`
  (inherit global / on / off) and shows slot statistics; **TRUNCATEROW** compacts live rows into
  contiguous slots, renumbers rowid primary keys 1..N (remapping declared referencing FKs
  transitively/self-refs and rebuilding child indexes; non-rowid PKs and non-FK literals stay
  untouched), and truncates `.fdb` to `4096 + rows × row_width`.
- **Global settings**: **Settings** page toggles the global `backfill_row` and
  `truncaterow_on_compact` server variables (admin role required; optional persist writes
  `mysqld-auto.json` via `SET PERSIST`, otherwise `SET GLOBAL`).
- **SQL console**: schema sidebar with click-to-insert tables/columns, autocomplete
  (Ctrl/⌘+Space), SQL formatting, multi-statement editor (Ctrl/⌘+Enter), max rows/timeouts,
  Run in transaction (rollback on error), Explain button, result tables with auto charts,
  persistent query history and saved snippets, MySQL error codes, sample queries.
- **Objects**: manage Views, Triggers, Stored Routines and Events (list, Load SQL, Drop,
  template-based create/edit SQL).
- **Structure extras**: Foreign Keys add/drop with ON DELETE/ON UPDATE actions, table comment.
- **Global search**: substring search across every column of every table, grouped by table.
- **Databases**: list schemas, create/drop databases (wire servers), current/system flags.
- **Server variables editor**: filter SHOW VARIABLES, apply SET GLOBAL / SET PERSIST (admin).
- **Replication setup UI**: configure CHANGE REPLICATION SOURCE + START/STOP/RESET REPLICA.
- **SQL dump import**: upload .sql with statement preview and transactional execution
  (local and wire; restores SQL dump exports).
- **Import**: CSV upload with dry-run preview/header validation; all-or-nothing import
  (local engine uses the native atomic importer; wire mode batches parameterized INSERTs in a
  transaction).
- **Export**: CSV, TSV, JSON, NDJSON, XML, HTML, Markdown, Excel (.xlsx), and SQL dump
  (schema + batched INSERTs), with optional gzip for text formats.
- **Backup** (local mode): create/list checkpointed backups under the backup root, restore into
  a new data directory, and compact (checkpoint WAL, clear `.hist`, optional binlog reset).
  On wire connections, use SQL dump export as a logical backup.
- **Status**: engine metrics, on-disk files, table list with row widths/file sizes (local);
  `SHOW STATUS`/`SHOW VARIABLES`/version (wire); process list.
- **Live dashboard**: SSE stream (`/api/v1/status/stream`, 2s interval) with numeric metric
  sparklines, auto-refreshing process list, slow-query-log viewer (`--slow-query-log FILE`), and
  replication/binlog panels (`SHOW MASTER STATUS`, `SHOW BINARY LOGS`, `SHOW BINLOG EVENTS`,
  replica status when supported).
- **Admin accounts & audit**: role-based admin accounts, audit log viewer with paging and
  rotation (automatic at `--audit-log-max-mb`, manual Rotate button), and per-account session
  invalidation.
- **Users**: list database accounts from `mysql.user`, view `SHOW GRANTS`, create users and
  grant privileges via generated SQL (⚠ distinct from admin UI accounts).

## Security model

- Web mode binds `127.0.0.1` by default and refuses `--no-auth` on non-loopback listeners.
- Login uses PBKDF2-SHA256 (`crypto/pbkdf2`, 120k iterations, random salt) and in-memory
  sessions with random 256-bit IDs in `HttpOnly`, `SameSite=Strict` cookies (adds `Secure`
  under TLS). Logout invalidates the session.
- Multi-user roles: `admin`, `editor`, `readonly`. Server-side checks enforce write permissions
  (including TRUNCATEROW and table BACKFILL_ROW edits) and admin-only backup/restore/compact/
  settings/accounts/audit endpoints. The account store sets the
  username's sessions invalid on password/role/disabled changes; the last active admin cannot
  be removed/demoted; the signed-in account cannot delete itself.
- Login limiter: after `--login-max-attempts` failures within `--login-window`, further
  attempts receive HTTP 429 with `Retry-After` until `--login-lockout` elapses (defaults 5 /
  15m / 5m). Successful login resets the counter.
- Mutating API requests require a per-session CSRF token sent in `X-CSRF-Token`.
- Desktop mode authenticates via a one-time 192-bit launch token in the URL; it is exchanged
  for a session cookie and the URL is redirected to `/` (token removed from the address bar).
- Request bodies are size-limited; CSV uploads are capped (`--max-upload-mb`, default 64 MiB).
- `--audit-log FILE` appends one JSON line per mutating API request
  (`time`, `user`, `method`, `path`, `status`, `ok`, `detail`, `remote`); SQL requests log the
  SQL text (truncated to 4000 chars), import/backup/restore/compact/alter log their targets and
  generated SQL. It rotates automatically to `<file>.1` at `--audit-log-max-mb` (default 10,
  0 disables) and can be rotated from the UI/API; the admin-only Audit Log viewer page reads
  newest-first entries and supports paging.
- Admin password can also come from the `MKADMIN_PASSWORD` environment variable instead of argv.
  The mkddb wire auth password can use `--auth-password-file` or `MKDDB_AUTH_PASSWORD`.
- Local file operations (backup/restore) are restricted to `--backup-dir` and `--data-dir`
  roots with path-traversal checks; restore never targets the active database directory.
- Identifiers are validated against the live schema and backtick-quoted; values are sent as
  bound parameters. User-entered SQL in the console is only restricted by `--read-only`.
- `--read-only` rejects write statements, row edits, and imports.
- Responses carry CSP, `X-Content-Type-Options`, `X-Frame-Options`, and `Referrer-Policy`
  headers. The UI renders data with `textContent`/DOM nodes to avoid XSS.

## CLI reference

```text
mkadmin serve   [--db DIR | --dsn DSN | --host H --port P --user U --password P --database DB]
                [--listen 127.0.0.1:8080] [--tls-cert FILE --tls-key FILE] [--config FILE]
                [--admin-user NAME] [--admin-password PASS | --admin-password-file FILE | --admin-password-hash HASH | MKADMIN_PASSWORD]
                [--users-file FILE] [--no-auth] [--read-only] [--backup-dir DIR] [--data-dir DIR]
                [--audit-log FILE] [--audit-log-max-mb 10] [--slow-query-log FILE]
                [--login-max-attempts 5] [--login-window 15m] [--login-lockout 5m]
                [--max-rows 1000] [--query-timeout 30s] [--max-upload-mb 64] [--history on|off]
mkadmin desktop [--db DIR | --dsn DSN | ...] [--config FILE]
                [--read-only] [--no-open] [--backup-dir DIR] [--data-dir DIR]
                [--audit-log FILE] [--audit-log-max-mb 10] [--slow-query-log FILE]
                [--users-file FILE] [--history on|off]
mkadmin account add|list|remove|passwd|role|enable|disable
                [--users-file mkadmin-users.json] [--username NAME] [--password PASS | --password-file FILE]
                [--role admin|editor|readonly]
mkadmin hash-password [--password PASS]
mkadmin completion bash|zsh|fish
mkadmin version
```

Defaults: web listen `127.0.0.1:8080`; desktop listen `127.0.0.1:0` (ephemeral); local history
`off`; backup root defaults to the sibling directory `<db>-backups`; data root defaults to the
parent of `--db`.

## HTTP API (for tests/integration)

All endpoints are under `/api/v1`. Public: `GET /health`, `GET /me`, `POST /login`,
`POST /logout`.

| Method | Path | Purpose |
|---|---|---|
| GET | `/me` | Session state, CSRF token, engine, capabilities |
| GET | `/overview` | Version, counts, disk, metrics, capabilities |
| GET | `/tables` | List tables/views |
| GET | `/tables/{name}/structure` | Columns, indexes, foreign keys, primary key, DDL, comment |
| POST | `/tables/{name}/alter` | Structured ALTER (fixed-width only): `add_column`, `modify_column`, `drop_column`, `rename_column`, `add_index`, `drop_index`, `add_foreign_key`, `drop_foreign_key`, `set_table_comment`, `rename_table`, `truncate`, `truncaterow`, `set_backfill_row` (`value`: on/off/inherit) |
| POST | `/tables/{name}/truncaterow` | Compact live rows/IDs into contiguous slots, remap FK references, shrink `.fdb` (returns `TableCompactReport` in local mode) |
| GET | `/tables/{name}/rows` | Paged rows (`limit`, `offset`, `order`, `dir`, `where`, `count=1`) |
| POST | `/tables/{name}/rows` | Insert row `{values}` |
| PATCH | `/tables/{name}/row` | Update by PK `{where, values}` |
| DELETE | `/tables/{name}/row` | Delete by PK `{where}` |
| POST | `/query` | Run SQL (split into statements; `{sql, max_rows?, timeout_ms?, transaction?}`; returns `{results, error?}`) |
| POST | `/import/csv` | Multipart CSV import (`table`, `file`, optional `dry_run=1`) |
| POST | `/import/sql` | SQL dump/script import (multipart `file` or JSON `{sql,dry_run}`); transactional with rollback |
| GET | `/export` | `format=csv\|tsv\|json\|ndjson\|xml\|html\|md\|xlsx\|sql`, `table` (or all tables for `sql`), optional `compress=gzip` |
| GET | `/objects` | List views/triggers/routines/events with SHOW CREATE SQL |
| GET | `/search?q=` | Global substring search across all tables |
| GET/POST | `/databases` | List schemas; `{action:"create"\|"drop", name}` |
| GET/POST | `/variables` | List SHOW VARIABLES; `{name,value,persist?,scope?}` set GLOBAL/PERSIST |
| GET | `/backups` | List local backups (local engine) |
| POST | `/backup` | Create backup `{path?}` (local engine) |
| POST | `/restore` | Restore backup `{from, to}` into a new dir (local engine) |
| POST | `/compact` | Compact DB `{reset_binlog?}` (local engine) |
| GET | `/settings` | Global row-reclamation settings (`backfill_row`, `truncaterow_on_compact`) + descriptions |
| POST | `/settings` | Update `backfill_row` and/or `truncaterow_on_compact` (`{backfill_row?, truncaterow_on_compact?, persist?}`; admin + write) |
| GET | `/status` | Metrics/disk/tables (local) or SHOW STATUS/VARIABLES (wire) |
| GET | `/status/stream` | SSE snapshots (`interval_ms` 500..10000): metrics, processlist |
| GET | `/processlist` | `information_schema.processlist` |
| GET | `/slowlog?limit=` | Parsed tail of `--slow-query-log FILE` (newest first) |
| GET | `/replication` | `SHOW MASTER STATUS`, `SHOW BINARY LOGS`, `SHOW BINLOG EVENTS LIMIT 100`, replica status |
| GET | `/users` | Database accounts from `mysql.user` |
| GET | `/users/grants?user=&host=` | `SHOW GRANTS` for an account |
| GET/POST | `/admin/accounts` | List/create admin UI accounts (admin; multi-user mode) |
| PUT/DELETE | `/admin/accounts/{username}` | Update/delete admin UI account (admin) |
| GET | `/audit?limit=&offset=` | Paged audit log entries, newest first (admin) |
| POST | `/audit/rotate` | Rotate active audit log to `.1` (admin) |
| POST | `/shutdown` | Stop the desktop app (desktop mode only) |

## Architecture

- `internal/mkadmin`: shared core — `Engine` interface, `LocalEngine` (`*mkddb.DB`, incl.
  `TruncateRow`), `WireEngine` (`database/sql` + `go-sql-driver/mysql`), SQL utilities
  (identifier quoting, statement splitting, fixed-width coercion), metadata/structure/users
  services (incl. per-table slot stats/BACKFILL_ROW info and `GlobalSettings`), PBKDF2 auth,
  multi-user `AccountStore` (`users.go`), and login limiter (`limiter.go`).
- `internal/mkadmin/http`: `net/http` server, session/CSRF/security middleware, JSON handlers
  (`handlers_data.go`, `handlers_export.go`, `handlers_ops.go`, `handlers_schema.go` for
  ALTER/backfill/truncaterow, `handlers_settings.go` for global settings and TRUNCATEROW,
  `handlers_live.go` for SSE/slowlog/replication, `handlers_admin.go` for accounts/audit),
  audit log + rotation/viewer (`audit.go`), and embedded static assets
  (`http/assets/{index.html,app.js,style.css}`).
- `cmd/mkadmin`: CLI wiring (`main.go`), JSON config loader (`config.go`), account CLI,
  web/desktop modes, TLS serving, launch token/app-window browser open, single-instance lock,
  password hashing, completions.
- For local `--db` mode, `mkddb.OpenWithOptions(..., OpenOptions{DisableHistory: true})`
  skips loading/recording the persisted MVCC `.hist` file (admin default `--history off`).
  The compact action clears `.hist` and checkpoints WALs.

## Tests

```bash
go test ./internal/mkadmin/... ./cmd/mkddb ./internal/mkddb
go test ./...
```

The admin tests cover password hashing, statement splitting/classification, local and wire
engine workflows, HTTP auth/CSRF/logout, full local API workflow (CRUD, query, import/export,
backup/restore/compact, status/users/processlist), read-only enforcement, and path-safety
checks. Additional suites cover multi-user roles/admin account CRUD, login lockout, ALTER TABLE
endpoints (including fixed-width TEXT/BLOB/JSON/ENUM/SET/geometry columns, invalid-width
rejection, `set_backfill_row`, `truncaterow`), global Settings GET/POST + persistence,
TRUNCATEROW endpoint and slot stats, SSE status streaming, slow-query-log parsing, replication
responses, audit rotation/listing, account store persistence, and config loading.
