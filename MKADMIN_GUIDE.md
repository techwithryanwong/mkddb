# mkadmin Guide - Desktop & Web UI

`mkadmin` is the management UI for `mkddb` (and any MySQL-protocol server). One binary ships both modes with the same embedded UI. `mkddb` itself ships both an SQL/MySQL-wire engine and a Redis-compatible key-value engine (`--engine mysql|redis|both`); the same binary and data directory can serve both, and standard `redis-cli` connects directly to the KV listener:

- **Desktop mode** (`mkadmin desktop`): opens the UI in an app/browser window against a local `--db` directory or a wire `--dsn`; uses a one-time launch token and adds a **Quit app** button.
- **Web mode** (`mkadmin serve`): HTTP server with password login, sessions, CSRF protection, optional multi-user roles, TLS, audit logging and systemd-friendly operation.

Both modes expose the same feature set. Local `--db` connections add native backup/restore/compact/disk inspection; wire connections (`--dsn`/`--host`) work against `mkddb serve`, MySQL, or MariaDB and use SQL dump export/import for logical backup.

## 1. Build

Requires **Go 1.26.3**. From the repository root:

```bash
go build -o mkddb ./cmd/mkddb
go build -o mkadmin ./cmd/mkadmin
```

`./mkddb` is the database CLI/server; `./mkadmin` is the admin UI. They are separate binaries.

## 2. Create your first database

A database is just a directory:

```bash
./mkddb --db ./data/demo --exec \
  "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32) NOT NULL, email VARCHAR(64), role CHAR(16))"
./mkddb --db ./data/demo --exec \
  "INSERT INTO users (name, email, role) VALUES ('Alice','alice@example.com','admin')"
./mkddb --db ./data/demo --exec "SELECT * FROM users"
```

Optional MySQL wire server (run in a separate terminal):

```bash
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306
```

## 3. Run Desktop mode

### Local data directory (full local features)

```bash
./mkadmin desktop --db ./data/demo
```

It prints a URL like `http://127.0.0.1:PORT/?token=...` and opens your browser (or an installed Chrome/Chromium/Edge/Brave app window). The token is exchanged for a session cookie and removed from the address bar. Close with the **Quit app** button or Ctrl-C.

Useful flags:

```bash
./mkadmin desktop --db ./data/demo --no-open           # print URL only, no browser launch
./mkadmin desktop --db ./data/demo --read-only         # view/export only, reject writes
./mkadmin desktop --db ./data/demo --backup-dir ./backups
./mkadmin desktop --db ./data/demo --audit-log ./admin-audit.jsonl
./mkadmin desktop --db ./data/demo --history off       # admin default: don't load/record .hist
```

### Wire mode (connect to a running server)

```bash
./mkadmin desktop --dsn 'root@tcp(127.0.0.1:3306)/'
# or
./mkadmin desktop --host 127.0.0.1 --port 3306 --user root --password ''
```

If the local data directory is locked by a running `mkddb serve`, use wire mode instead (the UI explains this conflict).

## 4. Run Web mode

### Local data directory

```bash
./mkadmin serve --db ./data/demo \
  --listen 127.0.0.1:8080 \
  --admin-user admin \
  --admin-password 'choose-a-strong-password'
```

### Wire mode (MySQL protocol)

```bash
./mkadmin serve --dsn 'root@tcp(127.0.0.1:3306)/' \
  --listen 127.0.0.1:8080 \
  --admin-user admin \
  --admin-password 'choose-a-strong-password'
```

### Safer password handling

Avoid putting passwords in shell history. Use a file, hash, or environment variable:

```bash
# Password file (chmod 600 recommended)
./mkadmin hash-password > /etc/mkadmin.passhash        # prompts on stdin, writes PBKDF2 hash
./mkadmin serve --db ./data/demo --listen 127.0.0.1:8080 \
  --admin-user admin --admin-password-hash "$(cat /etc/mkadmin.passhash)"

# Or a plaintext password file
./mkadmin serve --db ./data/demo --admin-password-file /etc/mkadmin.pass

# Or env
MKADMIN_PASSWORD='...' ./mkadmin serve --db ./data/demo
```

### Multi-user admin accounts and roles

```bash
./mkadmin account add --users-file /etc/mkadmin-users.json --username admin --role admin
./mkadmin account add --users-file /etc/mkadmin-users.json --username editor --role editor
./mkadmin account add --users-file /etc/mkadmin-users.json --username viewer --role readonly
./mkadmin serve --db ./data/demo --listen 127.0.0.1:8080 \
  --users-file /etc/mkadmin-users.json \
  --audit-log /var/log/mkadmin-audit.jsonl --audit-log-max-mb 10
```

Roles: **admin** (everything, including backup/restore/compact, server variables, manage admin accounts, audit), **editor** (browse/write/DDL/import), **readonly** (read/export only). The last active admin cannot be deleted/demoted; deleting the signed-in account is blocked; changing an account invalidates its sessions. Login lockout defaults: 5 failures / 15 min window / 5 min lockout (`--login-max-attempts`, `--login-window`, `--login-lockout`).

Account CLI: `mkadmin account list|passwd|role|enable|disable|remove --users-file FILE --username NAME ...`.

### TLS and reverse proxy

```bash
./mkadmin serve --db ./data/demo --listen 127.0.0.1:8443 \
  --tls-cert /etc/ssl/mkadmin.crt --tls-key /etc/ssl/mkadmin.key \
  --admin-password-file /etc/mkadmin.pass
```

Recommended for remote access: bind `127.0.0.1` and expose through Caddy/nginx TLS or WireGuard/Tailscale. `--no-auth` is allowed **only** on loopback and is intended for quick local testing.

### JSON config file

`--config FILE` or `MKADMIN_CONFIG`:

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

CLI flags override config values.

### systemd example

```ini
[Unit]
Description=mkddb admin UI
After=network.target

[Service]
ExecStart=/usr/local/bin/mkadmin serve --db /var/lib/mkddb/app --listen 127.0.0.1:8080 --admin-password-file /etc/mkadmin.pass
Restart=always
User=mkddb

[Install]
WantedBy=multi-user.target
```

## 5. Users and passwords on a fresh setup

There are **three separate credential layers**:

1. **Database SQL users** (MySQL protocol):
   - A brand-new `mkddb` data directory has **no users and no default password**.
   - With no auth flags and no `CREATE USER` entries, `mkddb serve` accepts **any username/password** (historical loopback accept-any behavior). The conventional login is user **`root`** with an **empty password**.
   - Once you create any SQL user (`CREATE USER ... IDENTIFIED BY ...`), `authz.json` is written and non-root access requires a real user/password. `root` with an empty password remains a bootstrap superuser only when no explicit root account exists. Better: create your own admin user and use it.
   - Single-user gate: `./mkddb serve --auth-user root --auth-password-file ./db.pass` requires that username/password for all connections. `--auth-password` or `MKDDB_AUTH_PASSWORD` also work.
   - Manage SQL users in mkadmin → **Users** (create/alter/lock/drop, GRANT/REVOKE with table/column scopes, inspect grants).
2. **mkadmin Web login** (the admin UI):
   - Default username is **`admin`** (`--admin-user` changes it).
   - There is **no built-in default password**: you must pass `--admin-password`, `--admin-password-file`, `--admin-password-hash`, `MKADMIN_PASSWORD`, or a `--users-file`. Otherwise `mkadmin serve` refuses to start.
   - With `--no-auth` (loopback only), login is disabled.
3. **mkadmin Desktop**:
   - Uses a one-time random launch token in the printed URL; no password by default.
   - Can optionally use `--users-file` for account login.

So for a fresh setup: **DB user `root` / empty password over wire by default; mkadmin web user `admin` / password you set; desktop = launch-token login.** Do not expose an unauthenticated `mkddb serve` beyond loopback.

## 6. Using the UI

### Overview
Server version, engine (local/wire), table/view counts, read-only flag, data-directory files and sizes, metrics, capabilities.

### Tables
- List tables/views with type, engine, row count, row width, on-disk size.
- **New table** builder: fixed-width types, length/width, ENUM/SET values, NULL/PK/AUTO_INCREMENT, defaults. All columns are fixed inline slots; `TEXT`/`BLOB`/`JSON`/geometry accept optional fixed widths.
- **Open** a table:
  - **Browse**: WHERE filter, column sorting, pagination (25–1000 rows), Insert/Edit/Delete by primary key, Export CSV/SQL, Drop table.
  - **Structure**: Columns (add/edit/drop via modal), Indexes (add/drop, UNIQUE), **Foreign keys** (add/drop with ON DELETE/ON UPDATE actions), **Table settings** (`BACKFILL_ROW` inherit/on/off, slot stats, TRUNCATEROW), **Table options** (table comment), rename table/column, truncate, `SHOW CREATE TABLE`.

### Objects
Manage non-table schema objects:
- Tabs for **Views**, **Triggers**, **Stored Routines**, **Events**.
- Lists existing objects with metadata; **Load SQL** loads `SHOW CREATE ...` into the editor; **Drop** drops with confirmation.
- **Create / edit object SQL**: pick a template (view/trigger/procedure/function/event), edit and Execute. Useful for views, triggers, routines, events and any object DDL.

### Search
Global substring search across every column of every table, grouped by table with Open table links.

### Databases
Lists schemas (system/current flags), create/drop database. On mkddb (single data directory) CREATE DATABASE is accepted as a no-op; on wire MySQL/MariaDB it creates/drops real databases.

### SQL Console
- **Schema sidebar**: tables/views; expand to see columns; click table/column names to insert into the editor.
- **Autocomplete**: Ctrl/⌘+Space (suggestions from SQL keywords, table names, columns); Tab/Enter accepts the first suggestion.
- **Format** button: basic keyword/statement formatting.
- **Run**: multi-statement execution (`;`), max rows and timeout controls, Ctrl/⌘+Enter shortcut.
- **Run in transaction**: wraps statements in BEGIN/COMMIT and rolls back on error.
- **Explain**: runs `EXPLAIN` for the first statement.
- **Result tables**: multiple results, duration, truncation notes; auto bar chart for numeric columns.
- **Query history**: last 50 queries (browser localStorage), click to reload, Clear.
- **Saved snippets**: save/load/delete named snippets (browser localStorage).
- Sample query picker, error display with MySQL code/SQLSTATE.

### Import
- **CSV data**: pick target table, upload CSV with matching header, Preview (first 20 rows + header validation), Import (atomic).
- **SQL dump / script**: upload `.sql`, Preview statement count + first statements, Import runs all statements in a transaction (rolls back on error unless the script manages its own BEGIN/COMMIT). Works in both local and wire modes - use it to restore a SQL dump exported here.

### Export
Single-table formats: **CSV, TSV, JSON, NDJSON, XML, HTML, Markdown, Excel (.xlsx)**, plus **SQL dump** (one table or all tables, schema + batched INSERTs). Optional **gzip (.gz)** for text formats (Content-Type `application/gzip`).

### Backup (local connections)
- Create checkpointed backups under the backup root; list existing backups.
- Restore a backup into a new data directory (never over the active DB).
- Compact (checkpoint WAL, clear `.hist`, optional Reset binlog).
- On wire connections this page explains to use SQL dump export/import instead.

### Status
- Live dashboard: Start/Stop live stream (SSE, 2s) with metric sparklines and auto-refreshing process list.
- Local: data directory files, history state, engine metrics, per-table file sizes.
- Wire: SHOW STATUS/SHOW VARIABLES, version/label.
- Slow query log viewer (start mkadmin with `--slow-query-log FILE` matching mkddb's file).
- Replication & binlog panels: SHOW MASTER/BINARY LOG STATUS, SHOW BINARY LOGS, SHOW BINLOG EVENTS, replica status.
- Replication setup card: configure source host/port/user/password + SOURCE_AUTO_POSITION, start/stop/reset replica.

### Settings
- Global row-reclamation settings (`backfill_row`, `truncaterow_on_compact`) with optional SET PERSIST.
- **Server variables** editor: filter SHOW VARIABLES list, edit a value and apply with SET GLOBAL or SET PERSIST (admin only).

### Users (database accounts)
- Accounts list with plugin/locked state; **Grants** (`SHOW GRANTS`), **Alter** (password and lock/unlock), **Drop**.
- Create user (with optional auth plugin).
- Grant privileges with table/column scope and broad privilege list; Revoke privileges.
- Separate from **Admin Accounts** (the mkadmin UI login accounts).

### Audit Log (admin)
JSON-lines audit of mutating API requests with newest-first paging, size/rotation metadata, Rotate now. Enable with `--audit-log FILE`.

### Admin Accounts (admin)
Single-admin mode shows a note; with `--users-file` create/edit (role, disable, password)/delete admin UI accounts.

## 7. Footprint on a fresh setup

Measured on macOS 14.6.1 (x86_64), fresh directories, idle processes, default flags (2026-12-30):

| Component | Idle RSS | Binary size | Fresh disk |
|---|---:|---:|---:|
| `mkddb serve` (empty data dir) | ~85 MB | ~26 MB | ~12 KB |
| `mkadmin desktop` (one empty table DB) | ~9 MB | ~24 MB | ~28 KB DB (~9 KB first table) |
| `mkadmin serve` (one empty table DB) | ~9 MB | ~24 MB | ~28 KB DB |

Notes:
- RSS is resident physical memory and grows with open connections, query caches, result sets, binlog/history, and table working set. `mkddb serve` default starts with a worker pool (`--pool-size`, default 4×GOMAXPROCS; printed as worker_pool=64 on this 16-CPU host), `--max-clients 1024`, and `--query-cache-limit 256`; these are tunables.
- `mkddb` flags include `--gc-percent`, `--mem-limit` (GOMEMLIMIT), `--pool-size`, `--max-clients`, `--query-cache-limit`, `--wal-compress`, `--max-result-rows`.
- VSZ (virtual address space) is large (~35 GB) because of Go/mmapped allocations; use RSS for actual memory usage.
- An empty directory is 4 tiny files (~12 KB): `binlog.000001`, `binlog.index`, `gtid_executed`, `version`; the first table adds `.fdb/.wal/.used/.lock`, `catalog.json`, etc.

## 8. Troubleshooting

- **"table ... is locked by another process"** - a `mkddb serve` or other process owns the `--db` directory. Stop it, or connect mkadmin over wire (`--dsn`/`--host`).
- **Port in use** - change `--listen 127.0.0.1:PORT`; desktop defaults to an ephemeral port.
- **"admin password required"** - provide `--admin-password`, `--admin-password-file`, `--admin-password-hash`, `MKADMIN_PASSWORD`, `--users-file`, or loopback `--no-auth`.
- **Login locked (429)** - wait for `--login-lockout` or adjust lockout flags.
- **Restore target rejected** - restores must go to a new directory under `--data-dir` (never the active DB), and source must be under `--backup-dir`.
- **Desktop URL token missing/expired** - restart desktop mode; launch tokens are printed once per start.
