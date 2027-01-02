# mkddb

> **New here?** Read [GETTING_STARTED.md](GETTING_STARTED.md) first: this repository contains two products and three engines — the `mkddb` SQL engine, the `mkddb` Redis-compatible KV engine (same binary), and the separate `mkdocument` NoSQL/MongoDB-wire engine in `mkdocument/`.

`mkddb` is an embedded SQL database written in Go. Every column occupies a fixed-width inline slot; there is no variable-length row storage, overflow page, or sidecar. It ships with:

- **`mkddb`** - CLI/REPL, an internal Go API (`internal/mkddb`; not a published module), and an optional MySQL wire-protocol server (`mkddb serve`), plus a Redis-compatible KV engine (`--engine redis|both`). Standard `redis-cli` and Redis clients connect directly as a drop-in; `--engine both` serves MySQL wire protocol and Redis from the same binary and data directory.
- **`mkadmin`** - desktop and web management UI for `mkddb` and MySQL-protocol servers.

## Requirements

- **Go 1.26.3** (matches `go.mod`)
- **macOS or Linux** (uses `mmap` and `flock`; Windows is not supported)
- Optional: `mysql`/`mariadb` CLI for wire-protocol smoke tests, Docker for `bench/run.sh`

## Quick start

Run from the repository root:

```bash
# Build both binaries
go build -o mkddb ./cmd/mkddb
go build -o mkadmin ./cmd/mkadmin

# Create a table and insert rows
./mkddb --db ./data/demo --exec \
  "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32) NOT NULL, age INT, score DOUBLE, created_at BIGINT)"
./mkddb --db ./data/demo --exec \
  "INSERT INTO users (name, age, score, created_at) VALUES ('alice', 30, 9.5, 1700000000), ('bob', 25, 7.0, 1700000001)"

# Query and inspect the plan
./mkddb --db ./data/demo --exec "SELECT id, name, age FROM users WHERE id = 1"
./mkddb --db ./data/demo --exec "EXPLAIN SELECT name FROM users WHERE id = 1"
./mkddb --db ./data/demo status
./mkddb --db ./data/demo doctor

# Optional: MySQL wire-protocol server (Ctrl-C to stop)
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306

# Optional: desktop admin UI
./mkadmin desktop --db ./data/demo
```

A database is just a directory (here `./data/demo`); delete it to remove the database.

## Fresh setup: users, passwords, and footprint

- **mkddb wire login:** a new database has no default password. With default `mkddb serve` flags, any username/password is accepted (loopback-oriented default); the conventional login is user `root` with an empty password. Create SQL users (`CREATE USER`/mkadmin → Users) or pass `--auth-user`/`--auth-password-file` to enforce real credentials. Local `--db` CLI/desktop access is in-process and has no SQL login.
- **mkadmin web login:** default username is `admin`; there is **no default password** - pass `--admin-password`, `--admin-password-file`, `--admin-password-hash`, `MKADMIN_PASSWORD`, or `--users-file` (or `--no-auth` on loopback only).
- **mkadmin desktop:** opens with a one-time launch token from the printed URL; no password by default.
- **Idle footprint (macOS x86_64, fresh dirs, default flags):** `mkddb serve` ~85 MB RSS / ~26 MB binary; `mkadmin desktop` or `serve` ~9 MB RSS / ~24 MB binary; empty database ~12 KB on disk (~28 KB with one table). RSS grows with connections, caches, history, and result sets; see [MKADMIN_GUIDE.md](MKADMIN_GUIDE.md) for tunables and full details.

## Examples

See [`examples/`](examples/) for runnable snippets in JavaScript, Python, SQL (mysql CLI),
Java (JDBC), and C# (ADO.NET) showing how to connect to `mkddb` (or any MySQL-wire /
SQLite database) using native connectors.

## Documentation

- [GETTING_STARTED.md](GETTING_STARTED.md) - choose the right engine/product, quick starts for SQL, KV, and mkdocument, and the docs map.
- [ONBOARDING.md](ONBOARDING.md) - new contributor guide: repository map, first 10 minutes, testing, and common change workflows.
- [install.md](install.md) - build/install, CLI reference, SQL/wire-server options, maintenance commands, and tests.
- [ADMIN.md](ADMIN.md) - `mkadmin` desktop/web modes, flags, HTTP API, security, and architecture.
- [WHY_US.md](WHY_US.md) - memory, size, and performance advantages vs MySQL, complete CLI reference, and two-engine/Redis drop-in story.
- [WHY_US_NOSQL.md](WHY_US_NOSQL.md) - strengths of the NoSQL engine (mkdocument): advantages, differentiation, promises, and capacity on 1 GB CPU / 1 GB RAM.
- [MKADMIN_GUIDE.md](MKADMIN_GUIDE.md) - practical guide: how to run and use mkadmin desktop and web UI, credentials, feature tour, and memory/server footprint.
- [HOW_IT_WORKS.md](HOW_IT_WORKS.md) - engine internals, fixed-width storage, WAL/history, error codes, and memory/disk measurements.
- [KV_ENGINE.md](KV_ENGINE.md) - Redis-compatible KV engine.
- [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md) - table width optimization, `backfill_row`, and `TRUNCATEROW`.
- [mkdocument/README.md](mkdocument/README.md) - the mkdocument NoSQL engine, docs index, and benchmark runbook (`mkdocument/bench/RUNBOOK.md`).
- [bench/](bench/) - benchmark harnesses and raw measurement data for the SQL/KV engines.

## Tests

```bash
go vet ./...
go test ./... -count=1
```

The full engine suite can take several minutes; see [ONBOARDING.md](ONBOARDING.md#6-testing--validation) for faster package subsets. Runtime and benchmark outputs such as `.world/`, `./data/`, and archives under `bench/baseline/` are generated locally and gitignored; they are not shipped in this repository.

## License

See [LICENSE](LICENSE).
