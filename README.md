# mkddb

`mkddb` is an embedded SQL database written in Go. Every column occupies a fixed-width inline slot; there is no variable-length row storage, overflow page, or sidecar. It ships with:

- **`mkddb`** — CLI/REPL, Go API, and an optional MySQL wire-protocol server (`mkddb serve`), plus a Redis-compatible KV engine (`--engine redis|both`).
- **`mkadmin`** — desktop and web management UI for `mkddb` and MySQL-protocol servers.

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

## Documentation

- [ONBOARDING.md](ONBOARDING.md) — new contributor guide: repository map, first 10 minutes, testing, and common change workflows.
- [install.md](install.md) — build/install, CLI reference, SQL/wire-server options, maintenance commands, and tests.
- [ADMIN.md](ADMIN.md) — `mkadmin` desktop/web modes, flags, HTTP API, security, and architecture.
- [HOW_IT_WORKS.md](HOW_IT_WORKS.md) — engine internals, fixed-width storage, WAL/history, error codes, and memory/disk measurements.
- [KV_ENGINE.md](KV_ENGINE.md) — Redis-compatible KV engine.
- [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md) — table width optimization, `backfill_row`, and `TRUNCATEROW`.
- [WHYUS.md](WHYUS.md), [LOADTEST_1CPU_1GB.md](LOADTEST_1CPU_1GB.md), [MYSQL_COMPAT_1000.md](MYSQL_COMPAT_1000.md), [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) — benchmark and compatibility evidence.

> **Historical/internal notes:** [HANDOFF.md](HANDOFF.md), [TASKS.md](TASKS.md), [WRITEPATH_IMPL_TASKS.md](WRITEPATH_IMPL_TASKS.md), and [REPORT.md](REPORT.md) are snapshots of earlier development passes. They are kept for engineering history and are not required for setup or onboarding.

## Tests

```bash
go vet ./...
go test ./... -count=1
```

The full engine suite can take several minutes; see [ONBOARDING.md](ONBOARDING.md#6-testing--validation) for faster package subsets. Runtime and benchmark outputs such as `.world/`, `./data/`, and archives under `bench/baseline/` are generated locally and gitignored; they are not shipped in this repository.

## License

See [LICENSE](LICENSE).
