# Getting started — which engine is which?

This repository contains **two products** and **three engines**. They share a
repository, but they are built, run, and tested separately.

| If you want… | Engine | Binary / module | Wire protocol / API | Primary docs |
|---|---|---|---|---|
| A relational SQL database that speaks MySQL to existing clients | **mkddb SQL engine** | `mkddb` (root module) | CLI/REPL, MySQL wire (`mkddb serve`), internal Go API | [README.md](README.md), [install.md](install.md), [HOW_IT_WORKS.md](HOW_IT_WORKS.md) |
| A Redis-compatible cache/KV store | **mkddb KV engine** | Same `mkddb` binary, enabled with `serve --engine redis` or `--engine both` | RESP2 / basic RESP3 on `--listen` or `--redis-listen` | [KV_ENGINE.md](KV_ENGINE.md) |
| A document database compatible with MongoDB clients, MQL, and aggregation pipelines | **mkdocument** | Nested module `mkdocument/`, binaries `mkdocument` and `mkdocumentd` | MongoDB wire (`mkdocumentd`), embedded Go API/CLI (`mkdocument`) | [mkdocument/README.md](mkdocument/README.md), [mkdocument/docs/README.md](mkdocument/docs/README.md) |

## Quick starts

### 1. mkddb SQL engine (root module)

From the repository root:

```bash
go build -o mkddb ./cmd/mkddb

./mkddb --db ./data/sql --exec \
  "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32) NOT NULL)"
./mkddb --db ./data/sql --exec "INSERT INTO users (name) VALUES ('alice')"
./mkddb --db ./data/sql --exec "SELECT * FROM users ORDER BY id"

# Optional MySQL wire server (Ctrl-C to stop)
./mkddb --db ./data/sql serve --listen 127.0.0.1:3306
```

The SQL/KV `Go API` in `internal/mkddb` is **internal to this module**
(`world.local/playground`); it is not a published importable package. See
[install.md § Go API](install.md#go-api) for in-module usage.

### 2. mkddb KV engine (same binary)

Use the same `mkddb` binary; only the serve flags change:

```bash
# Redis-only server
./mkddb --db ./data/kv serve --engine redis --listen 127.0.0.1:6379

# MySQL and Redis in one process, same data directory
./mkddb --db ./data/both serve --engine both \
  --listen 127.0.0.1:3306 --redis-listen 127.0.0.1:6379
```

The SQL and KV engines keep separate state files in the directory (`kv.snap` /
`kv.lock` / `kv.aof` alongside the SQL catalog and `.fdb` files). See
[KV_ENGINE.md](KV_ENGINE.md) for flags, commands, persistence, and eviction.

### 3. mkdocument NoSQL engine (nested module)

`mkdocument/` is a **separate Go module** and separate binaries. Run Go
commands from inside `mkdocument/`; the root `go test ./...` does **not** include
it.

```bash
cd mkdocument
go build -o mkdocument ./cmd/mkdocument
go build -o mkdocumentd ./cmd/mkdocumentd

# Embedded CLI / data directory
./mkdocument init --data-dir ./data/mkdoc
./mkdocument --data-dir ./data/mkdoc exec \
  'db.users.insertOne({_id:1, name:"Ada", age:36})'
./mkdocument --data-dir ./data/mkdoc exec 'db.users.find({})' --json

# Optional MongoDB-wire server (Ctrl-C to stop)
./mkdocumentd --data-dir ./data/mkdoc --bind 127.0.0.1:27017 \
  --mode standalone --background-maintenance=false
# Connect with official MongoDB drivers / mongosh to mongodb://127.0.0.1:27017/
```

See [mkdocument/README.md](mkdocument/README.md) for build/test details,
[mkdocument/docs/OPERATIONS.md](mkdocument/docs/OPERATIONS.md) for flags/config
and [mkdocument/docs/MIGRATION.md](mkdocument/docs/MIGRATION.md) for MongoDB
migration.

## Admin UI: which one?

- **`mkadmin`** (built from root `cmd/mkadmin`) manages **mkddb SQL / MySQL-wire
  servers** and local mkddb data directories. It does not manage mkdocument.
- **mkdocument** has its own separate static admin SPA in
  [`mkdocument/admin-ui/`](mkdocument/admin-ui/README.md) over mkdocument's
  `/api/v1` admin API. It is not the same `mkadmin` app.

## Which engine should I pick?

- **MySQL clients, SQL tables, joins, transactions** → mkddb SQL engine.
- **Redis clients, cache, queues, TTL keys, pub/sub** → mkddb KV engine.
- **MongoDB drivers, flexible documents, MQL, aggregation pipelines, vector/text
  search, offline sync** → mkdocument.

You can run the SQL and KV engines together with `mkddb --engine both`; run
mkdocument separately (different module, binary, protocol, and docs).

## Repository layout

| Path | What it is |
|---|---|
| `cmd/mkddb`, `internal/mkddb/` | SQL + KV engines, CLI, MySQL wire server, Redis wire server |
| `cmd/mkadmin`, `internal/mkadmin/` | Desktop/web admin app for mkddb/MySQL |
| `mkdocument/` | Separate Go module: NoSQL engine, `mkdocument` CLI, `mkdocumentd` daemon, its own docs/bench/admin-ui |
| `bench/`, `testdata/` | Benchmarks and compatibility corpora for the root module |
| `mkdocument/bench/` | mkdocument benchmark harness, runbook, committed results |

## Tests

```bash
# Root module (SQL, KV, mkadmin): MySQL compat/syntax corpora etc.
go test ./... -count=1

# mkdocument nested module (run from mkdocument/)
cd mkdocument
go test ./... -count=1
go test -race ./internal/doc ./internal/server ./internal/index ./internal/storage ./internal/protocol -count=1
```

See [ONBOARDING.md](ONBOARDING.md) for contributor workflows and per-package
fast test loops.

## Documentation map

- Root/SQL/KV: [README.md](README.md), [install.md](install.md), [HOW_IT_WORKS.md](HOW_IT_WORKS.md), [ADMIN.md](ADMIN.md), [MKADMIN_GUIDE.md](MKADMIN_GUIDE.md), [KV_ENGINE.md](KV_ENGINE.md), [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md)
- Product stories: [WHY_US.md](WHY_US.md) (SQL/KV), [WHY_US_NOSQL.md](WHY_US_NOSQL.md) (mkdocument)
- mkdocument: [mkdocument/README.md](mkdocument/README.md), [mkdocument/docs/README.md](mkdocument/docs/README.md), [mkdocument/bench/RUNBOOK.md](mkdocument/bench/RUNBOOK.md), [mkdocument/bench/RESULTS.md](mkdocument/bench/RESULTS.md)
- Contributors: [ONBOARDING.md](ONBOARDING.md)
