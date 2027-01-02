# Native commands and the three-engine application

Start at the repository root with [**`./start`**](README.md). That is the only entry point you need to remember.

This page explains **how an application uses all three engines** and what `./start` runs behind the scenes.

## Use all three in one application

You do **not** embed three different Go modules into your app. You run database **servers** from this repo, then your app opens three ordinary client connections:

| Engine | Connection string (defaults) | Data directory |
|---|---|---|
| sql | `mysql://root@127.0.0.1:3306/` | `./data/both` (when using `./start all`) |
| kv | `redis://127.0.0.1:6379` | same process as sql |
| document | `mongodb://127.0.0.1:27017/` | `./data/document` |

**Launch everything for local development:**

```bash
./start all
```

That starts:

1. **document** — `mkdocumentd` on port `27017`
2. **sql + kv** — one `mkddb` process with `--engine both` on ports `3306` and `6379`

Your app stays in its own process and talks to those three addresses.

**Alternative (two terminals)** if you prefer separate processes:

```bash
./start both              # terminal 1: sql + kv
./start document serve    # terminal 2: document
```

**Try one engine interactively** (no app required):

```bash
./start sql
./start document
./start kv                # kv is server-only
```

## sql

```bash
./start sql
./start sql serve
```

Native equivalent:

```bash
go build -o mkddb ./cmd/mkddb
./mkddb --db ./data/sql
./mkddb --db ./data/sql serve --listen 127.0.0.1:3306
```

The root-module Go API in `internal/mkddb` is for in-repo use only (`world.local/playground`). Apps should use the MySQL wire protocol. See [install.md](install.md).

## kv

```bash
./start kv
```

Native equivalent:

```bash
./mkddb --db ./data/kv serve --engine redis --listen 127.0.0.1:6379
```

With sql in one process:

```bash
./start both
# ./mkddb --db ./data/both serve --engine both \
#   --listen 127.0.0.1:3306 --redis-listen 127.0.0.1:6379
```

See [KV_ENGINE.md](KV_ENGINE.md).

## document

```bash
./start document
./start document serve
```

The document engine is a **nested Go module** in `mkdocument/`. Root `go test ./...` does not include it.

Native equivalent:

```bash
cd mkdocument
go build -o mkdocument ./cmd/mkdocument
go build -o mkdocumentd ./cmd/mkdocumentd
./mkdocument init --data-dir ./data/mkdoc
./mkdocument --data-dir ./data/mkdoc shell
./mkdocumentd --data-dir ./data/mkdoc --bind 127.0.0.1:27017 --mode standalone
```

When you use `./start all` or `./start document serve`, `./start` creates `./data/document` and runs `init` if needed.

See [mkdocument/README.md](mkdocument/README.md) and [mkdocument/docs/OPERATIONS.md](mkdocument/docs/OPERATIONS.md).

## Admin UI

- **mkadmin** — SQL / MySQL-wire servers only
- **mkdocument/admin-ui** — document engine only

## Tests

```bash
go test ./... -count=1
cd mkdocument && go test ./... -count=1
```

Contributors: [ONBOARDING.md](ONBOARDING.md).