# mkddb

This repository is **one database product** with **three engines**. Your application can use any or all of them. Each engine speaks a familiar wire protocol, so you connect with normal MySQL, Redis, and MongoDB client libraries — not a single custom SDK for everything.

| Engine | Good for | Client you already use | Default port |
|---|---|---|---|
| **sql** | tables, joins, transactions | MySQL driver | `3306` |
| **kv** | cache, sessions, counters, queues | Redis client | `6379` |
| **document** | flexible records, nested fields | MongoDB driver | `27017` |

## Start here

```bash
./start
```

Pick an engine from the menu, or name it:

```bash
./start sql         # try SQL in a shell
./start kv          # key/value server
./start document    # try documents in a shell
```

**Building an app that uses all three engines?** Run the servers once, then connect your code to the three URLs:

```bash
./start all
```

`./start all` prints:

```text
  sql       mysql://root@127.0.0.1:3306/
  kv        redis://127.0.0.1:6379
  document  mongodb://127.0.0.1:27017/
```

Leave that terminal running while your app is up. Press Ctrl-C to stop every server.

A typical layout:

- **sql** — users, orders, anything relational
- **kv** — short-lived cache and rate limits
- **document** — profiles, events, content with varying fields

Each engine stores data in its own directory under `./data/`. Delete a directory to wipe that engine’s data.

### One engine at a time

| Engine | Interactive try | Server only |
|---|---|---|
| sql | `./start sql` | `./start sql serve` |
| kv | (server only) | `./start kv` |
| document | `./start document` | `./start document serve` |

SQL and key/value can share one process without document: `./start both` (ports `3306` and `6379`).

Use `./start --help` for flags (`--data`, `--listen`, `--rebuild`).

## Requirements

- **Go 1.26.3** (matches `go.mod`)
- **macOS or Linux** (uses `mmap` and `flock`; Windows is not supported)
- Optional: `mysql`/`mariadb`, `redis-cli`, or a MongoDB client for smoke tests

## Deeper docs

- [GETTING_STARTED.md](GETTING_STARTED.md) — what `./start` runs under the hood, native commands
- [install.md](install.md) — SQL/KV CLI and server reference
- [KV_ENGINE.md](KV_ENGINE.md) — key/value flags
- [mkdocument/README.md](mkdocument/README.md) — document engine
- [examples/](examples/) — sample apps using the **SQL** wire protocol

SQL admin UI: `mkadmin` (SQL only). Document UI: [mkdocument/admin-ui/](mkdocument/admin-ui/README.md).

### Quick SQL examples

```bash
./start sql -- --exec \
  "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32) NOT NULL, age INT)"
./start sql -- --exec "INSERT INTO users (name, age) VALUES ('alice', 30)"
./start sql -- --exec "SELECT id, name, age FROM users"
```

### SQL wire login (development)

On loopback, SQL serve accepts any username; `root` with an empty password is conventional. See [MKADMIN_GUIDE.md](MKADMIN_GUIDE.md) for admin UI credentials.

## Documentation index

- [ONBOARDING.md](ONBOARDING.md) — contributors
- [HOW_IT_WORKS.md](HOW_IT_WORKS.md) — SQL/KV internals
- [WHY_US.md](WHY_US.md) / [WHY_US_NOSQL.md](WHY_US_NOSQL.md) — product notes (optional reading)

## Tests

```bash
go vet ./...
go test ./... -count=1
cd mkdocument && go test ./... -count=1
```

## License

See [LICENSE](LICENSE).