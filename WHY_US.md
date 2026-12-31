# Why mkddb? - Memory, Size, and Performance vs MySQL

mkddb is a compact, modern SQL database written in Go. One static binary gives you a fixed-width SQL engine, an embedded Go API, an optional MySQL wire-protocol server, and a Redis-compatible key-value engine. It runs as a tiny embedded library or CLI, or as a lightweight server with built-in connection pooling and a web/desktop admin UI. Every database is a self-contained directory: easy to copy, back up, snapshot, or run locally.

**mkddb is the best option when you want a relational database with MySQL-protocol drop-in on weak hardware.** Keep your application, database, and everything else on one small server - even a 1 vCPU / 1 GiB box - and still serve real production read/analytics traffic with low tail latency, without paying a managed-database bill. It handles large datasets from millions to billions of rows using fixed-width storage, bounded-memory statistics, streaming execution, right-sizing tools, and predictable files, while giving you SQL, MySQL wire protocol, Redis-compatible KV, connection pooling, backup/restore, and an admin UI in one binary.

This document highlights the biggest practical differences from MySQL 8.4.13 across memory, storage size, and performance, with measured results and pointers to the detailed reports in this repository.

Measurement sources: fresh tests run for this document plus the repository's recorded runs in [`LOADTEST_1CPU_1GB.md`](LOADTEST_1CPU_1GB.md), [`HOW_IT_WORKS.md`](HOW_IT_WORKS.md), [`WIDTH_OPTIMIZE.md`](WIDTH_OPTIMIZE.md), [`KV_ENGINE.md`](KV_ENGINE.md), and [`MKADMIN_GUIDE.md`](MKADMIN_GUIDE.md).

## One binary, one data directory, two engines

mkddb ships both an SQL engine and a key-value engine in the same binary and the same data directory:

```bash
# SQL/MySQL wire engine only (default)
mkddb --db ./data/app serve --listen 127.0.0.1:3306

# Redis-compatible KV engine only
mkddb --db ./data/app serve --engine redis --listen 127.0.0.1:6379

# Both engines live at once from one directory/process
mkddb --db ./data/app serve --engine both \
  --listen 127.0.0.1:3306 --redis-listen 127.0.0.1:6379
```

In `both` mode the same database directory holds both workloads: MySQL-protocol SQL on `--listen`, Redis RESP2/RESP3 on `--redis-listen`, with separate engine state files in the same directory. You get one deployment, one backup/copy path, one admin UI, and the choice of relational or key-value access (or both) for the same application.

### Redis drop-in with standard `redis-cli`

The KV engine speaks Redis RESP2 and basic RESP3 directly, so standard `redis-cli` and Redis client libraries connect with no adapter or proxy. Tested with `redis-cli` 7.0.10 and the `redis:7-alpine` client:

```bash
redis-cli -h 127.0.0.1 -p 6379 PING                         # PONG
redis-cli -h 127.0.0.1 -p 6379 SET hello world               # OK
redis-cli -h 127.0.0.1 -p 6379 GET hello                     # "world"
redis-cli -h 127.0.0.1 -p 6379 HSET user:1 name alice age 30 # (integer) 2
redis-cli -h 127.0.0.1 -p 6379 HGETALL user:1
redis-cli -h 127.0.0.1 -p 6379 LPUSH mylist a b c
redis-cli -h 127.0.0.1 -p 6379 ZADD z 1 one 2 two
redis-cli -h 127.0.0.1 -p 6379 XADD stream '*' field value
redis-cli -h 127.0.0.1 -p 6379 SET tmp val EX 10
redis-cli -h 127.0.0.1 -p 6379 TTL tmp
redis-cli -3 -h 127.0.0.1 -p 6379 PING                       # RESP3
redis-cli -h 127.0.0.1 -p 6379 --scan                         # SCAN cursor
```

Supported families include strings/keys, hashes, lists, sets, bitmaps, HyperLogLog, geo, sorted sets, streams with consumer groups and blocking reads, transactions (`MULTI`/`EXEC`/`DISCARD`, `WATCH`/`UNWATCH`), pub/sub with pattern subscriptions, Lua scripting (`EVAL`/`EVALSHA`/`SCRIPT` subset), `CLIENT`/`CONFIG`/`INFO`/`SLOWLOG`/`MONITOR`, cluster helper commands, and `REPLICAOF`/`SLAVEOF` resync plus propagation. See [`KV_ENGINE.md`](KV_ENGINE.md) for the complete command list and wire details.

The KV engine is measured at **87–104% of Redis 7 throughput** on 1 CPU / 1 GiB across SET/GET/INCR/LPUSH/RPUSH/LPOP/RPOP/SADD/HSET/SPOP/LRANGE/MSET, with lower median latency on several commands (SET ~30.9k vs 32.7k req/s, GET ~32.9k vs 33.1k req/s, p50 ~0.8 ms vs ~1.1 ms). See [`KV_ENGINE.md`](KV_ENGINE.md).

## Built-in connection pooling / multiplexing

mkddb does not need an external pooler like PgBouncer or ProxySQL. The MySQL wire server has a built-in connection multiplexer and worker pool:

- `--pool-size N` caps concurrent active commands. Default is `0` = auto `4 × GOMAXPROCS` (minimum 4); negative disables the active-command limit. Many client connections share the bounded pool; excess commands queue up to `--pool-timeout` (default 30s) and then receive MySQL error 1205.
- `--pool-timeout` controls how long a connection can wait for a free worker slot.
- `--max-clients 1024` is the admission limit for concurrent client connections. Connections above the limit receive MySQL error 1040 (`Too many connections`). This is a protective default so a connection flood cannot exhaust file descriptors or unbounded memory - the same role MySQL's `max_connections` plays (MySQL defaults to 151; the benchmark used 300, while mkddb allows 1024 by default). It is fully configurable: raise `--max-clients` for large fleets, lower it for tight edge boxes.
- Active transactions pin their own worker slot, so a transaction waiting on the pool cannot be starved; disconnects roll back open transactions and release the gate.
- The pool pairs with reusable packet/row buffers, fast response coalescing, a 2,048-entry SQL parse cache, and connection-scoped disconnect watchers (no per-query goroutine/ticker).

### What `--max-clients` does and why the default is 1024

`--max-clients N` is the **maximum number of simultaneous client connections** the MySQL wire server will keep open. It is a separate control from `--pool-size`:

- `--max-clients 1024` (default) bounds total accepted sockets. A connection above the limit receives MySQL `ERR 1040 (08004) Too many connections` and is closed. This is the same protective role as MySQL's `max_connections` (MySQL defaults to 151; the 1-CPU/1-GiB benchmark gave MySQL `--max-connections=300`; mkddb allows up to 1024 by default). `--max-clients 0` disables the cap if you enforce limits externally. The default is deliberately generous for normal application fleets - apps usually need a few dozen pooled connections, not thousands - while still giving a clear, configurable ceiling so an accidental connection leak, retry storm, or flood cannot exhaust file descriptors, memory, or CPU on a small server. Raise it (e.g. `--max-clients 5000` together with a higher OS `ulimit -n`) for large fleets; lower it (e.g. 128–256) on tiny/edge boxes.
- `--pool-size N` bounds how many of those open connections may **execute a command at the same time**. Default `0` = auto `4 × GOMAXPROCS` (minimum 4); negative disables the active-command limit. Excess commands wait up to `--pool-timeout` (default 30s) and then get `ERR 1205` if still no worker slot is free. The 1-CPU/1-GiB benchmark used `--pool-size 4`, which keeps the single core busy without context-switch thrash and holds p99 latency low at 32–128 concurrent clients.
- Together they give two independent safety valves: `--max-clients` protects socket/session memory and file descriptors, while `--pool-size` protects CPU/query execution and controls queueing. An active transaction pins its own slot so it cannot be starved.

The multiplexer was a major performance jump in the 1-CPU/1-GiB pass: at 128 concurrent clients, mkddb sustained **12,472 QPS with p99 23.8 ms** while keeping process memory tiny (`LOADTEST_1CPU_1GB.md` §3.4 and "What changed" §2).

## 1. Memory footprint

**Biggest difference: a very small runtime footprint, even while serving many concurrent clients.**

| Scenario | mkddb | MySQL 8.4.13 | Notes |
|---|---:|---:|---|
| Fresh idle server in identical `--cpus=1 --memory=1g` containers (Docker memory) | **72.9 MiB** | **428.6 MiB** | Fresh test 2026-12-30, Alpine 3.22 vs `mysql:8.4` (8.4.13) |
| Idle SQL server in 1-CPU/1-GiB Alpine container (`GOMAXPROCS=1`, ps RSS) | **~4.3 MiB RSS** | - | `HOW_IT_WORKS.md` §8 |
| After 128-client stress run (1 CPU / 1 GiB) | **~37 MiB RSS** | **~647 MiB RSS** | `LOADTEST_1CPU_1GB.md` §3.4 |
| Typical tested 1M-row aggregate/query workload (1 CPU / 1 GiB) | **~140 MiB steady** | - | Streaming window/aggregate paths; `HOW_IT_WORKS.md` §8 |
| Embedded/CLI use (`mkddb --db ... --exec` or Go API) | **no server process** | server + client process required | Same SQL engine in-process |
| mkadmin desktop or web UI | **~9 MB RSS** | - | Fresh macOS measurement 2026-12-30 |

Why mkddb stays small:
- One Go binary, no C dependencies; the same engine runs embedded via the Go API/CLI or as the wire server.
- Bounded worker pool and `--max-clients` cap guard memory under connection floods.
- Fixed-width rows make table scans allocation-light, and streaming window/aggregate fast paths keep large analytical queries bounded.
- `mkddb serve` defaults to `--history auto` (history is only recorded while a snapshot/transaction needs it), avoiding `.hist` growth on normal churn.
- Memory is tunable directly: `--mem-limit` (`GOMEMLIMIT`), `--gc-percent` (`GOGC`), `--pool-size`, `--max-clients`, `--query-cache-limit`, `--max-result-rows`.

## 2. Storage size - measured with the same 1M-row CSV on MySQL 8.4.13

Test: `cmd/mkload -gen-csv` deterministic CSV (1,000,000 rows, seed 42, 66 MB CSV) loaded into the identical schema:

```sql
CREATE TABLE users (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  name CHAR(32), email CHAR(64), age INT,
  score DOUBLE, dept INT, created_at BIGINT
)
```

Both engines used fresh directories, clean/shut down after load. Results:

| Metric | mkddb | MySQL 8.4.13 | Comparison |
|---|---:|---:|---|
| Row width / storage | **130-byte fixed row**, `users.fdb = 130,004,096 B` (124.0 MiB / 130.0 MB) exactly `4096 + 1,000,000 × 130` | `sizetest/users.ibd = 171,966,464 B` (164.0 MiB / 172.0 MB) | **mkddb data file ~24% smaller** (42 MB saved) |
| Full DB directory after clean load | **130,131,166 B** (124.1 MiB / 130.1 MB) with `--history off`/compacted | Fresh datadir 218,335,032 B → 487,199,488 B after load; **incremental +268,864,456 B** (256.4 MiB) | **mkddb directory ~52% smaller** than the MySQL incremental footprint |
| Default MySQL sidecars after load | binlog.000001 = 215 B, `gtid_executed` = 39 B, `catalog.json` = 1.7 KB | `binlog.000002` = 80,120,934 B; plus redo/undo/system tablespace files | MySQL default binary logging contributes most of the extra directory growth |
| Fresh empty database | **~12 KB** (4 tiny files) | **~208 MiB** initialized datadir (218,335,032 B) | mkddb starts from a tiny directory |
| One-shot CLI import (default `--history on`) | 277,131,158 B, of which `users.hist` = 146,999,992 B; `compact --history off` shrinks to 130,131,166 B | n/a | History is a separate, optional sidecar; `mkddb serve` defaults to `auto` |

Storage design highlights:
- `.fdb` size is exact and predictable: `4096 + slot_count × row_width`. Every column is inline fixed-width, including `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/geometry (explicit `TYPE(n)` width, or defaults of 255 for `TINY*` and 65,535 otherwise). There are no page/overflow indirections in the row slot.
- Fixed-width makes scans, point lookups, hash indexes, B+tree keys and covering scans simple arithmetic on byte offsets; a rowid PK lookup is `offset = 4096 + (id-1) × row_width`.
- `mkddb optimize --table T --apply` right-sizes existing tables to observed data (string/JSON/blob widths + integer downcasts) with a dry-run report of estimated bytes saved; `--slack N` reserves growth headroom. `mkddb optimize` is a first-class size tool - run it after bulk imports or with `--auto-optimize`.
- `backfill_row=1` reuses deleted/empty slots, and `TRUNCATEROW`/`truncaterow_on_compact` packs live rows contiguously, renumbers rowid PKs with FK remapping, and truncates `.fdb` to `4096 + live_rows × row_width`. `VACUUM TOMBSTONES` rewrites tombstones to empty slots in place.
- Optional `--wal-compress` zlib-compresses WAL row frames; KV mode uses fixed slots (`24 + key_width + value_width`, default 1,176 B per string entry) with chunked collection payloads.

Reproduce the size test:

```bash
# 1) Generate the shared CSV (1M rows, 66 MB)
go run ./cmd/mkload -gen-csv /tmp/users_1m.csv -gen-rows 1000000 -gen-seed 42

# 2) mkddb
go build -o /tmp/mkddb ./cmd/mkddb
/tmp/mkddb --db /tmp/size-mkddb --exec "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32), email CHAR(64), age INT, score DOUBLE, dept INT, created_at BIGINT)"
/tmp/mkddb --db /tmp/size-mkddb --history off import --table users --file /tmp/users_1m.csv

# 3) MySQL 8.4.13 container
docker run -d --name size-mysql --cpus=1 --memory=1g --memory-swap=1g \
  -e MYSQL_ROOT_PASSWORD=root -e MYSQL_DATABASE=sizetest mysql:8.4 \
  --character-set-server=utf8mb4 --collation-server=utf8mb4_general_ci --max-connections=300
docker cp /tmp/users_1m.csv size-mysql:/var/lib/mysql-files/users_1m.csv
docker exec size-mysql mysql -uroot -proot sizetest -e "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32), email CHAR(64), age INT, score DOUBLE, dept INT, created_at BIGINT); LOAD DATA INFILE '/var/lib/mysql-files/users_1m.csv' INTO TABLE users FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' IGNORE 1 LINES (name,email,age,score,dept,created_at);"
docker exec size-mysql du -sb /var/lib/mysql /var/lib/mysql/sizetest
```

## 3. Performance - 1 CPU / 1 GiB, MySQL 8.4.13 baseline

Measured with `cmd/mkload` against 1M rows; the full matrix and reproduce steps are in [`LOADTEST_1CPU_1GB.md`](LOADTEST_1CPU_1GB.md) and [`bench/load_results_1cpu_1gb_v2.json`](bench/load_results_1cpu_1gb_v2.json).

### Reads: mkddb's biggest win

| Workload (1 CPU / 1 GiB, 1M rows) | mkddb | MySQL 8.4.13 | Difference |
|---|---:|---:|---|
| PK point lookup Q1, c=32 | 13,250.7 QPS (p99 6.5 ms) | 3,791.8 QPS (p99 81 ms) | **~3.5× QPS**, much lower tail latency |
| PK point lookup Q2, c=32 | 14,548.2 QPS (p99 5.5 ms) | 4,219.4 QPS (p99 80.5 ms) | **~3.4× QPS** |
| `SELECT VERSION()` Q12, c=32 | 15,365.3 QPS | 6,598.3 QPS | **~2.3× QPS** |
| `SHOW TABLES` QSHOW, c=32 | 13,344.2 QPS | 980.5 QPS | **~13.6× QPS** |
| Range-100 Q3, c=32 | 4,836.3 QPS | 2,672.9 QPS | **~1.8× QPS** |
| Filtered COUNT Q4, c=1 | 16.6 ms | 651.6 ms | **~39× faster** |
| Top-K `ORDER BY LIMIT 10` Q8, c=1 | 394.7 ms | 723.3 ms | **~1.8× faster** |
| Join + aggregate Q9, c=1 | 485.9 ms | 1,441.9 ms | **~3× faster** (c=4: ~4×) |
| Window `ROW_NUMBER` Q10, 1M c=1 | 95.4 ms | 1,194.2 ms | **~12.5× faster** |
| Full-scan aggregate Q5, c=1 | 659.1 ms | 716.3 ms | faster |
| GROUP BY/HAVING Q6, c=1 | 702.6 ms | 773.8 ms | faster |
| 128-client stress Q1 | 12,472 QPS, p99 23.8 ms | 3,828 QPS, p99 411.8 ms | **~3.3× QPS**, much lower tail |

Why mkddb is fast on these:
- Fixed-width rows and direct slot arithmetic for rowid PK lookups.
- Raw fixed-width predicate pipeline runs filters on raw slots before decoding, with column pruning.
- Top-K heap, streaming grouped aggregates, hash joins, dependent aggregate operator, compiled plan cache, bounded statistics, and parallel chunked scans.
- Streaming `ROW_NUMBER`/`RANK` fast path for window queries.
- Built-in connection multiplexer keeps throughput high and tail latency low at 32–128 clients on 1 CPU.
- Hot path wire optimizations: response coalescing, reusable row/packet buffers, parse cache, pre-parsed AST execution, streaming snapshot result writes with full metadata.

### Writes and transactions

Single-statement writes are competitive at low concurrency (W1 single-row INSERT: mkddb 598.6 QPS vs MySQL 477.0 at c=1; W1U point UPDATE: 531.3 vs 443.4; W2 bulk 100-row INSERT: 494.3 vs 371.8 stmt/s; W4 mixed: 937.6 vs 759.5 QPS). mkddb's write path includes per-table statement locks, group commit outside the main lock, crash-atomic multi-statement WAL recovery, row locks with deadlock detection, and persisted MVCC history for snapshots. MySQL's threaded InnoDB engine scales further under high-concurrency multi-writer OLTP bursts; mkddb runs best on read-heavy, small-team, embedded, and single-writer/light-write workloads, and its connection pool/pool-timeout keep client bursts orderly.

### KV engine

The same binary's Redis-compatible engine hits **87–104% of Redis 7 throughput** on 1 CPU / 1 GiB (see section “One binary, one data directory, two engines”), so one deployment can serve SQL and key-value workloads together.

## 4. Complete CLI reference

### `mkddb`

Core modes:

| Command / flag | Description |
|---|---|
| `mkddb --db DIR` | Start interactive REPL against data directory `DIR` (default `mkddb.db`) |
| `mkddb --db DIR --exec "SQL"` | Execute SQL and exit |
| `mkddb --help`, `-h` | Print usage/help |
| `mkddb version`, `--version`, `-v` | Print version |
| `mkddb completion bash\|zsh\|fish` | Generate shell completion |
| `mkddb --db DIR serve ...` | Run MySQL wire server, Redis/KV server, or both (`--engine`) |
| `mkddb --db DIR import ...` | Import CSV or SQL (`--format csv\|sql`) |
| `mkddb --db DIR export ...` | Export a table or query to file |
| `mkddb --db DIR status [--json]` / `doctor [--json]` | Status/diagnostics (human or JSON) |
| `mkddb --db DIR compact [--reset-binlog] [--truncaterow]` | Checkpoint/compact, optionally reset binlog or TRUNCATEROW all tables |
| `mkddb --db DIR optimize [--table TABLE] [--apply] [--slack N] [--json]` | Right-size fixed column widths/integer types (dry-run unless `--apply`) |
| `mkddb --db DIR truncaterow [--table TABLE] [--json]` | Compact live rows/IDs and shrink `.fdb` |
| `mkddb --db DIR vacuum [--table TABLE] [--json]` | Rewrite tombstoned slots to empty in place without changing `.fdb` size |
| `mkddb --db DIR backup --out BACKUP_DIR [--verify] [--archive FILE.tar.gz] [--keep N]` | Create/verify/archive backup and prune old ones |
| `mkddb --db DIR restore --from BACKUP_DIR\|BACKUP.tar.gz` | Restore backup into a new directory |
| `mkddb verify-backup --from BACKUP_DIR` | Verify a backup directory |

`serve` options:

| Flag | Default / values | Description |
|---|---|---|
| `--engine mysql\|sql\|redis\|kv\|keyvalue\|both` | `mysql` | Engine/listener to run; `both` = MySQL wire + Redis KV together from one directory |
| `--listen HOST:PORT` (alias `--addr`) | `127.0.0.1:3306` (or `:6379` for Redis-only) | SQL/MySQL listener; Redis listener when `--engine redis` |
| `--redis-listen HOST:PORT` | `127.0.0.1:6379` | Redis KV listener in `both` mode |
| `--reuse-port` | off | Enable `SO_REUSEPORT` listener reuse |
| `--allow-insecure-remote` | off | Allow unauthenticated bind beyond loopback (opt-in; default protects loopback) |
| `--pool-size N` | `0` = auto `4×GOMAXPROCS` (min 4); negative = unlimited | Max concurrently executing MySQL commands (PgBouncer-style multiplexer) |
| `--max-clients N` | `1024`; `0`/negative = unbounded | Max simultaneous accepted MySQL client connections (extra connections get ERR 1040) |
| `--pool-timeout DUR` | `30s` | Max queue wait for a worker slot (timeout returns ERR 1205) |
| `--query-timeout DUR` | `30s` (`0` disables) | Per-query execution deadline |
| `--max-result-rows N` | `0` (unlimited) | Cap rows returned per query |
| `--query-cache N` | `256` | Query result cache entry limit |
| `--query-cache-bytes N` | `0` (unlimited/default) | Byte budget for query cache |
| `--query-memory-budget N` | `0` (default) | Query memory budget |
| `--checkpoint-interval DUR` | `60s` | Background WAL checkpoint interval |
| `--wal-checkpoint-bytes N` | `67108864` (64 MiB) | WAL size threshold to trigger checkpoint |
| `--auto-analyze-threshold N` | `32` | Write-count threshold before auto-ANALYZE refreshes stats |
| `--slow-query-log FILE` | empty | Enable slow query log file |
| `--long-query-time DUR` | `0s` | Threshold for slow query log |
| `--metrics-addr HOST:PORT` | empty | Expose Prometheus-style metrics HTTP endpoint |
| `--metrics-token-file FILE` | empty | Bearer token file for metrics endpoint (env `MKDDB_METRICS_TOKEN`) |
| `--pprof` | off | Expose Go pprof HTTP endpoints |
| `--tls-cert FILE`, `--tls-key FILE` | empty | Enable MySQL TLS certificate/key |
| `--tls-ca FILE` | empty | CA bundle for client certificate verification |
| `--require-secure-transport` | off | Reject plaintext MySQL connections |
| `--auth-user NAME`, `--auth-password PASS`, `--auth-password-file FILE` | empty | Single-user MySQL auth gate (env `MKDDB_AUTH_PASSWORD`) |
| `--auth-plugin NAME` | `mysql_native_password` | Advertised auth plugin (`mysql_native_password`, `mysql_clear_password`, `caching_sha2_password`, `sha256_password`, `auth_socket`, `x509`, PAM/LDAP/Kerberos external plugins) |
| `--local-infile true\|false`, `--no-local-infile` | `true` | Enable/disable MySQL `LOAD DATA LOCAL INFILE` |
| `--udf-helper PATH` | empty | External UDF helper binary (use `cmd/mkddb-udf` protocol) |
| `--pam-service NAME`, `--pam-accounts-file FILE` | empty | PAM auth plugin configuration |
| `--ldap-url URL[,URL...]`, `--ldap-user-dn-template TPL`, `--ldap-base-dn DN`, `--ldap-user-attribute ATTR`, `--ldap-user-filter FILTER`, `--ldap-bind-dn DN`, `--ldap-bind-password PASS`, `--ldap-starttls`, `--ldap-sasl-mechanism PLAIN`, `--ldap-ca-file FILE` | empty/false | LDAP / LDAP-SASL auth plugin configuration |
| `--kerberos-service-principal P`, `--kerberos-realm R`, `--kerberos-verify-command PATH` | empty | Kerberos auth plugin configuration |
| `--wal-sync full\|strict\|background` | `full` | WAL durability mode (`strict` full fsync per commit; `background` async sync) |
| `--wal-sync-interval DUR` | `100ms` | Background/interval fsync timing |
| `--wal-compress` | off | zlib-compress WAL row frames |
| `--io-uring` | off | Use Linux io_uring for WAL sync where available |
| `--direct-io` | off | Direct I/O for data files |
| `--history on\|auto\|off` | `auto` for `serve` (CLI/Go API default `on`) | Persisted MVCC history mode |
| `--no-history` | shorthand | Disable persisted history |
| `--history-max-bytes N` | `0` | Cap `.hist` size; auto-prune unneeded history |
| `--backfill-row [on\|off]` | off | Reuse deleted/empty row slots on INSERT |
| `--truncaterow-on-compact [on\|off]` | off | Run TRUNCATEROW on all tables during `compact` |
| `--disable-binlog`, `--skip-log-bin` | off | Disable binlog/GTID writes |
| `--gc-percent N` | Go default (100) | Go `GOGC` tuning |
| `--mem-limit N` | `0` (unset) | Go `GOMEMLIMIT` bytes |
| `--kv-key-width N` | `128` | KV fixed key slot width |
| `--kv-value-width N` | `1024` | KV fixed string value slot width |
| `--kv-save-interval DUR` | `0s` | Periodic KV snapshot interval (`0s` = clean shutdown/`SAVE` only) |
| `--kv-active-expire DUR` | `1s` | Background KV expiry sweep interval (`0s` disables sweep) |
| `--kv-max-memory N` | `0` (unlimited) | Logical KV memory limit for eviction |
| `--kv-max-memory-policy lru\|lfu` | `lru` | Eviction policy |
| `--kv-aof` | off | Enable fixed-width KV append-only log |
| `--kv-aof-sync full\|everysec\|no` | `full` | KV AOF fsync policy |
| `--kv-aof-rewrite-bytes N` | `67108864` (64 MiB; `0` disables) | Auto AOF rewrite threshold |

Import/export options:

| Flag | Description |
|---|---|
| `import --table TABLE --file FILE [--format csv\|sql] [--auto-optimize]` | Import CSV (header row) or SQL dump/script; `--auto-optimize` right-sizes widths after bulk import |
| `export --table TABLE --file OUT --format csv\|tsv\|json\|sql` | Export one table |
| `export --query "SELECT ..." --file OUT --format csv\|tsv\|json` | Export query result |
| `--out`, `--from`, `--archive`, `--keep`, `--verify`, `--table`, `--file`, `--format`, `--query`, `--json`, `--apply`, `--slack`, `--reset-binlog`, `--truncaterow`, `--auto-optimize` | Subcommand modifiers as shown above |

### `mkadmin`

| Command / flag | Default / values | Description |
|---|---|---|
| `mkadmin serve` | - | Web mode with login, sessions, CSRF, optional multi-user roles/TLS/audit |
| `mkadmin desktop` | - | Desktop/browser-app mode with one-time launch token and Quit button |
| `mkadmin account add\|list\|remove\|passwd\|role\|enable\|disable` | - | Manage admin UI accounts (`--users-file`, default `mkadmin-users.json`; `--username`, `--password` or `--password-file`, `--role admin\|editor\|readonly` default `editor`) |
| `mkadmin hash-password [--password PASS]` | stdin if omitted | Print PBKDF2 hash for `--admin-password-hash` |
| `mkadmin completion bash\|zsh\|fish` | - | Shell completion |
| `mkadmin version`, `help` | - | Version / usage |
| `--db DIR` | - | Connect directly to local mkddb data directory (full local backup/restore/compact/metrics) |
| `--dsn DSN` | - | Connect over MySQL wire protocol (mutually exclusive with `--db`) |
| `--host H`, `--port P`, `--user U`, `--password P`, `--database DB` | `127.0.0.1`, `3306`, `root`, empty, empty | Wire connection flags when `--dsn` is empty |
| `--listen HOST:PORT` | `127.0.0.1:8080` (serve); `127.0.0.1:0` (desktop) | HTTP listen address |
| `--tls-cert FILE`, `--tls-key FILE` | empty | HTTPS for `serve` |
| `--config FILE` (env `MKADMIN_CONFIG`) | empty | JSON config file; CLI flags override |
| `--admin-user NAME` | `admin` | Single-admin login username |
| `--admin-password PASS`, `--admin-password-file FILE`, `--admin-password-hash HASH` (env `MKADMIN_PASSWORD`) | none | Admin login password/hash (required unless `--users-file` or loopback `--no-auth`) |
| `--users-file FILE` | empty | Multi-user admin account store (roles admin/editor/readonly) |
| `--no-auth` | off | Disable login (loopback listen only) |
| `--read-only` | off | Reject writes/edits/imports |
| `--backup-dir DIR`, `--data-dir DIR` | sibling `<db>-backups` / parent of `--db` | Allowed roots for backups and restores |
| `--max-rows N` | `1000` | Default row cap per query |
| `--query-timeout DUR` | `30s` | Query timeout |
| `--max-upload-mb N` | `64` | CSV/SQL upload size cap (MiB) |
| `--audit-log FILE`, `--audit-log-max-mb N` | empty, `10` (`0` disables rotation) | Audit JSONL file and rotation threshold |
| `--slow-query-log FILE` | empty | Expose an existing mkddb slow log in UI viewer |
| `--login-max-attempts N`, `--login-window DUR`, `--login-lockout DUR` | `5`, `15m`, `5m` | Login failure lockout controls |
| `--history on\|off` | `off` for local admin connections | Persisted MVCC history loading/recording |
| `--no-open` | off | Desktop mode: print URL without launching browser |
| `MKADMIN_PASSWORD`, `MKADMIN_CONFIG`, `MKDDB_AUTH_PASSWORD`, `MKDDB_METRICS_TOKEN` | env vars | Password/config/auth/metrics token overrides |

## 5. Documentation map

Everything you need to evaluate, run, and operate mkddb:

| Document | What it covers |
|---|---|
| [`README.md`](README.md) | Quick start, build, credentials/fresh setup, examples, docs index |
| [`MKADMIN_GUIDE.md`](MKADMIN_GUIDE.md) | How to run/use `mkadmin` desktop and web UI, auth/roles, all admin features, footprint |
| [`ADMIN.md`](ADMIN.md) | mkadmin flags, HTTP API, security model, architecture |
| [`install.md`](install.md) | Build/install, CLI reference, SQL/wire-server flags, maintenance commands, tests |
| [`HOW_IT_WORKS.md`](HOW_IT_WORKS.md) | Engine internals, fixed-width storage, WAL/history, indexes, default memory/disk measurements |
| [`KV_ENGINE.md`](KV_ENGINE.md) | Redis-compatible KV engine flags, commands/storage, Redis 7 benchmark comparison |
| [`WIDTH_OPTIMIZE.md`](WIDTH_OPTIMIZE.md) | `optimize` width right-sizing, `backfill_row`, `TRUNCATEROW` |
| [`LOADTEST_1CPU_1GB.md`](LOADTEST_1CPU_1GB.md) | Full 1-CPU/1-GiB mkddb vs MySQL 8.4.13 load-test matrix and connection-multiplexer results |
| [`LOADTEST.md`](LOADTEST.md) | Earlier 16-core baseline and methodology history |
| [`REALECOM_PERF.md`](REALECOM_PERF.md) | REALECOM 1,000-query compatibility/performance harness and measured status |
| [`HEAVYWRITE_BENCH.md`](HEAVYWRITE_BENCH.md) | Heavy-write corpus extraction, dense seeds, width variants, matrix runner |
| [`MYSQL_COMPAT_1000.md`](MYSQL_COMPAT_1000.md) | 1,000-statement MySQL differential corpus (1,000/1,000 identical results) |
| [`MYSQL_SYNTAX_TEST.md`](MYSQL_SYNTAX_TEST.md) | Vitess parser corpus: 1,614/1,614 valid accepted, 65/65 invalid rejected |
| [`MYSQL_REPL_CERT.md`](MYSQL_REPL_CERT.md) | Replication/HA certification (mkddb ↔ MySQL 8.4, cluster metadata) |
| [`OPTIMIZATION_TECHNIQUES.md`](OPTIMIZATION_TECHNIQUES.md) | Optimization catalog and techniques used |
| [`ONBOARDING.md`](ONBOARDING.md) | Contributor guide, repository map, testing workflows |
| [`bench/`](bench) | Raw benchmark data, baseline/suite scripts, harness results |
| [`scripts/heavywrite/`](scripts/heavywrite) | Heavy-write matrix runner and recommended covering indexes |

## 6. Best-fit summary

mkddb's biggest advantages:
- **Best option for lean, self-hosted relational workloads:** put your app + database + admin UI on one small server (1 vCPU / 1 GiB is enough for real traffic), speak MySQL to existing clients, and avoid managed-database costs while handling large datasets with bounded memory.
- **Memory:** tiny embedded/server footprint (~73 MiB vs ~429 MiB fresh container idle; ~37 MiB vs ~647 MiB after 128-client stress) and no separate server process for embedded Go/CLI use.
- **Size:** exact fixed-width files, **~24% smaller data file and ~52% smaller fresh directory footprint than MySQL 8.4.13 on the 1M-row same-CSV test**, with `optimize` right-sizing and slot reclamation for even leaner storage.
- **Performance:** **1.8×–13× faster** on small-VM point lookups, metadata, filtered counts, joins, top-K, and window queries, with much better p99 latency at high read concurrency; **87–104% of Redis 7** in KV mode.
- **One deployment, two engines:** SQL + Redis-compatible KV in the same binary/directory (`--engine both`), plus built-in connection pooling/multiplexing and a tiny desktop/web admin UI.
- **Simplicity:** one static binary, one directory per database, easy backup/restore/copy, optional MySQL wire protocol, SQL dump import/export, and a full admin tool.

mkddb is the natural choice for read-heavy applications, embedded/local-first tools, edge and small-VM deployments, mixed SQL+KV workloads, and teams that want a lean, self-contained database with a modern admin UI. MySQL remains a natural choice for large-scale multi-writer OLTP estates with existing InnoDB operations and ecosystem requirements.
