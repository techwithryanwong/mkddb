# mkddb — Installation and Operations Guide

`mkddb` is a small embedded SQL database written in Go. Every field has a predefined fixed byte width, so a row is located by simple arithmetic:

```text
offset(slot) = 4096 + slot * row_width
offset(id)   = 4096 + (id - 1) * row_width   # integer PRIMARY KEY alias
```

It speaks MySQL-flavored SQL through a CLI/REPL, Go API, and an optional MySQL wire-protocol server (`mkddb serve`). Every column occupies a fixed number of bytes inline in the row slot: `TEXT`/`BLOB` families, `JSON` and geometry subtypes take an optional explicit fixed width `TYPE(n)` or a fixed default (255 for `TINY*`, 65,535 otherwise), while `ENUM`/`SET` widths are derived from their members. There is no variable-length row storage, overflow page or sidecar file; `VARCHAR(n)`/`VARBINARY(n)` also reserve exactly `n` inline bytes. It does not use SQLite for its storage.

> **Product name:** the product was renamed from `fixdb` to `mkddb` after Change 001. Historical Change 001 artifacts (the original external spec, `WORLD.md`, old commits/evidence) retain the old name; current code, binary, CLI, and docs use `mkddb`. The external Change 001 spec documents are not included in this repository.

**Guides:** [ONBOARDING.md](ONBOARDING.md) (new contributor guide + remaining scope) · [ADMIN.md](ADMIN.md) (desktop & web management UI) · [HOW_IT_WORKS.md](HOW_IT_WORKS.md) (architecture, error codes, index handling, drop-in assessment, default memory/disk) · [KV_ENGINE.md](KV_ENGINE.md) (Redis-compatible engine) · [MYSQL_COMPAT_1000.md](MYSQL_COMPAT_1000.md) (1,000-statement differential corpus) · [OPTIMIZATION_TECHNIQUES.md](OPTIMIZATION_TECHNIQUES.md) · [LOADTEST_1CPU_1GB.md](LOADTEST_1CPU_1GB.md) · [WHYUS.md](WHYUS.md) · [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) · historical Change 001 spec (external artifact, not included in this repository).

## 1. Requirements

- **Go:** `go1.26.3` (see `go.mod`; newer compatible toolchains may work).
- **OS:** macOS or Linux. `mkddb` uses `syscall.Mmap` and `syscall.Flock`; Windows is not supported in v0.
- **Runtime dependencies:** **none.** `cmd/mkddb` imports only the Go standard library + `world.local/playground/internal/mkddb`. No C compiler, no database server, and no background daemon are required. `mkddb serve` is an optional foreground MySQL wire-protocol server; the embedded CLI/Go API uses no network port.
- The `modernc.org/sqlite` dependency in `go.mod` is used only by the methodology ledger (`cmd/worldd` / `cmd/worldci`), **not** by `mkddb`. `github.com/go-sql-driver/mysql` is used by the wire-protocol integration tests (`internal/mkddb/mysqlwire`), the benchmark harness (`cmd/mkbench`), and the separate `mkadmin` app (`cmd/mkadmin`, `internal/mkadmin`); it is not linked into `cmd/mkddb`.

## 2. Build and install

From the repository root:

```bash
# Build the CLI binary (static/Linux; no runtime dependencies)
go build -o mkddb ./cmd/mkddb

# Build the management app (desktop + web UI, see ADMIN.md)
go build -o mkadmin ./cmd/mkadmin

# Optional: install them on your PATH
install -m 0755 mkddb /usr/local/bin/mkddb
install -m 0755 mkadmin /usr/local/bin/mkadmin
```

Or run it without installing:

```bash
go run ./cmd/mkddb --db ./data/demo --exec "CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v CHAR(8))"
```

Check the binary:

```bash
./mkddb version
```

Uninstall: remove the binary. A database is just a directory you choose — delete that directory to remove it. There is no service, config file, or system state.

## 3. Quick start (CLI)

```bash
go build -o mkddb ./cmd/mkddb

# Create a database directory and table
./mkddb --db ./data/demo --exec \
  "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32) NOT NULL, age INT, score DOUBLE, created_at BIGINT)"

# Insert rows (multi-row insert is one WAL transaction)
./mkddb --db ./data/demo --exec \
  "INSERT INTO users (name, age, score, created_at) VALUES ('alice', 30, 9.5, 1700000000), ('bob', 25, 7.0, 1700000001)"

# Query one row by primary key (direct offset math; no index traversal)
./mkddb --db ./data/demo --exec "SELECT id, name, age FROM users WHERE id = 1"

# Show the direct-offset plan
./mkddb --db ./data/demo --exec "EXPLAIN SELECT name FROM users WHERE id = 1"

# Other supported statements
./mkddb --db ./data/demo --exec "UPDATE users SET age = age + 1 WHERE id = 2"
./mkddb --db ./data/demo --exec "DELETE FROM users WHERE id = 2"
./mkddb --db ./data/demo --exec "SELECT COUNT(*) FROM users WHERE score > 8.0"
./mkddb --db ./data/demo --exec "DROP TABLE users"

# Interactive REPL (one statement per line; quit/exit to leave)
./mkddb --db ./data/demo
mkddb> SELECT * FROM users ORDER BY age DESC LIMIT 5;
```

### CSV bulk import

The first CSV row is a header of column names. The table must already exist. Export columns for auto-increment primary keys may be omitted; the loader assigns dense IDs. The whole import is one WAL transaction (a bad row rolls back the entire import).

```bash
./mkddb --db ./data/demo import --table users --file users.csv
# optional opt-in post-load width optimization (dry-run first; rebuilds only if row width shrinks)
./mkddb --db ./data/demo import --table users --file users.csv --auto-optimize
```

`users.csv` example (all non-null columns included):

```csv
name,age,score,created_at
alice,30,9.5,1700000000
bob,25,7.0,1700000001
```

Quoted CSV fields, comments in SQL, `\N`/empty nullable fields are supported. Oversized fixed-slot values are rejected. With opt-in `--auto-optimize` (default off), CSV import and SQL `LOAD DATA` (via `import --format sql` or `--exec`/REPL `LOAD DATA` with `--auto-optimize`) run `OptimizeTableWidths` dry-run after the load and apply a rebuild only when the row width shrinks; without the flag, normal imports/DML leave declared widths untouched, including the 65,535-byte inline `TEXT`/`BLOB` defaults. `VACUUM TOMBSTONES [TABLE t]` is also accepted by the CLI SQL runner (`--exec`, REPL, `--format sql` import) and via `mkddb --db DIR vacuum`; scope/behavior is in §4.3 (the MySQL wire parser does not define a `VACUUM` statement).

### MySQL wire-protocol server

`mkddb serve` exposes a MySQL-compatible wire protocol on TCP so real MySQL clients and drivers can connect:

```bash
# Start the wire server (foreground; stop with Ctrl-C)
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306

# Explicit bouncer/multiplexer settings (defaults shown; --pool-size 0 = auto 4 x GOMAXPROCS)
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306 \
  --pool-size 4 --max-clients 1024 --pool-timeout 30s

# Connect with the real mysql CLI (MariaDB 11.7.2 client tested)
mysql --protocol=tcp -h 127.0.0.1 -P 3306 -u root -p '' demo

mysql> SELECT VERSION();
mysql> SHOW TABLES;
mysql> SELECT id, name, age FROM users WHERE id = 1;
```

With Go `database/sql` + `github.com/go-sql-driver/mysql`:

```go
dsn := "root@tcp(127.0.0.1:3306)/demo"
db, err := sql.Open("mysql", dsn) // root with empty password accepted
```

What this wire milestone implements (`internal/mkddb/mysqlwire`):

- **Handshake/auth:** protocol v10, capabilities for protocol 4.1, secure connection, plugin auth, connect-with-db, session tracking, query attributes, optional resultset metadata and zstd; parses/verifies `mysql_native_password` when `--auth-user`/`--auth-password` are configured (otherwise the historical any-credential loopback mode remains for compatibility). **TLS:** pass `--tls-cert FILE --tls-key FILE` to advertise `CLIENT_SSL`, accept SSLRequest, and negotiate TLS 1.2+; `ConfigureTLSWithCA` installs a CA bundle/client-cert verification policy; per-account `REQUIRE SSL|X509|SUBJECT|ISSUER` policies and the `x509` CN auth plugin are enforced during handshake. Wrong credentials/policy failures return MySQL ERR **1045/28000**; `require_secure_transport=ON` rejects plaintext with 3159. Auth plugins (`--auth-plugin`, auth switch; `mysql_native_password`, `mysql_clear_password`, `caching_sha2_password`, `sha256_password`, `auth_socket`, `x509`, plus external PAM/LDAP-simple/LDAP-SASL-PLAIN/Kerberos flows configured with `--pam-*`/`--ldap-*`/`--kerberos-*`) and SQL-managed users/roles/RBAC (`CREATE/ALTER/DROP USER`, `GRANT`/`REVOKE`/roles) are implemented.
- **Commands:** `COM_QUERY` (text result sets, query attributes when negotiated), `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` (binary result sets with `?` parameters and PARAMETER_COUNT_AVAILABLE attrs), `COM_STMT_BULK_EXECUTE`, `COM_STMT_SEND_LONG_DATA` (chunked parameter accumulation used by real drivers for large params), `COM_STMT_CLOSE` / `COM_STMT_RESET`, `COM_CHANGE_USER` (verifies auth when configured and resets session state/prepared statements/user vars after rollback), `COM_PING`, `COM_INIT_DB`, `COM_FIELD_LIST`, `COM_STATISTICS`, `COM_RESET_CONNECTION`, `COM_QUIT`, `COM_REGISTER_SLAVE`, `COM_BINLOG_DUMP`/`COM_BINLOG_DUMP_GTID` (CRC32-checked events, GTID filtering, rotation, semisync magic/ACK). OK packets carry session state tracking when `CLIENT_SESSION_TRACK` is negotiated.
- **Connection bouncer / multiplexer (PgBouncer-style):** many client connections share a bounded pool of concurrently executing command slots. `--pool-size N` sets slots (`0` = auto `4 × GOMAXPROCS`, minimum 4; negative disables the active-command limit); `--max-clients N` caps accepted client connections (default 1024; extra connections receive ERR 1040 "Too many connections"); `--pool-timeout` bounds queue wait (default 30s; expiry returns ERR 1205). Idle client sessions stay lightweight while active work is bounded, which is what lets one small VM serve dozens-to-hundreds of clients with predictable tail latency. An active transaction pins/bypasses a pool slot for its owner so queued connections cannot starve it.
- **Transactions over the wire:** explicit transaction controls drive per-session DB views (concurrent multi-writer transactions across wire connections), row locks with wait-for graph deadlock detection (ERR 1213/1205), and undo images with WAL fsync deferred to `COMMIT`. Uncommitted pre-images are invisible to committed snapshots; persisted MVCC pre-image history (`.hist` + `version`), crash-atomic undo frames + `txcommit.log`, and group-commit WAL fsync outside `DB.mu` are implemented. Autocommit single-table DML uses per-table statement locks so independent tables overlap; explicit transaction statements still take the global `DB.mu` apply critical section.
- **Hot-path optimizations:** response packets coalesce in a buffered writer and flush once per response; text result sets skip full-column type inference; binary metadata uses the first non-nil value per column; a bounded 2,048-entry SQL parse cache serves repeated `COM_QUERY`, and `COM_STMT_EXECUTE` reuses the prepared parsed AST. Query planning pushes PK/unique/range predicates and column pruning into scans, uses hash joins and streaming aggregate/join-aggregate paths, a direct fixed-width aggregate kernel for simple COUNT/SUM/AVG/MIN/MAX, a top-K heap for `ORDER BY ... LIMIT`, early LIMIT projection, a streaming `ROW_NUMBER`/`RANK` + LIMIT window fast path, parallel morsel-style slot chunks for full-scan `COUNT(*)`, direct grouped/ungrouped aggregates, and `ORDER BY ... LIMIT` top-K (per-worker heaps merged into one global top-K), and hash-joined updates where applicable. Non-unique single-column and composite indexes get a lazy in-memory ordered index (leading equality/range pushdown, rebuilt on table generation change); `ANALYZE TABLE` records row count/null/NDV statistics and a basic cost check can choose a full scan over a secondary index when estimated rows exceed 40% of the table. Persisted B+tree secondary indexes, covering scans, FULLTEXT/SPATIAL indexes, MCV/histogram statistics, index-based ORDER BY and index nested-loop joins, vectorized aggregate kernels, a bytecode expression VM, parallel window execution, and per-table statement-lock splitting are implemented. Filtered, index-ordered and bounded-ORDER-BY streaming queries stream rows to the wire; disconnecting clients cancel in-flight reads (including `SLEEP`). `--max-result-rows N` caps emitted result rows (`0` unlimited; streaming stops at the cap, materialized queries are checked before writing).
- **Query result cache & timeouts:** `--query-cache N` (default 256, `0` disables) caches small results of heavy query shapes (aggregates/GROUP BY/ORDER BY/window/joins) with deep-copy hits and global write-generation invalidation; simple point/range lookups are deliberately not cached. `--query-timeout D` (default 30s, `0` disables) cancels long read queries at 256-row checkpoints and returns MySQL ERR 3024 (maximum statement execution time exceeded); checks use a server-cached atomic clock and reusable deadline context to avoid per-query `time.Now()` overhead.
- **Result cap:** `--max-result-rows 0` (default unlimited) rejects result sets larger than N rows with an error; streaming scans abort at the cap, materialized general-engine queries are checked before wire output (they are still materialized in memory before the cap check).
- **TLS and authentication:** `--tls-cert`/`--tls-key` enable TLS on the MySQL wire listener; `--auth-user`/`--auth-password` require native-password authentication (ERR 1045 on failure). `ConfigureTLSWithCA` and per-account `REQUIRE SSL|X509|SUBJECT|ISSUER` enforce client-certificate policies; defaults remain plaintext/any-credential for loopback compatibility.
- **Write durability modes:** `--wal-sync full` (default) makes every autocommit commit durable using an ordered WAL barrier (`F_BARRIERFSYNC` on macOS, ~0.4 ms vs ~20 ms for Go's `F_FULLFSYNC`), with a periodic full device sync every `--wal-sync-interval` (default 1s, set explicitly to change) and a full sync on clean close; binlog GTIDs use an append-only `gtid_executed` journal with the same ordered barrier instead of a temp-file+fsync+rename per statement. `--wal-sync strict` forces a full `F_FULLFSYNC` per commit (old behavior, ~40 ms/statement on APFS). `--wal-sync background --wal-sync-interval 100ms` flushes/applies immediately and batches WAL sync in the background (MySQL flush-at-commit=2 / Redis everysec-like tradeoff: up to the interval of recent commits can be lost on power/OS failure, but WAL stays checksummed and close/checkpoint syncs). On Linux `full` and `strict` both use full `fsync` per commit since it is already ~2-3 ms.
- **SQL routing:** all expanded query/DDL/DML/admin statements go through the same fixed-width engine as the CLI: joins, aggregates/grouping, subqueries, CTEs, set operations, window functions, `ALTER TABLE`, indexes, views, routines, `SHOW`/`DESCRIBE`/`SET`/`USE`, transactions, and SQL-level `PREPARE`/`EXECUTE`. Transaction controls (`START TRANSACTION`/`BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT`/`RELEASE`) drive the DB-level undo transaction manager (see the transaction gate notes above). `SHOW` answers databases, tables, full columns, indexes, create table, variables, status, warnings/errors, engines, processlist, grants, collation, character set, and more; `DESCRIBE`/`DESC` returns column metadata.
- **Client startup compatibility:** trivial no-FROM / `FROM DUAL` selects (`SELECT @@version_comment`, `SELECT VERSION()`, `SELECT DATABASE()`, `SELECT 1`, bound `SELECT ?`) are evaluated for driver/tool handshakes.

Verified in this environment with:

- Go integration tests in `internal/mkddb/mysqlwire/server_test.go` using the real `go-sql-driver/mysql` driver (ping, text queries, prepared binary queries with int/float/string/`[]byte`/NULL params, statement reuse, `Begin`/`Commit`/`Rollback`, joins + `GROUP BY`/`HAVING`, `ALTER TABLE`, views, routines/CALL, aggregates/`SELECT *`, SHOW/SET/USE, DDL/DML, error boundaries).
- Raw protocol tests in `protocol_test.go` (`COM_FIELD_LIST`, `COM_PING`, `COM_INIT_DB`, malformed SQL ERR 1064, `COM_QUIT`).
- Pool/transaction tests in `pool_test.go` (slot timeout ERR 1205, max-client ERR 1040, transaction gate blocking + commit release, disconnect rollback, concurrent transactions through the pool without owner starvation).
- The local MariaDB `mysql` CLI 15.2 and `mysqladmin ping` over TCP against `mkddb serve`, including `CREATE TABLE`, inserts, joins + aggregates, `ALTER TABLE`, views, transaction rollback, `SHOW TABLES`/`COLUMNS`/`VARIABLES`/`CREATE TABLE`, `EXPLAIN`, updates/deletes, fixed-width `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/`GEOMETRY` round trips, and `LOAD DATA` support.

**Compatibility boundary:**

- **Syntax:** the parser recognizes all 1,614 valid + 65 invalid Vitess MySQL corpus cases (see [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md)).
- **Fixed-width text-family types:** `TEXT`/`BLOB` families, `JSON`, `ENUM`, `SET` and geometry subtypes are supported but always occupy fixed inline slots. `TYPE(n)` sets the exact width (1..16,777,216 bytes); defaults are 255 bytes for `TINYTEXT`/`TINYBLOB` and 65,535 bytes for other text/blob families, `JSON` and geometry. `ENUM(...)` width is its longest label byte length; `SET(...)` width is its full comma-joined member list byte length. Values are zero-padded inline; oversized values are rejected with 1406 (non-strict `TEXT`/`BLOB` truncates with warning). There is **no** overflow sidecar or row-level variable-length storage. JSON is validated/canonicalized text (JSON type/structural comparison, ordering, schema validation and pretty/search/storage functions are implemented); ENUM/SET use label validation and remain label-ordered; geometry stores `SRID=<id>;<WKT>`/WKT/WKB bytes with column SRID metadata/enforcement, WGS84/3857 transforms, GeoJSON and geodesic `ST_Distance` (residual GIS edge bugs: `ST_GeomCollFromText('MULTILINESTRING(...)')`, `ST_MultiLineStringFromWKB`, and a 1416-vs-3516 error code).
- **Indexes:** all columns are fixed width, so text-family columns participate in half-open fixed hash indexes (`*.col.idx`) and persisted B+tree secondary indexes alongside numerics/strings. FULLTEXT indexes work on `TEXT` columns; SPATIAL indexes work on geometry WKT columns; functional-expression and prefix indexes execute and support online builds.
- **Execution:** the parser's 1,614 valid corpus cases now reach **1,518 executed + 27 expected parity errors / 1,614** (69 remaining synthetic-schema/fixture failures; see [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md)); the executor covers joins, subqueries, CTEs, set ops, grouping/aggregates, windows, functions, `ALTER`, views, procedural routines/functions, triggers/events, SQL `PREPARE`, partitions, tablespaces, `mysql.*`/`sys` virtual schemas, `LOAD DATA`, XA, and transactions. Still not a fully certified drop-in: custom `.fdb/.wal/.hist` files are not InnoDB-compatible; multi-node external MySQL InnoDB Cluster/MySQL Router certification and consensus-log persistence across simultaneous cluster restarts, residual SQL/edge-case parity, and external-cluster/ecosystem breadth remain (TCP network-transport Group Replication, cross-process failover tests, external MySQL 8.4 replication certification via `cmd/mysqlreplcert`, TLS/auth/RBAC and external PAM/LDAP/Kerberos plugin flows are implemented — see `MYSQL_REPL_CERT.md` and [HANDOFF.md](HANDOFF.md) §7).

### Redis-compatible key-value engine

`mkddb serve` can switch engines with `--engine`:

```bash
# MySQL wire SQL engine (default)
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306

# Redis-compatible RESP2 KV engine (in-memory + fixed-width slot snapshots)
./mkddb --db ./data/kv serve --engine redis --listen 127.0.0.1:6379 \
  --kv-key-width 128 --kv-value-width 1024 --kv-save-interval 0s [--kv-aof] [--kv-aof-sync full|everysec|no] [--kv-aof-rewrite-bytes 67108864]

# Both engines from one process/data directory
./mkddb --db ./data/demo serve --engine both --listen 127.0.0.1:3306 --redis-listen 127.0.0.1:6379

redis-cli -h 127.0.0.1 -p 6379 SET hello world
redis-cli -h 127.0.0.1 -p 6379 GET hello
redis-cli -h 127.0.0.1 -p 6379 HSET user:1 name alice age 30
```

- **Storage stays fixed-width:** every snapshot slot is `24 + kv-key-width + kv-value-width` bytes (zero-padded key/value fields, 4 KiB file header, no variable-length rows). Strings exceeding `kv-value-width` and keys exceeding `kv-key-width` are rejected; collections (hash/list/set, up to 64 MiB serialized) are split across a chain of fixed-width continuation slots. Reopening with different widths is rejected.
- **Redis-compatible commands (RESP2):** strings/keys (`GET/SET` with NX/XX/GET/EX/PX/EXAT/PXAT/KEEPTTL, `GETDEL`, `SETNX`, `SETEX`, `APPEND`, `INCR/DECR/INCRBY/DECRBY`, `MGET/MSET`, `DEL`, `EXISTS`, `TYPE`, `RENAME`, `KEYS`, `SCAN`, `EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT`, `TTL/PTTL/PERSIST`), hashes (`HSET/HGET/HGETALL/HMGET/HDEL/HINCRBY/...`), lists (`LPUSH/RPUSH/LPOP/RPOP/LLEN/LRANGE`, O(1) ring deque), sets (`SADD/SREM/SMEMBERS/SCARD/SISMEMBER/SPOP`), sorted sets (`ZADD/ZREM/ZSCORE/ZCARD/ZINCRBY/ZRANGE/ZREVRANGE/ZRANK/ZREVRANK/ZCOUNT`, skiplist-backed), plus transactions (`MULTI`/`EXEC`/`DISCARD`; `WATCH`/`UNWATCH` optimistic key-version conflict checks), pub/sub (`SUBSCRIBE`/`UNSUBSCRIBE`/`PSUBSCRIBE`/`PUNSUBSCRIBE`/`PUBLISH` with exact and glob-pattern message pushes and disconnect cleanup), and admin/connection commands (`PING`, `HELLO 2`, `CLIENT`, `INFO`, `DBSIZE`, `FLUSHDB/FLUSHALL`, `SAVE/BGSAVE`, `BGREWRITEAOF`). RESP2 and basic **RESP3** (`HELLO 3` returns a map; RESP3 null `_` and `HGETALL` map replies); fixed-width AOF durability (`--kv-aof`, `--kv-aof-sync full|everysec|no`) is implemented and replayed on open with torn-tail truncation, plus compaction via `BGREWRITEAOF` or automatic `--kv-aof-rewrite-bytes`; streams with consumer groups/blocking reads (`XADD`/`XLEN`/`XRANGE`/`XREVRANGE`/`XDEL`/`XTRIM`/`XREAD`/`XINFO`/`XGROUP`/`XREADGROUP`/`XACK`/`XCLAIM`/`XPENDING`), Lua scripting (`EVAL`/`EVALSHA`/`SCRIPT` with a Lua 5.1-feature subset), cluster helper commands, `REPLICAOF`/`SLAVEOF` full resync + live command propagation, compact listpack-style collection encodings, compact in-memory listpacks, and a 64-way key-hash sharded keyspace (per-shard maps with incremental rehashing, per-shard mutexes/command locks) are implemented.
- **Expiry/eviction:** `--kv-active-expire` (default 1s) actively sweeps expired keys in the background (in addition to lazy expiry). `--kv-max-memory BYTES` enables eviction using deterministic logical byte accounting (`64 + key + payload + fixed per-member overheads`); `--kv-max-memory-policy lru|lfu` selects exact least-recently-used or least-frequently-used victim selection (LFU ties break by least-recent access; the just-written key is protected); default `0` is unlimited.
- **Persistence:** point-in-time atomic fixed-width snapshots on clean shutdown, `SAVE`/`BGSAVE`, and optional `--kv-save-interval`; opt-in fixed-width AOF (`--kv-aof`) records slot-aligned key after-images for commands and `MULTI/EXEC` batches, replays after the snapshot, and truncates torn tails. `--kv-aof-sync` supports `full` (default), `everysec` (background group-commit fsync), and `no`; AOF rewrite/compaction runs on `BGREWRITEAOF` or automatically above `--kv-aof-rewrite-bytes` (default 64 MiB, `0` disables). Full details and the Redis-benchmark comparison are in [KV_ENGINE.md](KV_ENGINE.md); raw data in [`bench/kv_benchmark_1cpu_1gb.json`](bench/kv_benchmark_1cpu_1gb.json). Under 1 CPU / 1 GiB containers, mkddb KV reaches **87–104% of Redis 7 throughput** on SET/GET/INCR/LPUSH/RPUSH/LPOP/RPOP/SADD/HSET/SPOP/LRANGE/MSET, and ~93–96k req/s vs Redis ~93–97k with 16-command pipelining.
- **Other optimization techniques catalog:** [OPTIMIZATION_TECHNIQUES.md](OPTIMIZATION_TECHNIQUES.md) lists query/IO/concurrency/KV techniques used by other databases, what is already in mkddb, and the prioritized roadmap.

### Go API

`internal/mkddb` is an internal package of module `world.local/playground` in this repository (not a published external module). Inside the module:

```go
package main

import (
    "fmt"
    "world.local/playground/internal/mkddb"
)

func main() {
    db, err := mkddb.Open("./data/demo")
    if err != nil { panic(err) }
    defer db.Close()

    // Exec supports "?" placeholders via variadic args.
    if _, err := db.Exec(
        `INSERT INTO users (name, age) VALUES (?, ?)`, "carol", 41,
    ); err != nil {
        panic(err)
    }

    // Prepared statement caches the parsed plan.
    stmt, err := db.Prepare(`SELECT name, age FROM users WHERE id = ?`)
    if err != nil { panic(err) }
    defer stmt.Close()

    rs, err := stmt.Query(int64(1))
    if err != nil { panic(err) }
    fmt.Println(rs.Columns, rs.Rows)
}
```

## 4. How it works

### 4.1 Architecture at a glance

```text
SQL text
  │
  ├─ query.Parse (lexer + recursive-descent parser) ──► AST
  │
  ├─ planner: WHERE on integer PK/rowid == PointLookup
  │           equality on indexed unique PK/column == IndexPointLookup
  │           PK range == RangeScan
  │           otherwise == FullScan
  │
  └─ executor ──► Table (.fdb fixed-width file + read-only mmap)
                     │
                     └─ writes go through a CRC32C per-table WAL first
```

### 4.2 Database directory layout

```text
data/demo/
  catalog.json          # table schemas, schema hashes, format version (atomic rename)
  users.fdb             # 4096-byte fixed header + packed fixed-width rows
  users.wal             # write-ahead log (empty after clean close/checkpoint)
  users.lock            # cross-process single-writer flock file
  users.<column>.idx    # fixed-width hash index (only for non-rowid PK / UNIQUE)
```

### 4.3 Fixed-width row format (the core trick)

Every table schema is validated at `CREATE TABLE` time and frozen:

```text
row_width = 1 status byte
          + ceil(number_of_columns / 8) bytes of NULL bitmap
          + sum(width of each column)
```

- `status byte` at row offset 0: `0` empty slot, `1` live row, `2` deleted/tombstoned row.
- NULL bitmap at bytes `1 .. 1+ceil(ncols/8)`: one bit per column.
- Each column starts at a precomputed `Offset` inside the row; offsets are stored in `catalog.json` and verified against the 4 KiB `.fdb` header.
- Encodings are little-endian, packed, no alignment padding.

For a slot number `slot` (0-based):

```text
row_byte_offset = 4096 + slot * row_width
```

For an integer primary key `id` the physical slot is `id - 1`, so:

```text
row_byte_offset = 4096 + (id - 1) * row_width
```

That is the entire lookup: one multiply, one add, one read from the memory-mapped file. No B-tree page walk, no page directory, no slotted page headers. The `.fdb` file size must be exactly `4096 + slot_count * row_width`; `slot_count` is derived from the file length `(size - 4096) / row_width`.

The 4 KiB `.fdb` header keeps `magic/version/row_width/null_bitmap_bytes/col_count/schema_hash` in its first 88 bytes; bytes `88..95` persist the `freeCursor` hint (little-endian `uint64`) used by `backfill_row` (written at checkpoint/clean close, loaded and clamped to `slot_count` on open; older files read as 0). Header size and the row-width formula are unchanged.

**Slot reclamation (`backfill_row` and `TRUNCATEROW`):**

- `DELETE` marks a slot with status byte `2` (`StatusDeleted`); sparse explicit rowid IDs leave `StatusEmpty` (0) holes. Neither is reclaimed automatically by `DELETE` or a plain checkpoint; `.fdb` stays `4096 + slot_count * row_width`.
- **`backfill_row`** (global boolean server variable; engine/Go API default `OFF`, **`mkddb serve` CLI default `OFF`**; explicit `--backfill-row on` opts in, and a persisted `SET PERSIST backfill_row=0|1` in `mysqld-auto.json` takes precedence over the serve default; live `SET GLOBAL backfill_row = 1` / admin Settings page) makes INSERT/REPLACE/LOAD DATA/CSV import reuse the lowest deleted/empty slot from the cursor before appending. Rowid auto-increment IDs become `slot + 1`, so **IDs can be reused** (e.g. delete id 2 then insert → new row gets id 2); explicit integer PK inserts are unchanged (`slot = id - 1`). Per-table override: `CREATE TABLE ... BACKFILL_ROW=1|0`, `ALTER TABLE ... BACKFILL_ROW=1|0|DEFAULT` (`SHOW CREATE TABLE` emits it when set; nil inherits global). Deletes and rollbacks reset the in-memory cursor to the freed slot; the cursor is persisted in the `.fdb` header at checkpoint. Declared foreign keys remain consistent because `DELETE` rules (`RESTRICT`/`CASCADE`/`SET NULL`/etc.) run before a slot is freed; references not declared as FKs are not tracked or rewritten. Measured delete/reinsert churn (`row_width=74`: insert 1,000 rows, delete 500, reinsert 500): serve default ON keeps `.fdb` at 78,096 bytes (1,000 slots) versus 115,096 bytes (1,500 slots) with OFF (37,000 bytes saved, exact `4096 + slots × row_width` preserved).
- **`VACUUM TOMBSTONES [TABLE t]` / `mkddb --db DIR vacuum [--table TABLE] [--json]`** rewrites `StatusDeleted` (status byte 2) slots to `StatusEmpty` (0) in place without renumbering rowid primary keys and **without changing `.fdb` size** (`4096 + slot_count × row_width` stays byte-identical), rebuilds the `.used` sidecar and affected index caches, and reports reclaimed slots plus `.fdb` bytes before/after/unchanged. Slots whose pre-image is still needed by an active snapshot view are skipped (and reclaimed after the snapshot is released). With `--table` omitted the CLI vacuums all tables; `--json` emits a machine-readable report. SQL dispatch `VACUUM TOMBSTONES [TABLE t]` is available in the CLI SQL runner; the MySQL wire parser has no `VACUUM` statement.
- **`TRUNCATEROW TABLE t`** (also `TRUNCATEROW t`, `TRUNCATEROW(t)`, `TRUNCATEROW('t')`; CLI `mkddb --db DIR truncaterow [--table TABLE] [--json]`; admin Structure → `TRUNCATEROW` button / `POST /api/v1/tables/{name}/truncaterow`) compacts live rows in slot order into slots `0..N-1`, rewrites rowid primary keys to `1..N` (remapping inbound FK columns and self-referencing FKs), rebuilds hash/secondary indexes, clears stale `.btree`/fulltext/spatial sidecars, invalidates caches, and truncates `.fdb` to exactly `4096 + N * row_width`. It is implicit-commit DDL-like (same DROP privilege as `TRUNCATE`) and rejects temp tables, active transactions and read-only handles. An already-dense table is a no-op; an empty table becomes a 4096-byte `.fdb`. **ID remapping scope:** the compacted table's rowid PK values and every declared `FOREIGN KEY` column referencing them — direct, transitive, self-referencing, and child primary keys used as FKs — are rewritten, and affected child tables' indexes/secondary sidecars are rebuilt; non-rowid PK values stay unchanged, while literal IDs in views/routines/triggers/application code or references without a declared `FOREIGN KEY` cannot be inferred and are not rewritten.
- **`truncaterow_on_compact`** (global boolean server variable, default `OFF`; CLI `--truncaterow-on-compact [on|off]` or `mkddb compact --truncaterow`) makes `COMPACT` / `DB.Compact` run `TRUNCATEROW` on every non-temp table before checkpointing.
- Related: `mkddb optimize --table T --apply` shrinks row width (rebuilds the table, which also removes gaps); see [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md).

### 4.4 Supported fixed-width types

| SQL type | Bytes | Notes |
|---|---:|---|
| `BOOL` / `TINYINT` | 1 | |
| `SMALLINT` | 2 | |
| `MEDIUMINT` | 4 | stored in 4 bytes (24-bit range enforced) |
| `INT` / `INTEGER` | 4 | display-width args accepted/ignored |
| `BIGINT` | 8 | |
| `FLOAT` / `FLOAT4` | 4 | IEEE-754 float32 |
| `DOUBLE` / `DOUBLE PRECISION` / `REAL` / `FLOAT8` | 8 | IEEE-754 float64 |
| `DECIMAL(p,s)` / `NUMERIC` / `FIXED` | 8 | scaled int64; `p <= 18` |
| `DATE` | 4 | int32 days since Unix epoch |
| `DATETIME` / `TIMESTAMP` | 8 | int64 microseconds since Unix epoch UTC (fractional precision arg accepted/ignored) |
| `YEAR` | 2 | int16 year (0 or 1901..2155) |
| `TIME` | 8 | int64 microseconds since midnight |
| `CHAR(n)` / `VARCHAR(n)` / `NCHAR` / `NVARCHAR` | n | strict inline UTF-8/byte slot, zero-padded, trailing NUL trimmed; oversized rejected |
| `BINARY(n)` / `VARBINARY(n)` | n | strict raw inline slot, zero-padded; oversized rejected |
| `TINYTEXT` / `TEXT` / `MEDIUMTEXT` / `LONGTEXT` | fixed (default 255 / 65,535; `(n)` optional) | fixed inline UTF-8/byte slot, zero-padded, trailing NUL trimmed; max length enforced (1406 strict, truncate+warning non-strict) |
| `TINYBLOB` / `BLOB` / `MEDIUMBLOB` / `LONGBLOB` | fixed (default 255 / 65,535; `(n)` optional) | fixed inline raw byte slot, zero-padded, trailing NUL trimmed; oversized rejected 1406 / truncated non-strict |
| `JSON` | fixed (default 65,535; `(n)` optional) | validates and canonicalizes JSON text inline (`{"a": 1, "b": 2}` spacing/key order); oversized rejected 1406 |
| `ENUM(...)` / `SET(...)` | fixed (derived: longest label / comma-joined member bytes, min 1) | label validation (case-insensitive), 1-based ENUM index, SET bitmask/comma labels with definition-order output |
| `GEOMETRY` / `POINT` / `LINESTRING` / `POLYGON` / `MULTI*` / `GEOMETRYCOLLECTION` | fixed (default 65,535; `(n)` optional) | validates WKT subtype (accepts raw WKB bytes), inline zero-padded, integrates with WKT scalar functions and SPATIAL indexes |

`TEXT(n)`/`BLOB(n)`/`JSON(n)`/geometry `(n)` specify the exact fixed slot width in bytes (1..16,777,216); the default widths apply when `n` is omitted. `ENUM`/`SET` widths are derived from their definitions and recorded in `Column.Width`. Every value is copied inline and zero-padded; there are no overflow pages or sidecar files, and row width/file size always obey `4096 + rows × row_width`. `LONG VARCHAR`/`VARCHAR(MAX)` map to fixed-width `MEDIUMTEXT`/`LONGTEXT` defaults (and binary counterparts to blob defaults). MySQL type aliases are mapped (e.g. `INT(11)`, `FLOAT4`/`FLOAT8`, `SERIAL` -> auto-increment `BIGINT`).

### 4.5 SQL surface

Implemented in the fixed-width engine (all `Go` stdlib only):

- **DDL:** `CREATE TABLE [IF NOT EXISTS]`, `CREATE OR REPLACE TABLE`, `CREATE TABLE ... LIKE`, `CREATE TABLE ... AS SELECT`, `DROP TABLE [IF EXISTS]` (multi-name), fixed-width MySQL type mappings with display widths, `DEFAULT` expressions, generated columns (`GENERATED ALWAYS AS ... STORED/VIRTUAL` stored in the fixed row), `ON UPDATE`, `CHECK` constraints, single and composite `PRIMARY KEY`, single/composite `UNIQUE`, secondary/fulltext/spatial index metadata, `FOREIGN KEY` declarations with insert/update/delete enforcement, table options (incl. `BACKFILL_ROW=1|0`)/partition/visibility metadata, `ALTER TABLE` common operations (`ADD/DROP/MODIFY/CHANGE/RENAME COLUMN`, `ADD PRIMARY/UNIQUE/INDEX/FOREIGN KEY/CHECK`, `DROP PRIMARY KEY/FOREIGN KEY/INDEX`, `ALTER COLUMN SET/DROP DEFAULT/NOT NULL`, `BACKFILL_ROW=1|0|DEFAULT`, table rename, plus metadata/partition no-ops), `CREATE [UNIQUE|FULLTEXT|SPATIAL] INDEX`, `DROP INDEX`, `TRUNCATE`, `TRUNCATEROW`, `RENAME TABLE` (including multi/swap chains), persistent `CREATE/ALTER/DROP VIEW`, `CREATE/DROP PROCEDURE|FUNCTION` metadata.
- **DML:** `INSERT`/`REPLACE` with `VALUES`/`SET`/`SELECT`, positional or explicit column lists, empty row/defaults, `ON DUPLICATE KEY UPDATE` (`VALUES(col)`, `DEFAULT(col)`), `INSERT IGNORE` (skips duplicate-key rows, including composite and same-batch conflicts), generated/default/checks/FK/unique checks; `UPDATE` with expressions, subqueries, aliases, joins, multi-table targets, `ORDER BY`/`LIMIT`; `DELETE` single/multi-table, `USING`, joins, `ORDER BY`/`LIMIT`.
- **Query:** `SELECT`/`WITH`/`VALUES`/`TABLE`, joins (`INNER`/`LEFT`/`RIGHT`/`CROSS`/`NATURAL`/comma/`STRAIGHT_JOIN`, `ON`/`USING`), derived/lateral tables, CTEs (including recursive working-table iteration), scalar/`IN`/`EXISTS`/`ANY`/`ALL` subqueries and correlated subqueries, `UNION`/`INTERSECT`/`EXCEPT` (`ALL`/distinct), `GROUP BY`/`HAVING`/aggregates (`COUNT(*)`/`COUNT(DISTINCT ...)`, `SUM`/`AVG`/`MIN`/`MAX`, `GROUP_CONCAT`, statistical/bit aggregates, `JSON_ARRAYAGG`/`JSON_OBJECTAGG`), `DISTINCT`/`DISTINCTROW`, window functions (`ROW_NUMBER`/`RANK`/`DENSE_RANK`/`PERCENT_RANK`/`CUME_DIST`/`NTILE`, `LAG`/`LEAD`, `FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE`, aggregate-over-frame with `ROWS`/`RANGE` frames and named `WINDOW`/`OVER`), `ORDER BY` expressions/aliases, `LIMIT`/`OFFSET` expressions, `EXPLAIN`, and `SELECT` without `FROM`/`FROM DUAL`. Unqualified SELECT aliases resolve in `GROUP BY` as well as `HAVING`/`ORDER BY`.
- **Expressions/functions:** three-valued logic, arithmetic/bitwise/comparison/`<=>`/`BETWEEN`/`IN`/`LIKE`/`REGEXP`/`IS [NOT] NULL/TRUE/FALSE`/`CASE`/`CAST`/`CONVERT`/`INTERVAL`/`MEMBER OF`/row tuples, user/system variables, subqueries, `DEFAULT(col)`; string date/time literals compared with `DATE`/`DATETIME` columns are coerced on the full-scan fast predicate, expression-VM, and relational paths (including `BETWEEN`/`IN`); broad string/numeric/date-time/control/JSON/crypto/info/geometry-WKT scalar library (`CONCAT`, `SUBSTRING`, `DATE_FORMAT`, `JSON_VALUE`, `JSON_TABLE`, JSON mutation/query functions, `ST_AsText`/`ST_GeomFromText` etc. on WKT strings, `IF`/`IFNULL`/`COALESCE`, `CAST`, etc.).
- **Transactions:** DB-level `START TRANSACTION`/`BEGIN`/`COMMIT`/`ROLLBACK`, `SAVEPOINT`/`RELEASE SAVEPOINT`/`ROLLBACK TO SAVEPOINT` with per-row undo images; DDL implicitly commits the active transaction (MySQL-like). Writes remain durable through per-table WALs; the undo log restores row images and rebuilds indexes on rollback. Transactions are multi-writer across per-session DB views with row locks/deadlock detection, persisted MVCC pre-image history backing committed snapshot reads, and crash-atomic multi-statement recovery (`txcommit.log`).
- **Routines/admin:** `CREATE/ALTER/DROP PROCEDURE|FUNCTION` stored in the catalog with definer/SQL SECURITY/DETERMINISTIC metadata; `CALL` executes the procedural interpreter (declarations, `SET`, `IF`/`WHILE`/`REPEAT`/`LOOP`/`CASE`, cursors, handlers, dynamic SQL `PREPARE`/`EXECUTE`, OUT/INOUT); BEFORE/AFTER triggers (NEW mutation), views incl. CHECK OPTION, events, SQL-level prepared statements, `SET @var`, `DO`, `USE`, expanded `SHOW`/`DESCRIBE`/`VEXPLAIN`/`INFORMATION_SCHEMA` plus `mysql.*`/`sys` virtual schemas, tablespace/engine DDL, `LOAD DATA`, XA. **MySQL wire server (`mkddb serve`)** speaks handshake/text/prepared binary protocol for the same SQL surface plus binlog dump/replication and Group Replication/InnoDB Cluster surfaces.
- **Identifiers:** MySQL-style case-insensitive names; backtick-quoted identifiers may contain spaces, dots, or other characters (storage uses safe encoded filenames). Unquoted names remain ASCII identifiers.
- **Prepared `?` placeholders:** via Go `Prepare`/`Query`/`Exec` and the wire binary protocol.

**Still outside the executor (honest boundary):** InnoDB-compatible data-directory storage (the engine uses custom `.fdb/.wal/.hist` files); residual SQL edge parity for every collation/date/JSON/decimal corner, ENUM/SET label-vs-index ordering, residual GIS validation/error-code cases, some SQL mode/strict-warning nuances, logical-only partition/tablespace storage edge cases, and uncommon `SHOW`/`ALTER` variants; multi-node external MySQL InnoDB Cluster/MySQL Router fencing certification and consensus-log persistence across simultaneous cluster restarts (TCP network-transport Group Replication, 3-process failover tests, and external MySQL 8.4 replication certification via `cmd/mysqlreplcert` are implemented — see `MYSQL_REPL_CERT.md`); optimizer hints/resource groups/semi-anti join transforms and bloom/bitmap/zone-map indexes; partial protocol edges (LDAP SASL is PLAIN-only, Kerberos crypto is delegated to a verifier command, `COM_CHANGE_USER` renegotiation details, compression+TLS combination coverage); full byte-for-byte error-message/warning parity outside the mapped catalog (syntax errors use MySQL's canonical near/line format). The Vitess parser corpus gives 1,614/1,614 syntax acceptance and 1,518 executed + 27 expected parity errors / 1,614 synthetic execution-smoke cases; see [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) and [HANDOFF.md](HANDOFF.md) §7.

### 4.6 Read path and query planning

- **Point lookup:** an equality predicate on the integer primary key (or `id` literal / `?`) yields `PointLookup(slot)`. The executor reads one fixed row at the computed offset; a prepared statement caches the parsed plan. The unit test `TestDirectJumpSingleRead` instruments the reader and asserts exactly one read at `4096 + 41 * row_width` for `id = 42`.
- **`EXPLAIN`:** prints the chosen plan and offset formula, e.g. `PointLookup(..., slot=41, offset = 4096 + 41 * 126 = 9262, row_width=126, reads=1 direct row read no scan)`.
- **Hash index lookup:** a non-integer single-column `PRIMARY KEY` or `UNIQUE` column gets a persistent fixed-width open-addressing hash index (`key bytes + rowid`, load factor ≤ 0.7, tombstones). Equality predicates use `IndexPointLookup` → rowid → direct offset math. Indexes are rebuilt from live table rows on open for crash correctness and saved on close.
- **Range scan:** `BETWEEN`/comparisons on the integer PK yields `RangeScan`, iterating contiguous slots.
- **Full scan:** `Table.Scan` walks live slots under a read lock; raw rows are decoded lazily. WHERE predicates are compiled into a fast three-valued evaluator (direct little-endian reads of numeric fields, null-bit checks, zero-allocation numeric comparisons) for common comparisons/AND/OR/NOT/IS NULL; other expressions fall back to the general evaluator.
- **Projection:** only requested columns are decoded. `ORDER BY` sorts in memory; `LIMIT/OFFSET` applies after ordering (early cutoff when there is no ORDER BY).
- **Read acceleration:** the data file is memory-mapped read-only (`syscall.Mmap`), with `ReadAt` fallback if mmap is unavailable. Rows are returned as copies out of the mapped slice.
- **Relational engine:** queries outside the single-table fast path run through an in-memory rowset engine (`relational.go`, `funceval.go`, `scalarfuncs.go`, `window.go`, `json_table.go`) that preserves fixed-width slot origins so joined `UPDATE`/`DELETE` can still target exact slots. The fast point/range/scan/count path remains for simple queries and the benchmark workload.

### 4.7 Write path, durability, concurrency

Writes never mutate `.fdb` before the WAL commits:

1. A write statement begins a **single-writer transaction** (`Table.Begin`, in-process mutex + `flock` on `users.lock`).
2. Each modified row becomes a full-row after-image record: `BEGIN`, one `ROW(slot, fixed_row_bytes)` frame per row, then `COMMIT`. Frames have magic/version/LSN/slot/length and CRC32C; frame encoding reuses a buffer in bulk loads.
3. On `COMMIT`, the WAL is flushed and `fsync`ed. This is the durability point.
4. The committed WAL region is read back and applied to `.fdb` in contiguous chunks (up to 4 MiB per `WriteAt`) and the mmap is remapped if the file grew.
5. On clean `Close`/`Checkpoint`, `.fdb` is fsynced and the WAL is truncated to zero.

**Recovery on open:** scan the WAL; ignore any transaction without `COMMIT`; stop at the first corrupt/incomplete frame; replay committed full-row after-images into `.fdb`; fsync data; truncate WAL. The row format is self-healing for committed writes because after-images are full fixed rows. Tests cover truncated tails, corrupt CRCs, uncommitted transactions, header corruption, and non-multiple file sizes.

`INSERT` appends at dense `slot_count` for auto-increment IDs by default (or an explicit positive integer id mapped to `slot = id - 1`; gaps are allowed empty slots). With `backfill_row` enabled (globally or per-table `BACKFILL_ROW=1`), new rows reuse the lowest deleted/empty slot first, so rowid auto-increment IDs may reuse freed IDs and the file does not grow while holes exist. `DELETE` writes a copy of the row with status byte 2 and resets the backfill cursor to the freed slot. `UPDATE` rewrites the fixed slot via the same WAL. Updating an integer direct-rowid primary key is rejected (it would change the physical slot); updating a non-rowid indexed PK is supported via index maintenance. SQL `DELETE`/`UPDATE` scan empty tables without error. `TRUNCATEROW` compacts slots/IDs and shrinks `.fdb` (see §4.3).

**Explicit transactions:** `BEGIN`/`START TRANSACTION` begins an undo-log transaction. Each DML write records the prior fixed row (or absence of a row) before its per-table WAL commit; `ROLLBACK` replays undo images in reverse order through the WALs and rebuilds hash indexes, `SAVEPOINT`/`ROLLBACK TO SAVEPOINT` truncates/replays the undo log from the savepoint, and `COMMIT` discards undo state. DDL implicitly commits an active transaction. Statements inside a transaction are visible immediately to the transaction owner and durably written statement-by-statement; other wire connections run read-only queries against a committed snapshot version and therefore do not see uncommitted transaction writes (tested with `TestWireSnapshotReadsDuringExplicitTransaction`). Snapshot versions are reconstructed from in-memory row-version history (`DB.SnapshotView`/`QuerySnapshot`); `ReleaseSnapshot()` unregisters snapshots and prunes history not needed by remaining active snapshots. Per-session DB views support concurrent multi-writer transactions with row locks and wait-for-graph deadlock detection (ERR 1213/1205), persisted MVCC pre-image history (`.hist` + `version`), crash-atomic multi-statement undo frames + `txcommit.log`, and a group-commit WAL fsync barrier outside `DB.mu`; autocommit single-table DML uses per-table statement locks so independent tables overlap (explicit-transaction statements still take the global `DB.mu` apply critical section).

Single process writer, in-process readers concurrent via `RWMutex`-protected mmap reads. Cross-process concurrency is limited to the writer flock; simultaneous cross-process read/write consistency is not guaranteed in v0.

### 4.8 CSV import path

`mkddb --db DIR import --table T --file CSV` / `DB.ImportCSV`:
- Reads a header line of column names; validates required non-null columns are present.
- Parses simple comma-separated lines without `encoding/csv` allocations, falling back to `encoding/csv` for quoted lines.
- Encodes directly into a reused fixed-width row buffer with custom byte parsers for integers; overflow/oversize values fail and roll back the whole transaction.
- Streams frames into **one WAL transaction**, commits/fsyncs once, then applies the region in 4 MiB chunks. This is what makes bulk loading 1M rows ~0.67 s in the benchmark.

### 4.9 CLI reference

```text
mkddb --db DIR --exec "SQL"             execute one statement
mkddb --db DIR                          interactive REPL (mkddb> prompt, quit/exit)
mkddb --db DIR serve [--listen HOST:PORT] [--pool-size N] [--max-clients N] [--pool-timeout 30s]
                                        optional MySQL wire-protocol server with connection bouncer
mkddb --db DIR import --table T --file F [--format csv|sql] [--auto-optimize]   bulk import (CSV needs table + header; SQL runs a dump script)
mkddb --db DIR export --table T --file OUT [--format csv|tsv|json|sql]
                                        export one table (csv/tsv/json/sql) or the whole DB (sql, no --table)
mkddb --db DIR export --query "SQL" --file OUT [--format csv|tsv|json]
                                        export arbitrary read-only query result
mkddb --db DIR status [--json]          table/file sizes, row width, history state, WAL/binlog files
mkddb --db DIR doctor [--json]          integrity checks (.fdb size math/header, .hist alignment, WAL state)
mkddb --db DIR compact [--reset-binlog] [--truncaterow] checkpoint WALs, clear persisted MVCC history (.hist), optional binlog reset / row compaction
mkddb --db DIR optimize [--table TABLE] [--apply] [--slack N] [--json]
                                        dry-run shrink plan for one table; --apply rebuilds with minimal fixed widths
mkddb --db DIR truncaterow [--table TABLE] [--json]
                                        compact rows into contiguous slots, renumber rowid IDs 1..N (FK remap), truncate .fdb
mkddb --db DIR vacuum [--table TABLE] [--json]
                                        rewrite deleted tombstones to empty slots without renumbering rowid PKs or changing .fdb size
mkddb --db DIR backup --out BACKUP_DIR [--verify] [--archive FILE.tar.gz] [--keep N]
                                        checkpointed consistent backup (+SHA256 manifest), optional archive/retention
mkddb --db DIR restore --from BACKUP_DIR|BACKUP.tar.gz restore into a fresh directory
mkddb verify-backup --from BACKUP_DIR   verify manifest files and SHA256 checksums
mkddb completion bash|zsh|fish          print shell completion script
mkddb version                           print version
mkddb help                              usage
```

Global runtime flags also include `--history on|auto|off` (or `--no-history`) to control loading/recording persisted MVCC pre-image history (`.hist`), `--history-max-bytes N` to auto-prune history beyond a byte cap (snapshot-safe), `--backfill-row [on|off]` (reuse deleted/empty row slots on INSERT; sets global `backfill_row`), `--truncaterow-on-compact [on|off]` (run TRUNCATEROW on every table during compact), `--auth-password-file FILE` / `MKDDB_AUTH_PASSWORD` (avoid passing the wire auth password on argv), `--metrics-token-file FILE` / `MKDDB_METRICS_TOKEN` (Bearer auth for `/metrics` and pprof), and `--pprof` (expose `/debug/pprof/` on the metrics address, off by default). Server variables `backfill_row` and `truncaterow_on_compact` are global-only booleans (engine default OFF; `mkddb serve` defaults `backfill_row=OFF`, overridden by explicit `--backfill-row on` or a persisted `SET PERSIST` value; `SHOW VARIABLES`, `SET GLOBAL`, `SET PERSIST` in `mysqld-auto.json`).

**MVCC history modes:** `--history on` records every committed pre-image; `--history auto` records pre-images only while a `SnapshotView` is active or an explicit transaction is open (no-snapshot DML churn leaves `.hist` empty, while `.hist` v2 delta records reconstruct exact `SnapshotView`/`SnapshotAtVersion` reads across restarts); `--history off` disables history load/record. **`mkddb serve` defaults to `auto`**; one-shot CLI modes (`--exec`/import/etc.) and the Go API `Open()` keep the `on` default. `--gc-percent N` and `--mem-limit N` remain opt-in serve knobs: for 1 CPU / 1 GiB hosts the recommended baselines are `--gc-percent 100` (Go default) and `--mem-limit 805306368` (768 MiB), tuned only if GC/RSS pressure appears. A 1-CPU 200k-row / 124 MB `.fdb` import measured 3.33 s / 596 MB max RSS / 466 MB peak footprint with defaults versus 3.00 s / 598 MB max RSS with `GOMEMLIMIT=768MiB` (within noise), so no harder GC default is forced.

**Write-path counters:** `SHOW STATUS LIKE 'mkddb_write_%'` and `DB.WritePathCounters()` expose cumulative counters: `mkddb_write_wal_append_ns` / `_bytes`, `mkddb_write_wal_apply_ns`, `mkddb_write_wal_readback_bytes`, `mkddb_write_wal_sync_ns` / `_calls` / `_max_ns` / `_bytes`, `mkddb_write_wal_write_calls`, `mkddb_write_fdb_write_calls`, `mkddb_write_hist_write_calls`, `mkddb_write_db_mu_hold_ns`, `mkddb_write_gtid_append_ns` / `_bytes`, `mkddb_write_gtid_sync_ns` / `_calls`, `mkddb_write_commit_ns` / `_count` / `_tables`, `mkddb_write_lock_wait_ns`, `mkddb_write_index_ns`, `mkddb_write_fk_ns`, `mkddb_write_alloc_bytes_total`, and `mkddb_write_gc_pause_ns`. `mkddb_write_wal_write_calls` counts WAL `WriteAt` syscalls after statement frame staging (one per committed statement, plus per-table `walTxCommit` frames at explicit COMMIT). Simple single-row autocommit statements collapse to one `walSingleRow` frame, fresh inserts use a compact `walUndoEmpty` marker, pre-images are captured once and reused for WAL/history, `.fdb` growth reuses a power-of-two virtual mmap capacity without `munmap`/`mmap`, multi-row statements batch secondary-index delta maintenance per statement, and auto-analyze skips tables whose statistics are already present.

**Row backfill and compaction:** `backfill_row=1` (global; engine default OFF, `mkddb serve` default OFF) or table option `BACKFILL_ROW=1|0` makes inserts reuse deleted/empty slots (lowest free slot; rowid auto-increment IDs may be reused; cursor persisted in `.fdb` header bytes 88..95 at checkpoint). `VACUUM TOMBSTONES [TABLE] t` / `mkddb --db DIR vacuum [--table T] [--json]` rewrites deleted tombstones to empty slots in place without renumbering rowid PKs or changing `.fdb` size. `TRUNCATEROW [TABLE] t` / `TRUNCATEROW(t)` (and CLI `truncaterow`, admin Structure action) compacts live rows into `0..N-1`, renumbers rowid primary keys `1..N` while remapping referencing FK columns, rebuilds indexes/caches, and truncates `.fdb` to `4096 + N * row_width`; `truncaterow_on_compact=1` makes `COMPACT` run it on every table. See §4.3.

**Table width optimization:** `mkddb --db DIR optimize [--table TABLE] [--apply] [--slack N] [--json]` scans the live rows of one table and prints a dry-run plan shrinking `CHAR`/`VARCHAR`/`BINARY`/`VARBINARY`/`TEXT`/`BLOB`/`JSON`/`GEOMETRY` widths to the largest observed/default byte length (+ optional `--slack` headroom) and downcasting integer columns to the smallest fitting `TINYINT`/`SMALLINT`/`INT`/`BIGINT` (preserving `UNSIGNED`). `ENUM`/`SET`, `AUTO_INCREMENT`, generated/on-update columns, fixed-width numerics/temporals, and empty tables are skipped with reasons. `--apply` rebuilds the table in place through the normal fixed-width rebuild path (preserving rows and schema metadata); `--table` can be omitted to list/prompt on a terminal or passed positionally (`optimize users`). Exact-fit widths can reject later larger values in strict mode; use `--slack N` to reserve headroom. See [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md).

Default `--db` is `./mkddb.db`; `serve` defaults to `--engine mysql` and `127.0.0.1:3306`; `--pool-size` defaults to `0` (auto `4 × GOMAXPROCS`, minimum 4), `--max-clients` defaults to 1024, `--pool-timeout` defaults to 30s, `--query-cache` defaults to 256 entries, `--query-timeout` defaults to 30s, and `--wal-sync` defaults to `full` (ordered WAL barrier + periodic full flush on macOS; full fsync on Linux), `strict` forces `F_FULLFSYNC` per commit on macOS. Use `--pool-size -1` for no active-command limit. With `--engine redis`, `--listen` is the Redis port (use `127.0.0.1:6379` or set `--redis-listen`); `both` runs MySQL on `--listen` and Redis on `--redis-listen`. KV widths default to key 128 bytes/value 1024 bytes; collections spill across chained fixed-width slots; `--kv-save-interval 0s` means snapshot on clean shutdown/`SAVE` only; `--kv-aof` enables the fixed-width AOF, `--kv-aof-sync` defaults to `full` when enabled, and `--kv-aof-rewrite-bytes` defaults to 64 MiB. All statements are single-statement per `--exec`/REPL line; multiple statements separated by `;` in one CLI string are rejected to keep local statement semantics unambiguous. The MySQL wire server supports semicolon-separated multi-statements when the client negotiates `CLIENT_MULTI_STATEMENTS`, returning each result with `SERVER_MORE_RESULTS_EXISTS` except the last. SQL errors return a non-zero exit status in `--exec`/import mode and print to stderr; REPL prints errors and continues. The wire server runs in the foreground and exits cleanly on Ctrl-C/SIGTERM.

### 4.10 Management UI (`mkadmin`)

`mkadmin` is a phpMyAdmin-style desktop & web app for mkddb (and MySQL-protocol servers), built in Go with an embedded UI. See [ADMIN.md](ADMIN.md) for full details.

```bash
# Desktop: open a local data directory in the browser (loopback token auth)
./mkadmin desktop --db ./data/demo

# Web: manage a running mkddb serve over the wire protocol, with login
./mkadmin hash-password > /etc/mkadmin.passhash
./mkadmin serve --dsn 'root@tcp(127.0.0.1:3306)/' --listen 127.0.0.1:8080 \
  --admin-password-hash "$(cat /etc/mkadmin.passhash)"
```

Features: overview/metrics, table browser with create-table builder, row CRUD by PK, ALTER TABLE structure editor (fixed-width inline types including `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/geometry with optional fixed widths and ENUM/SET member values), per-table **Table settings** card (`BACKFILL_ROW` override + slot/live/deleted/empty/free stats + **TRUNCATEROW** button), global **Settings** page (`backfill_row`, `truncaterow_on_compact`, optional persist), multi-statement SQL console, CSV import with preview, CSV/TSV/JSON/SQL export, native backup/restore/compact in local mode, live SSE status dashboard + slow-query-log and replication/binlog panels, multi-user admin accounts/roles with login lockout, audit log viewer/rotation, admin account CLI (`mkadmin account`), JSON config file (`--config`), process list, database users/grants, status. `cmd/mkadmin` uses only stdlib + the already-allowlisted MySQL driver; `cmd/mkddb` remains stdlib-only. See [ADMIN.md](ADMIN.md) for flags, API, security and desktop packaging (`scripts/package-mkadmin.sh`).

## 5. Tests and validation

```bash
gofmt -l .
go vet ./...
go test ./... -count=1

# Re-extract and run the external MySQL syntax corpus
go run ./cmd/mysqlsyntax --extract --run

# Wire server manual smoke (requires a mysql client)
go build -o mkddb ./cmd/mkddb
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306
mysql --protocol=tcp -h 127.0.0.1 -P 3306 -u root --skip-ssl -e "SELECT VERSION(); SHOW TABLES"

# Full benchmark vs Docker MySQL 8.4 (falls back to local MariaDB 11.7.2 if Docker is unavailable)
bench/run.sh --root . --out .world/bench/results.json   # .world/ is local/gitignored output
```

- Load testing: `cmd/mkload` drives concurrent MySQL wire-protocol query/write workloads and records QPS, latency percentiles, errors, and server RSS/CPU. Results and capacity analysis are in [LOADTEST.md](LOADTEST.md), [LOADTEST_1CPU_1GB.md](LOADTEST_1CPU_1GB.md), `bench/load_results.json`, and `bench/load_results_1cpu_1gb_v2.json`.
- **1,000-statement MySQL differential corpus:** `go build -o /tmp/mysqlcompat ./cmd/mysqlcompat`; seed data in `testdata/mysql_compat/seed.sql`, statements in `testdata/mysql_compat/queries.sql`, latest report in `testdata/mysql_compat/results.json` (1,000/1,000 match against MySQL 8.4.13 on the tested read-query surface). See [MYSQL_COMPAT_1000.md](MYSQL_COMPAT_1000.md); `go test ./cmd/mysqlcompat` checks count/uniqueness/parsing.
- **Error-code compatibility:** common MySQL codes/SQLSTATE are mapped (see [HOW_IT_WORKS.md §5](HOW_IT_WORKS.md#5-mysql-error-code-compatibility)); `TestWireMySQLErrorCodes` verifies 15 cases.
- **Default memory/disk:** measured binary 7.63 MB, idle SQL/KV RSS ~4.3 MiB, empty SQL dir 0 files, `.fdb` 4 KiB header + rows, KV snapshot 4 KiB header + 1,176 B per default string slot — full table in [HOW_IT_WORKS.md §8](HOW_IT_WORKS.md#8-default-memory-and-disk-usage-measured-in-1-cpu1-gib-alpine-container). Note: persisted MVCC history (`.hist`) is sizeable for bulk-loaded tables (e.g. ~142 MB for 1M rows) and is loaded into memory on open; `mkddb serve` now defaults to `--history auto` (only records while snapshots/transactions are active), while one-shot CLI/API usage still defaults `on`, so pass `--history off`/`--no-history` for bulk loads or run `mkddb compact` (and the `mkadmin` compact button) to checkpoint WALs and clear history.
- **Admin app tests:** `go test ./internal/mkadmin/... ./cmd/mkddb` covers password hashing, SQL splitting/classification, local & wire engine workflows, HTTP auth/CSRF/logout, table/row/query/import/export/backup/restore/compact endpoints, read-only enforcement, path-safety checks, multi-user roles/admin accounts, login lockout, ALTER TABLE (including fixed-width TEXT/BLOB/JSON/ENUM/SET/geometry columns and invalid-width rejection), SSE status streaming, slow-log parsing, replication endpoint, audit rotation/viewing, backup checksums/archives, history auto-prune, and config loading.
- `go test ./...` covers fixed row width/offset/file-size formulas, type round-trips, oversize rejection, NULLs, status transitions, direct single-read point lookup, WAL recovery/corruption, CSV import atomicity, row backfill/TRUNCATEROW slot reuse and fixed-width proofs (`backfill_truncaterow_test.go`), evidence store tampering, world kernel guards/FSM/ledger/concurrency, expanded relational/DDL/DML/transaction/routine/PREPARE/admin SQL tests (`relational_test.go`, `ddl_dml_test.go`), and the MySQL wire-protocol integration tests (`internal/mkddb/mysqlwire`, using `go-sql-driver/mysql` plus raw protocol tests). Focused `-race` runs for the row-reclamation and admin settings/TRUNCATEROW tests pass; the full four-package core `-race` suite currently has known event-scheduler/KV/rediswire races and a mysqlwire timeout documented in [HANDOFF.md](HANDOFF.md) §2/§13.
- `go run ./cmd/mysqlsyntax --run` runs the vendored Vitess MySQL parser test suite (1,614 valid + 65 invalid SQL cases) against our parser and an execution smoke harness; **1,614/1,614 parse accepted, 65/65 invalid rejected, 1,518 executed + 27 expected parity errors / 1,614** (69 remaining synthetic-fixture failures; see [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) §5). Results are in [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) and `testdata/mysql_syntax/results.json`.
- `bench/run.sh` provisions a temporary Docker `mysql:8.4` (or local MariaDB fallback), runs the identical 1,000,000-row dataset through both engines, and writes JSON results; it always removes its temporary container. It builds `mkddb` if needed and never leaves a server running.

## 6. Known v0 limits

- Fixed-width slots waste space for short values: `VARCHAR(n)`/`VARBINARY(n)` columns reserve `n` bytes inline, bare text-family defaults are 255 bytes for `TINY*` and 65,535 bytes for other `TEXT`/`BLOB`/`JSON`/geometry types; choose explicit fixed widths such as `TEXT(128)`, `BLOB(64)`, `JSON(256)`, `POINT(64)` to keep rows compact. Oversized values are rejected (1406) or truncated for non-strict `TEXT`/`BLOB`; there is no overflow sidecar. Use `mkddb optimize --table T` (dry-run, then `--apply`) to shrink existing declared widths and integer types to the live data actually used; see [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md).
- Sparse integer IDs create sparse `.fdb` files (holes are allocated with empty status bytes); use dense IDs, a `VARCHAR`/`BINARY` primary key, `backfill_row=1` to reuse free slots on insert, or `TRUNCATEROW`/`truncaterow_on_compact=1` to compact rows and renumber IDs (FK references are remapped; external/app-held IDs are not). `.fdb` is never truncated by `DELETE`, plain `COMPACT`, or `vacuum` (tombstone vacuum rewrites deleted slots to empty in place while preserving rowid PKs and exact file size); only `TRUNCATEROW`, `truncaterow_on_compact`, `TRUNCATE`, or a width-rebuild (`optimize --apply`/`ALTER`) reduces it.
- Concurrent multi-writer transactions use per-session DB views (wire connections no longer serialize on a transaction gate), row locks with deadlock detection, persisted MVCC pre-image history (`.hist` + version file), and crash-atomic multi-statement WAL recovery (undo frames + `txcommit.log`). Group commit coalesces full-sync WAL fsyncs outside `DB.mu`; autocommit single-table DML uses per-table statement locks so independent tables overlap; `--wal-sync background` remains an opt-in fsync-batching durability tradeoff. Explicit-transaction statements still serialize logical apply under `DB.mu`.
- SQL/runtime: stored routines support procedural control flow, cursors, handlers, dynamic SQL and OUT/INOUT parameters; expression-callable functions; BEFORE/AFTER row triggers (NEW mutation) and scheduled events; data-driven collations/charset codecs (single-byte, UTF, CJK), SQL mode effects and persisted GLOBAL/PERSIST variables; `BackupTo`/`RestoreBackup` and CLI `backup`/`restore` provide checkpointed backups; WAL zlib compression (`--wal-compress`) and Linux io_uring fsync (`--io-uring`) are opt-in; real binlog/GTID/semisync replication, TCP network-transport Group Replication/failover, InnoDB Cluster metadata, real `performance_schema` events/summaries, tablespace/mysql/sys schemas, `LOAD DATA` and XA are implemented.
- Executable gaps: residual charset-collation weight/mode-parity corners (18 CJK fallback collations, collation-unaware REGEXP), ENUM/SET label-order and `v+0` index semantics, residual geometry/GIS validation and error-code cases, some `SHOW`/`ALTER` variants, optimizer hints/resource groups/semi-anti join transforms, logical-only partition/tablespace storage edges, and InnoDB data-directory compatibility. Some server/admin commands (`LOCK`, Vitess metadata commands, database DDL on the single database directory) are accepted as no-ops (`ANALYZE TABLE` collects in-memory column/table statistics).
- The MySQL wire server supports optional TLS (`--tls-cert`/`--tls-key`), CA/client-certificate `REQUIRE SSL|X509|SUBJECT|ISSUER` policies, `x509` CN auth, native/caching_sha2/sha256/clear/`auth_socket` plugins and auth switch, external PAM/LDAP-simple/LDAP-SASL-PLAIN/Kerberos plugin flows (`--pam-*`/`--ldap-*`/`--kerberos-*`), optional resultset metadata (`resultset_metadata`), SQL users/roles/RBAC, zlib+standards-compliant zstd protocol compression, query attributes (`CLIENT_QUERY_ATTRIBUTES`), OK-packet session tracking, `COM_STMT_BULK_EXECUTE`, `COM_STMT_SEND_LONG_DATA`, `COM_CHANGE_USER`, `CLIENT_MULTI_STATEMENTS` multi-result responses, server-side read-only cursors, binlog dump/GTID/semisync, and disconnect-driven query cancellation. Plaintext/accept-any remains the loopback default; use TLS/auth or bind to loopback/a trusted network. Remaining protocol edges: LDAP SASL is PLAIN-only, Kerberos crypto uses a configured verifier command, `COM_CHANGE_USER` renegotiation is partial, compression+TLS combination lacks dedicated coverage, and error-message/warning parity is not exhaustive.
- The external MySQL syntax suite shows 100% parser acceptance; execution smoke covers the broad relational/DDL/DML surface and fixed-width text-family types (1,518 executed + 27 expected parity errors / 1,614 in the latest run; 69 remaining failures are synthetic-schema/fixture inputs). See [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) §5.
- Methodology ledger tooling (`worldd`, SQLite WAL ledger, evidence, guards) is separate from `mkddb`; see [REPORT.md](REPORT.md) and [WORLD.md](WORLD.md) (historical Change 001 constitution retains the former name `fixdb`).


## Added CLI and runtime controls (current build)

- `--auth-plugin NAME` — select an advertised MySQL auth plugin (built-ins: `mysql_native_password`, `mysql_clear_password`, `caching_sha2_password`, `sha256_password`, `auth_socket`, `x509`, plus external `authentication_pam`/`authentication_ldap_simple`/`authentication_ldap_sasl`/`authentication_kerberos` configured via `--pam-service`/`--pam-accounts-file`, `--ldap-*`, `--kerberos-*` flags); TLS and `--auth-user/--auth-password` remain opt-in, SQL-managed users (`CREATE USER`/`GRANT`/roles, per-account REQUIRE policies) enable RBAC when present.
- `--wal-compress` — enable zlib compression of WAL row frames (transparent recovery/apply).
- `--io-uring` — opt into Linux io_uring WAL fsync with automatic fallback to normal fsync on unsupported platforms/kernels.
- `mkddb --db DIR backup --out BACKUP_DIR [--verify] [--archive FILE.tar.gz] [--keep N]` and `mkddb --db DIR restore --from BACKUP_DIR|FILE.tar.gz` / `verify-backup --from DIR` — checkpointed consistent backup/restore with SHA256 manifest checksums, verification, gzip archive creation/restore, and retention pruning.
- `mkddb --db DIR export|status|doctor|compact` — export (CSV/TSV/JSON/SQL dump, plus `--query` for arbitrary read-only queries), inspect disk/WAL/history usage, run integrity checks, and maintenance compaction; `import --format sql` replays SQL dumps.
- `mkddb --db DIR optimize [--table TABLE] [--apply] [--slack N] [--json]` — per-table fixed-width column optimizer: dry-run plan shrinking length-bearing columns and downcasting integers to the observed/default data, `--apply` rebuilds (preserving metadata/indexes); see [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md).
- `mkddb --db DIR truncaterow [--table TABLE] [--json]` (SQL `TRUNCATEROW [TABLE] t` / `TRUNCATEROW(t)`) — compact live rows into contiguous slots, renumber rowid primary keys 1..N (remapping referencing FK columns), rebuild indexes, and truncate `.fdb` to `4096 + rows * row_width`; `--truncaterow-on-compact` / `compact --truncaterow` / `SET GLOBAL truncaterow_on_compact=1` run it during compact.
- `mkddb --db DIR vacuum [--table TABLE] [--json]` (CLI SQL `VACUUM TOMBSTONES [TABLE t]`) — rewrite `StatusDeleted` tombstones to `StatusEmpty` in place, preserve rowid primary keys and exact `.fdb` byte size, rebuild `.used`/index caches, and skip slots whose pre-image is still needed by an active snapshot; reports reclaimed slots and `.fdb` size before/after/unchanged.
- `--auto-optimize` on `import`/`LOAD DATA` — opt-in post-bulk-load `OptimizeTableWidths` dry-run, applying a rebuild only when row width shrinks (default off; 65,535-byte inline `TEXT`/`BLOB` defaults remain untouched unless optimization is explicitly applied). See [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md).
- `--backfill-row [on|off]` / `SET GLOBAL backfill_row=1` / table option `BACKFILL_ROW=1|0` — insert reuses the lowest deleted/empty slot (persisted free cursor in `.fdb` header); rowid auto-increment IDs may be reused. `mkddb serve` defaults `backfill_row=OFF`; the engine/Go API default remains `OFF`, and explicit/persisted settings override the serve default.
- `--history on|auto|off` (alias `--no-history`), `--history-max-bytes N`, `--auth-password-file FILE`, `--pprof`, `--metrics-token-file FILE` — history mode/load/record controls + snapshot-safe auto-prune (`serve` defaults `auto`; Go API `Open()` keeps `on`), password secret from file, opt-in pprof endpoint, and Bearer token auth for metrics/pprof (`MKDDB_METRICS_TOKEN`).
- `mkddb completion bash|zsh|fish` — shell completion script.
- `mkadmin` — desktop (`mkadmin desktop --db DIR`, Chrome/Chromium app-window detection, per-target single-instance lock, `scripts/package-mkadmin.sh` packaging) and web (`mkadmin serve --dsn ...`) management UI with ALTER TABLE structure editor (fixed-width text-family/JSON/ENUM/SET/geometry support), Table settings (`BACKFILL_ROW` override, slot stats, TRUNCATEROW button), global Settings page (`backfill_row`, `truncaterow_on_compact`), multi-user admin accounts/roles (`--users-file`, `mkadmin account ...`) + login lockout, audit log viewer/rotation, live SSE dashboard with slow-query-log and replication/binlog panels, JSON config (`--config`), and `mkadmin completion bash|zsh|fish`; see [ADMIN.md](ADMIN.md).
- MySQL wire compression is negotiated automatically with `CLIENT_COMPRESS` (zlib) or `CLIENT_ZSTD_COMPRESSION_ALGORITHM` (zstd raw/RLE/compressed blocks).
- KV engine adds Redis streams (`XADD`/`XLEN`/`XRANGE`/`XREVRANGE`/`XDEL`/`XTRIM`/`XREAD`/`XINFO`), Lua scripting (`EVAL`/`EVALSHA`/`SCRIPT`), `CLUSTER` slot helpers, `REPLICAOF`/`SLAVEOF` full resync + command propagation, and compact collection snapshot/AOF encodings.
