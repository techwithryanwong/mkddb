# 1,000-Statement Complex MySQL Compatibility Corpus

**Corpus:** [`testdata/mysql_compat/queries.sql`](testdata/mysql_compat/queries.sql) — 1,000 unique, deterministic complex `SELECT` statements (100 each across 10 categories).  
**Seed data:** [`testdata/mysql_compat/seed.sql`](testdata/mysql_compat/seed.sql) — `depts` (5 rows), `users` (40 rows), `orders` (120 rows).  
**Differential harness:** [`cmd/mysqlcompat/main.go`](cmd/mysqlcompat/main.go) — seeds mkddb and MySQL identically, runs every statement in order, compares column count, row count, and every cell (numeric tolerance `1e-5`; trailing-space tolerance for `CHAR`; all queries have deterministic `ORDER BY`/unique trailing `LIMIT`).  
**Raw report:** [`testdata/mysql_compat/results.json`](testdata/mysql_compat/results.json).

## Latest result

Run against **MySQL 8.4.13** and mkddb wire server (both in identical 1-CPU/1-GiB containers, empty password root, seeded from `seed.sql`):

```text
mysqlcompat: total=1000 pass=1000 mkddb_errors=0 mysql_errors=0 mismatches=0 duration=3.01s
```

| Category | Statements | Pass | mkddb errors | MySQL errors | Mismatches |
|---|---:|---:|---:|---:|---:|
| grouped joins + aggregates | 100 | 100 | 0 | 0 | 0 |
| subqueries (`IN`/`EXISTS`/`ANY`/`ALL`/correlated scalar) | 100 | 100 | 0 | 0 | 0 |
| CTEs (multiple, aggregated, joined) | 100 | 100 | 0 | 0 | 0 |
| window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`/`LEAD`, running frames, top-N derived) | 100 | 100 | 0 | 0 | 0 |
| set operations (`UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`, 3-way) | 100 | 100 | 0 | 0 | 0 |
| derived tables / nested subqueries | 100 | 100 | 0 | 0 | 0 |
| complex expressions (`CASE`, `COALESCE`, `NULLIF`, `IFNULL`, string/math/CAST/JSON_VALUE`) | 100 | 100 | 0 | 0 | 0 |
| DISTINCT aggregates + multi-key grouping + HAVING | 100 | 100 | 0 | 0 | 0 |
| CTE + correlated subquery + join + `CASE` | 100 | 100 | 0 | 0 | 0 |
| recursive CTE, LEFT JOIN derived, ORDER BY/LIMIT/OFFSET, UNION-derived aggregates | 100 | 100 | 0 | 0 | 0 |

## Reproduce

```bash
# build harness + static server
go build -o /tmp/mysqlcompat ./cmd/mysqlcompat
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /tmp/mkddb-linux ./cmd/mkddb

# mkddb container on 127.0.0.1:34107
docker run -d --name compat-mkddb --cpus=1 --memory=1g --memory-swap=1g -p 127.0.0.1:34107:3307 alpine:3.22 sleep infinity
docker cp /tmp/mkddb-linux compat-mkddb:/mkddb
docker exec -d compat-mkddb sh -c 'GOMAXPROCS=1 GOMEMLIMIT=650MiB GOGC=50 exec /mkddb --db /data serve --listen 0.0.0.0:3307 --pool-size 4 --max-clients 64 --query-cache 256 --query-timeout 30s >/tmp/srv.log 2>&1'

# MySQL 8.4 container on 127.0.0.1:34108
docker run -d --name compat-mysql --cpus=1 --memory=1g --memory-swap=1g -p 127.0.0.1:34108:3306 \
  -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_ROOT_HOST=% -e MYSQL_DATABASE=compat \
  mysql:8.4 --character-set-server=utf8mb4 --collation-server=utf8mb4_general_ci --max-connections=200
# wait for both to be ready (MySQL first boot initializes a temp server and restarts)

/tmp/mysqlcompat -mkddb-addr 127.0.0.1:34107 -mysql-addr 127.0.0.1:34108 \
  -mkddb-db mkddb -mysql-db compat -show 20 \
  -out testdata/mysql_compat/results.json

docker rm -f compat-mkddb compat-mysql
```

Execute-only mkddb check (no MySQL oracle): omit `-mysql-addr`.

## Scope and honesty

- This corpus proves result parity between mkddb and MySQL 8.4.13 **for these 1,000 complex read queries** over the fixed seed (joins, subqueries, CTEs, recursive CTEs, windows/frames, set operations, derived tables, functions, grouping/having). It is strong evidence for the tested SQL surface, **not** proof of full drop-in equivalence.
- It covers `SELECT` only. DML/DDL/transactions, error codes, protocol/auth, collation/locale semantics, stored programs, triggers/events, partitions, `LOAD DATA`, indexes/`EXPLAIN`, and write-concurrency behavior are tested separately (see `go test ./...`, `internal/mkddb/mysqlwire/errors_test.go`, [`HOW_IT_WORKS.md`](HOW_IT_WORKS.md), [`LOADTEST_1CPU_1GB.md`](LOADTEST_1CPU_1GB.md)).
- Result comparison normalizes numeric formatting/tolerance and trailing spaces; column labels are not compared (column count/data are). All queries were generated to return deterministic row order.
- Known non-parity areas are listed in [HOW_IT_WORKS.md §6](HOW_IT_WORKS.md#6-is-it-a-full-drop-in-replacement-for-mysql) and §5 (error codes).


## REALECOM harness companion

`bench/realecom/` + `cmd/realecomscale` now carry the separate
`REALECOMTEST.md` 1,000-statement acceptance corpus (700 read / 300 write) as a
canonical extracted manifest with shape classes, fixture dependencies, expected
read digests, write affected rows, final table-state hashes, deterministic
smoke/mid/reference seeds, and a cold/warm/container benchmark protocol. Smoke
differential against MySQL 8.4.13 after `ANALYZE TABLE`: 700/700 read rows and
result digests match, 300/300 write affected rows and all 20 final table-state
hashes match. See [REALECOM_PERF.md](REALECOM_PERF.md) and
[bench/realecom/README.md](bench/realecom/README.md).
