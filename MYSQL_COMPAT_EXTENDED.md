# Extended MySQL 8.4 Differential Corpus (DML / DDL / Errors / Collations / Transactions / Wire)

**Corpus:** [`testdata/mysql_compat/extended.sql`](testdata/mysql_compat/extended.sql) — 243 additional statements across 6 categories (DML, DDL, error parity, collations, explicit transactions/savepoints, wire/protocol-visible semantics), including fixed-width text-family storage (`TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/geometry) round-trips, validation errors, DDL/ALTER, and CAST/JSON parity.  
**Runner:** [`cmd/mysqlcompat/main.go`](cmd/mysqlcompat/main.go) — extended to execute row-returning and Exec statements per single connection, compare affected-row counts for DML, and compare error **code + SQLSTATE + canonical message** (normalizing only the selected database name between engines).  
**Raw report:** [`testdata/mysql_compat/extended_results.json`](testdata/mysql_compat/extended_results.json).

## Latest result

Run against MySQL 8.4.13 (`127.0.0.1:33062`) and mkddb wire server:

```text
mysqlcompat: total=243 pass=243 mkddb_errors=0 mysql_errors=0 mismatches=0 duration=9.12s
```

| Category | Statements | Pass | mkddb errors | MySQL errors | Mismatches |
|---|---:|---:|---:|---:|---:|
| DML (insert/upsert/update/delete, FK cascade/set-default, decimal div/round/AVG, JSON_SET/EXTRACT, fixed-width text-family types, affected rows) | 53 | 53 | 0 | 0 | 0 |
| DDL (ALTER add/modify/change/rename/drop column, indexes, tables/constraints, views, partitions/subpartitions, fixed-width text-family types, INFORMATION_SCHEMA) | 47 | 47 | 0 | 0 | 0 |
| Errors (1062/1048/1364/1366/1406/1264/1265/1451/1452/3819/1050/1051/1054/1052/1060/1064/1115/1231/1253/1273/1481/1507/1365/1416/3140) | 52 | 52 | 0 | 0 | 0 |
| Collations/charsets (general_ci/unicode_ci/0900_as_cs/0900_ai_ci/bin/latin1/ascii comparisons, LIKE, ORDER BY, CONVERT USING, CHARSET/COLLATION, information_schema, SET NAMES) | 30 | 30 | 0 | 0 | 0 |
| Transactions (BEGIN/ROLLBACK, START TRANSACTION, SAVEPOINT/ROLLBACK TO/RELEASE, COMMIT, autocommit) | 31 | 31 | 0 | 0 | 0 |
| Wire (sql_mode canonicalization, warnings/warning_count/SHOW WARNINGS, ROW_COUNT, JSON/CAST/decimal/date output parity, column labels) | 30 | 30 | 0 | 0 | 0 |

The original 1,000-query SELECT corpus (`testdata/mysql_compat/queries.sql`) was rerun after all changes and still passes **1000/1000** against MySQL 8.4.13 (`results.json` updated).

## Reproduce

```bash
go build -o /tmp/mysqlcompat ./cmd/mysqlcompat
go build -o /tmp/mkddb ./cmd/mkddb
# start mkddb wire server on 127.0.0.1:33071 with a fresh DB directory
/tmp/mkddb --db /tmp/mkddb-compat serve --listen 127.0.0.1:33071 &
/tmp/mysqlcompat -queries testdata/mysql_compat/extended.sql \
  -mkddb-addr 127.0.0.1:33071 -mysql-addr 127.0.0.1:33062 \
  -mkddb-db compat -mysql-db compat -user root -password mkddb \
  -out testdata/mysql_compat/extended_results.json
```

## Scope and honesty

- This covers SQL-visible parity for DML/DDL/error codes+messages/collations/transactions/warnings on the accumulated ledger.
- MySQL's own replication ecosystem surface (COM_BINLOG_DUMP/ROW-event stream, COM_BINLOG_DUMP_GTID, COM_REGISTER_SLAVE, Group Replication/InnoDB Cluster metadata and `group_replication_set_as_primary`) is verified by dedicated integration tests in `internal/mkddb/mysqlwire/binlog_dump_test.go` and `internal/mkddb/group_replication_test.go`.
