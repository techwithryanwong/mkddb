# MySQL compatibility corpus (1,000 complex statements)

- `queries.sql` — 1,000 unique deterministic complex SELECT statements in 10 categories (100 each).
- `extended.sql` — 243 statements across DML, DDL, error, collation, transaction, and wire parity categories.
- `seed.sql` — shared schema/data (5 depts, 40 users, 120 orders) seeded identically into mkddb and MySQL.
- `results.json` — latest checked-in differential report (1,000/1,000 pass against MySQL 8.4.13).
- `extended_results.json` — latest checked-in extended differential report (243/243 pass against MySQL 8.4.13).

Run from the playground root:

```bash
go build -o /tmp/mysqlcompat ./cmd/mysqlcompat
/tmp/mysqlcompat -mkddb-addr 127.0.0.1:33061 -mysql-addr 127.0.0.1:33062 \
  -mkddb-db mkddb -mysql-db compat -out testdata/mysql_compat/results.json
```

The checked-in `results.json` and `extended_results.json` files contain the latest differential summary; the runner source is `cmd/mysqlcompat/main.go`. See [HOW_IT_WORKS.md](../../HOW_IT_WORKS.md) for the current MySQL-wire compatibility scope and limitations.
