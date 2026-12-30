# MySQL — SQL / shell example (talks to `mkddb serve`)

Uses the `mysql` CLI to drive an `mkddb` server over its MySQL wire protocol.

## Run

```bash
# 1) build + start server
go build -o mkddb ./cmd/mkddb
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306

# 2) in another terminal
mysql --protocol=tcp -h 127.0.0.1 -P 3306 -u root --skip-ssl < examples/mysql/demo.sql
```

## Files

- `demo.sql` — DDL, DML, query, transaction.
- `run.sh` — convenience wrapper (starts nothing; assumes server running).
