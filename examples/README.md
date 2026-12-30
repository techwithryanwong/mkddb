# Examples

 runnable snippets showing how to connect to an `mkddb` relational database (or any
 MySQL-wire / SQLite-compatible database) from common client languages using their
 native connectors.

`mkddb` speaks the MySQL wire protocol (`mkddb serve`), so the MySQL-connector examples
below connect to a running `mkddb serve` instance. The SQLite examples run fully
embedded with no server.

## Layout

| Folder | Language | Connector | Target |
|---|---|---|---|
| `javascript/` | Node.js | `mysql2` | `mkddb serve` (MySQL wire) |
| `python/` | Python 3 | `mysql-connector-python` | `mkddb serve` (MySQL wire) |
| `mysql/` | SQL / shell | `mysql` CLI | `mkddb serve` (MySQL wire) |
| `java/` | Java 17+ | MySQL Connector/J (JDBC) | `mkddb serve` (MySQL wire) |
| `csharp/` | C# / .NET 8 | `MySqlConnector` (ADO.NET) | `mkddb serve` (MySQL wire) |

## Prerequisites

Start an `mkddb` server first for the wire-protocol examples:

```bash
# from the repository root
go build -o mkddb ./cmd/mkddb
./mkddb --db ./data/demo --exec \
  "CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32) NOT NULL, age INT, score DOUBLE)"
./mkddb --db ./data/demo serve --listen 127.0.0.1:3306
```

The JavaScript (SQLite) example needs no server — it creates `./demo.db` next to the script.

## Common pattern

Every example does the same five steps so you can compare them side by side:

1. Open a connection (with a connection string / DSN).
2. Create a table if it does not exist.
3. Insert a couple of rows (with parameters — never string concatenation).
4. Query the rows back and print them.
5. Close the connection (and commit/rollback a transaction where shown).

See each subfolder's `README.md` for language-specific setup and run commands.
