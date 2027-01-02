# Examples

Runnable snippets showing how to connect to the **sql** engine (MySQL wire protocol) from common client languages.

This repository also provides **kv** (Redis protocol) and **document** (MongoDB protocol) engines. To run all three servers for an app, start from the repo root:

```bash
./start all
```

Then use your normal Redis and MongoDB drivers on `127.0.0.1:6379` and `mongodb://127.0.0.1:27017/` alongside the MySQL examples below. See [GETTING_STARTED.md](../GETTING_STARTED.md).

The MySQL-connector examples connect to `./start sql serve` or `./start all` on port `3306`. SQLite examples run embedded with no server.

## Layout

| Folder | Language | Connector | Target |
|---|---|---|---|
| `javascript/` | Node.js | `mysql2` | `mkddb serve` (MySQL wire) |
| `python/` | Python 3 | `mysql-connector-python` | `mkddb serve` (MySQL wire) |
| `mysql/` | SQL / shell | `mysql` CLI | `mkddb serve` (MySQL wire) |
| `java/` | Java 17+ | MySQL Connector/J (JDBC) | `mkddb serve` (MySQL wire) |
| `csharp/` | C# / .NET 8 | `MySqlConnector` (ADO.NET) | `mkddb serve` (MySQL wire) |

## Prerequisites

Start the sql server for the wire-protocol examples:

```bash
# from the repository root
./start sql serve
# or, if your app also uses kv and document: ./start all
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
