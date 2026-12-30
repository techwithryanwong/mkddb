# Python — MySQL wire-protocol example (talks to `mkddb serve`)

Uses `mysql-connector-python`. Connects to a running `mkddb serve` instance.

## Setup

```bash
cd examples/python
python3 -m venv .venv
source .venv/bin/activate
pip install mysql-connector-python
```

## Run

Start the server first (see `examples/README.md`), then:

```bash
python main.py
```

## Files

- `main.py` — connect to `mkddb serve`, create/insert/query/transaction.
- `sqlite_stdlib.py` — embedded SQLite using only the standard library (no server, no pip).
