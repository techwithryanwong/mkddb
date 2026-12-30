# JavaScript (Node.js) — MySQL wire-protocol example (talks to `mkddb serve`)

Uses [`mysql2`](https://github.com/sidorares/node-mysql2). Connects to a running `mkddb serve`
instance over its MySQL wire protocol.

## Setup

```bash
cd examples/javascript
npm install
```

## Run

Start the server first (see `examples/README.md`), then:

```bash
node index.js
```

## Files

- `index.js` — connect, create table, insert, query, transaction.
