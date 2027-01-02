# mkdocument — document engine

This is the **document** engine in the nested `mkdocument/` module. For an app that uses sql, kv, and document together, run `./start all` from the repository root and connect with a MongoDB driver on `mongodb://127.0.0.1:27017/`. To try only documents, run `./start document`.

`mkdocument` stores documents and collections, speaks the MongoDB wire protocol, and also provides an embedded CLI. It combines:

- **Hybrid storage**: fixed-width inline slots (hot OLTP tier) + ZSTD-compressed
  warm block store + object-storage cold tier, with heat-based tiering.
- **Stable identity + MVCC history**: `_id` → PrimaryIndex → stable `DocID` →
  Locator table; in-place updates with durable pre-images in `history.dat`;
  snapshots with bounded leases; relocation never rewrites indexes.
- **Full index suite natively**: B+tree, hash, composite, multi-key, full-text
  (BM25), **vector (HNSW/IVF-PQ)**, geo, bitmap, bloom, zone maps, partial,
  sparse, TTL, wildcard, functional, covering, hidden.
- **One query engine** for MQL + SQL + aggregation pipelines, cost-based optimizer,
  vectorized batch execution, streaming, adaptive re-planning.
- **ACID** multi-document transactions (MVCC snapshot isolation), OCC + row locks,
  group-commit WAL with per-collection durability tiers, causal reads.
- **Multi-Raft replication** (dedicated Raft log), replica sets, change streams,
  sharding, time-series, embedded/local-first mode with **scoped offline sync**
  (durable outbox, checkpoints, conflict policies, CRDTs), WASM UDFs (wazero),
  backup + PITR, security (TLS, RBAC/ABAC, audit, documented searchable
  encryption), observability, and opt-in AI features.

This directory is a **separate Go module** from the root SQL/KV binaries and from `mkadmin`. Run Go commands from inside `mkdocument/`; the repository root `go test ./...` does not include it. The shared starting point is [`./start`](../README.md) at the repository root.

## Quick start

From the repository root:

```bash
./start document
./start document serve
```

Native commands:

```bash
cd mkdocument
go build -o mkdocument ./cmd/mkdocument
go build -o mkdocumentd ./cmd/mkdocumentd

# Embedded CLI quick start
./mkdocument init --data-dir ./data/mkdoc
./mkdocument --data-dir ./data/mkdoc exec 'db.users.insertOne({_id:1, name:"Ada"})'
./mkdocument --data-dir ./data/mkdoc exec 'db.users.find({})' --json

# MongoDB-wire server (default 127.0.0.1:27017; Ctrl-C to stop)
./mkdocumentd --data-dir ./data/mkdoc --bind 127.0.0.1:27017 --mode standalone
```

Connect with any official MongoDB driver to `mongodb://127.0.0.1:27017/`.
Configuration is JSON (`--config mkdocument.json`); see
[docs/OPERATIONS.md](docs/OPERATIONS.md) for flags, configuration, deployment,
and administration. The separate admin SPA lives in
[admin-ui/](admin-ui/README.md) and uses `/api/v1` (it is not `mkadmin`).

## Docs (sources of truth)

- [docs/WHY_US.md](docs/WHY_US.md) — the positive case for mkdocument: advantages,
  low-hardware story, built-in capabilities, and client ecosystem.
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — **normative design**: identity,
  storage layout, I/O + memory, MVCC/history, concurrency, failure model.
- [docs/BENCHMARKS.md](docs/BENCHMARKS.md) — **single source of truth** for all
  numeric targets, baseline MongoDB config, methodology.
- [docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) — Mongo wire target, command &
  aggregation subset, `$regex` RE2 limits, driver test matrix.
- [docs/SECURITY.md](docs/SECURITY.md) — secure defaults, auth sequencing,
  encryption/searchable-encryption leakage model, audit, supply chain.
- [docs/OFFLINE_SYNC.md](docs/OFFLINE_SYNC.md) — **offline sync spec & best
  practices**: scopes, checkpoints, durable outbox, idempotent push/pull,
  conflict policies/CRDTs, tombstones/resync, optional CouchDB/PouchDB
  replication compatibility.
- [docs/OPERATIONS.md](docs/OPERATIONS.md) — configuration/flags, hard limits &
  defaults, error-code catalog, CLI reference, admin API, deployment, memory
  tuning, backup/PITR/upgrade/purge procedures, runbooks.
- [docs/MIGRATION.md](docs/MIGRATION.md) — MongoDB `mongodump` / BSON import,
  index and schema mapping, and cutover.
- [docs/README.md](docs/README.md) — documentation index.
- [docs/REST_API.md](docs/REST_API.md) — planned REST/HTTP data API.
- [docs/SQL_FRONTEND.md](docs/SQL_FRONTEND.md) — planned SQL-for-documents frontend.
- [docs/DECISIONS.md](docs/DECISIONS.md) — architecture decision records.
- [bench/RUNBOOK.md](bench/RUNBOOK.md) — benchmark and MongoDB comparison commands.
- [bench/RESULTS.md](bench/RESULTS.md) — committed workload results, proof points, and known gaps.

## Layout

```
mkdocument/
  go.mod                     # module github.com/techwithryanwong/mkddb/mkdocument
  docs/                      # see above
  internal/
    core/        errors, ObjectID/DocID/IDs, Value/Document, config, HLC, durability, metrics
    codec/       BSON/JSON codecs, field paths, document helpers
    storage/     hybrid storage (hot slots, warm block store, cold tier, history log, locator table, page cache, alloc, encoding, manifest, compaction)
    wal/         storage WAL, group commit, segments, checkpoint, recovery
    txn/         MVCC snapshots, undo, lock manager, OCC, 2PC (replicated decision), concerns, isolation
    index/       B+tree, hash, multikey, FTS, vector, geo, bitmap, bloom/zone maps, TTL, builds (keyed by stable DocID)
    doc/         collections, primary index (_id -> DocID), CRUD, update operators, filters, projection, sort, validation, schema evolution
    query/       IR, MQL + SQL frontends, optimizer, stats, vectorized executor, aggregation, vector/graph search, explain, caches
    protocol/    Mongo wire, SCRAM auth, cursors, error codes, transport, SQL/REST/Redis frontends, optional CouchDB replication frontend, compression
    repl/        Raft (dedicated log), multi-raft, transport, oplog, change streams, replica set, cross-region
    shard/       router, shard keys, chunks/migration/balancer, resharding, zones
    timeseries/  buckets, retention, continuous aggregates, compression
    edge/        embedded API, offline sync (scopes, checkpoints, pull/push, durable outbox), CRDTs, WASM runtime (wazero)
    backup/      full/incremental backup, restore, verify, point-in-time recovery
    security/    TLS, at-rest + field-level + searchable encryption, auth, RBAC/ABAC, audit, rate limiting
    observe/     metrics, tracing, slow log, index advisor, regression detection, NL query, admin API
    server/      daemon bootstrap + runtime (actor-per-shard, listeners, graceful shutdown)
    cli/         CLI REPL + subcommand helpers
  cmd/
    mkdocumentd/      server daemon binary
    mkdocument/       CLI binary
  bench/         benchmark harness plan
  admin-ui/      admin web UI placeholder
```

## Clients

- **Online:** official **MongoDB clients** — drivers (Go, Node.js, Python, Java,
  C#, …), `mongosh`, ODMs, Compass — via the wire protocol; mkdocument implements the
  server side only.
- **Offline:** the embedded mkdocument engine (Go/WASM) + the `/sync/v1` protocol, or
  **PouchDB/CouchDB replication compatibility** (optional M11b) for web/JS apps.
  See [docs/OFFLINE_SYNC.md](docs/OFFLINE_SYNC.md).
- Planned secondary frontends: REST/HTTP, SQL wire, Redis/RESP compatibility.

## Build

```bash
cd mkdocument
go build ./...        # build the module
go vet ./...
go test ./...         # full test suite
./scripts/check.sh    # gofmt + vet + build + test (local check helper)
```

`mkdocument` is a **nested Go module**: run Go commands from `mkdocument/`. The repository
root's `go test ./...` does not include it. CI must run (working directory
`mkdocument/`): `gofmt -l ./cmd ./internal`, `go vet ./...`, `go build ./...`,
`go test ./... -race -count=1` — run locally with `./scripts/check.sh`.
There are no committed CI workflow files in this checkout; run
`mkdocument/scripts/check.sh` locally for the same checks.

## Dependencies policy

Dependencies are declared in `go.mod`/`go.sum`. Supply-chain and security rules
are in [docs/SECURITY.md](docs/SECURITY.md); architecture decisions are in
[docs/DECISIONS.md](docs/DECISIONS.md).

## Status

Run and operate a node with [docs/OPERATIONS.md](docs/OPERATIONS.md). Move an
existing MongoDB deployment with [docs/MIGRATION.md](docs/MIGRATION.md). See
[bench/RESULTS.md](bench/RESULTS.md) for current measured performance and gaps.
