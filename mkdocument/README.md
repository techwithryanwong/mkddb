# mkdocument — a superior NoSQL database (greenfield, pure Go)

`mkdocument` is a from-scratch, **Go-only** multi-model NoSQL database designed to beat
MongoDB / Couchbase / DynamoDB-class systems, especially on **low hardware**
(1 vCPU / 1 GiB). It combines:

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

This directory is the **skeleton + implementation plan**. It builds with Go 1.26
and the standard library only. Every subsystem has stub types/interfaces and
`TODO(Mx):` comments describing exactly what to build.

## Docs (sources of truth)

- [docs/WHY_US.md](docs/WHY_US.md) — the positive case for mkdocument: advantages,
  low-hardware story, built-in capabilities, and client ecosystem.
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — **normative design**: identity,
  storage layout, I/O + memory, MVCC/history, concurrency, failure model.
- [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md) — milestones M0–M13 (+ optional M11b)
  with tasks, owning packages, acceptance criteria, indicative effort.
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
- [docs/REST_API.md](docs/REST_API.md) — planned REST/HTTP data API (M12).
- [docs/SQL_FRONTEND.md](docs/SQL_FRONTEND.md) — planned SQL-for-documents
  syntax, lowering to the shared IR, pgwire frontend (M4/M12).
- [docs/DECISIONS.md](docs/DECISIONS.md) — ADRs D1–D26.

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
go build ./...        # skeleton builds with zero external dependencies
go vet ./...
go test ./...         # 5 basic tests for now
./scripts/check.sh    # gofmt + vet + build + test -race (CI-equivalent)
```

`mkdocument` is a **nested Go module**: run Go commands from `mkdocument/`. The repository
root's `go test ./...` does not include it. CI must run (working directory
`mkdocument/`): `gofmt -l ./cmd ./internal`, `go vet ./...`, `go build ./...`,
`go test ./... -race -count=1` — run locally with `./scripts/check.sh`.
CI workflows live in `.github/workflows/mkdocument.yml` and
`.github/workflows/bench.yml` at the repository root.

## Dependencies policy

The skeleton is stdlib-only so it builds offline. Planned third-party dependencies
are listed per subsystem in [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md)
and must pass the supply-chain rules in [docs/SECURITY.md](docs/SECURITY.md)
(e.g. `klauspost/compress/zstd`, `golang.org/x/crypto`, `golang.org/x/sys`,
`tetratelabs/wazero`).

## Status

Implementation is tracked in [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md).
Run and operate a node with [docs/OPERATIONS.md](docs/OPERATIONS.md). Move an
existing MongoDB deployment with [docs/MIGRATION.md](docs/MIGRATION.md).
