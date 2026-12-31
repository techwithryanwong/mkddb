# mkdoc — a superior NoSQL database (greenfield, pure Go)

`mkdoc` is a from-scratch, **Go-only** multi-model NoSQL database designed to beat
MongoDB / Couchbase / DynamoDB-class systems by combining:

- **Hybrid storage**: fixed-width inline slots (hot OLTP tier) + ZSTD columnar
  blocks (warm analytics tier) + object storage (cold tier), heat-based tiering.
- **Full index suite natively**: B+tree, hash, composite, multi-key, full-text
  (BM25), **vector (HNSW/IVF-PQ)**, geo, bitmap, bloom, zone maps, partial,
  sparse, TTL, wildcard, functional, covering, hidden.
- **One query engine** for MQL + SQL + aggregation pipelines, cost-based optimizer,
  vectorized batch execution, streaming, adaptive re-planning.
- **ACID** multi-document transactions (MVCC snapshot isolation), OCC + row locks,
  group-commit WAL with per-collection durability tiers.
- **Multi-Raft replication**, replica sets, change streams, sharding, tiered storage,
  first-class time-series, edge/embedded mode with CRDT sync, WASM UDFs (wazero),
  security (searchable encryption, RBAC/ABAC, audit), observability, and AI-native
  features.

This directory is the **skeleton + implementation plan**. It builds with Go 1.26
and the standard library only (`go build ./...`); every subsystem has stub types,
interfaces, and `TODO(Mx):` comments describing exactly what to build.

## Layout

```
mkdoc/
  go.mod                     # Go module github.com/techwithryanwong/mkddb/mkdoc
  docs/
    IMPLEMENTATION_PLAN.md   # detailed phase plan, tasks, acceptance criteria
    ARCHITECTURE.md          # component diagram, write/read paths, on-disk formats
    DECISIONS.md             # decisions taken (language: Go, backend, scope, protocol)
    BENCHMARKS.md            # targets, workloads, harness plan
  internal/
    core/        shared types: errors, ObjectID/IDs, Value/Document, config, HLC, durability, metrics
    codec/       BSON/JSON codecs, field paths, document helpers
    storage/     hybrid storage engine (hot slots, warm columnar, cold object, tiering, page cache, alloc, encoding, manifest, compaction)
    wal/         write-ahead log, group commit, segments, checkpoint, recovery
    txn/         MVCC, snapshots, undo, lock manager, OCC, transactions, 2PC, concerns, isolation
    index/       every index type + index build + TTL + planner helpers
    doc/         collections, CRUD, update operators, filters, projection, sort, validation, schema evolution
    query/       IR, MQL + SQL frontends, optimizer, stats, vectorized executor, aggregation, vector/graph search, explain, caches
    protocol/    Mongo wire protocol, SCRAM auth, cursors, error codes, transport, SQL/REST/Redis frontends, compression
    repl/        Raft, multi-raft, transport, oplog, change streams, replica set, cross-region
    shard/       router, shard keys, chunks/migration/balancer, resharding, zones
    timeseries/  buckets, retention, continuous aggregates, compression
    edge/        embedded API, CRDTs, sync, offline queue, WASM runtime
    security/    TLS, at-rest encryption/KMS, field-level encryption, searchable encryption, auth, RBAC/ABAC, audit, rate limiting
    observe/     metrics, tracing, slow log, index advisor, regression detection, NL query, admin API
    server/      daemon bootstrap + runtime (worker pool, listeners, graceful shutdown)
    cli/         CLI REPL + subcommand helpers
  cmd/
    mkdocd/      server daemon binary
    mkdoc/       CLI binary
  bench/         benchmark harness plan (YCSB + doc-specific + vector)
  admin-ui/      admin web UI placeholder
```

## Build

```bash
cd mkdoc
go build ./...        # skeleton builds with zero external dependencies
go vet ./...
go test ./...         # 5 basic tests for now
```

## Dependencies policy

The skeleton is stdlib-only so it builds offline. Planned external dependencies
are listed per subsystem in [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md)
(e.g. `crypto/tls` + `crypto/aes` for security are stdlib; `klauspost/compress/zstd`,
`golang.org/x/crypto/argon2`, `golang.org/x/sys/unix`, `tetratelabs/wazero` are the
main third-party additions).

## Status

Skeleton only (M0). All engine code is stubs with TODOs. See
[docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md) for the full build order
and what belongs in each package.
