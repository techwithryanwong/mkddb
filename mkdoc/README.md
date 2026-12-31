# mkdoc — a superior NoSQL database (greenfield)

`mkdoc` is a from-scratch, Rust-core, multi-model NoSQL database designed to beat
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
  first-class time-series, edge/embedded mode with CRDT sync, WASM UDFs, security
  (searchable encryption, RBAC/ABAC, audit), observability, and AI-native features.

This directory is the **skeleton + implementation plan**. It compiles
(`cargo check --workspace`) with zero external dependencies; every subsystem has
stub traits/types and `// TODO:` comments describing exactly what to build.

## Layout

```
mkdoc/
  Cargo.toml                 # Rust workspace (17 crates)
  docs/
    IMPLEMENTATION_PLAN.md   # detailed phase plan, tasks, acceptance criteria
    ARCHITECTURE.md          # component diagram, write/read paths, on-disk formats
    DECISIONS.md             # decisions taken (language, backend, scope, protocol)
    BENCHMARKS.md            # targets, workloads, harness plan
  crates/
    mkdoc-core        common types, IDs, errors, config, clocks, values
    mkdoc-codec       BSON/JSON codec, document model, field paths
    mkdoc-storage     hybrid storage engine (hot slots, warm columnar, cold object, tiering)
    mkdoc-wal         write-ahead log, group commit, durability tiers, recovery
    mkdoc-txn         MVCC, snapshots, undo, locks, OCC, transactions, 2PC
    mkdoc-index       every index type + index build/TTL
    mkdoc-doc         collections, CRUD, update operators, filters, validation, schema evolution
    mkdoc-query       IR, MQL frontend, optimizer, stats, vectorized executor, aggregation
    mkdoc-protocol    Mongo wire protocol, SQL wire, REST/gRPC, Redis compat, server transport
    mkdoc-repl        Raft / multi-raft, replica sets, oplog, change streams, cross-region
    mkdoc-shard       router, shard keys, chunks, balancer, online resharding, zones
    mkdoc-timeseries  bucketing, retention, downsampling, continuous aggregates
    mkdoc-edge        embedded engine, CRDT types, offline sync, WASM UDF runtime
    mkdoc-security    TLS, at-rest + field-level + searchable encryption, auth/authz, audit
    mkdoc-observe     metrics/traces/logs, slow log, index advisor, regression detection, NL query, admin API
    mkdoc-server      `mkdocd` binary (bootstrap, runtime, listeners)
    mkdoc-cli         `mkdoc` binary (shell, import/export, admin commands)
  bench/              benchmark harness plan (YCSB + doc-specific + vector)
  admin-ui/           admin web UI placeholder
```

## Build

```bash
cd mkdoc
cargo check --workspace     # skeleton compiles with zero external deps
cargo test --workspace      # (stub tests only for now)
```

## Status

Skeleton only (M0). All engine code is stubs with TODOs. See
[docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md) for the full build order
and what belongs in each crate.
