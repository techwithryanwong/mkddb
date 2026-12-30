# Why `mkddb` Is Faster, Smaller, and Cheaper Than MySQL

**Scope first:** these benchmark claims are proven for `mkddb`'s intended workload — a fixed-slot schema, dense integer primary key, point lookups, a `COUNT(*)` scan, and a one-shot CSV bulk load of 1,000,000 rows on the same machine. They are **not** a universal "faster than MySQL for all SQL" claim. The parser passes the Vitess MySQL syntax corpus (1,614/1,614 valid statements parsed, 65/65 invalid rejected; execution smoke 1,518 executed + 27 expected parity errors / 1,614), a MySQL wire-protocol server (`mkddb serve`: handshake, text + prepared binary protocol, TLS/auth/RBAC incl. PAM/LDAP/Kerberos plugin flows, compression, query attributes, optional resultset metadata, cursors, binlog dump) is implemented, and the executor covers joins, subqueries, CTEs, set ops, grouping/aggregates, windows, functions, `ALTER`, views, triggers/routines/events, indexes (incl. functional/prefix), partitions, tablespaces, `mysql.*`/`sys` virtual schemas, multi-writer transactions/MVCC history, and admin/SQL `PREPARE`. Every column uses an inline fixed-width slot; `TEXT`/`BLOB` families, `JSON`, geometry, `LONG VARCHAR`/`VARCHAR(MAX)` take explicit `TYPE(n)` fixed widths or 255/65,535 defaults, and `ENUM`/`SET` widths derive from their members — no variable-length rows, overflow pages or sidecars. Differential certification: 1,000/1,000 complex SELECTs plus 243/243 extended DML/DDL/error/collation/transaction/wire cases against MySQL 8.4.13. See [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md), [MYSQL_COMPAT_EXTENDED.md](MYSQL_COMPAT_EXTENDED.md), and [install.md](install.md). MySQL still wins on InnoDB data-directory compatibility, complete edge-case/result semantics, certified multi-node external InnoDB Cluster/MySQL Router failover with persisted consensus log, and ecosystem maturity.

## 1. Measured results

Benchmark: 1,000,000 deterministic rows (`users(id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32), email CHAR(64), age INT, score DOUBLE, created_at BIGINT)`), seed 42, shared 59,003,138-byte CSV, warm page cache, same machine. Baseline: **Docker `mysql:8.4` (MySQL 8.4.13, InnoDB defaults)** measured through the Go MySQL driver over TCP; `mkddb` measured in-process through its prepared Go API. Full data is generated locally at `.world/bench/results.json` (gitignored and not shipped); the historical Change 001 review packet is an external artifact not included in this repository.

| Metric | `mkddb` v0 | MySQL 8.4.13 baseline | `mkddb` advantage | AC target |
|---|---:|---:|---:|---|
| Point lookup p50 (20,000 random ids) | **2.10 µs** | 853.47 µs | **405.6× faster** | ≥ 5× |
| Point lookup p99 | **8.93 µs** | 2,363.63 µs | **264.6× faster** | ≤ 500 µs |
| `COUNT(*) WHERE score > 0.5` | **0.0194 s** | 0.5645 s | **29.1× faster** | ≥ 2× |
| Bulk CSV load (1M rows) | **0.6666 s** | 5.5461 s | **8.32× faster** | ≥ 2× |
| Total on-disk footprint | **126,005,372 B** | 469,171,759 B dedicated datadir | **3.72× smaller** (0.2686×) | ≤ 0.5× |
| `.fdb` row data | 126,004,096 B | — | exact `4096 + 1,000,000 × 126` | exact formula |
| Binary / runtime | 4,078,992 B (~3.9 MiB), Go stdlib only | server daemon + data dir | single binary, no daemon | ≤ 10 MB, stdlib-only |
| Cold CLI startup / max RSS | 5.59 ms / 2,580 KiB | server managed separately | negligible embedded cost | recorded |

Both scan queries returned the identical count `500,073`.

**Post-optimization 1-vCPU / 1-GiB comparison (mkddb vs MySQL 8.4.13 under identical cgroup limits):** see [LOADTEST_1CPU_1GB.md](LOADTEST_1CPU_1GB.md) and raw [`bench/load_results_1cpu_1gb.json`](bench/load_results_1cpu_1gb.json). On a Standard_B1s-class resource budget (emulated with Linux containers, not an actual Azure VM), the build measured after the connection-bouncer and engine/wire/write optimization pass serves ~13–15k QPS of point/metadata queries at 32 clients vs MySQL's ~3.8–6.6k, keeps ~12.5k QPS at 128 clients with p99 ~24 ms (bouncer pool=4) vs MySQL's ~3.8k QPS with p99 ~412 ms, and is faster on filtered COUNT (16.6 ms vs 651.6 ms), top-K order (395 ms vs 723 ms), and join aggregates (486 ms vs 1,442 ms) at 1M rows. MySQL was faster on window functions (Q10: 43 ms vs 237 ms at 100k; 1.19 s vs 3.14 s at 1M) and on concurrent autocommit/transaction writes (W1 c=8: 2,309 vs 903 QPS; W3 c=8: 351 vs 90 batches/s) in that measurement, when mkddb used a single global write lock, per-statement autocommit fsync, and an exclusive transaction gate. Single-statement writes at c=1 were near parity. Later passes added per-session DB views, row locks/deadlock detection, persisted MVCC history, per-table statement locks, and group-commit WAL fsync (see [HANDOFF.md](HANDOFF.md)); the benchmark numbers above are historical for that measured build. This is a small-VM, fixed-width-schema comparison; the caveats below still apply.
**Redis-compatible key-value engine:** `mkddb serve --engine redis` (or `--engine both`) adds a RESP2 KV engine with an in-memory store and fixed-width slot snapshots. On identical 1-vCPU/1-GiB containers against Redis 7 (`redis-benchmark`), mkddb KV reaches **87–104% of Redis 7 throughput** on SET/GET/INCR/LPUSH/RPUSH/LPOP/RPOP/SADD/HSET/SPOP/LRANGE/MSET and stays within ~1–3% under 16-command pipelining (SET 92.9k vs 93.2k; GET 95.9k vs 97.3k req/s); details in [KV_ENGINE.md](KV_ENGINE.md). SQL window queries are no longer a weak spot for the common `ROW_NUMBER`/`RANK + LIMIT` shape: Q10 improved to 10 ms vs MySQL 43 ms at 100k and 95 ms vs 1,194 ms at 1M on 1 CPU / 1 GiB.

**Post-optimization v2 rerun (same 1-vCPU/1-GiB containers; [`LOADTEST_1CPU_1GB.md`](LOADTEST_1CPU_1GB.md) §6, raw [`bench/load_results_1cpu_1gb_v2.json`](bench/load_results_1cpu_1gb_v2.json)):** the cold engine measured 5.6–6.1× faster than the v1 baseline on 1M full aggregates/GROUP BY (Q5 118 ms vs 659 ms baseline; Q6 115 ms vs 703 ms), 1.4× faster on top-K (Q8 281 ms vs 395 ms), and 1.16× on hash-join aggregation (Q9 418 ms vs 486 ms). The bounded query-result cache raises repeated heavy reads to 1.2–1.5k QPS at c=1 and 4.1–5.4k QPS at c=4 (~0.7–0.9 ms p50); later passes added per-table dependency invalidation and byte budgets. Streaming `ROW_NUMBER`/`RANK` + LIMIT brings Q10 to 10.3 ms cold (100k c=1) / 95.6 ms cold (1M), and cached to 1,265/6,325 QPS (100k c=1/8). Light point/range/metadata reads remain within ~10–20% run-to-run host/container noise (no point-path algorithm changed; stress at 128 clients 11.4k QPS p99 25 ms). Full-sync write code path was unchanged in that run and fsync-bound (repeat run W1 644/892 QPS c=1/8, W3 84/82 batches/s); opt-in `--wal-sync background` raises W1 to 1,153/1,571 QPS, W1U to 1,073/2,047, W2 to 594/1,159, W4 to 1,131/3,016 (W3 unchanged because transaction COMMIT already syncs once). Query timeouts (`--query-timeout`, ERR 3024), streaming large simple SELECTs, direct fixed-width aggregate kernels, and the cached deadline clock are implemented. Those numbers are a historical snapshot; for current capabilities see [HOW_IT_WORKS.md](HOW_IT_WORKS.md) and [HANDOFF.md](HANDOFF.md) (general window shapes remain a gap; group-commit/MVCC/row locks have since landed).

**Fairness caveats (do not ignore):**
- The `mkddb` point lookup is in-process; MySQL's number includes a TCP round-trip into a Docker container. That is a real deployment cost of client-server MySQL, but it exaggerates the raw engine ratio. Even excluding network overhead, `mkddb`'s lookup is a single multiply-add+mapped read, while MySQL must resolve the query, locate the clustered B-tree page, and return a protocol result.
- The 469 MB MySQL footprint is a fresh dedicated data directory, which includes MySQL system tables, redo/undo/doublewrite files, and defaults (~200 MB before our data). The ratio compares whole-database footprints, not just table bytes. `.fdb` itself has only a 4 KiB header plus packed rows (the benchmark's `users.fdb` is exactly 126,004,096 bytes).
- Results are warm-cache and scoped to this schema/workload; no cold-cache or high-concurrency claims are made.
- The benchmark is reproducible with `bench/run.sh`; the methodology run that produced the locked numbers passed all 11 validators at commit `9c83394` with evidence bound to commit/diff/artifact hashes.

## 2. Why it is faster

### 2.1 O(1) arithmetic lookup instead of B-tree traversal

`mkddb` computes the row address directly:

```text
row_width = 1 status byte + ceil(columns/8) null bitmap + Σ column widths
offset(slot) = 4096 + slot * row_width
offset(id)   = 4096 + (id - 1) * row_width   (integer PRIMARY KEY alias)
```

For the benchmark schema `row_width = 1 + 1 + 8 + 32 + 64 + 4 + 8 + 8 = 126` bytes. Looking up `id = 500000` is `slot = 499999`, `offset = 4096 + 499999*126 = 63,003,970` — one multiply and one add, then one read from the memory-mapped `.fdb` file. No B-tree root-to-leaf page walk, no page split structures, no row directory indirection, no buffer-pool hash lookup, no SQL protocol round-trip. The engine test `TestDirectJumpSingleRead` instruments the reader and asserts exactly **one** row read at the computed offset. `EXPLAIN` prints the same formula.

MySQL's InnoDB stores rows in 16 KiB B-tree pages with page headers, slot directories, variable-length record headers, clustered primary-key ordering, undo/redo, and buffer-pool management. That generality is valuable for MySQL's feature set, but every point lookup pays for it.

### 2.2 Packed fixed-width rows and precomputed column offsets

Every column width and byte offset is fixed at `CREATE TABLE` time, stored in the schema and verified against the `.fdb` header. Encoding/decoding is a direct little-endian read/write at a known offset:

- no per-row field-count/offset parsing or null-list navigation (a tiny fixed bitmap instead),
- no variable-length allocation per field (fixed slots; strict values are zero-padded and oversized values rejected),
- benchmark scan streams contiguous raw bytes through a read-only mmap and decodes only the columns it needs,
- common WHERE predicates are compiled once into a fast evaluator using direct little-endian reads and null-bit checks (no per-row closures/maps/allocations), with the general evaluator as fallback.

This is why a full 1M-row `COUNT(*) WHERE score > 0.5` completes in ~19 ms (~50 million fixed rows/second), compared with 0.56 s for InnoDB.

### 2.3 A WAL designed only for full fixed-row after-images

Writes use one per-table WAL with `BEGIN` / full-row `ROW(slot, bytes)` / `COMMIT` frames and CRC32C checksums:

- commit durability is a WAL write + one `fsync`; applying to `.fdb` happens after the commit in large sequential chunks (up to 4 MiB per `WriteAt`) instead of one syscall per row,
- frame encoding reuses a buffer (no per-row allocations in bulk loads),
- clean close checkpoints `.fdb` and truncates the WAL; crash recovery scans for the last valid commit, ignores uncommitted/incomplete/corrupt tails, and replays full-row after-images,
- the common write path needs no doublewrite buffer, redo log group, buffer pool, or page-based undo architecture; explicit transactions add undo frames + a `txcommit.log` decision record, MVCC snapshot reads use persisted row pre-images (`.hist`), and replication optionally uses the MySQL-protocol binlog — all optional/lightweight relative to a page engine and skipped by `--history off`/workloads that don't need them.

Bulk CSV load uses a streaming simple-CSV parser, direct field encoders into a reused row buffer, one WAL transaction, one fsync, and chunked apply: 1M rows in 0.67 s (~1.5M rows/s) including a 59 MB CSV parse and 126 MB data write, vs 5.55 s for MySQL `LOAD DATA INFILE` in Docker.

### 2.4 Embedded, in-process execution by default (optional wire server)

`mkddb` is a Go library/CLI first, not a required daemon. `mkddb serve` is an optional foreground MySQL wire-protocol server for clients that need TCP; the benchmarked path is embedded/in-process:

- In embedded use there is no TCP/Unix-socket round trip, authentication, connection pool, protocol parsing, or result-set serialization per query. In the benchmark, MySQL's local TCP lookup p50 was ~853 µs while mkddb's in-process prepared lookup was ~2 µs. Connecting through `mkddb serve` adds a local TCP/protocol round trip (still no separate daemon infrastructure).
- Prepared `Prepare("... WHERE id = ?")` caches the parsed statement/plan; each execution evaluates the bind, multiplies, reads.
- No server process required: the CLI starts in ~5.6 ms with ~2.6 MB max RSS. `mkddb serve` runs only when you explicitly start it, in the foreground.
- `cmd/mkddb` has **zero non-stdlib imports** (verified by `go list -deps` in the `dependencies` validator). One statically self-contained binary; no runtime libraries, no CGO, no ORM, no framework. The `go-sql-driver/mysql` dependency is used only by wire integration tests and the benchmark harness, never linked into `cmd/mkddb`.

### 2.5 The benchmark schema needs no secondary index for PK lookups

Because integer primary keys are the physical slot address, point lookups and PK range scans need no secondary structure at all. Only non-integer `PRIMARY KEY`/`UNIQUE` columns get a fixed-width open-addressing hash index (`key bytes + rowid`) for equality lookup. MySQL always builds and maintains a clustered primary-key B-tree and secondary indexes.

## 3. Why it is smaller and cheaper

- **On disk:** `.fdb` is exactly a 4 KiB header plus `row_count * row_width` bytes; the benchmark's 1M-row table is 126,004,096 bytes with no page slack or tree nodes. The entire database directory was 126,005,372 bytes; a fresh MySQL 8.4 dedicated datadir for the same logical data was 469,171,759 bytes (**0.2686×**). Even aside from MySQL's system/redo/undo overhead, our format has no 16 KiB page framing, no B-tree fill-factor waste, no duplicate primary-key storage, and no unused secondary indexes.
- **In memory:** reading is mostly file-backed mmap pages managed by the OS page cache; the process itself needs no large buffer pool. The benchmarked binary is ~3.9 MiB and `mkddb version` max RSS was ~2.6 MiB. A MySQL server has a configured InnoDB buffer pool, per-connection threads, data dictionary caches, and a daemon footprint even when idle.
- **Operationally:** no server install, no service management, and no network exposure in embedded mode; optional `mkddb serve` supports TLS, SQL users/roles/RBAC, and native/built-in/external auth plugins, while remaining plaintext/accept-any by default on loopback unless configured — bind it to loopback/trusted networks. There are no buffer-pool/log tuning parameters; backups can be a file copy after clean close/checkpoint (or a copy while stopped), and the CLI has `backup`/`restore`. **Cost is near zero beyond running one small binary.**
- **Dependency footprint:** `mkddb` uses only the Go standard library; the MySQL driver is not linked into `cmd/mkddb`. SQLite is used only for the methodology's audit ledger (`worldd`), not for `mkddb` data; `go-sql-driver/mysql` is only in wire integration tests and the separate benchmark harness. There are no license fees, no external runtime, and no third-party database libraries linked into `mkddb`.

## 4. Trade-offs and where MySQL is still the right choice

`mkddb` achieves these gains by making deliberate fixed-slot, embedded assumptions:

- **Inline padding for fixed-width strings:** `VARCHAR(n)`/`VARBINARY(n)` reserve exactly `n` bytes inline; short values waste the rest. Text-family columns (`TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/geometry) are fixed-width inline slots; choose explicit `TYPE(n)` widths to avoid large bare defaults (255 TINY*, 65,535 otherwise). They participate in the fixed-width hash/B+tree indexes. For an existing table, `mkddb --db DIR optimize --table T [--apply] [--slack N]` scans live rows and shrinks declared widths (and downcasts integer columns) to the bytes actually used — dry-run by default, rebuilds on `--apply`; see [WIDTH_OPTIMIZE.md](WIDTH_OPTIMIZE.md).
- **Sparse integer IDs and deleted rows waste file space:** `id=1` and `id=10^9` create holes in `.fdb` (empty status slots) because `slot = id - 1`; `DELETE` leaves full-width tombstones. Use dense IDs or a non-integer PK with the hash index, enable `backfill_row=1` (global/`SET GLOBAL`, CLI `--backfill-row`, or per-table `BACKFILL_ROW=1`) to reuse deleted/empty slots on insert (rowid auto-increment IDs may be reused; cursor hint persisted in `.fdb` header bytes `88..95`), or run `TRUNCATEROW [TABLE] t` (CLI `truncaterow`, admin Structure action, `SET GLOBAL truncaterow_on_compact=1` / `compact --truncaterow`) to compact live rows into `0..N-1`, renumber rowid IDs `1..N` with FK remapping, and truncate `.fdb` to `4096 + rows × row_width`. Neither `DELETE` nor plain `COMPACT` shrinks `.fdb`.
- **Custom storage format:** `.fdb`/`.wal`/`.hist` are not InnoDB-compatible files; a literal takeover of an existing MySQL data directory is not supported. Use backup/import tooling for migration.
- **Executable SQL breadth vs full MySQL certification:** syntax recognition is comprehensive (Vitess corpus: 1,614/1,614 valid parsed, 65/65 invalid rejected; 1,518 executed + 27 expected parity errors / 1,614 synthetic execution-smoke cases), differential corpora pass 1,000/1,000 + 243/243 against MySQL 8.4.13, and `mkddb serve` routes the SQL surface over MySQL wire protocol with TLS/auth/RBAC (native/caching_sha2/sha256/clear/auth_socket/x509 plus external PAM/LDAP/Kerberos plugin flows), compression, query attributes/session tracking, optional resultset metadata, cursors, and binlog dump. Remaining gaps: multi-node external MySQL InnoDB Cluster/MySQL Router failover certification and consensus-log persistence across simultaneous cluster restarts (network-transport cross-process Group Replication, cross-process failover tests, and external MySQL 8.4 replication certification pass in `cmd/mysqlreplcert`), full byte-for-byte error-message/warning parity outside the mapped catalog, exact edge-case parity for every collation/date/JSON/decimal corner, per-partition datafiles, real external Router certification, and auth limits (LDAP SASL is PLAIN-only; Kerberos verification is delegated to a verifier command). See [MYSQL_COMPAT_EXTENDED.md](MYSQL_COMPAT_EXTENDED.md), [HANDOFF.md](HANDOFF.md) §7, and [HOW_IT_WORKS.md](HOW_IT_WORKS.md).
- **Maturity/ecosystem:** MySQL has decades of drivers, tools, operational hardening, and ecosystem breadth. `mkddb` targets embedded use and fixed-width-compatible schemas with a broad MySQL-wire surface; it is not a certified universal MySQL replacement.

Good fit for `mkddb`: embedded/edge apps, local caches, event/append stores, fixed-schema read-mostly workloads, dense-ID point lookups, high-speed bulk ingestion, and environments where running a MySQL server is too expensive or unnecessary. Stay with MySQL when you need InnoDB data-directory compatibility, complete MySQL edge-case result semantics, full auth-plugin/ecosystem breadth (e.g. keytab-based GSSAPI, SASL beyond PLAIN, exhaustive error/warning parity), certified multi-node external Group Replication/InnoDB Cluster failover with persisted consensus log, or managed operational features.

## 5. Validate it yourself

Run these commands from the repository root:

```bash
go test ./... -count=1
go run ./cmd/mkbench --root . --out .world/bench/results.json   # or: bench/run.sh; .world/ is gitignored
go run ./cmd/mysqlsyntax --run                                  # external syntax corpus
```

The benchmark compares the same generated CSV and schema against a temporary Docker `mysql:8.4` container (or local MariaDB 11.7.2 fallback), prints all check results, and cleans up the container. See [REPORT.md](REPORT.md) for the methodology workflow and evidence behind the locked results, and [install.md](install.md) for setup and internals.
