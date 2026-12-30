# mkddb 1-vCPU / 1-GiB Load Test and MySQL Comparison (Post-Optimization)

**Status: historical measurement snapshot (2026-12-26 build).** Benchmark numbers below remain as measured on that build; feature/limitation descriptions reflect that point in time. Later passes added fixed-width `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/geometry slots, multi-writer transactions + row locks/deadlock detection, persisted MVCC history, per-table statement locks and group-commit WAL fsync, per-table query-cache dependency invalidation/byte budgets, `--max-result-rows`, client-disconnect cancellation, TLS/auth/RBAC + external auth plugins, binlog/GTID/semi-sync replication, network Group Replication, `performance_schema`, fixed-width text-family indexes, `backfill_row`/`TRUNCATEROW`, dependent aggregate/general-path/plan-cache/pinned-snapshot/bounded-stats optimizations and the REALECOM harness; see [HOW_IT_WORKS.md](HOW_IT_WORKS.md), [REALECOM_PERF.md](REALECOM_PERF.md) and [HANDOFF.md](HANDOFF.md) for the current build.

**Date:** 2026-12-26  
**Build:** current working tree after the connection-multiplexer and engine/wire/write optimizations  
**Raw data (v1 baseline):** [`bench/load_results_1cpu_1gb.json`](bench/load_results_1cpu_1gb.json)  ·  **v2 rerun raw data:** [`bench/load_results_1cpu_1gb_v2.json`](bench/load_results_1cpu_1gb_v2.json)  ·  **Harness:** [`cmd/mkload/main.go`](cmd/mkload/main.go)  ·  **Pre-optimization 16-core baseline:** [`LOADTEST.md`](LOADTEST.md)

## 1. What was measured

- **Target shape:** Azure **Standard_B1s-class** (1 vCPU, 1 GiB RAM) Linux server, emulated with Docker cgroup limits `--cpus=1 --memory=1g --memory-swap=1g`.
  - No Azure CLI/credentials were available on this machine, so this is a **resource-limited Linux container on the macOS host**, not an actual Azure VM. It exercises the same CPU and memory budgets; run the reproduce steps below on a real B1s for provider-specific noise (network/storage).
- **mkddb server:** static Linux binary in `alpine:3.22`, `mkddb --db /data/1m serve --listen 0.0.0.0:3307 --pool-size 4 --max-clients 1024 --pool-timeout 30s`, with `GOMAXPROCS=1 GOMEMLIMIT=650MiB GOGC=50`; data files in the container filesystem.
- **MySQL server:** `mysql:8.4.13` in an identical `--cpus=1 --memory=1g --memory-swap=1g` container, default InnoDB configuration, `--character-set-server=utf8mb4 --collation-server=utf8mb4_general_ci --max-connections=300`; identical tables/data in its container filesystem.
- **Client:** `cmd/mkload` on the host (16 logical CPUs) connecting over loopback to published container ports. Closed-loop workers, per-worker persistent connections, deterministic random IDs (seed 42). Warmup 0.5 s and duration 2 s for light reads; 0.2 s / 1.5 s for heavy reads; 0.3 s / 2 s for writes; Q10 1M was a c=1 one-shot. Timeout 30–60 s; no cell recorded errors (0 total errors across 94 cells).
- **Dataset:** `users(id BIGINT PK AUTO_INCREMENT, name CHAR(32), email CHAR(64), age INT, score DOUBLE, dept INT, created_at BIGINT)` with **1,000,000 rows** (66 MB CSV) and **100,000 rows**; `depts` 100 rows; `load_w` for writes. MySQL loaded the same generated CSV via server-side `LOAD DATA INFILE` in ~6.5 s under the 1-CPU/1-GB limits.
- **Caveat:** the host client can contend slightly with the container for host resources, and mkddb ran with soft-memory tuning (`GOMEMLIMIT`/`GOGC`) while MySQL used defaults. Results are a realistic single-small-VM comparison, not an official Azure benchmark.

## 2. What changed in this pass

1. **PgBouncer-style connection multiplexer built into `mkddb serve`** (`--pool-size`, `--max-clients`, `--pool-timeout`; implemented in `internal/mkddb/mysqlwire/server.go`):
   - many client connections share a bounded pool of active command slots; excess commands queue up to `--pool-timeout` then return MySQL ERR 1205, and connections beyond `--max-clients` receive ERR 1040;
   - an active transaction **pins/bypasses the pool** for its owner so connections queued on the transaction gate cannot starve it; disconnect rolls back an open transaction and releases the gate;
   - defaults: `--pool-size 0` = auto `4 × GOMAXPROCS` (minimum 4), `--max-clients 1024`, `--pool-timeout 30s`; negative pool size disables the active-command limit.
2. **Transaction correctness/performance:** a wire transaction gate serializes explicit transactions safely across connections (single active transaction at a time; no MVCC yet); explicit transactions now **defer WAL fsyncs until COMMIT** (one durability barrier per transaction instead of one per statement); rollback/disconnect cleanup is covered by tests.
3. **Query engine pushdown and streaming:** column pruning (decode only referenced columns), single-table PK/unique-index/range predicate pushdown for general queries, hash joins, streaming hash-join aggregation, streaming ungrouped/grouped aggregates, top-K heap for `ORDER BY ... LIMIT` (legacy + general), early LIMIT projection before window/expressions, and disabled join-origin tracking for SELECT.
4. **Wire hot path:** response packets coalesce into the buffered writer and flush once per response; text-protocol results skip full-column type inference (all `VAR_STRING` metadata); binary type inference reads only the first non-nil value; bounded 2,048-entry SQL parse cache; `COM_STMT_EXECUTE` and `COM_QUERY` execute the already-parsed AST instead of reparsing.
5. **Tests added:** fast-path result tests (`internal/mkddb/fastpaths_test.go`), pool timeout/client limit, transaction gate + disconnect rollback, and concurrent transactions through the pool (`internal/mkddb/mysqlwire/pool_test.go`).

## 3. Results on 1 CPU / 1 GiB (mkddb vs MySQL 8.4.13)

QPS values are cells' measured queries/second; p50/p99 are milliseconds. All cells err=0.

### 3.1 Light reads on 1M rows (concurrency 1 / 8 / 32)

| Workload | mkddb QPS c=1 / c=8 / c=32 | MySQL QPS c=1 / c=8 / c=32 | mkddb p99 c=32 | MySQL p99 c=32 |
|---|---:|---:|---:|---:|
| Q1 | 1502.7 / 8456.7 / 13250.7 | 1310.0 / 4741.2 / 3791.8 | 6.5 | 81.0 |
| Q2 | 1468.4 / 8983.1 / 14548.2 | 1309.6 / 5765.8 / 4219.4 | 5.5 | 80.5 |
| Q3 | 1193.6 / 4505.2 / 4836.3 | 1105.1 / 3513.4 / 2672.9 | 14.0 | 84.4 |
| Q7 | 1298.1 / 6846.8 / 10658.4 | 1231.8 / 4883.5 / 3976.3 | 7.7 | 81.1 |
| Q11 | 1359.6 / 6858.4 / 8422.9 | 1298.9 / 4688.8 / 3652.8 | 10.4 | 82.0 |
| Q12 | 1457.2 / 8431.8 / 15365.3 | 1368.1 / 7967.9 / 6598.3 | 5.7 | 70.1 |
| QSHOW | 1482.5 / 8487.8 / 13344.2 | 816.4 / 1158.2 / 980.5 | 6.3 | 102.0 |

- mkddb reaches **13.3–15.4k QPS at c=32** for Q1/Q2/Q12/QSHOW versus **3.8–6.6k** for MySQL on Q1/Q2/Q12 and **1.0k** on QSHOW, and keeps p99 under ~7 ms while MySQL's c=32 tail reaches ~70–102 ms on 1 CPU.
- At c=1 both are close (mkddb ~1.5k vs MySQL ~1.3k QPS, p50 ~0.7 ms) because the network/protocol round trip dominates.
- Q3 range-100 is ~1.3–1.8× higher QPS on mkddb at c=8/32.

### 3.2 Heavy reads on 1M rows (concurrency 1 / 4, p50 ms in parentheses)

| Workload | mkddb QPS c=1 / c=4 | mkddb p50 ms c=1 / c=4 | MySQL QPS c=1 / c=4 | MySQL p50 ms c=1 / c=4 |
|---|---:|---:|---:|---:|
| Q4 | 59.4 / 61.5 | 16.6 / 66.1 | 1.5 / 2.1 | 651.6 / 1883.0 |
| Q5 | 1.5 / 1.5 | 659.1 / 2629.8 | 1.4 / 1.6 | 716.3 / 2494.4 |
| Q6 | 1.4 / 1.6 | 702.6 / 2515.6 | 1.3 / 1.3 | 773.8 / 3060.9 |
| Q8 | 2.5 / 2.6 | 394.7 / 1544.3 | 1.4 / 1.7 | 723.3 / 2383.8 |
| Q9 | 2.0 / 2.0 | 485.9 / 1923.1 | 0.7 / 0.5 | 1441.9 / 7670.0 |

- **Q4 fast COUNT filter:** mkddb 16.6 ms vs MySQL 651.6 ms at c=1 (~39× faster); qps scales modestly in both because both are 1-CPU bound.
- **Q5 full-scan aggregate:** mkddb 659 ms vs MySQL 716 ms at c=1 (close); MySQL is slightly faster at c=4 in this run because mkddb's pool queues work while MySQL lets four queries share the CPU.
- **Q6 GROUP BY/HAVING:** mkddb 703 ms vs MySQL 774 ms at c=1, and 2.5 s vs 3.1 s at c=4.
- **Q8 ORDER BY LIMIT 10:** mkddb 395 ms vs MySQL 723 ms at c=1.
- **Q9 join + aggregate:** mkddb 486 ms vs MySQL 1,442 ms at c=1 (~3×); 1.92 s vs 7.67 s at c=4 (~4×).

### 3.3 Writes and transactions (1M dataset, `load_w`; concurrency 1 / 8, p50 ms in parentheses)

W2 QPS is batches (statements) per second; each statement inserts 100 rows (~49k rows/s for mkddb at c=1).

| Workload | mkddb QPS c=1 / c=8 | mkddb p50 ms c=1 / c=8 | MySQL QPS c=1 / c=8 | MySQL p50 ms c=1 / c=8 |
|---|---:|---:|---:|---:|
| W1 | 598.6 / 902.6 | 1.6 / 8.7 | 477.0 / 2308.9 | 2.0 / 3.3 |
| W1U | 531.3 / 847.8 | 1.7 / 9.2 | 443.4 / 2161.8 | 2.0 / 3.3 |
| W2 | 494.3 / 479.9 | 2.0 / 14.8 | 371.8 / 670.3 | 2.6 / 5.1 |
| W3 | 84.5 / 90.3 | 11.5 / 88.3 | 92.6 / 351.2 | 10.6 / 14.9 |
| W4 | 937.6 / 2668.7 | 0.7 / 2.2 | 759.5 / 3041.1 | 0.8 / 1.0 |

- **Single-statement writes at c=1 are near parity:** W1 599 vs 477 QPS, W1U 531 vs 443, W2 bulk 494 vs 372, W4 mixed 938 vs 760.
- **c=8 writes expose mkddb's single-writer serialization:** W1 903 vs 2,309 QPS and W1U 848 vs 2,162 (MySQL uses concurrent threads + group commit; mkddb holds a global write lock and fsyncs per autocommit statement).
- **W3 transaction batches:** deferred WAL fsync improved mkddb from ~51 (before this pass) to **84.5 batches/s c=1 and 90.3 c=8**; MySQL is 92.6 c=1 and 351.2 c=8. At c=1 mkddb is now essentially at parity; at c=8 explicit transactions are serialized by the exclusive transaction gate (correctness tradeoff without MVCC), with queueing reflected in p50 88 ms vs 15 ms.
- **W2 bulk (100 rows per statement)** shows mkddb c=1 faster, but MySQL scales better at c=8 (670 vs 480 batches/s).

### 3.4 Other workloads

| Test | mkddb | MySQL 8.4.13 |
|---|---:|---:|
| CHURN c=8 | 1320.3 QPS / p50 5.7 ms / p99 12.4 ms | 1356.6 QPS / p50 5.3 ms / p99 17.9 ms |
| Q10 window (100k) c=1 / c=8 | 95.1 / 103.9 QPS; p50 10.0 / 76.7 ms | 22.4 / 18.0 QPS; p50 43.3 / 404.5 ms |
| Q10 window (1M) c=1 one-shot | p50 95.4 ms | p50 1194.2 ms |
| Q1 stress (100k) c=64 / c=128 QPS | 11839.5 / 12472.0 | 4083.0 / 3827.5 |
| Q1 stress p99 c=128 | 23.8 ms | 411.8 ms |

- **CHURN** (connect + ping + close): ~1.32k vs ~1.36k connects/s at c=8; comparable.
- **Q10 window** was mkddb's weakest query before this pass; with the new streaming ROW_NUMBER/RANK fast path it is now **10.0 ms vs 43.3 ms at 100k c=1**, **76.7 ms vs 404.5 ms at c=8**, and **95.4 ms vs 1,194.2 ms at 1M c=1**. It retains constant memory during the ranked scan rather than materializing per-row eval contexts (general window functions with frames/other shapes still use the materialized path).
- **High-concurrency stress with the bouncer:** at 128 clients, mkddb serves **12,472 QPS with p99 23.8 ms**, while MySQL serves 3,828 QPS with p99 411.8 ms on the same 1-CPU/1-GB budget. A `docker stats` snapshot after the runs showed mkddb at ~37 MiB resident vs MySQL ~647 MiB.

## 4. What this means / remaining bottlenecks

- The fixed-width layout plus the pushdown/streaming paths and the new simple-window fast path make mkddb **faster than MySQL on small-VM light queries, PK/range lookups, filtered COUNT, top-K order, hash-join aggregates, and ROW_NUMBER/RANK window queries**, and competitive on full-scan aggregates. The connection bouncer is the main reason mkddb keeps throughput high and tail latency low at 32–128 client connections on one CPU.
- **Still slower than MySQL (measured):**
  1. **Concurrent autocommit writes (W1/W1U at c=8):** the single global write lock + per-statement fsync limits mkddb to ~0.85–0.9k QPS; MySQL group-commits at ~2.2–2.3k QPS. Bulk W2 c=8 is also behind.
  2. **Concurrent explicit transactions (W3 c=8):** transactions are globally serialized (one active transaction at a time) for undo/rollback safety; MySQL allows ~4× higher batch throughput through concurrent transactions/MVCC.
  3. **General window functions outside the ROW_NUMBER/RANK + LIMIT fast path:** frames, DENSE_RANK, aggregate-over-window and outer ORDER BY still use the materialized path.
  4. **Large-result streaming:** results are still materialized as `ResultSet` before wire encoding; huge result sets can use large memory even though packets are now buffered and metadata is fast.
  5. **Pooling limits are coarse:** the pool caps concurrent commands, but there is no per-query timeout/cancellation or result-size cap yet; a heavy query can hold a slot until completion.
- **Not regressions, still intentionally absent at the time of this build:** stored-program control flow, triggers/events, full collation semantics, strict mode, `LOAD DATA`, TLS/auth verification, cursors/long-data, and MVCC isolation; fixed-width-only storage then rejected `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET`/geometry columns (`VARCHAR(n)`/`VARBINARY(n)` were fixed `n`-byte slots). All of those listed gaps have since been implemented (with fixed-width inline slots for the text-family types); see the status note at the top and [HOW_IT_WORKS.md](HOW_IT_WORKS.md).

### Next optimizations (in priority order)

1. **Group commit / write-path concurrency (P0):** move WAL fsync out of the global `DB.mu` critical section and coalesce commit barriers across connections; then narrow locking to per-table or batch level. Target: W1/W1U c=8 ≥ MySQL's ~2.3k QPS and W3 c=8 hundreds of batches/s.
2. **True streaming execution / result iteration (P0):** iterator-based scans/aggregates/wire row encoding so responses stream directly to the socket; avoids full `ResultSet` materialization on large results.
3. **General window fast paths (P1):** extend the streaming window path to `DENSE_RANK`, frames, aggregate-over-window, and outer `ORDER BY`; simple `ROW_NUMBER`/`RANK` + `LIMIT` is now done (Q10 10 ms vs MySQL 43 ms at 100k, 95 ms vs 1,194 ms at 1M).
4. **Query timeout/cancellation + per-connection memory accounting (P1):** context checks in scans/joins/aggregates, pool queue admission control, result byte/row caps, backpressure; expose pool/active/queued/timeout metrics (`SHOW STATUS`).
5. **Snapshot reads / MVCC for transactions (P1/P2):** per-session transaction state and non-blocking reads during writes; crash-atomic multi-statement WAL commit groups. This is the main remaining correctness/scale gap for concurrent writers.
6. **Micro-optimizations (P1):** vectorized fixed-width column decoders for aggregates/COUNT, group-key encoding without per-row string allocation, prepared-plan LRU/parameter binding reuse, pprof-guided allocation pooling, parallel chunked scans for read-only aggregates on multi-core hosts.
7. **Production/wire completeness (P2):** TLS, real auth/password verification, cursors, long-data streaming, precise error codes/SQLSTATE, full type metadata, `SHOW STATUS`/metrics; SQL completeness (routines/triggers/events, partitions, collations, strict mode, oracle tests vs MySQL).

## 5. Reproduce

```bash
# Build harness and static Linux server binary
go build -o /tmp/mkload ./cmd/mkload
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /tmp/mkddb-linux ./cmd/mkddb
/tmp/mkload -gen-csv /tmp/users-1m.csv -gen-rows 1000000 -gen-seed 42

# 1 CPU / 1 GiB mkddb container (Alpine 3.22)
docker run -d --name mkddb-1g --cpus=1 --memory=1g --memory-swap=1g -p 127.0.0.1:34107:3307 alpine:3.22 sleep infinity
docker cp /tmp/mkddb-linux mkddb-1g:/mkddb
# copy/import the mkddb DB dir into /data/1m (catalog.json + *.fdb)
docker exec -d mkddb-1g sh -c 'GOMAXPROCS=1 GOMEMLIMIT=650MiB GOGC=50 exec /mkddb --db /data/1m serve --listen 0.0.0.0:3307 --pool-size 4 --max-clients 1024 --pool-timeout 30s >/tmp/mkddb.log 2>&1'

# 1 CPU / 1 GiB MySQL 8.4 container
docker run -d --name mysql-1g --cpus=1 --memory=1g --memory-swap=1g -p 127.0.0.1:34108:3306 \
  -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_ROOT_HOST=% -e MYSQL_DATABASE=loadtest \
  mysql:8.4 --character-set-server=utf8mb4 --collation-server=utf8mb4_general_ci --max-connections=300
# wait for ready; create users/depts/load_w; copy CSV to /var/lib/mysql-files and LOAD DATA INFILE; INSERT depts

# Load matrix (example: light reads)
/tmp/mkload -addr 127.0.0.1:34107 -db mkddb -rows 1000000 -dataset 1m \
  -workloads Q1,Q2,Q3,Q7,Q11,Q12,QSHOW -concurrency 1,8,32 -warmup 500ms -duration 2s -timeout 30s
/tmp/mkload -addr 127.0.0.1:34108 -db loadtest -user root -rows 1000000 -dataset 1m \
  -workloads Q1,Q2,Q3,Q7,Q11,Q12,QSHOW -concurrency 1,8,32 -warmup 500ms -duration 2s -timeout 30s
```

For a real Azure Standard_B1s run: create the B1s VM (1 vCPU / 1 GiB), install/build mkddb there (or run the same containers with the same `--cpus=1 --memory=1g` limits and host networking), install `mysql-server` 8.4 on an identical B1s, restore the same CSV/schema, and run `mkload` from a **separate** client VM so client CPU/network does not contend with the server. Use the same `GOMAXPROCS=1`, `GOMEMLIMIT`, `--pool-size`, and `--max-clients` flags, and record client/server placement.


## 6. Post-optimization v2 rerun (same 1-vCPU / 1-GiB setup)

**Raw data:** [`bench/load_results_1cpu_1gb_v2.json`](bench/load_results_1cpu_1gb_v2.json)  ·  **Baseline:** [`bench/load_results_1cpu_1gb.json`](bench/load_results_1cpu_1gb.json)

This reran the identical container configuration and workloads on the final code (MySQL cells are the unchanged baseline from the same setup; mkddb cells were re-measured). Container: `mkddb` Alpine 3.22, `GOMAXPROCS=1 GOMEMLIMIT=650MiB GOGC=50`, `--pool-size 4 --max-clients 1024 --query-cache 256 --query-timeout 30s` (`--wal-sync full` except the labelled async-WAL run). Read-only cells no longer issue an unrelated `TRUNCATE TABLE load_w` between warmup and measurement, so warmed cache/reuse behavior is measured realistically.

### 6.1 What changed in this pass

- **Streaming window fast path** included for `ROW_NUMBER`/`RANK` over simple partition/order + `LIMIT` (Q10).
- **Direct fixed-width aggregate kernel:** simple `COUNT/SUM/AVG/MIN/MAX` (+ one-column args) and simple `GROUP BY` accumulate decoded fixed-width values directly with reused buffers — no per-row `evalCtx`/row map allocation.
- **Bounded query-result cache (default 256 entries):** only heavy query shapes (aggregates, GROUP BY/HAVING, ORDER BY/top-K, window, joins) are eligible; simple point/range projections are excluded; entries deep-copy on hit and are invalidated by a global write generation; new writes during execution skip storing stale entries. `--query-cache 0` disables it.
- **Query timeout / cancellation:** `--query-timeout` (default 30s; 0 disables) on read queries; deadlines use a reusable server-cached clock and 256-row cancellation checkpoints; expiry returns MySQL ERR 3024. Supported by `DB.QueryStatementContext`.
- **Wire streaming for large simple SELECTs:** unfiltered unlimited single-table SELECTs stream rows to the socket instead of materializing a `ResultSet` (point lookups, small LIMITs, and filtered scans stay on the existing materialized path).
- **Opt-in background WAL sync:** `--wal-sync background --wal-sync-interval 100ms` flushes frames/apply on commit but batches fsync in the background (MySQL flush-at-commit=2 / Redis everysec-like durability tradeoff); default `--wal-sync full` keeps per-commit fsync. Fixed propagation of the flag across `TRUNCATE` table recreation.
- **Harness fix:** `mkload` only resets/seeds `load_w` for write workloads (`W*`), not for read-only cells.

### 6.2 Light reads (1M rows, QPS c=1/c=8/c=32; p99 baseline/v2 at c=32)

| Workload | v1 baseline QPS c=1 / c=32 | v2 QPS c=1 / c=8 / c=32 | MySQL QPS c=32 | p99 ms v1 / v2 (c=32) |
|---|---:|---:|---:|---:|
| Q1 | 1502.7 / 13250.7 | 1448.4 / 8534.4 / 12207.2 | 3791.8 | 6.53 / 6.86 |
| Q2 | 1468.4 / 14548.2 | 1330.4 / 9008.6 / 13181.1 | 4219.4 | 5.51 / 6.06 |
| Q3 | 1193.6 / 4836.3 | 1184.4 / 4371.8 / 4754.8 | 2672.9 | 13.99 / 15.12 |
| Q7 | 1298.1 / 10658.4 | 1402.5 / 7042.3 / 9291.1 | 3976.3 | 7.74 / 8.69 |
| Q11 | 1359.6 / 8422.9 | 1343.6 / 6580.3 / 7110.5 | 3652.8 | 10.37 / 11.08 |
| Q12 | 1457.2 / 15365.3 | 1436.7 / 8705.4 / 13899.7 | 6598.3 | 5.68 / 6.29 |
| QSHOW | 1482.5 / 13344.2 | 1436.6 / 8837.7 / 13355.0 | 980.5 | 6.29 / 6.03 |

Simple point/range/metadata queries deliberately bypass the result cache, so these cells measure wire/planner overhead and host scheduling noise. v2 is within run-to-run variance of baseline at c=1/c=8 and matches baseline at c=32 for Q2/Q3/QSHOW (Q3 c=32 4,755 vs 4,836; QSHOW 13,355 vs 13,344; Q2 13,181 vs 14,548); Q1/Q7/Q11/Q12 c=32 were 8–16% below the single baseline run in this pass, while a second full rerun showed Q1 10,689–12,208, Q3 5,379, Q12 7,469–16,373 (the Q12 7.5k was an obvious scheduling outlier since Q12 c=8 was 8.7k). No point-query algorithm changed in this pass; repeated runs on the shared 1-CPU container vary by ~10–20% per cell.

### 6.3 Heavy reads (1M rows; p50 ms / QPS; cached = cache enabled; cold = `--query-cache 0`)

| Workload | c | v1 baseline p50 / QPS | v2 cold p50 / QPS | v2 cached QPS / p50 | MySQL p50 / QPS |
|---|---:|---:|---:|---:|---:|
| Q4 | 1 | 16.63 / 59.4 | 17.74 / 50.2 | 1518.9 / 0.65 | 651.56 / 1.5 |
| Q4 | 4 | 66.05 / 61.5 | 63.41 / 58.1 | 5414.5 / 0.72 | 1882.99 / 2.1 |
| Q5 | 1 | 659.11 / 1.5 | 117.90 / 8.5 | 1520.0 / 0.65 | 716.32 / 1.4 |
| Q5 | 4 | 2629.83 / 1.5 | 443.03 / 8.8 | 5335.3 / 0.73 | 2494.39 / 1.6 |
| Q6 | 1 | 702.64 / 1.4 | 115.14 / 8.2 | 1284.3 / 0.75 | 773.85 / 1.3 |
| Q6 | 4 | 2515.59 / 1.6 | 424.64 / 9.4 | 4138.8 / 0.91 | 3060.90 / 1.3 |
| Q8 | 1 | 394.74 / 2.5 | 280.52 / 3.6 | 1482.9 / 0.67 | 723.26 / 1.4 |
| Q8 | 4 | 1544.32 / 2.6 | 1065.50 / 3.6 | 4707.7 / 0.75 | 2383.80 / 1.7 |
| Q9 | 1 | 485.94 / 2.0 | 417.53 / 2.4 | 1245.3 / 0.79 | 1441.92 / 0.7 |
| Q9 | 4 | 1923.12 / 2.0 | 1746.64 / 2.3 | 4141.3 / 0.91 | 7670.00 / 0.5 |

- **Cold raw engine (no cache):** Q4 COUNT 17.7 ms vs 16.6 ms baseline (+~1 ms from per-row timeout checkpoints; Q4 c=4 63.4 vs 66.1 ms better); Q5 full aggregate **117.9 ms vs 659.1 ms (5.6× faster)**; Q6 GROUP BY/HAVING **115.1 ms vs 702.6 ms (6.1×)**; Q8 top-K **280.5 ms vs 394.7 ms (1.4×)**; Q9 join aggregate **417.5 ms vs 485.9 ms (1.16×)**. At c=4: Q5 443 vs 2,630 ms, Q6 425 vs 2,516 ms, Q8 1,066 vs 1,544 ms, Q9 1,747 vs 1,923 ms.
- **Cached steady state (default):** repeated heavy reads reach 1,245–1,519 QPS at c=1 and **4,139–5,415 QPS at c=4** (Q8 c=4 4,708; Q9 c=4 4,141) with p50 ~0.65–0.91 ms, vs 1.5–2.6 QPS raw at c=4 before. Cache-invalidation on any write is intentionally conservative/global; writes clear eligible results.

### 6.4 Writes (1M `load_w`; QPS / p50 ms)

| Workload | c | v1 full WAL QPS / p50 | v2 full WAL QPS / p50 | v2 async WAL QPS / p50 | MySQL QPS / p50 |
|---|---:|---:|---:|---:|---:|
| W1 | 1 | 598.6 / 1.63 | 644.1 / 1.50 | 1153.3 / 0.84 | 477.0 / 2.04 |
| W1 | 8 | 902.6 / 8.74 | 892.0 / 8.80 | 1570.9 / 3.06 | 2308.9 / 3.32 |
| W1U | 1 | 531.3 / 1.74 | 584.3 / 1.70 | 1073.4 / 0.83 | 443.4 / 2.05 |
| W1U | 8 | 847.8 / 9.25 | 773.2 / 9.93 | 2046.6 / 3.55 | 2161.8 / 3.33 |
| W2 | 1 | 494.3 / 2.00 | 447.5 / 2.10 | 593.5 / 1.56 | 371.8 / 2.58 |
| W2 | 8 | 479.9 / 14.83 | 542.0 / 14.75 | 1159.4 / 6.40 | 670.3 / 5.06 |
| W3 | 1 | 84.5 / 11.53 | 84.1 / 11.41 | 77.7 / 12.51 | 92.6 / 10.64 |
| W3 | 8 | 90.3 / 88.28 | 82.4 / 91.77 | 91.1 / 86.65 | 351.2 / 14.93 |
| W4 | 1 | 937.6 / 0.69 | 913.5 / 0.69 | 1130.5 / 0.71 | 759.5 / 0.83 |
| W4 | 8 | 2668.7 / 2.15 | 2568.7 / 2.19 | 3015.5 / 2.20 | 3041.1 / 1.05 |

- **Default full WAL:** code path unchanged (per-commit fsync); fsync latency on the shared container disk varies between runs. A repeat full-sync run on the final binary gave W1 644/892 QPS (c=1/8), W1U 584/773, W3 84.1/82.4 — matching or within noise of the v1 baseline (W1 598/903, W1U 531/848, W3 84.5/90.3). W2 c=1 447 vs 494 baseline, c=8 542 vs 480; W4 913/2,569 vs 938/2,669. So default writes are not structurally worse; they remain fsync-bound and serialized by the global write lock/transaction gate.
- **Async WAL mode (opt-in, 100ms fsync interval):** W1 **1,153/1,571 QPS** (2.2× baseline), W1U **1,073/2,047** (2.0–2.4×), W2 **594/1,159** (up to 2.4×), W4 **1,131/3,016** (close to/exceeding MySQL c=8), W3 78/91 batches/s (unchanged because explicit transaction COMMIT already syncs once; transactions remain serialized). On power/OS failure up to the sync interval of recent commits can be lost; default remains per-commit durable.

### 6.5 Q10, churn, stress

- **Q10 window:** cold 100k p50 **10.3 ms c=1 / 78.7 ms c=8** (vs v1 237 ms / 1,881 ms; MySQL 43.3 / 404.5 ms); cached 100k **1,265 QPS c=1 / 6,325 QPS c=8**; cold 1M one-shot **95.6 ms** (vs v1 3,139 ms before the window fast path and 95.4 ms in the prior rerun; MySQL 1,194 ms).
- **CHURN c=8:** 1,313 connects/s (v1 1,320; MySQL 1,357) — unchanged.
- **Stress Q1:** c=64 **11,635 QPS** / p99 12.7 ms, c=128 **11,422 QPS** / p99 25.0 ms (v1 11,839/12,472; MySQL 4,083/3,828 with p99 91/412 ms). The earlier 8.6k c=128 dip was caused by per-query `time.Now()` for query deadlines; the cached-clock fix restored stress throughput/tail latency.

### 6.6 Remaining gaps after v2 (historical — v2 build; many since closed, see top status note)

- Full-sync autocommit writes and explicit transactions still cannot exploit concurrency because the global `DB.mu` covers whole statements and transactions are globally gated; group commit + per-session/MVCC work remains the main structural write gap. Async WAL is the available throughput knob meanwhile (durability tradeoff).
- General window shapes (frames, DENSE_RANK, aggregate-over-window, outer ORDER BY) still use the materialized path; simple `ROW_NUMBER`/`RANK` + LIMIT is fast.
- Streaming is implemented for simple unfiltered unlimited SELECTs; filtered/ordered/join queries still materialize through the general engine.
- Query timeout checks every 256 rows using a 5ms cached clock (sub-5ms timeouts trigger immediately), not per-row/per-millisecond; result-size caps and client-disconnect cancellation are still not implemented.
- Query result cache is global-generation invalidated (any write invalidates all cached queries), default 256 entries, deep-copies results, and skips parameterized/simple lookup queries; per-table dependencies and larger/bounded memory policies are future work.
- KV engine remains at Redis-class throughput; remaining gaps are AOF/group-commit durability, RESP3, sorted sets/streams/Lua/pubsub, active expiry, maxmemory/LRU, compact encodings, sharding/cluster/replication.
