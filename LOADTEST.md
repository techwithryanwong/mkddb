# mkddb Load Test Report

**Status: historical pre-optimization baseline snapshot (2026-12-26 build)** — kept for before/after comparison. The measured numbers below are for that build; the limitations in §5–§6 describe that baseline and many were implemented in later passes (connection multiplexer, pushdown/streaming, hash joins, fixed-width text-family types, multi-writer transactions/MVCC/row locks, group commit, aggregation/query cache, timeouts/cancellation, replication/HA, TLS/auth, etc.). For current capabilities see [HOW_IT_WORKS.md](HOW_IT_WORKS.md) and [HANDOFF.md](HANDOFF.md); for the post-optimization 1-vCPU/1-GiB comparison see [`LOADTEST_1CPU_1GB.md`](LOADTEST_1CPU_1GB.md).

**Date:** 2026-12-26  
**Scope:** Pre-optimization baseline (current working tree at the time, fixed-width-only `mkddb`, MySQL wire server), measured before the connection-multiplexer and engine/wire/write optimization pass on the 16-core host.  
**Post-optimization 1-vCPU/1-GiB Azure-B1s-class report (mkddb vs MySQL 8.4):** [`LOADTEST_1CPU_1GB.md`](LOADTEST_1CPU_1GB.md)  ·  [`bench/load_results_1cpu_1gb.json`](bench/load_results_1cpu_1gb.json)  
**Raw data:** [`bench/load_results.json`](bench/load_results.json)  ·  **Harness:** [`cmd/mkload/main.go`](cmd/mkload/main.go)

## 1. Environment and methodology

- **Host:** macOS 14.6.1 (Darwin 23.6.0 x86_64), Intel Core i7-10700K (8-core / 16 logical CPUs), 76 GiB RAM, `go1.26.3`.
- **Server:** `mkddb --db <tempdir> serve --listen 127.0.0.1:<port>` (plaintext loopback, any-username/password auth, single process).
- **Client:** `cmd/mkload` using `go-sql-driver/mysql` on the **same host** as the server. Closed-loop worker model: each worker owns one persistent connection (except CHURN) and issues queries back-to-back until a fixed deadline. Warmup 0.5 s, measured duration 2 s per cell unless noted; per-query timeout 20–60 s; random IDs are deterministic per worker. Server RSS and `ps` CPU (`%CPU` can exceed 100% because it aggregates threads) were sampled every 300 ms.
- **Datasets:** `users` table `(id BIGINT PK AUTO_INCREMENT, name CHAR(32), email CHAR(64), age INT, score DOUBLE, dept INT, created_at BIGINT)` — 1,000,000 rows (66 MB CSV, 136 MB DB dir) and 100,000 rows (6.5 MB CSV, 12 MB DB dir); `depts` 100 rows; `load_w` for write workloads. Data generated deterministically (seed 42) and imported with `mkddb import`.
- **Fairness caveat:** client and server contend for the same 16 logical CPUs; absolute ceilings include client CPU. `ps %CPU` is a multi-thread aggregate. Results are directionally useful and internally comparable; they are not a claim about a different host or a tuned MySQL server.

### Reproduce

```bash
go build -o /tmp/mkddb ./cmd/mkddb
go build -o /tmp/mkload ./cmd/mkload
/tmp/mkload -gen-csv /tmp/users_1m.csv -gen-rows 1000000 -gen-seed 42
/tmp/mkddb --db /tmp/mkddb-loadtest-1m --exec \
  "CREATE TABLE users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32), email CHAR(64), age INT, score DOUBLE, dept INT, created_at BIGINT)"
/tmp/mkddb --db /tmp/mkddb-loadtest-1m import --table users --file /tmp/users_1m.csv
/tmp/mkddb --db /tmp/mkddb-loadtest-1m serve --listen 127.0.0.1:33071 &
SERVER_PID=$!
/tmp/mkload -addr 127.0.0.1:33071 -db mkddb -rows 1000000 -dataset 1m \
  -workloads Q1,Q2,Q3,Q4,Q12,QSHOW -concurrency 1,4,8,16,32 \
  -warmup 0.5s -duration 2s -timeout 20s -server-pid "$SERVER_PID" -out /tmp/load.json
```

## 2. Executive summary — how much load can it take right now?

- **Fast persistent read path (1M rows, loopback wire):**
  - PK point lookups (`Q1` text / `Q2` prepared): **~10.5k / 12.4k QPS at 1 client**, rising to **~40–42k QPS at 32–64 clients** (p99 ~1.3–2.9 ms); scaling flattens around ~40k QPS with CPU/same-host contention.
  - Metadata/trivial selects (`Q12`, `QSHOW`): **~13k QPS at 1 client → ~37–49k QPS at 16–32 clients**.
  - PK range scan 100 rows (`Q3`): **~1.45k QPS at 1 → ~2.6–2.8k QPS plateau** (latency grows to p50 ~11 ms at 32 clients).
  - Fast `COUNT(*) WHERE score > 0.5` (`Q4`): **64 QPS at 1 client → peaks ~350 QPS at 8 clients** (p50 ~21 ms, p99 ~43 ms), then **degrades** to ~322 QPS at 16 and ~231 QPS at 32 as CPU oversubscribes (p99 ~161–241 ms). Not safe to scale linearly with clients.
- **General relational/analytical path:**
  - At 100k rows: aggregate `Q5`/grouping `Q6` **~10 QPS at 1 → ~24/34 QPS at 8 clients** (p50 ~98/91 ms → ~328/238 ms; RSS up to ~922 MB). Top-N sort `Q8` **5.7→18.8 QPS**; window `Q10` **4.5→12.6 QPS**; common expression+PK queries `Q7/Q11` **15.5→44 QPS** (63–64 ms p50 at 1).
  - At 1M rows, one-shot at c=1: `Q5` **1.18 s (0.8 QPS)**, `Q6` **1.29 s (0.8 QPS)**, `Q8` **2.58 s (0.4 QPS)**, `Q10` **2.51 s (0.4 QPS)**, `Q7/Q11` **~0.61–0.62 s (1.6 QPS)**; server RSS reaches **844–1,329 MB**.
  - Join+aggregate `Q9` on 100k × 100 depts: **6.05 s per query (0.2 QPS at c=1)** due O(N×M) nested-loop join; it was not run at 1M because extrapolation is ~60 s/query. This path is not usable as an interactive or concurrent analytical engine yet.
- **Writes (1M server, `load_w`):** **~50 statements/s independent of concurrency** (1 client: 51 QPS, p50 19 ms; 4 clients: 49 QPS, p50 78 ms; 8 clients: 51 QPS, p50 153 ms). Latency rises linearly because writes serialize on the global DB lock and each statement commits/fsyncs its per-table WAL. A 100-row multi-row `INSERT` statement (`W2`) runs ~49–51 statements/s = **~4.9–5.1k rows/s**, with the same latency scaling. Transactions do **not** amortize fsync: `BEGIN; 10×INSERT; COMMIT` is ~5.2 batches/s (~52 inserts/s) at c=1 (p50 190 ms), ~5.1 batches/s at c=8 (p50 1.5 s); rollback batches are ~4.5–5/s. Mixed 80/20 reads+writes (`W4`) is capped near **~250–264 iterations/s** (~50 writes/s + ~200 reads/s) at all tested concurrency.
- **Connection churn:** **~2.2k connects/s at 1 client, ~3.9k at 4, ~3.95k at 8 (retry), ~4.2k at 16**. One c=8 attempt hit six `dial tcp i/o timeout` errors after ~7.7k rapid connections in the prior 2 s cell (likely ephemeral-port/TIME_WAIT pressure from the same-host churn client); after recovery, c=8 retried cleanly. Long-lived pooled connections are stable; very high connect/close churn is not hardened.
- **Memory risk:** server RSS stayed at ~146–155 MB after fast read matrices, but jumped to **~886 MB** for a single 1M-row expression query (`Q7/Q11`), **~923–945 MB** after 100k general-engine concurrency, and **~1.33–1.35 GB** after 1M window/rollback loads. RSS did not drop quickly after load. There are no connection, result-size, query-timeout, or memory budgets today, so concurrent heavy clients can trigger big latency spikes/OOM risk.

## 3. Measured results

### 3.1 Fast reads and metadata (1M rows)

| Workload | c=1 QPS (p50/p99 ms) | c=4 QPS (p50/p99 ms) | c=8 QPS (p50/p99 ms) | c=16 QPS (p50/p99 ms) | c=32 QPS (p50/p99 ms) | c=64 QPS (p50/p99 ms) |
|---|---|---|---|---|---|---|
| `Q1` text PK lookup | 10,498 (0.08/0.18) | 31,487 (0.12/0.26) | 33,003 (0.23/0.48) | 36,041 (0.40/0.85) | 42,529 (0.71/1.32) | 41,520 (1.44/2.59) |
| `Q2` prepared PK lookup | 12,378 (0.08/0.12) | 32,514 (0.11/0.24) | 32,774 (0.24/0.43) | 37,805 (0.38/0.74) | 39,909 (0.73/1.38) | 37,513 (1.60/2.90) |
| `Q3` PK range 100 rows | 1,450 (0.65/1.16) | 2,519 (1.51/2.63) | 2,614 (3.02/4.78) | 2,804 (5.61/7.84) | 2,732 (11.29/15.40) | — |
| `Q4` fast COUNT filter | 64.1 (15.27/18.73) | 155.7 (25.49/39.75) | **350.4 (20.68/42.51)** | 322.1 (38.72/161.33) | 231.0 (134.84/240.78) | — |
| `Q12` `SELECT VERSION()` | 13,571 (0.07/0.14) | 39,625 (0.09/0.19) | 38,027 (0.20/0.35) | 45,699 (0.32/0.61) | 49,321 (0.62/1.10) | — |
| `QSHOW` `SHOW TABLES` | 12,941 (0.07/0.12) | 30,151 (0.12/0.23) | 31,040 (0.24/0.43) | 36,473 (0.41/0.75) | 36,642 (0.83/1.43) | — |

Errors: **0** in all fast-read cells. Server RSS: ~73→155 MB. Server `ps` CPU reached 3.9× (Q1), 3.5× (Q2), 14.3–14.7× logical-core-equivalent (Q4 at c16/32, overload).

### 3.2 General analytical / expression reads (100k and 1M rows)

| Workload | 100k c=1 QPS (p50 ms) | 100k c=4 QPS (p50 ms) | 100k c=8 QPS (p50 ms) | 1M c=1 one-shot |
|---|---|---|---|---|
| `Q5` aggregate full scan | 10.0 (98.8) | 22.4 (175.1) | 24.0 (328.1) | **1.18 s**, 0.8 QPS (RSS ~844 MB) |
| `Q6` GROUP BY / HAVING | 10.8 (91.4) | 29.4 (133.8) | 33.6 (237.7) | **1.29 s**, 0.8 QPS (RSS ~855 MB) |
| `Q7` expression + PK predicate | 15.5 (63.8) | 44.2 (88.9) | — | **620 ms**, 1.6 QPS (RSS ~865 MB) |
| `Q8` ORDER BY LIMIT 10 | 5.7 (174.4) | 18.8 (212.2) | — | **2.58 s**, 0.4 QPS (RSS ~935 MB) |
| `Q9` join + aggregate (100 depts) | **0.2 (6,055 ms)** | — | — | not run (~10× conclusive worse; estimate ~60 s) |
| `Q10` window ROW_NUMBER | 4.5 (210.1) | 12.6 (310.9) | — | **2.51 s**, 0.4 QPS (RSS ~1,329 MB) |
| `Q11` scalars + PK predicate | 15.5 (64.2) | 43.2 (90.06) | — | **605 ms**, 1.6 QPS (RSS ~865 MB) |

Errors: **0** at these durations; latency inflates under concurrency while RSS rises (100k aggregate matrix reached ~922–945 MB; Q10 1M hit ~1.33 GB). `Q7/Q11` demonstrate the general-engine fallback trap: a PK predicate no longer uses direct slot lookup when a SELECT expression is present (620 ms vs 0.08 ms for Q2 — ~7,500× slower) and it allocates hundreds of MB.

### 3.3 Writes and transactions (1M server, `load_w`)

| Workload | c=1 QPS (p50 ms) | c=4 QPS (p50 ms) | c=8 QPS (p50 ms) |
|---|---|---|---|
| `W1` single-row INSERT autocommit | 51.1 (19.0) | 48.7 (77.9) | 51.2 (153.4) |
| `W1U` point UPDATE | 52.2 (19.4) | 49.8 (76.6) | 49.7 (155.7) |
| `W2` multi-row INSERT 100 rows | 48.9 stmt/s (20.1) ≈ 4.9k rows/s | 49.2 (78.2) | 51.4 (156.3) ≈ 5.1k rows/s |
| `W3` BEGIN + 10 INSERT + COMMIT | 5.2 batches/s (190.1) ≈ 52 rows/s | 4.9 (829.0) | 5.1 (1,509.1) |
| `W3R` BEGIN + 10 INSERT + ROLLBACK | 4.5 (214.0) | 5.0 (789.4) | 4.6 (1,706.9) |
| `W4` mixed 80% read / 20% write | 249.5 (0.15 p50, p95 19.9) | 264.4 (18.9 p50, p95 39.4) | 256.3 (19.3 p50, p95 96.2) |

Errors: **0**. CPU stayed low (~9–21% `ps` aggregate) while latency stacked up linearly: **fsync/global write lock, not CPU, is the write ceiling**. Each transaction statement still commits its own WAL + fsync, so `W3` only amortizes statement setup, not durability.

### 3.4 Connection churn

| Concurrency | Connect+ping+close QPS | Errors | p50 / p99 ms |
|---|---:|---:|---|
| 1 | 2,237 | 0 | 0.42 / 0.71 |
| 4 | 3,870 | 0 | 0.96 / 1.53 |
| 8 (first run) | 1.0 | 6 dial i/o timeouts (p95 6.7 s) | — |
| 8 (retry after recovery) | 3,950 | 0 | 1.84 / 3.63 |
| 16 | 4,213 | 0 | 3.34 / 12.92 |

The c=8 timeout event occurred immediately after 7,742 rapid connect/close cycles in 2 s; likely same-host ephemeral port/TIME_WAIT pressure. Pooled connections are much safer than reconnect churn.

## 4. Bottleneck diagnosis (mapped to code)

1. **General relational engine falls off all fast paths and fully materializes.** `evalTableName` decodes every column of every row, builds `[][]any`, predicates evaluate AST per row, joins are nested loops, aggregates/groups/windows hold all rows/maps, and `LIMIT` runs after processing. `Q7/Q11` prove PK queries with expressions lose direct slot math; `Q5/Q6/Q8/Q10` prove full-scan memory/CPU costs; `Q9` proves nested-loop join explosion.
2. **Wire result path is per-packet flushed and fully materialized.** `writePacket` calls `bufio.Writer.Flush()` for every packet/row; `writeTextResultSet`/`writeBinaryResultSet` first scan all rows via `inferColumns` and hold the whole `ResultSet`. Large scans and high QPS pay avoidable syscall/alloc/CPU cost.
3. **Double parsing / no plan reuse on the wire.** `handleQuery` parses SQL for routing and then `DB.QueryParams/ExecParams` parses it again; prepared `COM_STMT_EXECUTE` reparses `st.sql` on each execution instead of using a cached parsed plan. Point lookups are CPU-hot (~10–12k QPS/client) and scaling flattens around ~40k QPS.
4. **Writes serialize globally + fsync every statement.** `DB.execStmt` holds `DB.mu.Lock()` for the entire write; `Table.Txn.Commit` fsyncs per statement; transactions don't defer/coalesce WAL commits. This caps writes at ~50 durable statements/s and linearly increases latency with clients (~153 ms p50 at c=8; ~1.5 s for 10-insert tx batches). Transactions also keep undo images in memory and DB transaction state is global, unsafe across concurrent connections.
5. **Overload/memory behavior is unbounded.** No max connections, max result rows/bytes, query timeout/cancellation, or GC/memory limit. RSS reached ~1.3 GB and stayed high; oversubscribed Q4 throughput dropped from 350 to 231 QPS while p99 rose from 42 ms to 241 ms; connection churn hit transient timeouts.
6. **Fast COUNT peaks due single-query scan contention.** `Q4` uses the compiled predicate fast path, but 1M-row scan costs ~15–18 ms of CPU per query; at c=8 multiple scans share CPUs well, beyond that scheduling/CPU/memory bandwidth oversubscription reduces throughput.

## 5. What is mostly not working still

- **Performance/scale (measured above):** general relational engine lacks index/predicate/projection pushdown, streaming operators, hash joins, memory caps; wire lacks batching/streaming/plan cache; writes are fsync-serialized per statement; transactions are single-writer/global and not isolated.
- **Stored programs:** complex procedure logic (IF/CASE/loops/cursors/handlers/dynamic SQL), triggers/events, and stored functions called inside expressions are not interpreted; simple `CALL`/routine metadata works.
- **DDL/admin semantics:** partition/exchange/rebuild operations are metadata no-ops; views read-only; some DDL options/collations/unsigned/zerofill/prefix/functional index details ignored; fulltext/spatial indexes are metadata-only; geometry columns, `TEXT`/`BLOB`/`JSON`/`ENUM`/`SET` intentionally rejected; `LOAD DATA`, full `SHOW`/admin parity, `GRANT/REVOKE` enforcement, and some server commands unsupported/no-op.
- **Transactions:** single-writer undo transactions + savepoints work logically, but no MVCC/isolation across connections, global transaction state is not per-connection safe, DDL implicitly commits, per-statement WAL fsync, rollback index rebuild, unbounded undo memory, no automatic disconnect rollback.
- **SQL edge semantics:** MySQL collation/case-insensitivity, strict mode/warnings, unsigned/overflow rules, `ONLY_FULL_GROUP_BY`, date/time/JSON/window edge behavior are not oracle-certified.
- **Wire/server:** plaintext, accept-any-auth/no password verification/TLS, no cursors/long-data/multi-statements/multi-results, generic ERR codes, limited binary metadata/coercion, no connection/session limits or query timeouts, no graceful overload/backpressure.
- **Vitess corpus execution smoke (at this baseline):** 1,523/1,614 pass, with 42 of the 91 failures being then-rejected text-family types. Current parser execution smoke is 1,518 executed + 27 expected parity errors / 1,614 (69 synthetic-fixture failures); see [MYSQL_SYNTAX_TEST.md](MYSQL_SYNTAX_TEST.md) and `testdata/mysql_syntax/results.json`.

## 6. Optimization plan (prioritized by measured impact)

### P0 — Direct, high-ROI wins (target next)

1. **General-engine PK/index/predicate/projection pushdown + early LIMIT.**
   - Reuse the legacy planner/index/point/range fast paths when WHERE has PK/unique equality/range even if SELECT has expressions/functions, joins, or aggregates; push predicates to table scans; decode only referenced columns; compile predicates once per plan; stop scans early for LIMIT without ORDER BY.
   - Expected: `Q7/Q11` 620 ms → ~0.1–0.3 ms (thousands×), memory ~886 MB → tens of MB; joins/aggregates with selective predicates avoid full table decode.
2. **Streaming/vectorized fixed-row scans + streaming aggregates/group-by/top-K/window.**
   - Replace full `[][]any`/per-row map materialization with iterator/row-buffer streaming; vectorized decode over fixed-width slots; hash aggregation; streaming `SUM/AVG/MIN/MAX/COUNT`; bounded top-K heap for `ORDER BY ... LIMIT N`; streaming window partition evaluation; reuse row buffers/arenas.
   - Expected: 1M `Q5/Q6/Q8/Q10` 1.18–2.58 s → target ~50–150 ms; 100k aggregates ~10 QPS → 100+ QPS; RSS ~1.3 GB → <100 MB.
3. **Hash join / index nested-loop join + join pushdown.**
   - Implement hash join for equality join keys and index lookup joins (unique/nonunique fixed-width indexes); filter/projection pushdown for each side; avoid evaluating AST per pair.
   - Expected: `Q9` 6.05 s/query at 100k → target <100 ms (≈60–100×); makes 1M joins practical.
4. **Wire output batching/streaming + metadata/type fast path.**
   - Remove per-packet `Flush()`; coalesce packets into chunked writes; stream row packets directly from scan/aggregate iterators instead of materializing `ResultSet`; derive column metadata from schema/plan or first row instead of scanning whole result (`inferColumns`); reuse buffers.
   - Expected: large improvements on range/large-result calibration (`Q3`, `QSHOW`, future full scans), lower allocations/CPU for point/metadata queries.
5. **Single-parse + prepared plan cache.**
   - Parse once in the wire layer and pass parsed statement/plan into engine; make `COM_STMT_EXECUTE` reuse the prepared `query.Statement`/plan instead of reparsing; add bounded normalized-SQL → AST/plan LRU for repeated `COM_QUERY`; avoid repeated parameter/check parsing.
   - Expected: raises persistent point/metadata ceiling above ~40k QPS and cuts CPU per query (especially prepared Q2).
6. **Per-connection transactions + deferred WAL/group commit.**
   - Move tx state (`txActive/undo/savepoints`) into per-session/connection context; buffer transaction row changes/WAL frames and commit/fsync once at `COMMIT`; add group commit/coalescing for concurrent autocommit commits; reduce undo memory (logical undo/WAL records) and incremental index rollback.
   - Expected: writes ~50 statements/s → hundreds–thousands/s with group commit/disk tolerance; 10-insert transactions amortize one fsync instead of 10; write latency stops growing linearly per client; fixes multi-connection transaction corruption.

### P1 — Concurrency and server hardening

7. **Reduce lock scope / enable parallel scans.** Split global `DB.mu` into catalog/schema RWMutex + per-table locks; don't hold global lock during long query computation; serialize writes per table/batch instead of globally; add parallel chunked scans for large read-only aggregate/count/sort queries (bounded workers) to use remaining 16 logical cores; consider epoch/snapshot read views so writers don't block readers for full scans.
8. **Connection/query backpressure and memory limits.** `max_connections`, connection/worker cap, per-query timeout/context cancellation, max result rows/bytes, max transaction undo memory, idle/deadlines, slow-client buffer limit; tune Go GC (`GOGC`/`debug.SetMemoryLimit`) and use pools to prevent sustained 1.3 GB RSS and overload collapse; add server metrics (QPS/latency/errors/connections/RSS/query-time histograms).
9. **Expression/row micro-optimizations.** Precompiled expression evaluators for common predicates/functions, direct fixed-width slice reads, hash aggregation, top-K heap, avoiding `valuesEqualKey` string allocations in grouping/distinct/order, row/column buffer pools; fixed-width secondary hash/range indexes for join/range columns; `EXPLAIN`/planner cost hints; benchmark with `pprof` CPU/alloc profiles.

### P2 — Protocol/feature completeness and long-term scale

10. **MySQL wire/protocol hardening:** TLS, real auth/password verification and plugins, cursors, `COM_STMT_SEND_LONG_DATA` streaming, multi-result/multi-statement, precise error codes/SQLSTATE, full binary type metadata/date-time types, session status/tracking, prebuilt metadata cache. Required before exposing beyond loopback/trusted single client.
11. **SQL semantic completeness:** full stored-routine procedural interpreter (control flow/loops/cursors/handlers), triggers/events, functions in expressions, `LOAD DATA`, full partition semantics, updatable views, collation-aware unique/like/string comparisons, strict mode/warnings, unsigned/overflow coercion, `ONLY_FULL_GROUP_BY`, JSON/window edge semantics; build oracle-based result tests against MySQL.
12. **Production operations & CI:** multi-writer MVCC/snapshot isolation and crash-atomic multi-table commit groups/group WAL; incremental rollback; backup/restore, replication/HA, observability; integrate `cmd/mkload` thresholds into CI/periodic benchmarks; track latency/QPS/memory per optimization and guard regressions. Parser arena/token pools, plan caching, constant folding, and code-generated evaluators for hot queries.

### Suggested implementation order and verification gate
1. Implement P0.1–P0.3 (planner pushdown + streaming aggregates/top-K/window + hash join) with correctness tests; rerun load matrix. Target: general reads ≥50–100× faster, memory <100–200 MB for 1M rows.
2. Implement P0.4–P0.5 (wire streaming/coalescing + parse/plan cache); rerun read/churn matrix. Target: higher point/range/metadata QPS and lower CPU.
3. Implement P0.6 + P1.8 (per-session tx, deferred/group commit, limits/timeouts); rerun write/mixed/churn matrix. Target: write throughput bounded by disk group-commit capacity rather than 50/s; bounded RSS and predictable errors/latency under overload.
4. Then P1.7/9 and P2 items; every change must preserve fixed-width-only storage, all existing tests, `gofmt`/`go vet`/`go build`/`go test`, Vitess parser 1,614/1,614 + 65/65, and rerun the same `cmd/mkload` suites for before/after comparison.
