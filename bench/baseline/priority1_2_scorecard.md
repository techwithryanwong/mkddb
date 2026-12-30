# Priorities 1 and 2 performance scorecard

> Historical local benchmark report. The `/tmp/mkddb-p12/...` paths below are local run artifacts from the original development environment and are not included in this repository.

The first PIN run reached zero mismatches. Its manifest rejected concurrent changes in the working tree, so the final run used an isolated copy of the revised source. The final run checked ecom, SaaS, and social for normalized read and final-state parity. `PIN summary` (`/tmp/mkddb-p12/pin-range-archive/summary.json`)

| Final PIN suite | Read ratio to MySQL | Write ratio to MySQL | Errors | Parity mismatches |
| --- | ---: | ---: | ---: | ---: |
| ecom | 0.52× | 0.46× | 0 | 0 |
| saas | 0.26× | 0.61× | 0 | 0 |
| social | 0.63× | 0.57× | 0 | 0 |

## Ranked CTEs

The focused runs used the same ecom database image with query caching disabled and 100 executions per statement. The scan now probes complete partitions for eligible signed BIGINT keys. Rank and row filters run after window evaluation. `Baseline CPU profile` (`/tmp/mkddb-p12/cte-before/cpu.txt`), `Revised CPU profile` (`/tmp/mkddb-p12/cte-after/cpu.txt`)

| Statement | Before p50/p95/p99 ms | After p50/p95/p99 ms | After index candidates per execution |
| --- | ---: | ---: | ---: |
| Q0051 | 18.005/26.833/54.446 | 19.625/33.268/65.263 | 4549 |
| Q0052 | 14.398/21.282/29.086 | 16.266/23.452/25.762 | 5006 |
| Q0410 | 4.713/6.455/8.895 | 0.192/0.271/0.281 | 6 |
| Q0637 | 4.218/6.448/21.800 | 0.245/0.359/0.884 | 14 |
| Q0709 | 5.186/7.778/10.467 | 0.272/0.366/0.413 | 15 |
| Q0797 | 4.929/9.921/40.236 | 0.177/0.236/0.284 | 3 |
| Q0864 | 4.909/8.024/9.175 | 0.177/0.264/0.287 | 2 |

| Ecom read class | Previous mkddb total ms | Final mkddb total ms | Final MySQL total ms | Final ratio |
| --- | ---: | ---: | ---: | ---: |
| correlated_scalar_aggregate | 7.7 | 6.9 | 13.3 | 0.52× |
| cte_window_setop | 107.4 | 78.1 | 93.6 | 0.83× |
| filtered_scan_pagination | 34.2 | 32.4 | 154.0 | 0.21× |
| grouped_aggregate | 204.1 | 187.4 | 243.8 | 0.77× |
| index_range_prefix | 57.1 | 50.6 | 102.8 | 0.49× |
| join | 42.1 | 40.0 | 67.0 | 0.60× |
| point_lookup | 17.2 | 16.0 | 117.0 | 0.14× |
| semi_anti_subquery | 2.4 | 2.2 | 5.3 | 0.42× |

The PIN timing columns are from separate host runs with different I/O load. The focused profiles above isolate the five optimized statements. Q0051 and Q0052 remain the largest CTE outliers in these measurements.


## Transactional reads and WAL contention

In the 16-client OLTP profile, transactional primary-key ranges scanned the whole table. The range plan now bounds slot enumeration and reconstructs each row using the existing visibility checks. The WAL grace period is scoped to in-flight writes on the same table. Workers record time only when they queue for a command slot.

| Workload | Build and pool slots | Ops/s | p50/p95/p99 ms | Scanned slots/op | Syncs/commit | Pool wait ms/op | Errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| oltp_read_write | before, 4 | 53 | 275.52/473.56/531.80 | 140,215.9 | 0.979 | — | 0 |
| oltp_read_write | after, 4 | 100 | 143.63/248.49/268.57 | 55.8 | 0.896 | 0.00 | 0 |
| ycsb_a | before, 4 | 1027 | 11.96/32.26/85.64 | 0.5 | 0.836 | — | 0 |
| ycsb_a | after, 4 | 1104 | 11.94/28.01/79.56 | 0.5 | 0.891 | 2.12 | 0 |
| ycsb_a | after, 16 | 1083 | 13.07/29.98/78.01 | 0.5 | 0.813 | 0.00 | 0 |

CPU and allocation profiles captured from the one-CPU containers. `OLTP read/write CPU` (`/tmp/mkddb-p12/oltp-focused-before/oltp_read_write.cpu.txt`), `YCSB A CPU` (`/tmp/mkddb-p12/oltp-focused-before/ycsb_a.cpu.txt`), `YCSB A allocations` (`/tmp/mkddb-p12/oltp-focused-before/ycsb_a.allocs.txt`)

## Bounded streaming range scans

YCSB E performs 100-row range reads. Its baseline profile attributed 109 MiB of sampled allocations to full-row copies. The range scanner now reuses a scratch buffer and calls the streaming visitor outside the table read lock. Three alternating trials at 16 clients per build used identical snapshots and four command slots. `Baseline allocations` (`/tmp/mkddb-p12/oltp-range/before-allocs.txt`), `Reused-buffer allocations` (`/tmp/mkddb-p12/oltp-range/after-allocs.txt`)

| YCSB E | Ops/s | p50/p95/p99 ms | Alloc B/op | Errors |
| --- | ---: | ---: | ---: | ---: |
| before | 587 | 24.76/45.80/117.58 | 260,826 | 0 |
| after | 1921 | 6.01/17.51/97.76 | 151,217 | 0 |

## Full OLTP matrix

Main workload error gate **passed**, churn **passed**, crash recovery **passed**. 2 main cells reached or exceeded 1.0× versus MySQL. The range rerun refreshed every mkddb cell and reused the MySQL and PostgreSQL observations. The comparator observations and some earlier mkddb cells overlapped host PIN reloads. Use the paired trials for timing comparisons between mkddb builds. `Full OLTP report` (`/tmp/mkddb-p12/oltp-range-scorecard/REPORT.txt`), `Cell JSON with tails and counters` (`/tmp/mkddb-p12/oltp-range-scorecard/cells`)

| Main workload | c=1 | c=4 | c=16 |
| --- | ---: | ---: | ---: |
| ycsb_a | 0.07× | 0.07× | 0.22× |
| ycsb_b | 0.17× | 0.49× | 0.89× |
| ycsb_c | 0.62× | 0.74× | 0.88× |
| ycsb_d | 0.35× | 0.38× | 0.67× |
| ycsb_e | 0.34× | 0.54× | 1.15× |
| ycsb_f | 0.21× | 0.63× | 0.50× |
| oltp_point_select | 0.80× | 0.92× | 0.83× |
| oltp_read_write | 0.18× | 0.21× | 1.06× |
| oltp_update_index | 0.07× | 0.09× | 0.14× |
| oltp_insert | 0.11× | 0.29× | 0.59× |

## Writebench

The repeated protocol pass targets SaaS autocommit at c=1/4/16 on the same one-CPU, 1-GiB configuration. An earlier overlapping ecom run was interrupted after fsync stalls made the timing comparison unreliable. It recorded zero errors in completed cells and a 0.427 sync/commit ratio on the c=16 same-table probe. The SaaS rerun passed all six cells, with three trials per cell. `Baseline results` (`/tmp/mkddb-p12/paired-write-before/results/summary.json`), `Final results` (`/tmp/mkddb-p12/paired-write-final/results/summary.json`)

| SaaS autocommit | Before ratio to MySQL | After ratio to MySQL | Before p50/p95/p99 ms | After p50/p95/p99 ms | WAL sync ms | Commit ms | Index ms | FK ms | Lock wait ms | Alloc MiB | GC pause ms | Grace waits | Probe sync/commit before → after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| c=1 | 0.47× | 0.39× | 2.05/4.31/8.07 | 1.89/3.27/8.01 | 234.7 | 237.0 | 3.8 | 0.6 | 2.1 | 13.68 | 0.09 | 0 | 1.000 → 1.000 |
| c=4 | 3.44× | 2.12× | 5.52/39.28/78.82 | 4.83/15.18/54.18 | 1639.1 | 1649.5 | 26.8 | 2.5 | 8.6 | 57.60 | 0.33 | 0 | 0.832 → 0.990 |
| c=16 | 3.18× | 2.44× | 29.22/147.95/358.40 | 21.81/126.68/271.14 | 7691.5 | 7729.8 | 66.4 | 9.5 | 34.7 | 291.01 | 1.20 | 0 | 0.927 → 0.970 |

## Integrated checkout checks

The race run on the timing snapshot found a sidecar compaction race between index invalidation and file close. The integrated checkout included a lock covering the file operation. The compaction reproducer passed ten race-enabled runs on that checkout. Its separate PIN run also completed with zero errors and zero normalized mismatches. `Timing-snapshot race report` (`/tmp/mkddb-p12/race-range-final.log`), `Integrated compaction test` (`/tmp/mkddb-p12/integrated-compaction-race.log`), `Integrated PIN` (`/tmp/mkddb-p12/pin-integrated-archive/summary.json`)

The integrated package-wide run reported zero data races. Its sole failing test reused a value in a unique-key fixture. The corrected fixture in the shared workspace passed five race-enabled reruns with identical production source. `Integrated suite log` (`/tmp/mkddb-p12/integrated-race.log`), `Fixture retest` (`/tmp/mkddb-p12/integrated-insert-race.log`)
