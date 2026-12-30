# Pinned three-suite baseline manifest

> Raw run archives under `bench/baseline/<tag>/` (and `bench/baseline/{oltp,post_wp_matrix,writebench_matrix}/`) are generated locally by the benchmark harnesses and are gitignored — not shipped in this repository. Only this README, `suites/*.sh`, `matched_q0490_ab.sh`, and the scorecard are tracked.

`scripts/pin_baseline.sh` builds one binary set from the current checkout,
runs the ecom, SaaS, and heavy/social suites with that same build, and writes a
single canonical manifest recording:

- Git HEAD, `git status --porcelain`, and SHA-256 of every dirty/untracked file
  (checked before and after the run; a change aborts the matched summary);
- SHA-256 and `go version -m` for `mkddb`, `heavywrite`, `realecomscale`, and
  `cmp`;
- SHA-256 of the three corpus markdown files and of every seed/schema input
  (plus the generated ecom smoke seed tree hash);
- MySQL image digest, server version, durable-flush/binlog/time-zone flags,
  SQL mode, and live runtime variables;
- mkddb flags and runtime `sql_mode`/`time_zone`/`autocommit`/isolation;
- client-driver settings and effective Go environment;
- report paths and SHA-256 hashes, per-suite completion/error/parity gates.

The runner refuses to write `"matched": true` or archive the run unless all
three suite markers completed, every report has zero query errors, and all
normalized read/state parity comparisons report zero mismatches. Binary and
source hashes are rechecked after the suites finish.

Run (paths to the external SaaS/heavy seed directories are hashed, not copied):

```bash
SAAS_SEED_DIR=/path/to/saas-seed \
HEAVY_SEED_DIR=/path/to/heavy-seed \
CMP_BIN=/path/to/cmp \
MYSQL_ADDR=127.0.0.1:33062 MYSQL_PW=mkddb \
bash scripts/pin_baseline.sh
```

Matched-environment scripts:

- `bench/writebench/container_protocol.sh` keeps the MySQL/mkddb 1-vCPU/1-GiB
  containers alive across the whole matrix, prepares per-suite/per-client-size
  seed templates inside Docker local volumes, restores them from inside the
  containers, runs the 3-suite × {autocommit, batch@20} × {c=1,4,16} × 3-trial
  grid, records the `mkddb_write_*` `SHOW STATUS` counters per cell, and uses
  mkddb's shared-server mode plus a same-table coalescing probe that asserts
  `wal_sync_calls / commit_count < 1` at c=4/16. On a complete passing grid it
  archives the 36 merged cell reports, `env.json`, `summary.json` (with counter
  profile and before/after comparison), `before_summary.json`, and `REPORT.md`
  under `bench/baseline/post_wp_matrix/` (the pre-WP reference remains
  `bench/baseline/writebench_matrix/`).
- `bench/oltp/run_oltp.sh` (T16b) drives the OLTP scorecard matrix against
  MySQL 8.4, PostgreSQL 16+, and mkddb under matched containers; results,
  before/after JSON, environment manifest, cell reports, and `REPORT.txt` are
  archived under `bench/baseline/oltp/`.
- `bench/baseline/matched_q0490_ab.sh` runs Q0490 in identical containers with
  the same seed/ANALYZE/warmups and ≥10 measured reps: old `u->ph->p->h`
  (forced via the `JOIN_ORDER` hint on the same binary), current
  `ph->p->u->h`, and MySQL, recording median/p95, EXPLAIN, and `join_candidates`.
