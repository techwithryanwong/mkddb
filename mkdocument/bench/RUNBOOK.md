# Benchmark runbook — mkdocument vs MongoDB

Run every command in this guide from the `mkdocument/` module directory unless
stated otherwise. Numeric targets and methodology live in
[`../docs/BENCHMARKS.md`](../docs/BENCHMARKS.md).

## 1. What can be run today

| Suite | Location | Status | Baseline |
|---|---|---|---|
| Document workloads | `bench/doc` | Runnable | `bench/results/doc-baseline.json` |
| Search / vector / geo / RRF | `bench/search` | Runnable | `bench/results/search-baseline.json` |
| Offline sync | `bench/sync` | Runnable | `bench/results/sync-baseline.json` |
| Tiered storage / time-series | `bench/ts` | Runnable | `bench/results/ts-baseline.json` |
| Regression gate | `bench/results` + `scripts/bench-compare.sh` | Runnable | fixture tests |
| Application-shaped workloads (`cms`, `reddit`, `logging_analytics`) | `bench/workloads` | **Specs + loader/runner contract only** | none yet |
| YCSB | `bench/ycsb` | Smoke loop only (not engine-backed) | none |
| Cluster / crash | `bench/cluster`, `bench/crash` | Smoke tests only | none |

> **Important for the three application-shaped scenarios:** `cms.json`,
> `reddit.json`, and `logging_analytics.json` currently have deterministic
> workload specs, a loader, parameter-substitution helpers, weighted-mix
> selection, and a `Runner` interface. There is **no dataset seeder or
> operation executor / CLI yet**, so they cannot yet be executed against
> mkdocument or MongoDB. The runnable checks today are the contract tests
> described in §3. The rest of §6 defines the commands/flow these scenarios
> will use once the execution adapter lands.

## 2. Prerequisites

- Go 1.26.x (`go version`); run `go mod download` once if needed.
- `mongod` 7.0 or 8.0 on `PATH` for MongoDB comparisons (`mongod --version`).
- Optional: `mongosh`/`mongodump` only for ad-hoc inspection; the benchmark
  harnesses use Go and do not need them.
- Follow the hardware rules in `docs/BENCHMARKS.md` §1: primary gate is the
  **1 vCPU / 1 GiB RAM / Linux x86_64 / local NVMe** container; host runs must
  be labelled as host measurements.
- Record Go version, `GOMAXPROCS`, `GOGC`, `GOMEMLIMIT`, CPU, disk, filesystem,
  MongoDB version/config, and durability tier with every result.

## 3. Quick run of everything runnable now

```bash
# 1. Acceptance tests + contract/regression-gate tests (fast, deterministic)
go test ./bench/doc ./bench/search ./bench/sync ./bench/ts \
        ./bench/workloads ./bench/results -count=1

# 2. Individual acceptance suites with output
./bench/doc/run.sh
./bench/search/run.sh
./bench/sync/run.sh
go test ./bench/ts -run TestTSAcceptanceSuite -v -count=1
go test ./bench/workloads -v -count=1

# 3. Go benchmarks (microbenchmarks in the existing suites)
go test ./bench/doc -bench . -benchmem -benchtime=1s -run '^$'
go test ./bench/search -bench . -benchmem -benchtime=1s -run '^$'
go test ./bench/sync -bench . -benchmem -benchtime=1s -run '^$'
go test ./bench/ts -bench . -benchmem -benchtime=1s -run '^$'

# 4. Local regression-gate self-test
./scripts/bench-compare.sh --self-test
```

`./bench/doc/run.sh`, `./bench/search/run.sh`, and `./bench/sync/run.sh` also
accept `--baseline` to regenerate their suite baseline JSON.

### Workload contract check (the three scenarios today)

```bash
go test ./bench/workloads -v -count=1
```

Expected: 7 tests pass (`TestLoadEmbeddedWorkloads`, `TestParseRejectsBadWorkloads`,
`TestSelectOperationDeterministic`, `TestParameterSubstitution`,
`TestResultCollector`, `TestWeightedMixSelection`, `TestRunnerContract`).

The specs are:

- `bench/workloads/cms.json` — multi-tenant CMS: page render by slug, editorial
  edits/revisions, publish transactions, comments, assets, tag/text search,
  dashboard aggregates.
- `bench/workloads/reddit.json` — Reddit-like social feed: subscriptions/home
  feed, subreddit timelines, comment trees, votes/karma transactions,
  moderation, text search, trending aggregates.
- `bench/workloads/logging_analytics.json` — high-volume logging/analytics:
  log events, metrics, trace spans, audit events, batched ingestion, error
  dashboards, percentile aggregates, retention.

Each spec has `deployments.container` / `deployments.host` dataset sizes,
`workloadMixes`, `durabilityVariants`, `indexes`, `operations`, and
`correctnessChecks`.

## 4. Regenerate and compare mkdocument baselines

### Single-run baseline (for updating `bench/RESULTS.md` / a baseline file)

```bash
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/doc -run TestGenerateDocBaselineResults -v -count=1
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/search -run TestGenerateBaselineResults -v -count=1
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/sync -run TestGenerateSyncBaselineResults -v -count=1
MKDOCUMENT_BENCH_WRITE=1 go test ./bench/ts -run TestGenerateTSBaselineResults -v -count=1
```

To write somewhere other than the committed baseline path, set
`MKDOCUMENT_BENCH_OUT=/path/to/out.json` (supported by all four baseline
tests). `bench/results/README.md` documents the JSON schema.

### Five-run regression gate (PR gate)

`docs/BENCHMARKS.md` §4 requires ≥2 warmup passes and 5 measured runs; a
regression fails when throughput drops >5% or p99 rises >10% with p<0.05.

```bash
# Example for the document suite; repeat for search/sync/ts with their test names.
mkdir -p /tmp/mkdocument-bench/doc
for i in 1 2 3 4 5; do
  MKDOCUMENT_BENCH_WRITE=1 \
  MKDOCUMENT_BENCH_OUT=/tmp/mkdocument-bench/doc/run${i}.json \
  go test ./bench/doc -run TestGenerateDocBaselineResults -count=1
done

./scripts/bench-compare.sh bench/results/doc-baseline.json /tmp/mkdocument-bench/doc
# exit 0 = pass, 1 = regression, 2 = schema/usage error
```

Direct validation and fixture checks:

```bash
./scripts/bench-compare.sh --validate bench/results/doc-baseline.json
./scripts/bench-compare.sh --self-test
go test ./bench/results -count=1
```

## 5. Starting servers for a MongoDB comparison

Servers must run on loopback with auth disabled, one node each, same host,
same dataset, same index set, same read/write concern settings.

### MongoDB 7.0/8.0 baseline

```bash
mongod --version                       # record exact version in results
mkdir -p /tmp/mkdocument-mongo-data

# 1 GiB container: wiredTigerCacheSizeGB=0.25; host matrix: default cache
mongod --dbpath /tmp/mkdocument-mongo-data \
       --bind_ip 127.0.0.1 --port 27017 \
       --wiredTigerCacheSizeGB 0.25 \
       --logpath /tmp/mkdocument-mongod.log --fork
# journaling is on by default; auth is off by default
```

Concerns to mirror (docs/BENCHMARKS.md §1):

- Durable rows: `w:1, j:true` ↔ mkdocument `Balanced`.
- Non-journal rows: `w:1, j:false` ↔ mkdocument `Fast`.
- Read concern `local`; compression default (snappy); report separately from
  mkdocument warm-tier zstd.

### mkdocument server (wire-compatible endpoint)

```bash
go build -o /tmp/mkdocumentd ./cmd/mkdocumentd
mkdir -p /tmp/mkdocument-data
/tmp/mkdocumentd --data-dir /tmp/mkdocument-data \
                 --bind 127.0.0.1:27018 \
                 --mode standalone --auth disabled
```

Stop and wipe both data dirs between runs. If comparing a single embedded/
in-process suite instead of a wire server, use the suite's own harness and
record `reference_container=1` / `GOMEMLIMIT` in the JSON environment block as
described in `bench/results/README.md`.

## 6. Running the three application-shaped workloads (planned executor)

`bench/workloads/README.md` lists the required runner behavior. Until the
engine adapter/CLI is implemented, use §3 for validation only. The runner must
provide:

1. Deterministic seeding of every collection in `collections[]` from the spec's
   `seed.distributions` and `deployments.<env>` counts; create indexes from
   `indexes[]` with the same keys/options on both engines.
2. Placeholder resolution for `{{name}}` using `parameterSources` (Zipf/lookup/
   sample/relative-time) and a fixed run clock for `now`.
3. Execution of operation bodies: `find` (projection/sort/limit), `aggregate`,
   `insert` (including `documentsGenerator` batches), `update`/`updates`,
   `findAndModify`, `bulkWrite`, `steps`, and `transaction` (atomic, retries
   counted separately), preserving operation weights and `workloadMixes`.
4. Warmup ≥2 passes, then 5 measured runs at concurrency `c=1/16/64`; report
   per-operation throughput, p50/p95/p99, rows examined, RSS, disk bytes,
   error/retry counts, and correctness-check failures separately.
5. JSON output matching `bench/results/README.md` (`generated_at`,
   `environment.go_version`, `results[].name/metrics`); write one JSON per run
   per engine, e.g. `bench/results/<date>-cms-mkdocument.json` and
   `bench/results/<date>-cms-mongodb.json`.

Once the runner CLI exists, the intended invocation is the same for both
engines, changing only the URI:

```bash
# Example shape of the planned command (not implemented yet — see status above)
go run ./bench/workloads/cmd/... \
  --workload cms --deployment container --mix balanced \
  --seed 42 --concurrency 16 --warmup 2 --runs 5 \
  --uri mongodb://127.0.0.1:27018/ \
  --out bench/results/2026-12-31-cms-mkdocument.json

go run ./bench/workloads/cmd/... \
  --workload cms --deployment container --mix balanced \
  --seed 42 --concurrency 16 --warmup 2 --runs 5 \
  --uri mongodb://127.0.0.1:27017/ \
  --out bench/results/2026-12-31-cms-mongodb.json
```

Repeat for `reddit` and `logging_analytics`, and for each mix in the spec
(`cms`: `read_heavy`, `balanced`, `editorial_write`; `reddit`:
`browse_read_heavy`, `mixed_session`, `vote_storm`; `logging_analytics`:
`ingest_heavy`, `query_heavy_dashboard`, `balanced_observability`), plus any
`durabilityVariants` rows you want to report. Keep the same seed, deployment
size, concurrency, and index set across engines.

## 7. Comparing results

### A. mkdocument before/after or against a committed baseline

Use the regression gate:

```bash
./scripts/bench-compare.sh \
  bench/results/doc-baseline.json \
  /tmp/mkdocument-bench/doc
```

### B. mkdocument vs MongoDB side-by-side

There is no separate ratio script in the repo yet. When both result files use
the schema from `bench/results/README.md`, compare matching `name` rows with:

```bash
python3 - <<'PY' bench/results/<date>-cms-mkdocument.json bench/results/<date>-cms-mongodb.json
import json, statistics, sys

def load(path):
    rows = []
    if path.endswith('.json'):
        paths = [path]
    else:
        import glob
        paths = sorted(glob.glob(path.rstrip('/') + '/*.json'))
    for p in paths:
        d = json.load(open(p))
        if 'runs' in d:
            for suite in d['runs']:
                rows += [r for r in suite.get('results', []) if not r.get('skipped')]
        else:
            rows += [r for r in d.get('results', []) if not r.get('skipped')]
    return rows

def summarize(rows):
    out = {}
    for r in rows:
        for k, v in r.get('metrics', {}).items():
            if isinstance(v, (int, float)):
                out.setdefault(r['name'], {}).setdefault(k, []).append(float(v))
    return out

def median(d, key):
    xs = d.get(key, [])
    return statistics.median(xs) if xs else float('nan')

def throughput(d):
    for k in ('qps', 'ops_per_sec', 'docs_per_sec', 'points_per_sec', 'blocks_per_sec', 'throughput'):
        if k in d:
            return k, median(d, k)
    for k in d:
        if k.endswith('_per_sec'):
            return k, median(d, k)
    return '', float('nan')

def p99_ms(d):
    if 'p99_ms' in d:
        return median(d, 'p99_ms')
    if 'p99_us' in d:
        return median(d, 'p99_us') / 1000.0
    if 'p99' in d:
        return median(d, 'p99')
    return float('nan')

mk, mg = sys.argv[1], sys.argv[2]
a, b = summarize(load(mk)), summarize(load(mg))
print(f"{'operation':32} {'mk_thr':>12} {'mongo_thr':>12} {'thr_ratio':>9} {'mk_p99ms':>10} {'mongo_p99ms':>12} {'p99_ratio':>9}")
for name in sorted(set(a) | set(b)):
    _, mq = throughput(a.get(name, {}))
    _, gq = throughput(b.get(name, {}))
    mp, gp = p99_ms(a.get(name, {})), p99_ms(b.get(name, {}))
    print(f"{name:32} {mq:12.2f} {gq:12.2f} {mq/gq if gq else float('nan'):9.2f} {mp:10.2f} {gp:12.2f} {mp/gp if gp else float('nan'):9.2f}")
PY
```

Pass a directory of per-run JSON files instead of a single file for the
5-run median comparison (the script aggregates every `results[]` row by
operation name).

Interpretation:

- Higher throughput ratio (`mk_qps / mongo_qps`) is better; lower p99 ratio
  (`mk_p99 / mongo_p99`) is better.
- Only compare rows with the same workload, mix, concurrency, dataset size,
  durability tier, and hardware.
- Report host measurements separately from the 1 vCPU / 1 GiB Linux NVMe
  reference container.
- If a row is missing from one engine's output, mark it unsupported rather than
  silently skipping it.

## 8. Current verification status

Last checked from `mkdocument/`:

```text
go test ./bench/doc ./bench/search ./bench/sync ./bench/ts ./bench/results ./bench/workloads -count=1
# all ok (acceptance + contract + fixture tests pass)
./scripts/bench-compare.sh --self-test
# passes: schema valid, clean compare exit 0, throughput/p99 regressions exit 1, invalid schema exit 2
```

Existing committed baselines live in `bench/results/{doc,search,sync,ts}-baseline.json`;
human-readable summaries live in `bench/RESULTS.md`. The application-shaped
suite and the MongoDB comparison remain blocked on the workload executor/seeder
described in §6.
