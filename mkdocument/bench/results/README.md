# Benchmark results & regression gate

Machine-readable harness output lives in this directory. Numeric targets and
methodology are defined in [`docs/BENCHMARKS.md`](../../docs/BENCHMARKS.md)
(single source of truth). The local regression gate is
[`scripts/bench-compare.sh`](../../scripts/bench-compare.sh).

## Results JSON schema

Every suite harness (`bench/search`, `bench/doc`, `bench/sync`, and later
suites) writes one JSON object:

```json
{
  "generated_at": "2026-12-31T08:03:25Z",
  "environment": {
    "go_version": "go1.26.3",
    "goos": "linux",
    "goarch": "amd64",
    "gomaxprocs": "1",
    "gogc": "100",
    "gomemlimit": "850MiB"
  },
  "results": [
    {
      "name": "ycsb_c_read",
      "n": 1000000,
      "metrics": { "qps": 12000.5, "p99_ms": 1.8 },
      "passed": true
    }
  ]
}
```

Required fields:

- `generated_at`: RFC3339 timestamp
- `environment.go_version`: Go toolchain string
- `results`: non-empty array of rows with unique `name`
- each non-skipped row: `metrics` object of numeric values

Skipped rows (`"skipped": true`) may omit `metrics`. Extra fields (`category`,
`params`, `target`, `notes`, `sync`) are ignored by the gate.

The comparer also accepts:

- a directory of per-run `*.json` files (preferred for the 5-run gate)
- a multi-run wrapper `{ "generated_at", "environment", "runs": [ suite, ... ] }`
- a JSON array of suite reports
- a YCSB smoke object with `workload`, `ops_per_sec`, `p99_ms`, and `env.go_version`

Validate a file without comparing:

```bash
./scripts/bench-compare.sh --validate bench/results/doc-baseline.json
```

## Committed baselines

| File | Suite |
|---|---|
| `doc-baseline.json` | document workloads (M6-09) |
| `search-baseline.json` | search / vector / geo / hybrid (M6-09) |
| `sync-baseline.json` | offline sync (M11-12) |
| `ts-baseline.json` | tiered / time-series (M10-10), when present |

These host baselines are for local comparison. The reference gate in
`BENCHMARKS.md` §1 is **1 vCPU / 1 GiB / Linux NVMe**. Record `GOGC`,
`GOMEMLIMIT`, `GOMAXPROCS`, Go version, CPU, and fsync baseline on every run.

Dated run files (`bench/results/<date>.json`) are local artifacts; commit a
baseline only after the update procedure below.

## Regression gate

`BENCHMARKS.md` §4: a change fails when **throughput regresses > 5%** or
**p99 regresses > 10%** with **p < 0.05** across **5 measured runs**.

The comparer:

1. Loads baseline and candidate run sets
2. Groups rows by benchmark `name`
3. Gates throughput metrics (`qps`, `*_per_sec`, `throughput`) and p99 metrics
   (`p99`, `p99_ms`, `p99_us`, …)
4. Compares **medians**
5. When both sides have at least 5 samples, requires a two-sided Mann-Whitney
   p-value `< 0.05` (benchstat-equivalent, implemented in-process)
6. Exits `0` on pass, `1` on regression, `2` on schema/usage error

If either side has fewer than 5 runs, the script still applies the median
thresholds and prints a warning that the significance test was skipped.

```bash
# Five repeated candidate runs vs a committed baseline directory
./scripts/bench-compare.sh bench/results/reference bench/results/candidate

# Fixture self-test (no network, no live benchmark run)
./scripts/bench-compare.sh --self-test
go test ./bench/results -count=1
```

`scripts/check.sh` does **not** run benchmarks by default. Optional:

```bash
./scripts/check.sh --bench    # schema + fixture gate only; does not slow the default check
```

## Baseline update procedure

Update a committed baseline only when the measurement is intentional (hardware
change, accepted performance trade-off, or a new suite). Do not refresh a
baseline to hide a regression.

1. Run on the **same hardware class** as the baseline you are replacing.
   Reference-container numbers use `bench/search/reference-container.sh` (or the
   matching suite script) with `MKDOCUMENT_REFERENCE_CONTAINER=1`.
2. Discard ≥ 2 warmup passes, then collect **5 measured runs**. Write each run
   to its own JSON file, for example:

   ```bash
   mkdir -p /tmp/mkdocument-bench/doc
   for i in 1 2 3 4 5; do
     MKDOCUMENT_BENCH_WRITE=1 \
     MKDOCUMENT_BENCH_OUT=/tmp/mkdocument-bench/doc/run${i}.json \
       go test ./bench/doc -run TestGenerateDocBaselineResults -count=1
   done
   ```

3. Compare the new runs to the current baseline:

   ```bash
   ./scripts/bench-compare.sh bench/results/doc-baseline.json /tmp/mkdocument-bench/doc
   ```

4. If the gate fails, fix the regression or document an accepted trade-off in
   `bench/RESULTS.md` before changing the baseline.
5. If the gate passes (or the trade-off is accepted), replace the committed
   baseline with the **median run** or keep the 5-run directory, then update
   the human-readable tables in `bench/RESULTS.md`.
6. Re-run `./scripts/bench-compare.sh --validate` on the new baseline and
   `go test ./bench/results`.

Single-run regenerations (`MKDOCUMENT_BENCH_WRITE=1 go test ...`) remain valid
for README tables, but the PR gate should use 5 runs.

## CI workflow

`.github/workflows/bench.yml` runs:

- **`bench-fixtures`** on pull requests touching `mkdocument/bench/**` or
  `mkdocument/scripts/bench-compare.sh`: `go test ./bench/results -count=1`
  plus `./scripts/bench-compare.sh --self-test`.
- **`bench-gate`** on `workflow_dispatch`: compares a 5-run candidate results
  directory against a committed baseline and fails on exit code 1. It runs on a
  self-hosted runner labelled `mkdocument-reference`, which must be the
  `BENCHMARKS.md` §1 reference container (1 vCPU, 1 GiB RAM, Linux x86_64,
  local NVMe, no other load). Inputs: `baseline` (default
  `bench/results/doc-baseline.json`) and `candidate` (directory of 5 run JSON
  files).

Locally, `./scripts/bench-compare.sh` does not need network access.
