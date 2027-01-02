# mkdocument documentation

Sources of truth for the document engine. If you have not chosen an engine yet, run `./start` from the repository root. After that, start with [../README.md](../README.md) for the document quick start and [ARCHITECTURE.md](ARCHITECTURE.md) for normative design.

| Document | Contents |
|---|---|
| [WHY_US.md](WHY_US.md) | Advantages, low-hardware story, built-in capabilities, client ecosystem |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Identity, storage layout, I/O + memory, MVCC/history, concurrency, failure model |
| [BENCHMARKS.md](BENCHMARKS.md) | Numeric targets, baseline MongoDB config, methodology |
| [COMPATIBILITY.md](COMPATIBILITY.md) | Mongo wire target, command and aggregation subset, driver matrix |
| [SECURITY.md](SECURITY.md) | Secure defaults, auth, encryption, audit, supply chain |
| [OFFLINE_SYNC.md](OFFLINE_SYNC.md) | Offline sync spec: scopes, checkpoints, outbox, conflicts, tombstones |
| [OPERATIONS.md](OPERATIONS.md) | Configuration, limits, CLI, admin API, deployment, tuning, runbooks, backup/PITR, upgrades |
| [MIGRATION.md](MIGRATION.md) | MongoDB `mongodump` / BSON import, index and schema mapping, cutover |
| [REST_API.md](REST_API.md) | REST/HTTP data API |
| [SQL_FRONTEND.md](SQL_FRONTEND.md) | SQL-for-documents syntax and pgwire frontend |
| [DECISIONS.md](DECISIONS.md) | Architecture decision records |

CLI help (`mkdocument --help`) is the command reference; [OPERATIONS.md](OPERATIONS.md) §4
lists the same commands and flags. Benchmark commands and committed results are in
[../bench/RUNBOOK.md](../bench/RUNBOOK.md) and [../bench/RESULTS.md](../bench/RESULTS.md).
