# mkdoc admin UI (planned)

Web UI over the admin HTTP API (`mkdoc_observe::admin_api`):

- Collection + document browser/editor
- Index manager (create/drop, usage stats, advisor recommendations)
- Aggregation/query runner with EXPLAIN + profiler
- Change stream tailer
- Cluster view: replica set, shards, chunks, replication lag
- Metrics dashboards (Prometheus scrape / OTel)
- Backup/restore, audit search

Planned stack: TypeScript + Vite + React (or Svelte), built to static assets
served by `mkdocd` (embedded at compile time or from `--admin-dir`).

Status: placeholder.
