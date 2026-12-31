// Package observe covers observability, the admin surface, and AI-native features:
//
//   - metrics.go: registry + Prometheus/OTel exporters, per-collection/storage/WAL/
//     query metrics (adapts core.Metrics)
//   - tracing.go: OpenTelemetry spans for queries/protocol requests; structured logs
//   - slowlog.go: slow query log, query profiler/samples, per-stage timings
//   - advisor.go: index advisor (query log mining -> recommend/create/drop indexes
//     with approval; auto-indexing opt-in), unused index detection
//   - regression.go: plan/latency regression detection (plan hash + p50/p99 by
//     query shape across deploys)
//   - nlquery.go: natural-language -> MQL/SQL via LLM using schema + samples;
//     always show EXPLAIN + require confirmation
//   - adminapi.go: HTTP admin API behind internal/security auth
//
// Planned deps: go.opentelemetry.io/otel, prometheus/client_golang (or hand-rolled
// text exposition), encoding/json, net/http.
package observe
