//! # mkdoc-observe
//!
//! Observability, admin surface, and AI-native features:
//! - `metrics`: registry + Prometheus/OTel exporters, per-collection/storage/WAL/
//!   query metrics (use mkdoc-core::metrics::Metrics trait)
//! - `tracing`: OpenTelemetry spans for queries/protocol requests; structured logs
//! - `slowlog`: slow query log, query profiler/samples, per-stage timings
//! - `advisor`: index advisor (query log mining -> recommend/create/drop indexes
//!   with approval; auto-indexing opt-in), unused index detection
//! - `regression`: plan/latency regression detection (compare plan hash + p50/p99
//!   by query shape across releases/deploys; alert)
//! - `nlquery`: natural-language -> MQL/SQL via LLM using schema + samples; always
//!   show EXPLAIN + require confirmation; grounded in collection metadata
//! - `admin_api`: HTTP admin API behind mkdoc-security auth: collections, docs,
//!   indexes, queries (explain/profile), change streams, cluster/replica/shard
//!   state, backup/restore, advisor, audit search
//!
//! Planned deps: `tracing`, `opentelemetry`, `prometheus` (or hand-rolled text
//! exposition), `serde_json`, HTTP server crate for admin API.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod admin_api;
pub mod advisor;
pub mod metrics;
pub mod nlquery;
pub mod regression;
pub mod slowlog;
pub mod tracing;

pub use metrics::MetricsRegistry;
