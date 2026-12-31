//! Distributed tracing integrations: OpenTelemetry spans around queries, storage
//! operations, replication RPCs; context propagation through protocol headers
//! (Mongo comment field / `$comment` carries trace context if present).
//!
//! TODO(M12): use `tracing` + `opentelemetry` crates; span attributes: collection,
//! query shape hash, rows examined, index used, duration, error; sampling config;
//! OTLP exporter; structured JSON logs with trace ids.
