package observe

// Distributed tracing integrations: OpenTelemetry spans around queries, storage
// operations, and replication RPCs; context propagation through protocol headers
// (Mongo `$comment` carries trace context when present).
//
// TODO(M12): use go.opentelemetry.io/otel; span attributes: collection, query
// shape hash, rows examined, index used, duration, error; sampling config; OTLP
// exporter; structured JSON logs (log/slog) with trace ids.

// TraceContext is a placeholder W3C traceparent (trace id + span id).
type TraceContext struct {
	TraceID [16]byte
	SpanID  [8]byte
}
