package observe

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Distributed tracing integrations: OpenTelemetry spans around queries, storage
// operations, and replication RPCs; context propagation through protocol headers
// (the Mongo `$comment` field carries a W3C traceparent when present); and
// structured JSON logs (log/slog) enriched with trace/span ids.

// TraceContext is a placeholder W3C traceparent (trace id + span id) kept for
// callers that only need the identifiers without importing otel.
type TraceContext struct {
	TraceID [16]byte
	SpanID  [8]byte
}

// Span attribute keys used by the instrumentation helpers.
const (
	AttrCollection   = "db.collection.name"
	AttrNamespace    = "db.namespace"
	AttrOperation    = "db.operation.name"
	AttrShapeHash    = "mkdocument.query.shape_hash"
	AttrRowsExamined = "mkdocument.query.rows_examined"
	AttrRowsReturned = "mkdocument.query.rows_returned"
	AttrIndexUsed    = "mkdocument.query.index_used"
	AttrError        = "error.type"
	AttrSyncClient   = "mkdocument.sync.client_id"
	AttrSyncScope    = "mkdocument.sync.scope_id"
	AttrRaftPeer     = "mkdocument.raft.peer"
)

// ExportedSpan is a serializable snapshot of an ended span for fake exporters.
type ExportedSpan struct {
	Name          string
	TraceID       string
	SpanID        string
	ParentSpanID  string
	Kind          trace.SpanKind
	Attributes    map[string]any
	StatusCode    codes.Code
	StatusMessage string
	Start         time.Time
	End           time.Time
}

// FakeExporter is an in-memory sdktrace.SpanExporter for tests and diagnostics.
type FakeExporter struct {
	mu    sync.Mutex
	spans []ExportedSpan
}

// NewFakeExporter creates an empty fake span exporter.
func NewFakeExporter() *FakeExporter { return &FakeExporter{} }

// ExportSpans captures ended spans.
func (f *FakeExporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range spans {
		if s == nil {
			continue
		}
		attrs := make(map[string]any, len(s.Attributes()))
		for _, kv := range s.Attributes() {
			attrs[string(kv.Key)] = kv.Value.AsInterface()
		}
		sc := s.SpanContext()
		es := ExportedSpan{
			Name:       s.Name(),
			Kind:       s.SpanKind(),
			Attributes: attrs,
			Start:      s.StartTime(),
			End:        s.EndTime(),
		}
		if sc.IsValid() {
			es.TraceID = sc.TraceID().String()
			es.SpanID = sc.SpanID().String()
		}
		if parent := s.Parent(); parent.IsValid() {
			es.ParentSpanID = parent.SpanID().String()
		}
		st := s.Status()
		es.StatusCode = st.Code
		es.StatusMessage = st.Description
		f.spans = append(f.spans, es)
	}
	return nil
}

// Shutdown implements sdktrace.SpanExporter.
func (f *FakeExporter) Shutdown(context.Context) error { return nil }

// ForceFlush implements sdktrace.SpanExporter.
func (f *FakeExporter) ForceFlush(context.Context) error { return nil }

// Spans returns a copy of the captured spans.
func (f *FakeExporter) Spans() []ExportedSpan {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ExportedSpan(nil), f.spans...)
}

// Reset drops all captured spans.
func (f *FakeExporter) Reset() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.spans = nil
	f.mu.Unlock()
}

// Find returns captured spans whose name matches exactly.
func (f *FakeExporter) Find(name string) []ExportedSpan {
	var out []ExportedSpan
	for _, s := range f.Spans() {
		if s.Name == name {
			out = append(out, s)
		}
	}
	return out
}

// TraceConfig configures a Tracer.
type TraceConfig struct {
	ServiceName string
	// Exporter receives ended spans; nil disables export.
	Exporter sdktrace.SpanExporter
	// SampleRatio in [0,1]; values <= 0 default to 1.0 (AlwaysSample).
	SampleRatio float64
	// ResourceAttributes are attached to every span's resource.
	ResourceAttributes []attribute.KeyValue
	// SyncExporter forces synchronous export (test-friendly); false only takes
	// effect when an exporter is set and uses the SDK default batch processor.
	Batch bool
}

// Tracer wraps an OpenTelemetry TracerProvider with the process propagator.
type Tracer struct {
	provider *sdktrace.TracerProvider
	tracer   trace.Tracer
	prop     propagation.TextMapPropagator
}

// NewTracer builds a TracerProvider. With a nil exporter spans are still
// created/context-propagated but not exported.
func NewTracer(cfg TraceConfig) (*Tracer, error) {
	if cfg.ServiceName == "" {
		cfg.ServiceName = "mkdocument"
	}
	attrs := []attribute.KeyValue{attribute.String("service.name", cfg.ServiceName)}
	attrs = append(attrs, cfg.ResourceAttributes...)
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(resource.NewSchemaless(attrs...)),
	}
	ratio := cfg.SampleRatio
	if ratio <= 0 || ratio > 1 {
		ratio = 1
	}
	if ratio < 1 {
		opts = append(opts, sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))))
	}
	if cfg.Exporter != nil {
		if cfg.Batch {
			opts = append(opts, sdktrace.WithBatcher(cfg.Exporter))
		} else {
			opts = append(opts, sdktrace.WithSyncer(cfg.Exporter))
		}
	}
	provider := sdktrace.NewTracerProvider(opts...)
	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(prop)
	return &Tracer{
		provider: provider,
		tracer:   provider.Tracer("mkdocument"),
		prop:     prop,
	}, nil
}

// NewTestTracer creates a tracer exporting synchronously into a FakeExporter.
func NewTestTracer(serviceName string) (*Tracer, *FakeExporter, error) {
	exp := NewFakeExporter()
	tr, err := NewTracer(TraceConfig{ServiceName: serviceName, Exporter: exp})
	if err != nil {
		return nil, nil, err
	}
	return tr, exp, nil
}

// Provider returns the underlying SDK provider.
func (t *Tracer) Provider() *sdktrace.TracerProvider {
	if t == nil {
		return nil
	}
	return t.provider
}

// OTelTracer returns the raw OpenTelemetry tracer.
func (t *Tracer) OTelTracer() trace.Tracer {
	if t == nil || t.tracer == nil {
		return trace.NewNoopTracerProvider().Tracer("mkdocument")
	}
	return t.tracer
}

// Propagator returns the configured text map propagator.
func (t *Tracer) Propagator() propagation.TextMapPropagator {
	if t == nil || t.prop == nil {
		return propagation.NewCompositeTextMapPropagator(propagation.TraceContext{})
	}
	return t.prop
}

// Shutdown flushes and tears down the provider.
func (t *Tracer) Shutdown(ctx context.Context) error {
	if t == nil || t.provider == nil {
		return nil
	}
	return t.provider.Shutdown(ctx)
}

// ForceFlush flushes pending exported spans.
func (t *Tracer) ForceFlush(ctx context.Context) error {
	if t == nil || t.provider == nil {
		return nil
	}
	return t.provider.ForceFlush(ctx)
}

// Start begins a span with attributes.
func (t *Tracer) Start(ctx context.Context, name string, kind trace.SpanKind, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	return t.OTelTracer().Start(ctx, name, trace.WithSpanKind(kind), trace.WithAttributes(attrs...))
}

// StartQuery starts a query execution span with standard attributes.
func (t *Tracer) StartQuery(ctx context.Context, collection, shapeHash string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	base := []attribute.KeyValue{
		attribute.String(AttrCollection, collection),
		attribute.String("db.operation.name", "query"),
	}
	if shapeHash != "" {
		base = append(base, attribute.String(AttrShapeHash, shapeHash))
	}
	base = append(base, attrs...)
	return t.Start(ctx, "mkdocument.query", trace.SpanKindServer, base...)
}

// StartStorage starts a storage operation span with standard attributes.
func (t *Tracer) StartStorage(ctx context.Context, op, collection string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	base := []attribute.KeyValue{
		attribute.String(AttrOperation, op),
		attribute.String(AttrCollection, collection),
	}
	base = append(base, attrs...)
	return t.Start(ctx, "mkdocument.storage."+op, trace.SpanKindInternal, base...)
}

// StartRPC starts a replication RPC span with standard attributes.
func (t *Tracer) StartRPC(ctx context.Context, method, peer string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	base := []attribute.KeyValue{
		attribute.String(AttrOperation, method),
		attribute.String(AttrRaftPeer, peer),
	}
	base = append(base, attrs...)
	return t.Start(ctx, "mkdocument.rpc."+method, trace.SpanKindClient, base...)
}

// SetSpanError records err on span and marks its status as error.
func SetSpanError(span trace.Span, err error) {
	if span == nil || err == nil {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	span.SetAttributes(attribute.String(AttrError, errorType(err)))
}

func errorType(err error) string {
	if err == nil {
		return ""
	}
	var ce interface {
		Kind() interface{ String() string }
	}
	_ = ce
	if errors.Is(err, context.Canceled) {
		return "context_canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "context_deadline_exceeded"
	}
	return "error"
}

// TraceID returns the active span trace id (32 hex chars) or "".
func TraceID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

// SpanID returns the active span id (16 hex chars) or "".
func SpanID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.SpanID().String()
}

// TraceContextFromContext extracts the W3C identifiers.
func TraceContextFromContext(ctx context.Context) (TraceContext, bool) {
	if ctx == nil {
		return TraceContext{}, false
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return TraceContext{}, false
	}
	var out TraceContext
	idBytes := sc.TraceID()
	copy(out.TraceID[:], idBytes[:])
	spanBytes := sc.SpanID()
	copy(out.SpanID[:], spanBytes[:])
	return out, true
}

type mapCarrier map[string]string

func (m mapCarrier) Get(key string) string { return m[key] }
func (m mapCarrier) Set(key, value string) { m[key] = value }
func (m mapCarrier) Keys() []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// InjectTraceComment returns comment with the active span's W3C traceparent
// appended. Empty/invalid contexts return comment unchanged.
func InjectTraceComment(ctx context.Context, comment string) string {
	if ctx == nil {
		return comment
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return comment
	}
	carrier := mapCarrier{}
	(propagation.TraceContext{}).Inject(ctx, carrier)
	tp := carrier["traceparent"]
	if tp == "" {
		return comment
	}
	token := "traceparent=" + tp
	if ts := carrier["tracestate"]; ts != "" {
		token += ";tracestate=" + ts
	}
	if strings.Contains(comment, "traceparent=") {
		return comment
	}
	if strings.TrimSpace(comment) == "" {
		return token
	}
	return comment + " " + token
}

type commentJSON struct {
	TraceParent string `json:"traceparent,omitempty"`
	TraceState  string `json:"tracestate,omitempty"`
}

// ExtractTraceContext parses a W3C trace context carried in a Mongo `$comment`
// value (plain "traceparent=..." tokens or a JSON object) and returns a child
// context. Invalid or absent values return ctx unchanged.
func ExtractTraceContext(ctx context.Context, comment string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	tr := strings.TrimSpace(comment)
	if tr == "" {
		return ctx
	}
	carrier := mapCarrier{}
	if strings.HasPrefix(tr, "{") {
		var c commentJSON
		if err := json.Unmarshal([]byte(tr), &c); err == nil && c.TraceParent != "" {
			carrier["traceparent"] = c.TraceParent
			if c.TraceState != "" {
				carrier["tracestate"] = c.TraceState
			}
		}
	}
	if carrier["traceparent"] == "" {
		// Scan whitespace/semicolon/comma separated key=value tokens.
		fields := strings.FieldsFunc(tr, func(r rune) bool {
			switch r {
			case ' ', '\t', '\n', '\r', ';', ',', '&':
				return true
			}
			return false
		})
		for _, f := range fields {
			trimmed := strings.Trim(f, `"'`)
			if v, ok := strings.CutPrefix(trimmed, "traceparent="); ok && v != "" {
				carrier["traceparent"] = strings.Trim(v, `"'`)
			} else if v, ok := strings.CutPrefix(trimmed, "tracestate="); ok && v != "" {
				carrier["tracestate"] = strings.Trim(v, `"'`)
			} else if looksLikeTraceParent(trimmed) {
				carrier["traceparent"] = trimmed
			}
		}
	}
	if carrier["traceparent"] == "" {
		return ctx
	}
	return (propagation.TraceContext{}).Extract(ctx, carrier)
}

func looksLikeTraceParent(s string) bool {
	// version-traceid-spanid-flags: 2-32-16-2 lowercase hex.
	if len(s) != 55 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 2 || i == 35 || i == 52 {
			if c != '-' {
				return false
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return s[0:2] != "ff"
}

// TraceParent returns the active span's W3C traceparent header value or "".
func TraceParent(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	carrier := mapCarrier{}
	(propagation.TraceContext{}).Inject(ctx, carrier)
	return carrier["traceparent"]
}

// StructuredLogger emits JSON slog records enriched with trace ids.
type StructuredLogger struct {
	logger *slog.Logger
}

// LogConfig configures NewJSONLogger.
type LogConfig struct {
	ServiceName string
	Level       slog.Level
	Writer      io.Writer
}

// NewJSONLogger builds a JSON slog logger.
func NewJSONLogger(cfg LogConfig) *StructuredLogger {
	if cfg.ServiceName == "" {
		cfg.ServiceName = "mkdocument"
	}
	if cfg.Writer == nil {
		cfg.Writer = io.Discard
	}
	h := slog.NewJSONHandler(cfg.Writer, &slog.HandlerOptions{Level: cfg.Level})
	return &StructuredLogger{logger: slog.New(h).With("service", cfg.ServiceName)}
}

// Logger returns the underlying slog logger.
func (l *StructuredLogger) Logger() *slog.Logger {
	if l == nil || l.logger == nil {
		return slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return l.logger
}

// With returns a logger with additional attributes.
func (l *StructuredLogger) With(kv ...any) *slog.Logger { return l.Logger().With(kv...) }

// WithContext returns a logger enriched with trace_id/span_id when present.
func (l *StructuredLogger) WithContext(ctx context.Context) *slog.Logger {
	logger := l.Logger()
	if tid := TraceID(ctx); tid != "" {
		logger = logger.With("trace_id", tid)
	}
	if sid := SpanID(ctx); sid != "" {
		logger = logger.With("span_id", sid)
	}
	return logger
}

// Log writes a context-enriched record at level.
func (l *StructuredLogger) Log(ctx context.Context, level slog.Level, msg string, kv ...any) {
	l.WithContext(ctx).Log(ctx, level, msg, kv...)
}

// Debug logs at debug level.
func (l *StructuredLogger) Debug(ctx context.Context, msg string, kv ...any) {
	l.Log(ctx, slog.LevelDebug, msg, kv...)
}

// Info logs at info level.
func (l *StructuredLogger) Info(ctx context.Context, msg string, kv ...any) {
	l.Log(ctx, slog.LevelInfo, msg, kv...)
}

// Warn logs at warn level.
func (l *StructuredLogger) Warn(ctx context.Context, msg string, kv ...any) {
	l.Log(ctx, slog.LevelWarn, msg, kv...)
}

// Error logs at error level.
func (l *StructuredLogger) Error(ctx context.Context, msg string, kv ...any) {
	l.Log(ctx, slog.LevelError, msg, kv...)
}
