// Package observe covers observability, the admin surface, and AI-native features:
//
//   - metrics.go: Prometheus text registry, core.Metrics adapters (registry +
//     OpenTelemetry meter sink), HELP/TYPE/histogram/gauges rendering
//   - tracing.go: OpenTelemetry spans for queries/storage/RPCs, W3C trace
//     context propagation through Mongo `$comment`, structured JSON slog logs
//   - slowlog.go: slow query log ring buffer, profiler levels off/slow/all,
//     capped system.profile samples and per-shape latency/row aggregates
//   - observe.go: admin-protected pprof and metrics HTTP handlers
//   - advisor.go: index advisor (query log mining -> recommend/create/drop indexes
//     with approval; auto-indexing opt-in), unused index detection
//   - regression.go: plan/latency regression detection (plan hash + p50/p99 by
//     query shape across deploys)
//   - nlquery.go: natural-language -> MQL/SQL via LLM using schema + samples;
//     always show EXPLAIN + require confirmation
//   - adminapi.go: HTTP admin API behind internal/security auth
package observe

import (
	"context"
	"crypto/subtle"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strings"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// AdminAuth is an authorization predicate for observability endpoints (bearer
// token, admin session cookie, RBAC: supplied by the server/admin layer).
type AdminAuth func(r *http.Request) bool

// StaticTokenAuth returns an AdminAuth accepting a fixed bearer token.
func StaticTokenAuth(token string) AdminAuth {
	return func(r *http.Request) bool {
		if token == "" || r == nil {
			return false
		}
		h := r.Header.Get("Authorization")
		v, ok := strings.CutPrefix(h, "Bearer ")
		if !ok || v == "" {
			return false
		}
		return subtle.ConstantTimeCompare([]byte(v), []byte(token)) == 1
	}
}

func writeAdminAuthError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("WWW-Authenticate", `Bearer realm="mkdocument-admin"`)
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"error":{"code":"` + code + `","message":"` + msg + `"}}`))
}

// PprofHandler serves net/http/pprof behind admin auth. pprof is never exposed
// without a passing auth predicate; nil auth rejects every request.
func PprofHandler(auth AdminAuth) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	for _, name := range []string{"allocs", "block", "goroutine", "heap", "mutex", "threadcreate"} {
		n := name
		mux.Handle("/debug/pprof/"+n, pprof.Handler(n))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if auth == nil || !auth(r) {
			writeAdminAuthError(w, http.StatusUnauthorized, "unauthorized", "admin authentication required")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// MetricsHandler serves Prometheus text exposition for registry behind auth.
// If auth is nil the handler denies all requests (metrics are admin-gated).
func MetricsHandler(registry *MetricsRegistry, auth AdminAuth) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if auth == nil || !auth(r) {
			writeAdminAuthError(w, http.StatusUnauthorized, "unauthorized", "admin authentication required")
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(registry.RenderPrometheus()))
		}
	})
}

// Bundle groups the runtime observability components for server wiring.
type Bundle struct {
	Metrics *MetricsRegistry
	Tracer  *Tracer
	Fake    *FakeExporter
	SlowLog *SlowLog
	Logger  *StructuredLogger
}

// BundleConfig configures NewBundle.
type BundleConfig struct {
	ServiceName string
	Exporter    sdktrace.SpanExporter
	LogLevel    slog.Level
	LogWriter   io.Writer
	SlowLog     SlowLogConfig
}

// NewBundle builds the default runtime observability bundle with a Prometheus
// registry, an OTel tracer (using a FakeExporter when Exporter is nil), a JSON
// structured logger and the slow log/profiler.
func NewBundle(cfg BundleConfig) (*Bundle, error) {
	exp := cfg.Exporter
	fake := (*FakeExporter)(nil)
	if exp == nil {
		fake = NewFakeExporter()
		exp = fake
	}
	tracer, err := NewTracer(TraceConfig{ServiceName: cfg.ServiceName, Exporter: exp})
	if err != nil {
		return nil, err
	}
	return &Bundle{
		Metrics: NewMetricsRegistry(),
		Tracer:  tracer,
		Fake:    fake,
		SlowLog: NewSlowLog(cfg.SlowLog),
		Logger:  NewJSONLogger(LogConfig{ServiceName: cfg.ServiceName, Level: cfg.LogLevel, Writer: cfg.LogWriter}),
	}, nil
}

// Shutdown flushes and closes the observability bundle.
func (b *Bundle) Shutdown(ctx context.Context) error {
	if b == nil || b.Tracer == nil {
		return nil
	}
	return b.Tracer.Shutdown(ctx)
}
