package observe

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPprofHandlerRequiresAdminAuth(t *testing.T) {
	h := PprofHandler(StaticTokenAuth("admin-secret"))

	req := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated pprof status = %d want 401", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"unauthorized"`) {
		t.Fatalf("error body = %s", rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	req.Header.Set("Authorization", "Bearer wrong")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token status = %d want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/debug/pprof/goroutine?debug=1", nil)
	req.Header.Set("Authorization", "Bearer admin-secret")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("authorized pprof status = %d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "goroutine") {
		t.Fatalf("pprof goroutine output = %s", rec.Body.String())
	}

	// Nil auth denies everything.
	denied := PprofHandler(nil)
	req = httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	rec = httptest.NewRecorder()
	denied.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("nil auth status = %d want 401", rec.Code)
	}
}

func TestMetricsHandlerAuthAndExposition(t *testing.T) {
	reg := NewMetricsRegistry()
	reg.CounterAdd("mkdocument_test_total", nil, 4)
	h := MetricsHandler(reg, StaticTokenAuth("tok"))

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("metrics unauthenticated status = %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("content-type = %q", ct)
	}
	body, _ := io.ReadAll(rec.Result().Body)
	if !strings.Contains(string(body), "mkdocument_test_total 4") {
		t.Fatalf("metrics body = %s", body)
	}

	req = httptest.NewRequest(http.MethodPost, "/metrics", nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("metrics POST status = %d", rec.Code)
	}
}

func TestNewBundle(t *testing.T) {
	b, err := NewBundle(BundleConfig{ServiceName: "mkdocument-test", SlowLog: SlowLogConfig{ThresholdMS: 5}})
	if err != nil {
		t.Fatal(err)
	}
	if b.Metrics == nil || b.Tracer == nil || b.Fake == nil || b.SlowLog == nil || b.Logger == nil {
		t.Fatalf("bundle incomplete: %+v", b)
	}
	_, span := b.Tracer.StartQuery(context.Background(), "c", "")
	span.End()
	if len(b.Fake.Spans()) != 1 {
		t.Fatalf("fake exporter spans = %d", len(b.Fake.Spans()))
	}
	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}
