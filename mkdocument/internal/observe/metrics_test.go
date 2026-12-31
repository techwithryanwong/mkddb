package observe

import (
	"context"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestMetricsRegistryPrometheusRenderGolden(t *testing.T) {
	r := NewMetricsRegistry()
	r.RegisterCounter("mkdocument_requests_total", "Total requests", "op")
	r.RegisterGauge("mkdocument_connections", "Active connections")
	r.RegisterHistogram("mkdocument_query_latency_seconds", "Query latency", DefaultHistogramBuckets, "collection")

	r.CounterAdd("mkdocument_requests_total", []core.Label{{Key: "op", Value: "find"}}, 1)
	r.CounterAdd("mkdocument_requests_total", []core.Label{{Key: "op", Value: "insert"}}, 2)
	r.CounterAdd("mkdocument_requests_total", []core.Label{{Key: "op", Value: "find"}}, 3)
	r.GaugeSet("mkdocument_connections", nil, 7)
	r.HistogramRecord("mkdocument_query_latency_seconds", []core.Label{{Key: "collection", Value: "orders"}}, 0.005)
	r.HistogramRecord("mkdocument_query_latency_seconds", []core.Label{{Key: "collection", Value: "orders"}}, 0.1)
	r.HistogramRecord("mkdocument_query_latency_seconds", []core.Label{{Key: "collection", Value: "orders"}}, 3)

	want := `# HELP mkdocument_connections Active connections
# TYPE mkdocument_connections gauge
mkdocument_connections 7
# HELP mkdocument_query_latency_seconds Query latency
# TYPE mkdocument_query_latency_seconds histogram
mkdocument_query_latency_seconds_bucket{collection="orders",le="0.005"} 1
mkdocument_query_latency_seconds_bucket{collection="orders",le="0.01"} 1
mkdocument_query_latency_seconds_bucket{collection="orders",le="0.025"} 1
mkdocument_query_latency_seconds_bucket{collection="orders",le="0.05"} 1
mkdocument_query_latency_seconds_bucket{collection="orders",le="0.1"} 2
mkdocument_query_latency_seconds_bucket{collection="orders",le="0.25"} 2
mkdocument_query_latency_seconds_bucket{collection="orders",le="0.5"} 2
mkdocument_query_latency_seconds_bucket{collection="orders",le="1"} 2
mkdocument_query_latency_seconds_bucket{collection="orders",le="2.5"} 2
mkdocument_query_latency_seconds_bucket{collection="orders",le="5"} 3
mkdocument_query_latency_seconds_bucket{collection="orders",le="10"} 3
mkdocument_query_latency_seconds_bucket{collection="orders",le="+Inf"} 3
mkdocument_query_latency_seconds_sum{collection="orders"} 3.105
mkdocument_query_latency_seconds_count{collection="orders"} 3
# HELP mkdocument_requests_total Total requests
# TYPE mkdocument_requests_total counter
mkdocument_requests_total{op="find"} 4
mkdocument_requests_total{op="insert"} 2
`
	got := r.RenderPrometheus()
	if got != want {
		t.Fatalf("prometheus render mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}
	// Render is deterministic across calls.
	if r.RenderPrometheus() != got {
		t.Fatal("render is not deterministic")
	}
}

func TestMetricsRegistryAdaptersAndHelpers(t *testing.T) {
	r := NewMetricsRegistry()
	// Auto-registration through core.Metrics with labels in different order.
	r.CounterAdd("auto_counter", []core.Label{{Key: "b", Value: `x"y`}, {Key: "a", Value: "1"}}, 5)
	r.CounterAdd("auto_counter", []core.Label{{Key: "a", Value: "1"}, {Key: "b", Value: `x"y`}}, 2)
	if v := r.CounterValue("auto_counter", core.Label{Key: "a", Value: "1"}, core.Label{Key: "b", Value: `x"y`}); v != 7 {
		t.Fatalf("auto counter = %d want 7", v)
	}
	out := r.RenderPrometheus()
	if !strings.Contains(out, `auto_counter{a="1",b="x\"y"} 7`) {
		t.Fatalf("escaped labels missing:\n%s", out)
	}
	if !strings.Contains(out, "# TYPE auto_counter counter") {
		t.Fatalf("TYPE line missing:\n%s", out)
	}

	r.GaugeAdd("g", nil, 3)
	r.GaugeAdd("g", nil, -1)
	if v := r.GaugeValue("g"); v != 2 {
		t.Fatalf("gauge = %d want 2", v)
	}
	r.RegisterHistogram("h", "hist", []float64{1, 10})
	r.HistogramRecord("h", nil, 0.5)
	r.HistogramRecord("h", nil, 5)
	r.HistogramRecord("h", nil, 20)
	snap, ok := r.Histogram("h")
	if !ok || snap.Count != 3 || snap.Sum != 25.5 {
		t.Fatalf("histogram snapshot = %+v ok=%v", snap, ok)
	}
	if len(snap.Buckets) != 2 || snap.Buckets[0].Count != 1 || snap.Buckets[1].Count != 2 {
		t.Fatalf("histogram buckets = %+v", snap.Buckets)
	}
	names := r.MetricNames()
	if len(names) != 3 || names[0] != "auto_counter" || names[1] != "g" || names[2] != "h" {
		t.Fatalf("metric names = %v", names)
	}
}

func TestMetricsRegistryConcurrent(t *testing.T) {
	r := NewMetricsRegistry()
	done := make(chan struct{})
	for g := 0; g < 8; g++ {
		go func() {
			for i := 0; i < 500; i++ {
				r.CounterAdd("c", []core.Label{{Key: "k", Value: "v"}}, 1)
				r.HistogramRecord("hist", nil, float64(i%100)/100)
				r.GaugeSet("g", nil, int64(i))
				_ = r.RenderPrometheus()
			}
			done <- struct{}{}
		}()
	}
	for g := 0; g < 8; g++ {
		<-done
	}
	if v := r.CounterValue("c", core.Label{Key: "k", Value: "v"}); v != 8*500 {
		t.Fatalf("counter = %d want %d", v, 8*500)
	}
	snap, _ := r.Histogram("hist")
	if snap.Count != 8*500 {
		t.Fatalf("histogram count = %d", snap.Count)
	}
}

func TestMetricsOTelSinkImplementsMetrics(t *testing.T) {
	var _ core.Metrics = NewOTelMetricSink(nil)
	var _ core.Metrics = (*MetricsRegistry)(nil)
	var _ core.Metrics = core.NoopMetrics{}
	// Nil meter sink must be safe to call through the nil receiver guard only;
	// a real meter is exercised in the tracing/OTel test file.
	var sink *OTelMetricSink
	sink.CounterAdd("x", nil, 1)
	sink.GaugeSet("x", nil, 1)
	sink.HistogramRecord("x", nil, 1)
	_ = context.Background()
}
