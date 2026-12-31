package observe

import (
	"context"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// OTelMetricSink adapts core.Metrics to an OpenTelemetry meter. Instrument
// handles are cached per metric name and labels are converted to OTel
// attributes on every observation.
type OTelMetricSink struct {
	meter metric.Meter

	mu         sync.Mutex
	counters   map[string]metric.Int64Counter
	gauges     map[string]metric.Int64Gauge
	histograms map[string]metric.Float64Histogram
}

// NewOTelMetricSink creates an adapter over meter.
func NewOTelMetricSink(meter metric.Meter) *OTelMetricSink {
	return &OTelMetricSink{
		meter:      meter,
		counters:   make(map[string]metric.Int64Counter),
		gauges:     make(map[string]metric.Int64Gauge),
		histograms: make(map[string]metric.Float64Histogram),
	}
}

func otelLabels(labels []core.Label) attribute.Set {
	kv := make([]attribute.KeyValue, 0, len(labels))
	seen := make(map[string]bool, len(labels))
	for _, l := range labels {
		if seen[l.Key] {
			continue
		}
		seen[l.Key] = true
		kv = append(kv, attribute.String(l.Key, l.Value))
	}
	return attribute.NewSet(kv...)
}

func (o *OTelMetricSink) counter(ctx context.Context, name string) (metric.Int64Counter, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if c, ok := o.counters[name]; ok {
		return c, nil
	}
	c, err := o.meter.Int64Counter(name)
	if err != nil {
		return nil, err
	}
	o.counters[name] = c
	return c, nil
}

func (o *OTelMetricSink) gauge(name string) (metric.Int64Gauge, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if g, ok := o.gauges[name]; ok {
		return g, nil
	}
	g, err := o.meter.Int64Gauge(name)
	if err != nil {
		return nil, err
	}
	o.gauges[name] = g
	return g, nil
}

func (o *OTelMetricSink) histogram(name string) (metric.Float64Histogram, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if h, ok := o.histograms[name]; ok {
		return h, nil
	}
	h, err := o.meter.Float64Histogram(name)
	if err != nil {
		return nil, err
	}
	o.histograms[name] = h
	return h, nil
}

// CounterAdd records a counter delta (implements core.Metrics).
func (o *OTelMetricSink) CounterAdd(name string, labels []core.Label, value uint64) {
	if o == nil {
		return
	}
	c, err := o.counter(context.Background(), name)
	if err != nil {
		return
	}
	c.Add(context.Background(), int64(value), metric.WithAttributeSet(otelLabels(labels)))
}

// GaugeSet records a gauge observation (implements core.Metrics).
func (o *OTelMetricSink) GaugeSet(name string, labels []core.Label, value int64) {
	if o == nil {
		return
	}
	g, err := o.gauge(name)
	if err != nil {
		return
	}
	g.Record(context.Background(), value, metric.WithAttributeSet(otelLabels(labels)))
}

// HistogramRecord records a histogram observation (implements core.Metrics).
func (o *OTelMetricSink) HistogramRecord(name string, labels []core.Label, value float64) {
	if o == nil {
		return
	}
	h, err := o.histogram(name)
	if err != nil {
		return
	}
	h.Record(context.Background(), value, metric.WithAttributeSet(otelLabels(labels)))
}

var _ core.Metrics = (*OTelMetricSink)(nil)
