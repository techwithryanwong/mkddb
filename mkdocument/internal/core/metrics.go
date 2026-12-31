package core

// Metrics is the minimal metrics abstraction every layer uses, so the core has
// no dependency on Prometheus/OpenTelemetry.
// TODO(M12): Prometheus/OTel adapters live in internal/observe.
type Metrics interface {
	CounterAdd(name string, labels []Label, value uint64)
	GaugeSet(name string, labels []Label, value int64)
	HistogramRecord(name string, labels []Label, value float64)
}

// Label is a metric label pair.
type Label struct {
	Key, Value string
}

// NoopMetrics discards everything (used by tests and embedded mode by default).
type NoopMetrics struct{}

func (NoopMetrics) CounterAdd(string, []Label, uint64)       {}
func (NoopMetrics) GaugeSet(string, []Label, int64)          {}
func (NoopMetrics) HistogramRecord(string, []Label, float64) {}
