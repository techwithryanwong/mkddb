package observe

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// MetricsRegistry is a low-contention metrics registry implementing core.Metrics.
//
// Metric naming convention: mkdocument_<subsystem>_<name>_<unit>
// (e.g. mkdocument_query_latency_seconds). Families are counters, gauges or
// histograms; RenderPrometheus emits deterministic Prometheus text exposition
// with HELP/TYPE lines, labeled series, gauges and histogram buckets.
type MetricsRegistry struct {
	mu         sync.RWMutex
	families   map[string]*metricFamily
	registered bool
}

type metricKind string

const (
	kindCounter   metricKind = "counter"
	kindGauge     metricKind = "gauge"
	kindHistogram metricKind = "histogram"
)

type metricFamily struct {
	name       string
	help       string
	kind       metricKind
	labelNames []string
	buckets    []float64
	series     map[string]*metricSeries
}

type metricSeries struct {
	labels    map[string]string
	counter   uint64
	gauge     int64
	histSum   float64
	histCount uint64
	histBucks []uint64
}

// DefaultHistogramBuckets are Prometheus-compatible default buckets (seconds).
var DefaultHistogramBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// NewMetricsRegistry creates an empty registry.
func NewMetricsRegistry() *MetricsRegistry {
	return &MetricsRegistry{families: make(map[string]*metricFamily)}
}

// sanitizeMetricName maps arbitrary names onto Prometheus's metric charset.
func sanitizeMetricName(name string) string {
	if name == "" {
		return "_"
	}
	var b strings.Builder
	for i, r := range name {
		valid := r == '_' || r == ':' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9')
		if i == 0 && r >= '0' && r <= '9' {
			valid = false
		}
		if valid {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func sanitizeLabelName(name string) string {
	if name == "" {
		return "_"
	}
	var b strings.Builder
	for i, r := range name {
		valid := r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9')
		if valid {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func escapeLabelValue(v string) string {
	r := strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"")
	return r.Replace(v)
}

func (r *MetricsRegistry) ensureInitLocked() {
	if r.families == nil {
		r.families = make(map[string]*metricFamily)
	}
}

// RegisterCounter declares a counter family with the given label names.
func (r *MetricsRegistry) RegisterCounter(name, help string, labelNames ...string) *MetricsRegistry {
	r.register(name, help, kindCounter, nil, labelNames)
	return r
}

// RegisterGauge declares a gauge family with the given label names.
func (r *MetricsRegistry) RegisterGauge(name, help string, labelNames ...string) *MetricsRegistry {
	r.register(name, help, kindGauge, nil, labelNames)
	return r
}

// RegisterHistogram declares a histogram family with buckets and label names.
// Nil/empty buckets uses DefaultHistogramBuckets.
func (r *MetricsRegistry) RegisterHistogram(name, help string, buckets []float64, labelNames ...string) *MetricsRegistry {
	if len(buckets) == 0 {
		buckets = DefaultHistogramBuckets
	}
	cp := append([]float64(nil), buckets...)
	sort.Float64s(cp)
	r.register(name, help, kindHistogram, cp, labelNames)
	return r
}

func (r *MetricsRegistry) register(name, help string, kind metricKind, buckets []float64, labelNames []string) {
	name = sanitizeMetricName(name)
	labels := make([]string, len(labelNames))
	for i, l := range labelNames {
		labels[i] = sanitizeLabelName(l)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitLocked()
	if fam, ok := r.families[name]; ok {
		fam.help = help
		if len(labels) > 0 {
			fam.labelNames = labels
		}
		if kind == kindHistogram && len(buckets) > 0 && len(fam.buckets) == 0 {
			fam.buckets = buckets
		}
		return
	}
	r.families[name] = &metricFamily{
		name:       name,
		help:       help,
		kind:       kind,
		labelNames: labels,
		buckets:    buckets,
		series:     make(map[string]*metricSeries),
	}
}

// seriesFor returns the series for labels, auto-registering the family with
// sorted label names when needed. Caller holds r.mu.
func (r *MetricsRegistry) seriesForLocked(name string, kind metricKind, labels []core.Label) *metricSeries {
	name = sanitizeMetricName(name)
	fam, ok := r.families[name]
	if !ok {
		keys := make([]string, 0, len(labels))
		seen := map[string]bool{}
		for _, l := range labels {
			k := sanitizeLabelName(l.Key)
			if !seen[k] {
				seen[k] = true
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		fam = &metricFamily{name: name, kind: kind, labelNames: keys, series: make(map[string]*metricSeries)}
		if kind == kindHistogram {
			fam.buckets = append([]float64(nil), DefaultHistogramBuckets...)
		}
		r.families[name] = fam
	}
	vals := make(map[string]string, len(labels))
	for _, l := range labels {
		vals[sanitizeLabelName(l.Key)] = l.Value
	}
	key := seriesKey(fam.labelNames, vals)
	s := fam.series[key]
	if s == nil {
		s = &metricSeries{labels: vals}
		if kind == kindHistogram || fam.kind == kindHistogram {
			s.histBucks = make([]uint64, len(fam.buckets))
		}
		fam.series[key] = s
	}
	return s
}

func seriesKey(labelNames []string, vals map[string]string) string {
	if len(labelNames) == 0 {
		return ""
	}
	var b strings.Builder
	for i, name := range labelNames {
		if i > 0 {
			b.WriteByte(0)
		}
		b.WriteString(name)
		b.WriteByte('=')
		b.WriteString(vals[name])
	}
	return b.String()
}

// CounterAdd increments a counter (implements core.Metrics).
func (r *MetricsRegistry) CounterAdd(name string, labels []core.Label, value uint64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitLocked()
	r.seriesForLocked(name, kindCounter, labels).counter += value
}

// GaugeSet sets a gauge (implements core.Metrics).
func (r *MetricsRegistry) GaugeSet(name string, labels []core.Label, value int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitLocked()
	r.seriesForLocked(name, kindGauge, labels).gauge = value
}

// GaugeAdd adds delta to a gauge.
func (r *MetricsRegistry) GaugeAdd(name string, labels []core.Label, delta int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitLocked()
	r.seriesForLocked(name, kindGauge, labels).gauge += delta
}

// HistogramRecord observes a value (implements core.Metrics).
func (r *MetricsRegistry) HistogramRecord(name string, labels []core.Label, value float64) {
	if r == nil {
		return
	}
	if math.IsNaN(value) {
		value = 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitLocked()
	s := r.seriesForLocked(name, kindHistogram, labels)
	fam := r.families[sanitizeMetricName(name)]
	if len(s.histBucks) < len(fam.buckets) {
		s.histBucks = append(s.histBucks, make([]uint64, len(fam.buckets)-len(s.histBucks))...)
	} else if len(s.histBucks) > len(fam.buckets) {
		s.histBucks = s.histBucks[:len(fam.buckets)]
	}
	idx := sort.SearchFloat64s(fam.buckets, value)
	if idx < len(s.histBucks) {
		s.histBucks[idx]++
	}
	s.histCount++
	s.histSum += value
}

func formatFloat(v float64) string {
	if math.IsInf(v, 1) {
		return "+Inf"
	}
	if math.IsInf(v, -1) {
		return "-Inf"
	}
	if math.IsNaN(v) {
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func renderLabels(labelNames []string, vals map[string]string, le *string) string {
	if len(labelNames) == 0 && le == nil {
		return ""
	}
	var b strings.Builder
	b.WriteByte('{')
	first := true
	for _, name := range labelNames {
		if !first {
			b.WriteByte(',')
		}
		first = false
		b.WriteString(name)
		b.WriteString(`="`)
		b.WriteString(escapeLabelValue(vals[name]))
		b.WriteByte('"')
	}
	if le != nil {
		if !first {
			b.WriteByte(',')
		}
		b.WriteString(`le="`)
		b.WriteString(escapeLabelValue(*le))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// RenderPrometheus renders the registry in Prometheus text exposition format.
func (r *MetricsRegistry) RenderPrometheus() string {
	if r == nil {
		return ""
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.families))
	for name := range r.families {
		names = append(names, name)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		fam := r.families[name]
		if fam.help != "" {
			fmt.Fprintf(&b, "# HELP %s %s\n", fam.name, escapeHelp(fam.help))
		}
		fmt.Fprintf(&b, "# TYPE %s %s\n", fam.name, fam.kind)
		keys := make([]string, 0, len(fam.series))
		for k := range fam.series {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			s := fam.series[k]
			switch fam.kind {
			case kindCounter:
				fmt.Fprintf(&b, "%s%s %d\n", fam.name, renderLabels(fam.labelNames, s.labels, nil), s.counter)
			case kindGauge:
				fmt.Fprintf(&b, "%s%s %d\n", fam.name, renderLabels(fam.labelNames, s.labels, nil), s.gauge)
			case kindHistogram:
				var cumulative uint64
				for i, bound := range fam.buckets {
					var c uint64
					if i < len(s.histBucks) {
						c = s.histBucks[i]
					}
					cumulative += c
					le := formatFloat(bound)
					fmt.Fprintf(&b, "%s_bucket%s %d\n", fam.name, renderLabels(fam.labelNames, s.labels, &le), cumulative)
				}
				posInf := "+Inf"
				fmt.Fprintf(&b, "%s_bucket%s %d\n", fam.name, renderLabels(fam.labelNames, s.labels, &posInf), s.histCount)
				fmt.Fprintf(&b, "%s_sum%s %s\n", fam.name, renderLabels(fam.labelNames, s.labels, nil), formatFloat(s.histSum))
				fmt.Fprintf(&b, "%s_count%s %d\n", fam.name, renderLabels(fam.labelNames, s.labels, nil), s.histCount)
			}
		}
	}
	return b.String()
}

func escapeHelp(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "\\", "\\\\"), "\n", "\\n")
}

// CounterValue returns the current counter value (0 when absent).
func (r *MetricsRegistry) CounterValue(name string, labels ...core.Label) uint64 {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	fam := r.families[sanitizeMetricName(name)]
	if fam == nil {
		return 0
	}
	vals := make(map[string]string, len(labels))
	for _, l := range labels {
		vals[sanitizeLabelName(l.Key)] = l.Value
	}
	s := fam.series[seriesKey(fam.labelNames, vals)]
	if s == nil {
		return 0
	}
	return s.counter
}

// GaugeValue returns the current gauge value (0 when absent).
func (r *MetricsRegistry) GaugeValue(name string, labels ...core.Label) int64 {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	fam := r.families[sanitizeMetricName(name)]
	if fam == nil {
		return 0
	}
	vals := make(map[string]string, len(labels))
	for _, l := range labels {
		vals[sanitizeLabelName(l.Key)] = l.Value
	}
	s := fam.series[seriesKey(fam.labelNames, vals)]
	if s == nil {
		return 0
	}
	return s.gauge
}

// HistogramBucket is one cumulative histogram bucket.
type HistogramBucket struct {
	UpperBound float64
	Count      uint64
}

// HistogramSnapshot is a point-in-time histogram observation.
type HistogramSnapshot struct {
	Count   uint64
	Sum     float64
	Buckets []HistogramBucket
}

// Histogram returns a snapshot for a histogram series.
func (r *MetricsRegistry) Histogram(name string, labels ...core.Label) (HistogramSnapshot, bool) {
	if r == nil {
		return HistogramSnapshot{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	fam := r.families[sanitizeMetricName(name)]
	if fam == nil || fam.kind != kindHistogram {
		return HistogramSnapshot{}, false
	}
	vals := make(map[string]string, len(labels))
	for _, l := range labels {
		vals[sanitizeLabelName(l.Key)] = l.Value
	}
	s := fam.series[seriesKey(fam.labelNames, vals)]
	if s == nil {
		return HistogramSnapshot{}, false
	}
	snap := HistogramSnapshot{Count: s.histCount, Sum: s.histSum}
	var cumulative uint64
	for i, bound := range fam.buckets {
		var c uint64
		if i < len(s.histBucks) {
			c = s.histBucks[i]
		}
		cumulative += c
		snap.Buckets = append(snap.Buckets, HistogramBucket{UpperBound: bound, Count: cumulative})
	}
	return snap, true
}

// MetricNames returns the registered family names in sorted order.
func (r *MetricsRegistry) MetricNames() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.families))
	for name := range r.families {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

var _ core.Metrics = (*MetricsRegistry)(nil)
