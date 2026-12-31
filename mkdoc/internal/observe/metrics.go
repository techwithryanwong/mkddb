package observe

import (
	"fmt"
	"sort"
	"strings"
)

// MetricsRegistry is a low-contention metrics registry (skeleton: plain map;
// TODO(M12): shard per worker or use atomics for hot counters).
//
// Metric naming convention: mkdoc_<subsystem>_<name>_<unit>
// (e.g. mkdoc_query_latency_seconds).
type MetricsRegistry struct {
	Counters map[string]map[string]uint64
}

// NewMetricsRegistry creates an empty registry.
func NewMetricsRegistry() *MetricsRegistry {
	return &MetricsRegistry{Counters: make(map[string]map[string]uint64)}
}

// RenderPrometheus renders the registry in Prometheus text exposition format.
// TODO(M12): include HELP/TYPE lines, gauges, histograms; or use
// prometheus/client_golang.
func (r *MetricsRegistry) RenderPrometheus() string {
	var b strings.Builder
	names := make([]string, 0, len(r.Counters))
	for name := range r.Counters {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		fmt.Fprintf(&b, "# TYPE %s counter\n", name)
		labels := make([]string, 0, len(r.Counters[name]))
		for l := range r.Counters[name] {
			labels = append(labels, l)
		}
		sort.Strings(labels)
		for _, l := range labels {
			fmt.Fprintf(&b, "%s%s %d\n", name, l, r.Counters[name][l])
		}
	}
	return b.String()
}
