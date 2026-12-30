package main

import (
	"sort"
	"time"
)

// LatencyStats summarizes measured query durations.
type LatencyStats struct {
	Count     int     `json:"count"`
	P50Us     float64 `json:"p50_us"`
	P95Us     float64 `json:"p95_us"`
	P99Us     float64 `json:"p99_us"`
	MeanUs    float64 `json:"mean_us"`
	OpsPerSec float64 `json:"ops_per_sec"`
	TotalSecs float64 `json:"total_seconds"`
}

func summarize(durs []time.Duration) LatencyStats {
	if len(durs) == 0 {
		return LatencyStats{}
	}
	sorted := make([]time.Duration, len(durs))
	copy(sorted, durs)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	var total time.Duration
	for _, d := range durs {
		total += d
	}
	pct := func(p float64) float64 {
		if len(sorted) == 0 {
			return 0
		}
		idx := int(float64(len(sorted)-1) * p)
		return float64(sorted[idx].Microseconds()) + float64(sorted[idx].Nanoseconds()%1000)/1000.0
	}
	secs := total.Seconds()
	ops := 0.0
	if secs > 0 {
		ops = float64(len(durs)) / secs
	}
	return LatencyStats{
		Count:     len(durs),
		P50Us:     pct(0.50),
		P95Us:     pct(0.95),
		P99Us:     pct(0.99),
		MeanUs:    float64(total.Microseconds()) / float64(len(durs)),
		OpsPerSec: ops,
		TotalSecs: secs,
	}
}
