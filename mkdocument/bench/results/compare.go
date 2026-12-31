package results

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

const (
	// DefaultThroughputPct is the BENCHMARKS.md §4 throughput regression gate.
	DefaultThroughputPct = 5.0
	// DefaultP99Pct is the BENCHMARKS.md §4 p99 latency regression gate.
	DefaultP99Pct = 10.0
	// DefaultAlpha is the significance threshold across repeated runs.
	DefaultAlpha = 0.05
	// DefaultMinRuns is the measured-run count required before applying p-values.
	DefaultMinRuns = 5
)

// GateConfig controls regression thresholds.
type GateConfig struct {
	ThroughputPct float64
	P99Pct        float64
	Alpha         float64
	MinRuns       int
}

// DefaultGate returns the BENCHMARKS.md §4 gate.
func DefaultGate() GateConfig {
	return GateConfig{
		ThroughputPct: DefaultThroughputPct,
		P99Pct:        DefaultP99Pct,
		Alpha:         DefaultAlpha,
		MinRuns:       DefaultMinRuns,
	}
}

// MetricKind classifies a metric for the regression gate.
type MetricKind int

const (
	MetricIgnore MetricKind = iota
	MetricThroughput
	MetricP99
)

// Comparison is one gated metric comparison.
type Comparison struct {
	Benchmark       string  `json:"benchmark"`
	Metric          string  `json:"metric"`
	Kind            string  `json:"kind"`
	BaselineN       int     `json:"baseline_n"`
	CandidateN      int     `json:"candidate_n"`
	BaselineMedian  float64 `json:"baseline_median"`
	CandidateMedian float64 `json:"candidate_median"`
	DeltaPct        float64 `json:"delta_pct"`
	PValue          float64 `json:"p_value"`
	Significant     bool    `json:"significant"`
	Regressed       bool    `json:"regressed"`
	Note            string  `json:"note,omitempty"`
}

// Report is the full compare output.
type Report struct {
	Baseline    string       `json:"baseline"`
	Candidate   string       `json:"candidate"`
	Gate        GateConfig   `json:"gate"`
	Comparisons []Comparison `json:"comparisons"`
	Warnings    []string     `json:"warnings,omitempty"`
	Regressions int          `json:"regressions"`
	Passed      bool         `json:"passed"`
}

// ClassifyMetric reports whether a metric is gated as throughput or p99.
func ClassifyMetric(name string) MetricKind {
	n := strings.ToLower(strings.TrimSpace(name))
	switch {
	case n == "p99" || strings.HasPrefix(n, "p99_") || strings.HasSuffix(n, "_p99") || strings.Contains(n, "p99"):
		return MetricP99
	case n == "qps" || n == "throughput" || strings.HasSuffix(n, "_per_sec") || strings.HasSuffix(n, "ops_per_sec") || strings.Contains(n, "qps"):
		return MetricThroughput
	default:
		return MetricIgnore
	}
}

// CompareRunSets applies the regression gate to two loaded run sets.
func CompareRunSets(baseline, candidate RunSet, gate GateConfig) (Report, error) {
	if gate.ThroughputPct <= 0 {
		gate.ThroughputPct = DefaultThroughputPct
	}
	if gate.P99Pct <= 0 {
		gate.P99Pct = DefaultP99Pct
	}
	if gate.Alpha <= 0 {
		gate.Alpha = DefaultAlpha
	}
	if gate.MinRuns <= 0 {
		gate.MinRuns = DefaultMinRuns
	}
	if err := ValidateRuns(baseline.Runs); err != nil {
		return Report{}, fmt.Errorf("baseline: %w", err)
	}
	if err := ValidateRuns(candidate.Runs); err != nil {
		return Report{}, fmt.Errorf("candidate: %w", err)
	}

	baseSamples := collectSamples(baseline.Runs)
	candSamples := collectSamples(candidate.Runs)
	report := Report{
		Baseline:  baseline.Source,
		Candidate: candidate.Source,
		Gate:      gate,
		Passed:    true,
	}

	if len(baseline.Runs) < gate.MinRuns || len(candidate.Runs) < gate.MinRuns {
		report.Warnings = append(report.Warnings, fmt.Sprintf(
			"significance test requires %d runs (baseline=%d candidate=%d); applying median thresholds only",
			gate.MinRuns, len(baseline.Runs), len(candidate.Runs)))
	}

	names := unionKeys(baseSamples, candSamples)
	for _, bench := range names {
		bMetrics, bOK := baseSamples[bench]
		cMetrics, cOK := candSamples[bench]
		if !bOK {
			report.Warnings = append(report.Warnings, fmt.Sprintf("candidate has extra benchmark %q", bench))
			continue
		}
		if !cOK {
			report.Warnings = append(report.Warnings, fmt.Sprintf("candidate missing benchmark %q", bench))
			continue
		}
		metricNames := unionMetricKeys(bMetrics, cMetrics)
		for _, metric := range metricNames {
			kind := ClassifyMetric(metric)
			if kind == MetricIgnore {
				continue
			}
			bv := bMetrics[metric]
			cv := cMetrics[metric]
			if len(bv) == 0 || len(cv) == 0 {
				return Report{}, fmt.Errorf("%s: gated metric %s missing on one side", bench, metric)
			}
			cmp := compareMetric(bench, metric, kind, bv, cv, len(baseline.Runs), len(candidate.Runs), gate)
			report.Comparisons = append(report.Comparisons, cmp)
			if cmp.Regressed {
				report.Regressions++
				report.Passed = false
			}
		}
	}
	if len(report.Comparisons) == 0 {
		return Report{}, fmt.Errorf("no gated throughput or p99 metrics found")
	}
	return report, nil
}

// ComparePaths loads two result paths and applies the regression gate.
func ComparePaths(baselinePath, candidatePath string, gate GateConfig) (Report, error) {
	baseline, err := LoadRunSet(baselinePath)
	if err != nil {
		return Report{}, fmt.Errorf("baseline: %w", err)
	}
	candidate, err := LoadRunSet(candidatePath)
	if err != nil {
		return Report{}, fmt.Errorf("candidate: %w", err)
	}
	return CompareRunSets(baseline, candidate, gate)
}

func compareMetric(bench, metric string, kind MetricKind, baseline, candidate []float64, baseRuns, candRuns int, gate GateConfig) Comparison {
	bMed := median(baseline)
	cMed := median(candidate)
	delta := pctDelta(bMed, cMed)
	_, p := mannWhitneyTwoSided(baseline, candidate)
	useSig := baseRuns >= gate.MinRuns && candRuns >= gate.MinRuns && len(baseline) >= gate.MinRuns && len(candidate) >= gate.MinRuns
	significant := !useSig || p < gate.Alpha
	kindName := "throughput"
	threshold := gate.ThroughputPct / 100
	regressed := false
	note := ""
	if kind == MetricP99 {
		kindName = "p99"
		threshold = gate.P99Pct / 100
		if delta > threshold && significant {
			regressed = true
		} else if delta > threshold && !significant {
			note = "p99 median exceeded threshold but p-value is not significant"
		}
	} else {
		if delta < -threshold && significant {
			regressed = true
		} else if delta < -threshold && !significant {
			note = "throughput median exceeded threshold but p-value is not significant"
		}
	}
	if math.IsInf(delta, 0) {
		note = "baseline median is zero"
	}
	return Comparison{
		Benchmark:       bench,
		Metric:          metric,
		Kind:            kindName,
		BaselineN:       len(baseline),
		CandidateN:      len(candidate),
		BaselineMedian:  bMed,
		CandidateMedian: cMed,
		DeltaPct:        delta * 100,
		PValue:          p,
		Significant:     significant && useSig,
		Regressed:       regressed,
		Note:            note,
	}
}

func collectSamples(runs []SuiteReport) map[string]map[string][]float64 {
	out := map[string]map[string][]float64{}
	for _, run := range runs {
		for _, res := range run.Results {
			if res.Skipped {
				continue
			}
			metrics, ok := out[res.Name]
			if !ok {
				metrics = map[string][]float64{}
				out[res.Name] = metrics
			}
			for k, v := range res.Metrics {
				metrics[k] = append(metrics[k], v)
			}
		}
	}
	return out
}

func unionKeys(a, b map[string]map[string][]float64) []string {
	seen := map[string]struct{}{}
	for k := range a {
		seen[k] = struct{}{}
	}
	for k := range b {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func unionMetricKeys(a, b map[string][]float64) []string {
	seen := map[string]struct{}{}
	for k := range a {
		seen[k] = struct{}{}
	}
	for k := range b {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// FormatReport renders a benchstat-like table.
func FormatReport(r Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "baseline:  %s\n", r.Baseline)
	fmt.Fprintf(&b, "candidate: %s\n", r.Candidate)
	fmt.Fprintf(&b, "gate: throughput >%.1f%% or p99 >%.1f%% with p<%.2f across %d runs\n",
		r.Gate.ThroughputPct, r.Gate.P99Pct, r.Gate.Alpha, r.Gate.MinRuns)
	for _, w := range r.Warnings {
		fmt.Fprintf(&b, "warning: %s\n", w)
	}
	fmt.Fprintf(&b, "%-22s %-14s %12s %12s %8s %8s %s\n",
		"benchmark", "metric", "baseline", "candidate", "delta", "p", "gate")
	for _, c := range r.Comparisons {
		status := "ok"
		if c.Regressed {
			status = "REGRESSION"
		} else if c.Note != "" {
			status = "note"
		}
		fmt.Fprintf(&b, "%-22s %-14s %12.4f %12.4f %7.2f%% %8.4f %s\n",
			c.Benchmark, c.Metric, c.BaselineMedian, c.CandidateMedian, c.DeltaPct, c.PValue, status)
		if c.Note != "" {
			fmt.Fprintf(&b, "  %s\n", c.Note)
		}
	}
	if r.Passed {
		fmt.Fprintf(&b, "PASS: no significant regression\n")
	} else {
		fmt.Fprintf(&b, "FAIL: %d regression(s)\n", r.Regressions)
	}
	return b.String()
}
