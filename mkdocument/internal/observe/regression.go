package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// QueryBaseline stores baseline metrics for one query shape.
type QueryBaseline struct {
	Namespace   string
	ShapeHash   uint64
	PlanHash    uint64
	P50MS       float64
	P99MS       float64
	Samples     int
	UpdatedAtMS int64
}

// QuerySample is one execution observation attributed to a query shape.
type QuerySample struct {
	Namespace    string
	ShapeHash    uint64
	PlanHash     uint64
	PlanSummary  string
	DurationMS   float64
	RowsExamined uint64
	RowsReturned uint64
	AtMS         int64
}

// RegressionAlert is emitted when a query shape's plan or latency shifts
// abruptly relative to its baseline.
type RegressionAlert struct {
	Namespace        string  `json:"namespace"`
	ShapeHash        uint64  `json:"shape_hash"`
	Kind             string  `json:"kind"`
	Message          string  `json:"message"`
	BaselineP50MS    float64 `json:"baseline_p50_ms"`
	BaselineP99MS    float64 `json:"baseline_p99_ms"`
	ObservedP50MS    float64 `json:"observed_p50_ms"`
	ObservedP99MS    float64 `json:"observed_p99_ms"`
	BaselinePlanHash uint64  `json:"baseline_plan_hash"`
	ObservedPlanHash uint64  `json:"observed_plan_hash"`
	Ratio            float64 `json:"ratio"`
	Samples          int     `json:"samples"`
	AtMS             int64   `json:"at_ms"`
}

const (
	AlertPlanChanged  = "plan_changed"
	AlertLatencyP50   = "latency_p50"
	AlertLatencyP99   = "latency_p99"
	AlertRowsExamined = "rows_examined"
)

// RegressionNotifier delivers regression alerts (webhook, metrics, audit).
type RegressionNotifier interface {
	Notify(alert RegressionAlert) error
}

// WebhookNotifier POSTs regression alerts as JSON to a configured URL.
type WebhookNotifier struct {
	URL    string
	Client *http.Client
}

// Notify delivers one alert to the webhook endpoint.
func (w *WebhookNotifier) Notify(alert RegressionAlert) error {
	if w == nil || strings.TrimSpace(w.URL) == "" {
		return core.Newf(core.KindValidation, "webhook notifier requires a URL")
	}
	body, err := json.Marshal(alert)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode regression alert")
	}
	client := w.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, w.URL, bytes.NewReader(body))
	if err != nil {
		return core.Wrap(core.KindValidation, err, "build webhook request")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return core.Wrap(core.KindIO, err, "post regression alert")
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return core.Newf(core.KindIO, "regression webhook returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// RegressionConfig configures query regression detection.
type RegressionConfig struct {
	AI                 AIConfig
	P50ThresholdRatio  float64
	P99ThresholdRatio  float64
	RowsThresholdRatio float64
	MinSamples         int
	WindowSize         int
	AutoUpdateBaseline bool
	Notifier           RegressionNotifier
	Audit              AuditHook
	Metrics            func(name string, labels map[string]string, delta uint64)
	Now                func() time.Time
}

// DefaultRegressionConfig returns off-by-default defaults.
func DefaultRegressionConfig() RegressionConfig {
	return RegressionConfig{
		P50ThresholdRatio:  1.5,
		P99ThresholdRatio:  2.0,
		RowsThresholdRatio: 3.0,
		MinSamples:         5,
		WindowSize:         20,
	}
}

// Validate checks regression configuration invariants.
func (c RegressionConfig) Validate() error {
	if err := c.AI.Validate(); err != nil {
		return err
	}
	if c.P50ThresholdRatio < 0 || c.P99ThresholdRatio < 0 || c.RowsThresholdRatio < 0 {
		return core.Newf(core.KindValidation, "regression thresholds must not be negative")
	}
	if c.MinSamples < 1 {
		return core.Newf(core.KindValidation, "regression MinSamples must be at least 1")
	}
	if c.WindowSize < c.MinSamples {
		return core.Newf(core.KindValidation, "regression WindowSize must be at least MinSamples")
	}
	return nil
}

type regressionKey struct {
	namespace string
	shape     uint64
}

// RegressionDetector watches query shapes over time; it alerts when the plan
// shape changes unexpectedly or latency (p50/p99) shifts abruptly relative to
// a per-namespace+shape baseline.
type RegressionDetector struct {
	mu           sync.Mutex
	cfg          RegressionConfig
	now          func() time.Time
	baselines    map[regressionKey]QueryBaseline
	windows      map[regressionKey][]QuerySample
	baselineRows map[regressionKey]float64
	alerts       []RegressionAlert
}

// NewRegressionDetector constructs a detector. The zero config keeps it
// disabled.
func NewRegressionDetector(cfg RegressionConfig) (*RegressionDetector, error) {
	def := DefaultRegressionConfig()
	if cfg.P50ThresholdRatio == 0 {
		cfg.P50ThresholdRatio = def.P50ThresholdRatio
	}
	if cfg.P99ThresholdRatio == 0 {
		cfg.P99ThresholdRatio = def.P99ThresholdRatio
	}
	if cfg.RowsThresholdRatio == 0 {
		cfg.RowsThresholdRatio = def.RowsThresholdRatio
	}
	if cfg.MinSamples == 0 {
		cfg.MinSamples = def.MinSamples
	}
	if cfg.WindowSize == 0 {
		cfg.WindowSize = def.WindowSize
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	d := &RegressionDetector{
		cfg:          cfg,
		now:          cfg.Now,
		baselines:    make(map[regressionKey]QueryBaseline),
		windows:      make(map[regressionKey][]QuerySample),
		baselineRows: make(map[regressionKey]float64),
	}
	if d.now == nil {
		d.now = time.Now
	}
	return d, nil
}

// Enabled reports whether query regression detection is on.
func (d *RegressionDetector) Enabled() bool {
	return d != nil && d.cfg.AI.FeatureEnabled(FeatureQueryRegression)
}

// SetEnabled toggles query regression detection at runtime.
func (d *RegressionDetector) SetEnabled(enabled bool) {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.cfg.AI.Enabled = enabled
	d.cfg.AI.QueryRegression = enabled
	d.mu.Unlock()
}

// SetBaseline installs a baseline for one query shape.
func (d *RegressionDetector) SetBaseline(b QueryBaseline) {
	if d == nil {
		return
	}
	if b.UpdatedAtMS == 0 {
		b.UpdatedAtMS = d.now().UnixMilli()
	}
	d.mu.Lock()
	key := regressionKey{namespace: b.Namespace, shape: b.ShapeHash}
	d.baselines[key] = b
	d.windows[key] = nil
	d.mu.Unlock()
}

// EstablishBaseline computes p50/p99 and plan hash from a set of samples.
func (d *RegressionDetector) EstablishBaseline(namespace string, shapeHash uint64, samples []QuerySample) (QueryBaseline, error) {
	if d == nil {
		return QueryBaseline{}, core.Newf(core.KindValidation, "nil regression detector")
	}
	if len(samples) == 0 {
		return QueryBaseline{}, core.Newf(core.KindValidation, "regression baseline requires at least one sample")
	}
	b := computeBaseline(namespace, shapeHash, samples, d.now().UnixMilli())
	d.mu.Lock()
	key := regressionKey{namespace: namespace, shape: shapeHash}
	d.baselines[key] = b
	d.windows[key] = nil
	d.baselineRows[key] = meanRowsExamined(samples)
	d.mu.Unlock()
	return b, nil
}

// Baseline returns the current baseline for a shape.
func (d *RegressionDetector) Baseline(namespace string, shapeHash uint64) (QueryBaseline, bool) {
	if d == nil {
		return QueryBaseline{}, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	b, ok := d.baselines[regressionKey{namespace: namespace, shape: shapeHash}]
	return b, ok
}

// Observe ingests one sample, evaluates the window when enough samples have
// accumulated, and returns any alerts emitted.
func (d *RegressionDetector) Observe(sample QuerySample) ([]RegressionAlert, error) {
	if d == nil || !d.Enabled() {
		return nil, nil
	}
	if strings.TrimSpace(sample.Namespace) == "" {
		return nil, core.Newf(core.KindValidation, "query sample requires a namespace")
	}
	if sample.DurationMS < 0 {
		return nil, core.Newf(core.KindValidation, "query sample duration must not be negative")
	}
	if sample.AtMS == 0 {
		sample.AtMS = d.now().UnixMilli()
	}
	key := regressionKey{namespace: sample.Namespace, shape: sample.ShapeHash}

	d.mu.Lock()
	defer d.mu.Unlock()
	baseline, hasBaseline := d.baselines[key]
	if !hasBaseline {
		win := append(d.windows[key], sample)
		if len(win) > d.cfg.WindowSize {
			win = win[len(win)-d.cfg.WindowSize:]
		}
		d.windows[key] = win
		if len(win) >= d.cfg.MinSamples {
			b := computeBaseline(sample.Namespace, sample.ShapeHash, win, d.now().UnixMilli())
			d.baselines[key] = b
			d.baselineRows[key] = meanRowsExamined(win)
			d.windows[key] = nil
		}
		return nil, nil
	}
	win := append(d.windows[key], sample)
	if len(win) > d.cfg.WindowSize {
		win = win[len(win)-d.cfg.WindowSize:]
	}
	d.windows[key] = win
	if len(win) < d.cfg.MinSamples {
		return nil, nil
	}
	observed := computeBaseline(sample.Namespace, sample.ShapeHash, win, d.now().UnixMilli())
	observedRows := meanRowsExamined(win)
	var alerts []RegressionAlert
	nowMS := d.now().UnixMilli()

	if observed.PlanHash != baseline.PlanHash && observed.PlanHash != 0 && baseline.PlanHash != 0 {
		alerts = append(alerts, RegressionAlert{
			Namespace: sample.Namespace, ShapeHash: sample.ShapeHash, Kind: AlertPlanChanged,
			Message: fmt.Sprintf("query plan changed for shape %d: baseline plan %d -> observed %d",
				sample.ShapeHash, baseline.PlanHash, observed.PlanHash),
			BaselineP50MS: baseline.P50MS, BaselineP99MS: baseline.P99MS,
			ObservedP50MS: observed.P50MS, ObservedP99MS: observed.P99MS,
			BaselinePlanHash: baseline.PlanHash, ObservedPlanHash: observed.PlanHash,
			Samples: len(win), AtMS: nowMS,
		})
	}
	if baseline.P50MS > 0 && observed.P50MS > baseline.P50MS*d.cfg.P50ThresholdRatio {
		ratio := observed.P50MS / baseline.P50MS
		alerts = append(alerts, RegressionAlert{
			Namespace: sample.Namespace, ShapeHash: sample.ShapeHash, Kind: AlertLatencyP50,
			Message: fmt.Sprintf("query p50 latency regressed %.2fx: %.2fms -> %.2fms (threshold %.2fx)",
				ratio, baseline.P50MS, observed.P50MS, d.cfg.P50ThresholdRatio),
			BaselineP50MS: baseline.P50MS, BaselineP99MS: baseline.P99MS,
			ObservedP50MS: observed.P50MS, ObservedP99MS: observed.P99MS,
			BaselinePlanHash: baseline.PlanHash, ObservedPlanHash: observed.PlanHash,
			Ratio: ratio, Samples: len(win), AtMS: nowMS,
		})
	}
	if baseline.P99MS > 0 && observed.P99MS > baseline.P99MS*d.cfg.P99ThresholdRatio {
		ratio := observed.P99MS / baseline.P99MS
		alerts = append(alerts, RegressionAlert{
			Namespace: sample.Namespace, ShapeHash: sample.ShapeHash, Kind: AlertLatencyP99,
			Message: fmt.Sprintf("query p99 latency regressed %.2fx: %.2fms -> %.2fms (threshold %.2fx)",
				ratio, baseline.P99MS, observed.P99MS, d.cfg.P99ThresholdRatio),
			BaselineP50MS: baseline.P50MS, BaselineP99MS: baseline.P99MS,
			ObservedP50MS: observed.P50MS, ObservedP99MS: observed.P99MS,
			BaselinePlanHash: baseline.PlanHash, ObservedPlanHash: observed.PlanHash,
			Ratio: ratio, Samples: len(win), AtMS: nowMS,
		})
	}
	baseRows := d.baselineRows[key]
	if baseRows > 0 && observedRows > baseRows*d.cfg.RowsThresholdRatio {
		ratio := observedRows / baseRows
		alerts = append(alerts, RegressionAlert{
			Namespace: sample.Namespace, ShapeHash: sample.ShapeHash, Kind: AlertRowsExamined,
			Message: fmt.Sprintf("rows examined regressed %.2fx: %.1f -> %.1f per query",
				ratio, baseRows, observedRows),
			BaselineP50MS: baseline.P50MS, BaselineP99MS: baseline.P99MS,
			ObservedP50MS: observed.P50MS, ObservedP99MS: observed.P99MS,
			BaselinePlanHash: baseline.PlanHash, ObservedPlanHash: observed.PlanHash,
			Ratio: ratio, Samples: len(win), AtMS: nowMS,
		})
	}
	if d.cfg.AutoUpdateBaseline {
		d.baselines[key] = observed
		d.baselineRows[key] = observedRows
	}
	// Start a fresh evaluation window after emitting.
	d.windows[key] = nil

	if len(alerts) > 0 {
		d.alerts = append(d.alerts, alerts...)
	}
	for _, alert := range alerts {
		if d.cfg.Notifier != nil {
			if err := d.cfg.Notifier.Notify(alert); err != nil {
				return alerts, core.Wrap(core.KindIO, err, "notify regression alert")
			}
		}
		if d.cfg.Audit != nil {
			if err := d.cfg.Audit("ai.regression.alert", map[string]any{
				"namespace": alert.Namespace, "shape_hash": alert.ShapeHash, "kind": alert.Kind,
				"message": alert.Message, "ratio": alert.Ratio,
				"baseline_plan": alert.BaselinePlanHash, "observed_plan": alert.ObservedPlanHash,
			}); err != nil {
				return alerts, core.Wrap(core.KindInternal, err, "audit regression alert")
			}
		}
		if d.cfg.Metrics != nil {
			d.cfg.Metrics("mkdocument_observe_query_regression_alert_total", map[string]string{
				"namespace": alert.Namespace, "kind": alert.Kind,
			}, 1)
		}
	}
	return alerts, nil
}

// ObserveBatch ingests a batch of samples in order.
func (d *RegressionDetector) ObserveBatch(samples []QuerySample) ([]RegressionAlert, error) {
	if d == nil || !d.Enabled() {
		return nil, nil
	}
	var out []RegressionAlert
	for _, s := range samples {
		alerts, err := d.Observe(s)
		out = append(out, alerts...)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

// Alerts returns a copy of all alerts emitted so far.
func (d *RegressionDetector) Alerts() []RegressionAlert {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]RegressionAlert(nil), d.alerts...)
}

func computeBaseline(namespace string, shapeHash uint64, samples []QuerySample, nowMS int64) QueryBaseline {
	durations := make([]float64, len(samples))
	rows := make([]float64, len(samples))
	planCounts := make(map[uint64]int)
	var latestPlan uint64
	for i, s := range samples {
		durations[i] = s.DurationMS
		rows[i] = float64(s.RowsExamined)
		planCounts[s.PlanHash]++
		latestPlan = s.PlanHash
	}
	plan := latestPlan
	best := 0
	for p, n := range planCounts {
		if n > best || (n == best && p > plan) {
			best = n
			plan = p
		}
	}
	if plan == 0 {
		plan = latestPlan
	}
	return QueryBaseline{
		Namespace:   namespace,
		ShapeHash:   shapeHash,
		PlanHash:    plan,
		P50MS:       percentile(durations, 50),
		P99MS:       percentile(durations, 99),
		Samples:     len(samples),
		UpdatedAtMS: nowMS,
	}
}

func meanRowsExamined(samples []QuerySample) float64 {
	if len(samples) == 0 {
		return 0
	}
	var sum float64
	for _, s := range samples {
		sum += float64(s.RowsExamined)
	}
	return sum / float64(len(samples))
}

func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	cp := append([]float64(nil), values...)
	sort.Float64s(cp)
	if p <= 0 {
		return cp[0]
	}
	if p >= 100 {
		return cp[len(cp)-1]
	}
	rank := int((p/100)*float64(len(cp)) + 0.999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(cp) {
		rank = len(cp)
	}
	return cp[rank-1]
}
