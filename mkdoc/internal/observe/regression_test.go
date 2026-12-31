package observe

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type fakeRegressionNotifier struct {
	alerts []RegressionAlert
	err    error
}

func (f *fakeRegressionNotifier) Notify(alert RegressionAlert) error {
	if f.err != nil {
		return f.err
	}
	f.alerts = append(f.alerts, alert)
	return nil
}

func enabledRegressionConfig() RegressionConfig {
	cfg := DefaultRegressionConfig()
	cfg.AI = AIConfig{Enabled: true, QueryRegression: true}
	cfg.MinSamples = 5
	cfg.WindowSize = 10
	return cfg
}

func baselineSamples(duration, planHash uint64, rows uint64, n int, ms int64) []QuerySample {
	out := make([]QuerySample, n)
	for i := range out {
		out[i] = QuerySample{
			Namespace:    "shop.orders",
			ShapeHash:    42,
			PlanHash:     planHash,
			DurationMS:   float64(duration),
			RowsExamined: rows,
			AtMS:         ms + int64(i),
		}
	}
	return out
}

func TestRegressionDisabledByDefaultAndConfigValidation(t *testing.T) {
	det, err := NewRegressionDetector(RegressionConfig{})
	if err != nil {
		t.Fatalf("zero config detector: %v", err)
	}
	if det.Enabled() {
		t.Fatal("regression detector enabled by default")
	}
	alerts, err := det.Observe(QuerySample{Namespace: "shop.orders", ShapeHash: 1, DurationMS: 100, PlanHash: 7})
	if err != nil || len(alerts) != 0 {
		t.Fatalf("disabled detector alerts=%v err=%v", alerts, err)
	}
	if _, err := det.EstablishBaseline("shop.orders", 1, baselineSamples(10, 7, 100, 3, 1000)); err != nil {
		t.Fatalf("EstablishBaseline: %v", err)
	}
	if det.Enabled() {
		t.Fatal("EstablishBaseline enabled detector")
	}

	if err := (RegressionConfig{}).Validate(); err == nil {
		t.Fatal("invalid MinSamples/WindSize defaults accepted")
	}
	cfg := enabledRegressionConfig()
	cfg.WindowSize = 2
	cfg.MinSamples = 5
	if _, err := NewRegressionDetector(cfg); err == nil {
		t.Fatal("WindowSize < MinSamples accepted")
	}
	bad := enabledRegressionConfig()
	bad.AI = AIConfig{QueryRegression: true}
	if err := bad.Validate(); err == nil {
		t.Fatal("feature without master switch accepted")
	}
}

func TestRegressionDetectsInjectedPlanLatencyRowsShift(t *testing.T) {
	var audits []string
	var metrics []string
	notifier := &fakeRegressionNotifier{}
	cfg := enabledRegressionConfig()
	cfg.P50ThresholdRatio = 1.5
	cfg.P99ThresholdRatio = 2.0
	cfg.RowsThresholdRatio = 3.0
	cfg.Notifier = notifier
	cfg.Audit = func(event string, details map[string]any) error {
		audits = append(audits, event)
		return nil
	}
	cfg.Metrics = func(name string, labels map[string]string, delta uint64) {
		metrics = append(metrics, name+":"+labels["kind"])
	}
	cfg.Now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }
	det, err := NewRegressionDetector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	base, err := det.EstablishBaseline("shop.orders", 42, baselineSamples(10, 111, 100, 5, 1000))
	if err != nil {
		t.Fatal(err)
	}
	if base.P50MS != 10 || base.P99MS != 10 || base.PlanHash != 111 || base.Samples != 5 || base.Namespace != "shop.orders" {
		t.Fatalf("baseline = %+v", base)
	}
	got, ok := det.Baseline("shop.orders", 42)
	if !ok || got != base {
		t.Fatalf("Baseline lookup = %+v ok=%v", got, ok)
	}

	// Stable window emits no alerts.
	var alerts []RegressionAlert
	for _, s := range baselineSamples(10, 111, 100, 5, 2000) {
		a, err := det.Observe(s)
		if err != nil {
			t.Fatal(err)
		}
		alerts = append(alerts, a...)
	}
	if len(alerts) != 0 || len(notifier.alerts) != 0 {
		t.Fatalf("stable samples emitted alerts: %+v", alerts)
	}

	// Injected plan change is detected.
	for _, s := range baselineSamples(10, 999, 100, 5, 3000) {
		a, err := det.Observe(s)
		if err != nil {
			t.Fatal(err)
		}
		alerts = append(alerts, a...)
	}
	sawPlan := false
	for _, a := range alerts {
		if a.Kind == AlertPlanChanged && a.BaselinePlanHash == 111 && a.ObservedPlanHash == 999 {
			sawPlan = true
		}
	}
	if !sawPlan {
		t.Fatalf("plan change not detected: %+v", alerts)
	}

	// Injected p50/p99/rows shift is detected with ratios.
	alerts = nil
	for _, s := range baselineSamples(50, 111, 500, 5, 4000) {
		a, err := det.Observe(s)
		if err != nil {
			t.Fatal(err)
		}
		alerts = append(alerts, a...)
	}
	kinds := map[string]bool{}
	for _, a := range alerts {
		kinds[a.Kind] = true
	}
	for _, want := range []string{AlertLatencyP50, AlertLatencyP99, AlertRowsExamined} {
		if !kinds[want] {
			t.Fatalf("missing %s alert in %+v", want, alerts)
		}
	}
	if len(det.Alerts()) == 0 {
		t.Fatal("Alerts() empty after detection")
	}
	if len(notifier.alerts) == 0 {
		t.Fatal("notifier received no alerts")
	}
	if _, err := det.ObserveBatch(baselineSamples(10, 111, 100, 5, 5000)); err != nil {
		t.Fatal(err)
	}
	if len(audits) == 0 {
		t.Fatal("audit hook not called")
	}
	if len(metrics) == 0 {
		t.Fatal("metrics hook not called")
	}
}

func TestRegressionAutoUpdateAutoBaselineAndWebhookNotifier(t *testing.T) {
	var received []RegressionAlert
	var mu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected webhook request %s %s", r.Method, r.Header.Get("Content-Type"))
		}
		var alert RegressionAlert
		if err := json.NewDecoder(r.Body).Decode(&alert); err != nil {
			t.Errorf("decode webhook alert: %v", err)
		}
		mu.Lock()
		received = append(received, alert)
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer ts.Close()

	cfg := enabledRegressionConfig()
	cfg.P50ThresholdRatio = 1.5
	cfg.P99ThresholdRatio = 2.0
	cfg.AutoUpdateBaseline = true
	cfg.Notifier = &WebhookNotifier{URL: ts.URL, Client: ts.Client()}
	det, err := NewRegressionDetector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Without an explicit baseline the first window establishes one silently.
	var alerts []RegressionAlert
	for _, s := range baselineSamples(10, 111, 100, 5, 1000) {
		a, err := det.Observe(s)
		if err != nil {
			t.Fatal(err)
		}
		alerts = append(alerts, a...)
	}
	if len(alerts) != 0 {
		t.Fatalf("baseline establishment emitted alerts: %+v", alerts)
	}
	if b, ok := det.Baseline("shop.orders", 42); !ok || b.P50MS != 10 || b.PlanHash != 111 {
		t.Fatalf("auto baseline = %+v ok=%v", b, ok)
	}
	alerts, err = det.ObserveBatch(baselineSamples(50, 111, 100, 5, 2000))
	if err != nil {
		t.Fatalf("shift batch: %v", err)
	}
	if len(alerts) == 0 {
		t.Fatal("latency shift not detected")
	}
	mu.Lock()
	webhookCount := len(received)
	mu.Unlock()
	if webhookCount != len(alerts) {
		t.Fatalf("webhook received %d alerts, want %d", webhookCount, len(alerts))
	}
	// Auto-updated baseline makes the new latency normal.
	if b, _ := det.Baseline("shop.orders", 42); b.P50MS != 50 {
		t.Fatalf("auto-updated baseline = %+v", b)
	}
	stable, err := det.ObserveBatch(baselineSamples(50, 111, 100, 5, 3000))
	if err != nil || len(stable) != 0 {
		t.Fatalf("post-update stable samples alerts=%+v err=%v", stable, err)
	}

	// Failing webhook surfaces the error after recording the alert.
	bad := enabledRegressionConfig()
	bad.Notifier = &WebhookNotifier{URL: ts.URL, Client: ts.Client()}
	detBad, _ := NewRegressionDetector(bad)
	_, _ = detBad.EstablishBaseline("shop.orders", 42, baselineSamples(10, 111, 100, 5, 1000))
	ts.Close()
	if _, err := detBad.ObserveBatch(baselineSamples(50, 111, 100, 5, 2000)); err == nil {
		t.Fatal("webhook failure not propagated")
	}
	if len(detBad.Alerts()) == 0 {
		t.Fatal("alert not recorded when webhook failed")
	}
}
