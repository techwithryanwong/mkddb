package security_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func TestRateLimiterBucketsRefillBurstAndBytes(t *testing.T) {
	rl := security.NewRateLimiter()
	rl.SetLimit("conn", security.RateLimit{OpsPerSec: 10, Burst: 2, BytesPerSec: 100, BytesBurst: 200})
	// Unconfigured dimension unlimited.
	if ok, _ := rl.Allow("user", "u1", 1000, 100000, 0); !ok {
		t.Fatal("unconfigured dimension limited")
	}
	// Burst of 2 ops and 200 bytes at t=0.
	if ok, _ := rl.Allow("conn", "c1", 1, 100, 0); !ok {
		t.Fatal("first burst op rejected")
	}
	if ok, _ := rl.Allow("conn", "c1", 1, 100, 0); !ok {
		t.Fatal("second burst op rejected")
	}
	ok, wait := rl.Allow("conn", "c1", 1, 0, 0)
	if ok || wait <= 0 {
		t.Fatalf("exhausted bucket ok=%v wait=%d", ok, wait)
	}
	// Other connection id has its own bucket.
	if ok, _ := rl.Allow("conn", "c2", 1, 50, 0); !ok {
		t.Fatal("separate id bucket shared unexpectedly")
	}
	// Refill: after 100ms, one op token returns (10 ops/s), bytes 10 tokens.
	if ok, _ := rl.Allow("conn", "c1", 1, 0, 100); !ok {
		t.Fatal("refilled op rejected")
	}
	// Byte bucket exhausted independently on a fresh id.
	if ok, wait := rl.Allow("conn", "c3", 0, 250, 0); ok {
		t.Fatal("bytes over burst allowed")
	} else if wait < 400 || wait > 600 {
		t.Fatalf("bytes retry wait=%d want ~500ms", wait)
	}
	if ok, _ := rl.Allow("conn", "c3", 0, 200, 0); !ok {
		t.Fatal("bytes within burst rejected")
	}
	if ok, wait := rl.Allow("conn", "c3", 0, 1, 0); ok || wait <= 0 {
		t.Fatalf("byte bucket not exhausted: ok=%v wait=%d", ok, wait)
	}
	// Byte refill after 1s (100 bytes/s).
	if ok, _ := rl.Allow("conn", "c3", 0, 100, 1000); !ok {
		t.Fatal("refilled byte rejected")
	}
	allowed, limited := rl.Metrics()
	if allowed == 0 || limited == 0 {
		t.Fatalf("metrics allowed=%d limited=%d", allowed, limited)
	}
	// Reset clears buckets but preserves metrics.
	rl.Reset()
	if ok, _ := rl.Allow("conn", "c1", 2, 200, 2000); !ok {
		t.Fatal("reset did not clear buckets")
	}
	// All four dimensions can be configured independently.
	for _, kind := range []string{"conn", "ip", "user", "tenant"} {
		rl.SetLimit(kind, security.RateLimit{OpsPerSec: 1, Burst: 1})
		if ok, _ := rl.Allow(kind, "id", 1, 0, 10000); !ok {
			t.Fatalf("kind %s first op rejected", kind)
		}
		if ok, _ := rl.Allow(kind, "id", 1, 0, 10000); ok {
			t.Fatalf("kind %s burst not enforced", kind)
		}
	}
	if l := rl.Limit("tenant"); l.OpsPerSec != 1 || l.Burst != 1 {
		t.Fatalf("Limit=%+v", l)
	}
}

func TestGovernorBudgetsEstimatorReleaseAndRateLimit(t *testing.T) {
	// Estimator hook maps raw cost into scan docs + 10 bytes memory, 1 slot.
	g := security.NewGovernor(security.GovernorConfig{
		Budgets: map[string]security.TenantBudget{
			"t1": {MaxConcurrentQueries: 2, MaxMemoryBytes: 1000, MaxScanDocs: 100},
		},
		Estimator: func(tenant string, cost uint64) security.TenantCost {
			return security.TenantCost{Concurrent: 1, Ops: 1, MemoryBytes: cost * 10, ScanDocs: cost}
		},
		Now: func() int64 { return 0 },
	})
	// Concurrent query budget.
	if err := g.Admit("t1", 10); err != nil {
		t.Fatalf("admit 1: %v", err)
	}
	if err := g.Admit("t1", 10); err != nil {
		t.Fatalf("admit 2: %v", err)
	}
	if err := g.Admit("t1", 10); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("third concurrent admit err=%v want KindOverloaded", err)
	}
	c, mem, scan := g.ActiveUsage("t1")
	if c != 2 || mem != 200 || scan != 20 {
		t.Fatalf("usage concurrent=%d mem=%d scan=%d", c, mem, scan)
	}
	if err := g.ReleaseCost("t1", 10); err != nil {
		t.Fatal(err)
	}
	if err := g.Admit("t1", 10); err != nil {
		t.Fatalf("admit after release: %v", err)
	}
	_ = g.ReleaseCost("t1", 10)
	_ = g.ReleaseCost("t1", 10)
	// Memory budget: release all first.
	_ = g.ReleaseCost("t1", 10)
	c, mem, scan = g.ActiveUsage("t1")
	if c != 0 || mem != 0 || scan != 0 {
		t.Fatalf("usage not released: %d %d %d", c, mem, scan)
	}
	if err := g.Admit("t1", 60); err != nil { // mem 600 scan 60
		t.Fatal(err)
	}
	if err := g.Admit("t1", 50); !core.IsKind(err, core.KindOverloaded) { // mem 600+500 > 1000
		t.Fatalf("memory budget err=%v", err)
	}
	_ = g.ReleaseCost("t1", 60)
	if err := g.Admit("t1", 50); err != nil { // mem 500 scan 50
		t.Fatal(err)
	}
	_ = g.ReleaseCost("t1", 50)
	// Scan docs budget: cost 101 exceeds budget even alone.
	if err := g.Admit("t1", 101); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("scan budget err=%v", err)
	}
	// AdmitCost reserves directly and returns an idempotent release.
	rel, err := g.AdmitCost("t1", security.TenantCost{Concurrent: 1, Ops: 1, MemoryBytes: 50, ScanDocs: 5})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.AdmitCost("t1", security.TenantCost{Concurrent: 2, Ops: 1}); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("over concurrent AdmitCost err=%v", err)
	}
	rel()
	rel() // idempotent
	c, mem, scan = g.ActiveUsage("t1")
	if c != 0 || mem != 0 || scan != 0 {
		t.Fatalf("release not idempotent: %d %d %d", c, mem, scan)
	}
	// Default budget applies to unknown tenants (zero budget = unlimited).
	if err := g.Admit("other", 1); err != nil {
		t.Fatalf("unlimited default budget rejected: %v", err)
	}
	_ = g.ReleaseCost("other", 1)
	metrics := g.Metrics()
	if metrics.Admitted == 0 || metrics.Rejected == 0 {
		t.Fatalf("metrics=%+v", metrics)
	}

	// Rate limiting per tenant with controllable clock.
	var now atomic.Int64
	limiter := security.NewRateLimiter()
	limiter.SetLimit("tenant", security.RateLimit{OpsPerSec: 2, Burst: 2})
	gr := security.NewGovernor(security.GovernorConfig{
		Budgets: map[string]security.TenantBudget{"t": {MaxConcurrentQueries: 10}},
		Limiter: limiter,
		Now:     func() int64 { return now.Load() },
	})
	if err := gr.Admit("t", 1); err != nil {
		t.Fatal(err)
	}
	if err := gr.Admit("t", 1); err != nil {
		t.Fatal(err)
	}
	err = gr.Admit("t", 1)
	if !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("rate limit err=%v", err)
	}
	ce, _ := core.AsError(err)
	if ce == nil || ce.Details["retry_after_ms"] == "" {
		t.Fatalf("rate limit retry-after detail missing: %+v", ce)
	}
	if m := gr.Metrics(); m.RateLimited == 0 || m.Rejected == 0 {
		t.Fatalf("rate limit metrics=%+v", m)
	}
	now.Add(1000) // refill burst (2/s)
	if err := gr.Admit("t", 1); err != nil {
		t.Fatalf("after refill admit: %v", err)
	}
}

func TestGovernorQueueTimeoutOverloadAndWeightedFairness(t *testing.T) {
	g := security.NewGovernor(security.GovernorConfig{
		Budgets: map[string]security.TenantBudget{
			"holder": {MaxConcurrentQueries: 4},
			"A":      {MaxConcurrentQueries: 4},
			"B":      {MaxConcurrentQueries: 4},
			"C":      {MaxConcurrentQueries: 4},
			"D":      {MaxConcurrentQueries: 4},
		},
		GlobalMaxConcurrent: 1,
		MaxQueue:            2,
		Now:                 func() int64 { return 0 },
	})
	g.SetWeight("A", 1)
	g.SetWeight("B", 4)
	ctx := context.Background()
	releaseHolder, err := g.AdmitContext(ctx, "holder", 1)
	if err != nil {
		t.Fatal(err)
	}

	waitQueueDepth := func(want uint64) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for {
			if g.Metrics().QueueDepth == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("queue depth=%d want %d", g.Metrics().QueueDepth, want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	type admitted struct {
		rel func()
		err error
	}
	chA := make(chan admitted, 1)
	go func() {
		rel, err := g.AdmitContext(ctx, "A", 1)
		chA <- admitted{rel, err}
	}()
	waitQueueDepth(1)
	chB := make(chan admitted, 1)
	go func() {
		rel, err := g.AdmitContext(ctx, "B", 1)
		chB <- admitted{rel, err}
	}()
	waitQueueDepth(2)
	// Queue is full (max 2): a third request is rejected immediately.
	if _, err := g.AdmitContext(ctx, "C", 1); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("queue full err=%v want KindOverloaded", err)
	}
	// Releasing the holder grants the higher-weight tenant B first.
	releaseHolder()
	select {
	case res := <-chB:
		if res.err != nil {
			t.Fatalf("B admit err=%v", res.err)
		}
		if res.rel == nil {
			t.Fatal("B release nil")
		}
		// A must still be queued while B holds the only global slot.
		select {
		case resA := <-chA:
			t.Fatalf("A granted before B released: %+v", resA)
		case <-time.After(20 * time.Millisecond):
		}
		if g.Metrics().QueueDepth != 1 {
			t.Fatalf("queue depth after B grant=%d want 1", g.Metrics().QueueDepth)
		}
		res.rel()
	case <-time.After(time.Second):
		t.Fatal("B was not granted first by weighted fair queuing")
	}
	select {
	case res := <-chA:
		if res.err != nil {
			t.Fatal(res.err)
		}
		res.rel()
	case <-time.After(time.Second):
		t.Fatal("A not granted after B released")
	}
	waitQueueDepth(0)

	// Timeout when a queued request cannot be admitted in time.
	releaseHolder, err = g.AdmitContext(ctx, "holder", 1)
	if err != nil {
		t.Fatal(err)
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := g.AdmitContext(timeoutCtx, "D", 1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("queued timeout err=%v want KindTimeout", err)
	}
	waitQueueDepth(0)
	if g.Metrics().TimedOut == 0 {
		t.Fatalf("timed out metric missing: %+v", g.Metrics())
	}
	releaseHolder()

	// Queue disabled -> immediate reject when capacity unavailable.
	g.SetMaxQueue(0)
	releaseHolder, err = g.AdmitContext(ctx, "holder", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.AdmitContext(ctx, "A", 1); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("queue disabled err=%v", err)
	}
	releaseHolder()
	// A request that could never fit is rejected without queueing.
	g.SetMaxQueue(4)
	bigBudget := security.TenantBudget{MaxConcurrentQueries: 1}
	g.SetBudget("tiny", bigBudget)
	if _, err := g.AdmitCost("tiny", security.TenantCost{Concurrent: 2}); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("oversized request err=%v", err)
	}
}

func TestGovernorIPAllowlistAndConcurrentRace(t *testing.T) {
	g := security.NewGovernor(security.GovernorConfig{})
	if err := g.SetIPAllowlist("listener-a", []string{"10.0.0.0/8", "127.0.0.1", "::1"}); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		ip    string
		allow bool
	}{
		{"10.1.2.3", true},
		{"10.255.255.255", true},
		{"11.0.0.1", false},
		{"127.0.0.1", true},
		{"::1", true},
		{"192.168.1.10", false},
		{"not-an-ip", false},
	}
	for _, c := range cases {
		if got := g.AllowIP("listener-a", c.ip); got != c.allow {
			t.Errorf("AllowIP(%q)=%v want %v", c.ip, got, c.allow)
		}
		if c.allow {
			if err := g.CheckIP("listener-a", c.ip); err != nil {
				t.Errorf("CheckIP(%q)=%v want nil", c.ip, err)
			}
		} else if err := g.CheckIP("listener-a", c.ip); err == nil {
			t.Errorf("CheckIP(%q) allowed denied ip", c.ip)
		}
	}
	// Other listeners without an allowlist allow all.
	if !g.AllowIP("listener-b", "203.0.113.5") {
		t.Fatal("unconfigured listener restricted")
	}
	if err := g.SetIPAllowlist("bad", []string{"10.0.0.0/33"}); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid CIDR err=%v", err)
	}
	if err := g.SetIPAllowlist("bad", []string{"definitely-not-a-host.invalid"}); err == nil {
		t.Fatal("invalid hostname allowlist accepted")
	}
	// Clearing allowlist allows all.
	if err := g.SetIPAllowlist("listener-a", nil); err != nil {
		t.Fatal(err)
	}
	if !g.AllowIP("listener-a", "203.0.113.5") {
		t.Fatal("cleared allowlist still restricted")
	}

	// Concurrent admit/release + rate limiter safety under -race.
	gr := security.NewGovernor(security.GovernorConfig{
		Budgets: map[string]security.TenantBudget{"t": {MaxConcurrentQueries: 4, MaxScanDocs: 10000}},
		Limiter: security.NewRateLimiter(),
		Now:     func() int64 { return 0 },
	})
	gr.Limiter().SetLimit("tenant", security.RateLimit{OpsPerSec: 100000, Burst: 100000})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if rel, err := gr.AdmitCost("t", security.TenantCost{Concurrent: 1}); err == nil {
					rel()
				}
				_ = gr.Metrics()
			}
		}()
	}
	wg.Wait()
	c, mem, scan := gr.ActiveUsage("t")
	if c != 0 || mem != 0 || scan != 0 {
		t.Fatalf("usage after race loop=%d %d %d", c, mem, scan)
	}
}
