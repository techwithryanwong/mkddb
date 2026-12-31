package security

import (
	"context"
	"math"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Rate limiting, IP allowlists, query cost limits, per-tenant resource governance.
//
//   - token buckets per connection/IP/user/tenant for ops/s and bytes/s
//   - query cost model + admission control with per-tenant budgets (concurrent
//     queries, memory bytes, scan docs) and a queue-vs-reject policy
//     (KindOverloaded on rejection, KindTimeout when a queued request's context
//     expires)
//   - weighted fair queuing across tenants when queueing is enabled
//   - IP allowlist per listener (exact IPs and CIDR prefixes)
//   - metrics for admitted/rejected/queued/timed-out/rate-limited requests

// RateLimit configures a token bucket (ops/s + bytes/s, broken by burst).
type RateLimit struct {
	OpsPerSec   uint32
	Burst       uint32
	BytesPerSec uint64
	BytesBurst  uint64
}

type tokenPair struct {
	opsTokens   float64
	opsCapacity float64
	opsRate     float64
	bytesTokens float64
	bytesCap    float64
	bytesRate   float64
	lastMS      int64
	initialized bool
}

func (t *tokenPair) refill(limit RateLimit, nowMS int64) {
	if !t.initialized {
		t.opsCapacity = float64(limit.Burst)
		if t.opsCapacity <= 0 {
			t.opsCapacity = float64(limit.OpsPerSec)
		}
		t.opsRate = float64(limit.OpsPerSec)
		t.bytesCap = float64(limit.BytesBurst)
		if t.bytesCap <= 0 {
			t.bytesCap = float64(limit.BytesPerSec)
		}
		t.bytesRate = float64(limit.BytesPerSec)
		t.opsTokens = t.opsCapacity
		t.bytesTokens = t.bytesCap
		t.lastMS = nowMS
		t.initialized = true
		return
	}
	dt := float64(nowMS-t.lastMS) / 1000.0
	if dt < 0 {
		dt = 0
	}
	if dt > 0 {
		if t.opsRate > 0 {
			t.opsTokens = math.Min(t.opsCapacity, t.opsTokens+dt*t.opsRate)
		} else {
			t.opsTokens = t.opsCapacity
		}
		if t.bytesRate > 0 {
			t.bytesTokens = math.Min(t.bytesCap, t.bytesTokens+dt*t.bytesRate)
		} else {
			t.bytesTokens = t.bytesCap
		}
		t.lastMS = nowMS
	}
}

func (t *tokenPair) allow(limit RateLimit, ops, bytes uint64, nowMS int64) (bool, int64) {
	t.refill(limit, nowMS)
	// A limit with rate 0 (unconfigured dimension) does not constrain.
	opsOK := true
	opsWait := int64(0)
	if limit.OpsPerSec > 0 {
		if t.opsTokens < float64(ops) {
			opsOK = false
			need := float64(ops) - t.opsTokens
			opsWait = int64(math.Ceil(need / float64(limit.OpsPerSec) * 1000))
		}
	}
	bytesOK := true
	bytesWait := int64(0)
	if limit.BytesPerSec > 0 {
		if t.bytesTokens < float64(bytes) {
			bytesOK = false
			need := float64(bytes) - t.bytesTokens
			bytesWait = int64(math.Ceil(need / float64(limit.BytesPerSec) * 1000))
		}
	}
	if !opsOK || !bytesOK {
		wait := opsWait
		if bytesWait > wait {
			wait = bytesWait
		}
		if wait < 1 {
			wait = 1
		}
		return false, wait
	}
	if limit.OpsPerSec > 0 {
		t.opsTokens -= float64(ops)
	}
	if limit.BytesPerSec > 0 {
		t.bytesTokens -= float64(bytes)
	}
	return true, 0
}

// RateLimiter holds token buckets keyed by (kind, id) where kind is one of
// "conn", "ip", "user", "tenant" (or a caller-defined dimension).
type RateLimiter struct {
	mu      sync.Mutex
	limits  map[string]RateLimit
	buckets map[string]*tokenPair
	allowed uint64
	limited uint64
}

// NewRateLimiter creates an empty limiter (unconfigured kinds are unlimited).
func NewRateLimiter() *RateLimiter {
	return &RateLimiter{limits: make(map[string]RateLimit), buckets: make(map[string]*tokenPair)}
}

// SetLimit configures the token bucket for a dimension kind.
func (r *RateLimiter) SetLimit(kind string, limit RateLimit) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.limits == nil {
		r.limits = make(map[string]RateLimit)
	}
	r.limits[kind] = limit
	// Reset existing buckets so new limits take effect immediately.
	for key := range r.buckets {
		if strings.HasPrefix(key, kind+"\x00") {
			delete(r.buckets, key)
		}
	}
}

// Limit returns the configured limit for a kind.
func (r *RateLimiter) Limit(kind string) RateLimit {
	if r == nil {
		return RateLimit{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.limits[kind]
}

// Allow consumes ops/bytes from the bucket for (kind, id) at nowMS. When the
// bucket is exhausted it returns false and the suggested retry delay in ms.
func (r *RateLimiter) Allow(kind, id string, ops, bytes uint64, nowMS int64) (bool, int64) {
	if r == nil {
		return true, 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	limit, ok := r.limits[kind]
	if !ok || (limit.OpsPerSec == 0 && limit.BytesPerSec == 0) {
		r.allowed++
		return true, 0
	}
	key := kind + "\x00" + id
	tb := r.buckets[key]
	if tb == nil {
		tb = &tokenPair{}
		r.buckets[key] = tb
	}
	ok, wait := tb.allow(limit, ops, bytes, nowMS)
	if !ok {
		r.limited++
		return false, wait
	}
	r.allowed++
	return true, 0
}

// Metrics returns allowed/limited counters.
func (r *RateLimiter) Metrics() (allowed, limited uint64) {
	if r == nil {
		return 0, 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.allowed, r.limited
}

// Reset clears buckets (metrics are retained).
func (r *RateLimiter) Reset() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.buckets = make(map[string]*tokenPair)
	r.mu.Unlock()
}

// TenantBudget configures per-tenant resource budgets (0 = unlimited).
type TenantBudget struct {
	MaxConcurrentQueries uint32
	MaxMemoryBytes       uint64
	MaxScanDocs          uint64
}

// TenantCost is the structured resource cost of one request. Concurrent is the
// number of query slots taken (normally 1).
type TenantCost struct {
	Concurrent  uint32
	Ops         uint64
	Bytes       uint64
	MemoryBytes uint64
	ScanDocs    uint64
}

// CostEstimationHook maps an opaque query cost integer into structured
// resources (M4-05 query cost estimation integration point).
type CostEstimationHook func(tenant string, cost uint64) TenantCost

// GovernorMetricsSnapshot is a snapshot of governor counters.
type GovernorMetricsSnapshot struct {
	Admitted          uint64
	Rejected          uint64
	Queued            uint64
	TimedOut          uint64
	RateLimited       uint64
	QueueDepth        uint64
	ActiveQueries     uint64
	ActiveMemoryBytes uint64
	ActiveScanDocs    uint64
	PerTenant         map[string]uint64
}

type tenantUsage struct {
	concurrent  uint32
	memoryBytes uint64
	scanDocs    uint64
	admitted    uint64
	virtualTime float64
	weight      float64
}

type queuedRequest struct {
	tenant  string
	cost    TenantCost
	rawCost uint64
	weight  float64
	ch      chan queueResult
}

type queueResult struct {
	release func()
	err     error
}

// Governor admits or queues queries against per-tenant budgets and rate limits.
type Governor struct {
	mu            sync.Mutex
	now           func() int64
	budgets       map[string]TenantBudget
	defaultBudget TenantBudget
	usage         map[string]*tenantUsage
	estimator     CostEstimationHook
	limiter       *RateLimiter
	allowlists    map[string][]netip.Prefix
	maxQueue      int
	waiters       []*queuedRequest
	metrics       GovernorMetricsSnapshot
	globalMax     uint32
	globalUsed    uint32
}

// GovernorConfig configures a Governor.
type GovernorConfig struct {
	Budgets             map[string]TenantBudget
	DefaultBudget       TenantBudget
	Estimator           CostEstimationHook
	Limiter             *RateLimiter
	MaxQueue            int
	GlobalMaxConcurrent uint32
	Now                 func() int64
}

// NewGovernor creates a governed admission controller.
func NewGovernor(cfg GovernorConfig) *Governor {
	g := &Governor{
		now:           cfg.Now,
		budgets:       make(map[string]TenantBudget),
		defaultBudget: cfg.DefaultBudget,
		estimator:     cfg.Estimator,
		limiter:       cfg.Limiter,
		allowlists:    make(map[string][]netip.Prefix),
		maxQueue:      cfg.MaxQueue,
		globalMax:     cfg.GlobalMaxConcurrent,
		usage:         make(map[string]*tenantUsage),
	}
	for k, v := range cfg.Budgets {
		g.budgets[k] = v
	}
	if g.limiter == nil {
		g.limiter = NewRateLimiter()
	}
	g.metrics.PerTenant = make(map[string]uint64)
	return g
}

func (g *Governor) nowMS() int64 {
	if g != nil && g.now != nil {
		return g.now()
	}
	return time.Now().UnixMilli()
}

func (g *Governor) usageLocked(tenant string) *tenantUsage {
	u := g.usage[tenant]
	if u == nil {
		u = &tenantUsage{weight: 1}
		g.usage[tenant] = u
	}
	if u.weight <= 0 {
		u.weight = 1
	}
	return u
}

// SetBudget sets a tenant's budget.
func (g *Governor) SetBudget(tenant string, budget TenantBudget) {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.budgets == nil {
		g.budgets = make(map[string]TenantBudget)
	}
	g.budgets[tenant] = budget
	g.mu.Unlock()
}

// Budget returns the effective budget for a tenant (falls back to default).
func (g *Governor) Budget(tenant string) TenantBudget {
	if g == nil {
		return TenantBudget{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if b, ok := g.budgets[tenant]; ok {
		return b
	}
	return g.defaultBudget
}

// SetWeight configures a tenant's weighted fair queuing weight.
func (g *Governor) SetWeight(tenant string, weight float64) {
	if g == nil || weight <= 0 {
		return
	}
	g.mu.Lock()
	if g.usage == nil {
		g.usage = make(map[string]*tenantUsage)
	}
	u := g.usageLocked(tenant)
	u.weight = weight
	g.mu.Unlock()
}

// SetEstimator installs the query cost estimation hook.
func (g *Governor) SetEstimator(hook CostEstimationHook) {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.estimator = hook
	g.mu.Unlock()
}

// SetMaxQueue configures the bounded admission queue (0 disables queueing).
func (g *Governor) SetMaxQueue(n int) {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.maxQueue = n
	g.mu.Unlock()
}

// Limiter returns the governor's rate limiter.
func (g *Governor) Limiter() *RateLimiter {
	if g == nil {
		return nil
	}
	if g.limiter == nil {
		g.mu.Lock()
		if g.limiter == nil {
			g.limiter = NewRateLimiter()
		}
		g.mu.Unlock()
	}
	return g.limiter
}

// Estimate computes the structured cost for a tenant/raw cost.
func (g *Governor) Estimate(tenant string, cost uint64) TenantCost {
	if g == nil {
		return TenantCost{Concurrent: 1, Ops: 1, ScanDocs: cost}
	}
	g.mu.Lock()
	hook := g.estimator
	g.mu.Unlock()
	if hook != nil {
		tc := hook(tenant, cost)
		if tc.Concurrent == 0 {
			tc.Concurrent = 1
		}
		if tc.Ops == 0 {
			tc.Ops = 1
		}
		return tc
	}
	return TenantCost{Concurrent: 1, Ops: 1, ScanDocs: cost}
}

func fitsBudget(b TenantBudget, u *tenantUsage, tc TenantCost) bool {
	if b.MaxConcurrentQueries > 0 && u.concurrent+tc.Concurrent > b.MaxConcurrentQueries {
		return false
	}
	if b.MaxMemoryBytes > 0 && u.memoryBytes+tc.MemoryBytes > b.MaxMemoryBytes {
		return false
	}
	if b.MaxScanDocs > 0 && u.scanDocs+tc.ScanDocs > b.MaxScanDocs {
		return false
	}
	return true
}

func fitsAlone(b TenantBudget, tc TenantCost) bool {
	if b.MaxConcurrentQueries > 0 && tc.Concurrent > b.MaxConcurrentQueries {
		return false
	}
	if b.MaxMemoryBytes > 0 && tc.MemoryBytes > b.MaxMemoryBytes {
		return false
	}
	if b.MaxScanDocs > 0 && tc.ScanDocs > b.MaxScanDocs {
		return false
	}
	return true
}

// AdmitCost tries to admit structured cost; on success it reserves resources
// and returns a release function (idempotent).
func (g *Governor) AdmitCost(tenant string, tc TenantCost) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	if tc.Concurrent == 0 {
		tc.Concurrent = 1
	}
	if tc.Ops == 0 {
		tc.Ops = 1
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	rel, err := g.tryAdmitLocked(tenant, tc)
	return rel, err
}

func (g *Governor) tryAdmitLocked(tenant string, tc TenantCost) (func(), error) {
	if g.budgets == nil {
		g.budgets = make(map[string]TenantBudget)
	}
	if g.usage == nil {
		g.usage = make(map[string]*tenantUsage)
	}
	budget := g.budgets[tenant]
	if _, ok := g.budgets[tenant]; !ok {
		budget = g.defaultBudget
	}
	if !fitsAlone(budget, tc) {
		g.metrics.Rejected++
		g.metrics.PerTenant[tenant]++
		return nil, core.Newf(core.KindOverloaded, "tenant %q cost exceeds budget", tenant)
	}
	u := g.usageLocked(tenant)
	if g.globalMax > 0 && g.globalUsed+tc.Concurrent > g.globalMax {
		g.metrics.Rejected++
		g.metrics.PerTenant[tenant]++
		return nil, core.Newf(core.KindOverloaded, "global admission capacity exhausted")
	}
	if !fitsBudget(budget, u, tc) {
		g.metrics.Rejected++
		g.metrics.PerTenant[tenant]++
		return nil, core.Newf(core.KindOverloaded, "tenant %q budget exhausted", tenant)
	}
	if g.limiter != nil {
		ok, wait := g.limiter.Allow("tenant", tenant, tc.Ops, tc.Bytes, g.nowMS())
		if !ok {
			g.metrics.Rejected++
			g.metrics.RateLimited++
			g.metrics.PerTenant[tenant]++
			return nil, &core.Error{
				Kind:    core.KindOverloaded,
				Msg:     "tenant rate limit exceeded",
				Details: map[string]string{"retry_after_ms": itoaUint64(uint64(wait))},
			}
		}
	}
	g.globalUsed += tc.Concurrent
	u.concurrent += tc.Concurrent
	u.memoryBytes += tc.MemoryBytes
	u.scanDocs += tc.ScanDocs
	u.admitted++
	g.metrics.Admitted++
	g.metrics.PerTenant[tenant]++
	g.metrics.ActiveQueries += uint64(tc.Concurrent)
	g.metrics.ActiveMemoryBytes += tc.MemoryBytes
	g.metrics.ActiveScanDocs += tc.ScanDocs
	var once sync.Once
	release := func() {
		once.Do(func() { g.releaseCost(tenant, tc) })
	}
	return release, nil
}

func (g *Governor) releaseCost(tenant string, tc TenantCost) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	u := g.usage[tenant]
	if u != nil {
		if u.concurrent >= tc.Concurrent {
			u.concurrent -= tc.Concurrent
		} else {
			u.concurrent = 0
		}
		if u.memoryBytes >= tc.MemoryBytes {
			u.memoryBytes -= tc.MemoryBytes
		} else {
			u.memoryBytes = 0
		}
		if u.scanDocs >= tc.ScanDocs {
			u.scanDocs -= tc.ScanDocs
		} else {
			u.scanDocs = 0
		}
	}
	if g.globalUsed >= tc.Concurrent {
		g.globalUsed -= tc.Concurrent
	} else {
		g.globalUsed = 0
	}
	if g.metrics.ActiveQueries >= uint64(tc.Concurrent) {
		g.metrics.ActiveQueries -= uint64(tc.Concurrent)
	} else {
		g.metrics.ActiveQueries = 0
	}
	if g.metrics.ActiveMemoryBytes >= tc.MemoryBytes {
		g.metrics.ActiveMemoryBytes -= tc.MemoryBytes
	} else {
		g.metrics.ActiveMemoryBytes = 0
	}
	if g.metrics.ActiveScanDocs >= tc.ScanDocs {
		g.metrics.ActiveScanDocs -= tc.ScanDocs
	} else {
		g.metrics.ActiveScanDocs = 0
	}
	g.dispatchLocked()
}

// Admit admits a query or returns KindOverloaded. Resources stay reserved until
// Release/ReleaseCost is called.
func (g *Governor) Admit(tenant string, cost uint64) error {
	if g == nil {
		return nil
	}
	tc := g.Estimate(tenant, cost)
	release, err := g.AdmitCost(tenant, tc)
	if err != nil {
		return err
	}
	_ = release
	return nil
}

// ReleaseCost releases resources reserved by Admit/AdmitCost for a raw cost.
func (g *Governor) ReleaseCost(tenant string, cost uint64) error {
	if g == nil {
		return nil
	}
	g.releaseCost(tenant, g.Estimate(tenant, cost))
	return nil
}

// AdmitContext admits immediately or queues the request under weighted fair
// queuing until a slot frees or ctx expires (KindTimeout on expiry,
// KindOverloaded when the queue is full or budgets cannot ever fit).
// The returned release func must be called when the query completes.
func (g *Governor) AdmitContext(ctx context.Context, tenant string, cost uint64) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tc := g.Estimate(tenant, cost)
	if tc.Concurrent == 0 {
		tc.Concurrent = 1
	}
	if tc.Ops == 0 {
		tc.Ops = 1
	}
	g.mu.Lock()
	budget := g.budgets[tenant]
	if _, ok := g.budgets[tenant]; !ok {
		budget = g.defaultBudget
	}
	if !fitsAlone(budget, tc) {
		g.metrics.Rejected++
		if g.metrics.PerTenant == nil {
			g.metrics.PerTenant = make(map[string]uint64)
		}
		g.metrics.PerTenant[tenant]++
		g.mu.Unlock()
		return nil, core.Newf(core.KindOverloaded, "tenant %q cost exceeds budget", tenant)
	}
	if rel, err := g.tryAdmitLocked(tenant, tc); err == nil {
		g.mu.Unlock()
		return rel, nil
	} else if !core.IsKind(err, core.KindOverloaded) {
		g.mu.Unlock()
		return nil, err
	} else {
		// Account for the optimistic tryAdmit reject (tryAdmit incremented
		// rejected); the queued path records queued instead.
		if g.metrics.Rejected > 0 {
			g.metrics.Rejected--
		}
		if g.metrics.PerTenant[tenant] > 0 {
			g.metrics.PerTenant[tenant]--
		}
	}
	if g.maxQueue <= 0 || len(g.waiters) >= g.maxQueue {
		g.metrics.Rejected++
		if g.metrics.PerTenant == nil {
			g.metrics.PerTenant = make(map[string]uint64)
		}
		g.metrics.PerTenant[tenant]++
		g.mu.Unlock()
		return nil, core.Newf(core.KindOverloaded, "admission queue full for tenant %q", tenant)
	}
	u := g.usageLocked(tenant)
	w := &queuedRequest{tenant: tenant, cost: tc, rawCost: cost, weight: u.weight, ch: make(chan queueResult, 1)}
	g.waiters = append(g.waiters, w)
	g.metrics.Queued++
	g.metrics.QueueDepth = uint64(len(g.waiters))
	g.mu.Unlock()

	select {
	case <-ctx.Done():
		g.mu.Lock()
		found := false
		for i, item := range g.waiters {
			if item == w {
				g.waiters = append(g.waiters[:i], g.waiters[i+1:]...)
				found = true
				break
			}
		}
		g.metrics.QueueDepth = uint64(len(g.waiters))
		if found {
			g.metrics.Rejected++
			g.metrics.TimedOut++
			if g.metrics.PerTenant == nil {
				g.metrics.PerTenant = make(map[string]uint64)
			}
			g.metrics.PerTenant[tenant]++
		}
		g.mu.Unlock()
		if found {
			return nil, core.Newf(core.KindTimeout, "admission wait canceled for tenant %q", tenant)
		}
		// Request was granted concurrently: honor ctx by releasing it.
		res := <-w.ch
		if res.release != nil {
			res.release()
		}
		return nil, core.Newf(core.KindTimeout, "admission wait canceled for tenant %q", tenant)
	case res := <-w.ch:
		if res.err != nil {
			return nil, res.err
		}
		return res.release, nil
	}
}

// dispatchLocked grants queued requests in weighted fair order. Caller holds g.mu.
func (g *Governor) dispatchLocked() {
	if len(g.waiters) == 0 {
		return
	}
	for {
		// Pick the eligible waiter with the smallest weighted virtual finish
		// start tag among requests whose tenant budget can currently fit.
		best := -1
		bestScore := math.Inf(1)
		for i, w := range g.waiters {
			budget := g.budgets[w.tenant]
			if _, ok := g.budgets[w.tenant]; !ok {
				budget = g.defaultBudget
			}
			u := g.usageLocked(w.tenant)
			if !fitsBudget(budget, u, w.cost) {
				continue
			}
			if g.globalMax > 0 && g.globalUsed+w.cost.Concurrent > g.globalMax {
				continue
			}
			score := u.virtualTime + float64(max(1, int(w.rawCost)))/w.weight
			if score < bestScore {
				bestScore = score
				best = i
			}
		}
		if best < 0 {
			return
		}
		w := g.waiters[best]
		g.waiters = append(g.waiters[:best], g.waiters[best+1:]...)
		g.metrics.QueueDepth = uint64(len(g.waiters))
		u := g.usageLocked(w.tenant)
		u.virtualTime += float64(max(1, int(w.rawCost))) / w.weight
		// Admit without incrementing rejected metrics on failure (it fits).
		g.globalUsed += w.cost.Concurrent
		u.concurrent += w.cost.Concurrent
		u.memoryBytes += w.cost.MemoryBytes
		u.scanDocs += w.cost.ScanDocs
		u.admitted++
		g.metrics.Admitted++
		if g.metrics.PerTenant == nil {
			g.metrics.PerTenant = make(map[string]uint64)
		}
		g.metrics.PerTenant[w.tenant]++
		g.metrics.ActiveQueries += uint64(w.cost.Concurrent)
		g.metrics.ActiveMemoryBytes += w.cost.MemoryBytes
		g.metrics.ActiveScanDocs += w.cost.ScanDocs
		var once sync.Once
		rel := func() {
			once.Do(func() { g.releaseCost(w.tenant, w.cost) })
		}
		w.ch <- queueResult{release: rel}
	}
}

// Metrics returns a governor metrics snapshot.
func (g *Governor) Metrics() GovernorMetricsSnapshot {
	if g == nil {
		return GovernorMetricsSnapshot{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	snap := g.metrics
	snap.QueueDepth = uint64(len(g.waiters))
	snap.PerTenant = make(map[string]uint64, len(g.metrics.PerTenant))
	for k, v := range g.metrics.PerTenant {
		snap.PerTenant[k] = v
	}
	return snap
}

// ActiveUsage returns current concurrent query/memory/scan usage for a tenant.
func (g *Governor) ActiveUsage(tenant string) (concurrent uint32, memoryBytes, scanDocs uint64) {
	if g == nil {
		return 0, 0, 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	u := g.usage[tenant]
	if u == nil {
		return 0, 0, 0
	}
	return u.concurrent, u.memoryBytes, u.scanDocs
}

// --- IP allowlists per listener ---

// SetIPAllowlist configures allowed IPs/CIDRs for a listener. An empty list
// removes the restriction (allow all).
func (g *Governor) SetIPAllowlist(listener string, entries []string) error {
	if g == nil {
		return core.Newf(core.KindValidation, "nil governor")
	}
	var prefixes []netip.Prefix
	for _, raw := range entries {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if strings.Contains(raw, "/") {
			p, err := netip.ParsePrefix(raw)
			if err != nil {
				return core.Newf(core.KindValidation, "invalid allowlist CIDR %q: %v", raw, err)
			}
			prefixes = append(prefixes, p.Masked())
			continue
		}
		if addr, err := netip.ParseAddr(raw); err == nil {
			p, _ := addr.Prefix(addr.BitLen())
			prefixes = append(prefixes, p)
			continue
		}
		// Resolve hostnames/loopback names at configuration time.
		ips, err := net.LookupIP(raw)
		if err != nil || len(ips) == 0 {
			return core.Newf(core.KindValidation, "invalid allowlist entry %q", raw)
		}
		for _, ip := range ips {
			if addr, ok := netip.AddrFromSlice(ip); ok {
				p, _ := addr.Prefix(addr.BitLen())
				prefixes = append(prefixes, p)
			}
		}
	}
	g.mu.Lock()
	if g.allowlists == nil {
		g.allowlists = make(map[string][]netip.Prefix)
	}
	if len(prefixes) == 0 {
		delete(g.allowlists, listener)
	} else {
		g.allowlists[listener] = prefixes
	}
	g.mu.Unlock()
	return nil
}

// AllowIP reports whether ip is permitted on listener (true when no allowlist
// is configured for that listener).
func (g *Governor) AllowIP(listener, ip string) bool {
	if g == nil {
		return true
	}
	addr, err := netip.ParseAddr(strings.TrimSpace(ip))
	if err != nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	prefixes, ok := g.allowlists[listener]
	if !ok || len(prefixes) == 0 {
		return true
	}
	addr = addr.Unmap()
	for _, p := range prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// CheckIP returns a typed error when ip is denied for listener.
func (g *Governor) CheckIP(listener, ip string) error {
	if g.AllowIP(listener, ip) {
		return nil
	}
	return core.Newf(core.KindValidation, "ip %q is not allowed on listener %q", ip, listener)
}

func itoaUint64(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
