package query

import (
	"context"
	"math"
	"strings"
	"sync"
	"testing"
)

// fakeEmbedder maps query text to a small bag-of-tokens vector so tests can
// control cosine similarity without a real embedding provider.
type fakeEmbedder struct {
	mu    sync.Mutex
	calls int
	vecs  map[string][]float32
}

func newFakeEmbedder() *fakeEmbedder {
	return &fakeEmbedder{vecs: map[string][]float32{
		"orders paid last week":      {1, 0, 0, 0},
		"paid orders from last week": {0.98, 0.2, 0, 0},
		"inventory restock alerts":   {0, 1, 0, 0},
		"show unpaid invoices":       {0, 0, 1, 0},
	}}
}

func (f *fakeEmbedder) Embed(_ context.Context, text string) ([]float32, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if v, ok := f.vecs[text]; ok {
		return append([]float32(nil), v...), nil
	}
	// Deterministic fallback: hash tokens into 4 buckets.
	out := make([]float32, 4)
	for _, tok := range strings.Fields(strings.ToLower(text)) {
		h := 0
		for i := 0; i < len(tok); i++ {
			h = h*31 + int(tok[i])
		}
		if h < 0 {
			h = -h
		}
		out[h%4]++
	}
	var n float64
	for _, v := range out {
		n += float64(v) * float64(v)
	}
	if n > 0 {
		s := float32(1 / math.Sqrt(n))
		for i := range out {
			out[i] *= s
		}
	}
	return out, nil
}

func TestSemanticCacheDisabledByDefault(t *testing.T) {
	emb := newFakeEmbedder()
	c := NewSemanticCache(SemanticCacheConfig{Embedder: emb, Threshold: 0.9, MaxBytes: 1 << 20})
	if c.Enabled() {
		t.Fatal("semantic cache must be off by default")
	}
	ctx := context.Background()
	lookup := SemanticLookup{Tenant: "t1", Collection: "orders", QueryText: "orders paid last week"}
	if err := c.Put(ctx, lookup, []byte("result-a")); err != nil {
		t.Fatal(err)
	}
	if c.Len() != 0 {
		t.Fatalf("disabled cache stored %d entries", c.Len())
	}
	got, hit, err := c.Get(ctx, lookup)
	if err != nil || hit || got != nil {
		t.Fatalf("disabled get hit=%v got=%q err=%v", hit, got, err)
	}
	if emb.calls != 0 {
		t.Fatalf("disabled cache called embedder %d times", emb.calls)
	}
}

func TestSemanticCacheHitWithinThresholdAndMissOutside(t *testing.T) {
	emb := newFakeEmbedder()
	c := NewSemanticCache(SemanticCacheConfig{Enabled: true, Embedder: emb, Threshold: 0.9, MaxBytes: 1 << 20})
	ctx := context.Background()
	stored := SemanticLookup{Tenant: "acme", Collection: "orders", QueryText: "orders paid last week"}
	if err := c.Put(ctx, stored, []byte(`{"rows":1}`)); err != nil {
		t.Fatal(err)
	}
	near := SemanticLookup{Tenant: "acme", Collection: "orders", QueryText: "paid orders from last week"}
	got, hit, err := c.Get(ctx, near)
	if err != nil || !hit || string(got) != `{"rows":1}` {
		t.Fatalf("near query hit=%v got=%q err=%v", hit, got, err)
	}
	got[0] = 'X'
	got2, hit, err := c.Get(ctx, near)
	if err != nil || !hit || string(got2) != `{"rows":1}` {
		t.Fatal("semantic cache hit was not a deep copy")
	}

	far := SemanticLookup{Tenant: "acme", Collection: "orders", QueryText: "inventory restock alerts"}
	if _, hit, err := c.Get(ctx, far); err != nil || hit {
		t.Fatalf("dissimilar query hit=%v err=%v", hit, err)
	}
}

func TestSemanticCacheTenantAndCollectionIsolation(t *testing.T) {
	emb := newFakeEmbedder()
	c := NewSemanticCache(SemanticCacheConfig{Enabled: true, Embedder: emb, Threshold: 0.9, MaxBytes: 1 << 20})
	ctx := context.Background()
	if err := c.Put(ctx, SemanticLookup{Tenant: "acme", Collection: "orders", QueryText: "orders paid last week"}, []byte("acme-orders")); err != nil {
		t.Fatal(err)
	}
	if _, hit, err := c.Get(ctx, SemanticLookup{Tenant: "other", Collection: "orders", QueryText: "orders paid last week"}); err != nil || hit {
		t.Fatalf("tenant isolation failed hit=%v err=%v", hit, err)
	}
	if _, hit, err := c.Get(ctx, SemanticLookup{Tenant: "acme", Collection: "invoices", QueryText: "orders paid last week"}); err != nil || hit {
		t.Fatalf("collection isolation failed hit=%v err=%v", hit, err)
	}
	got, hit, err := c.Get(ctx, SemanticLookup{Tenant: "acme", Collection: "orders", QueryText: "orders paid last week"})
	if err != nil || !hit || string(got) != "acme-orders" {
		t.Fatalf("same partition miss: hit=%v got=%q err=%v", hit, got, err)
	}
}

func TestSemanticCacheInvalidation(t *testing.T) {
	emb := newFakeEmbedder()
	c := NewSemanticCache(SemanticCacheConfig{Enabled: true, Embedder: emb, Threshold: 0.9, MaxBytes: 1 << 20})
	ctx := context.Background()
	a := SemanticLookup{Tenant: "acme", Collection: "orders", QueryText: "orders paid last week"}
	b := SemanticLookup{Tenant: "acme", Collection: "invoices", QueryText: "show unpaid invoices"}
	d := SemanticLookup{Tenant: "other", Collection: "orders", QueryText: "orders paid last week"}
	for _, item := range []struct {
		lookup SemanticLookup
		value  string
	}{{a, "a"}, {b, "b"}, {d, "d"}} {
		if err := c.Put(ctx, item.lookup, []byte(item.value)); err != nil {
			t.Fatal(err)
		}
	}
	if n := c.Invalidate("acme", "orders", "orders paid last week"); n != 1 {
		t.Fatalf("exact invalidate removed %d", n)
	}
	if _, hit, _ := c.Get(ctx, a); hit {
		t.Fatal("invalidated entry still hit")
	}
	if _, hit, _ := c.Get(ctx, b); !hit {
		t.Fatal("unrelated collection was invalidated")
	}
	if n := c.InvalidateCollection("acme", "invoices"); n != 1 {
		t.Fatalf("collection invalidate removed %d", n)
	}
	if _, hit, _ := c.Get(ctx, b); hit {
		t.Fatal("collection invalidation missed")
	}
	if n := c.InvalidateTenant("other"); n != 1 {
		t.Fatalf("tenant invalidate removed %d", n)
	}
	if c.Len() != 0 {
		t.Fatalf("len after invalidation = %d", c.Len())
	}
	if err := c.Put(ctx, a, []byte("again")); err != nil {
		t.Fatal(err)
	}
	c.InvalidateAll()
	if c.Len() != 0 {
		t.Fatal("InvalidateAll left entries")
	}
}

func TestSemanticCacheByteBudgetEvictsLRU(t *testing.T) {
	emb := newFakeEmbedder()
	c := NewSemanticCache(SemanticCacheConfig{Enabled: true, Embedder: emb, Threshold: 0.99, MaxBytes: 80})
	ctx := context.Background()
	first := SemanticLookup{Tenant: "t", Collection: "c", QueryText: "orders paid last week"}
	second := SemanticLookup{Tenant: "t", Collection: "c", QueryText: "inventory restock alerts"}
	if err := c.Put(ctx, first, []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")); err != nil {
		t.Fatal(err)
	}
	if err := c.Put(ctx, second, []byte("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")); err != nil {
		t.Fatal(err)
	}
	if c.Bytes() > 80 {
		t.Fatalf("byte budget exceeded: %d", c.Bytes())
	}
	if _, hit, _ := c.Get(ctx, first); hit {
		t.Fatal("LRU entry should have been evicted")
	}
	if _, hit, _ := c.Get(ctx, second); !hit {
		t.Fatal("newest entry missing after eviction")
	}
	stats := c.StatsSnapshot()
	if stats.Evictions == 0 {
		t.Fatal("expected eviction counter")
	}
}

func TestSemanticCacheConcurrentGetPut(t *testing.T) {
	emb := newFakeEmbedder()
	c := NewSemanticCache(SemanticCacheConfig{Enabled: true, Embedder: emb, Threshold: 0.9, MaxBytes: 1 << 20})
	ctx := context.Background()
	lookup := SemanticLookup{Tenant: "t", Collection: "c", QueryText: "orders paid last week"}
	if err := c.Put(ctx, lookup, []byte("v")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if _, _, err := c.Get(ctx, lookup); err != nil {
					t.Errorf("get: %v", err)
					return
				}
				if err := c.Put(ctx, lookup, []byte("v")); err != nil {
					t.Errorf("put: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
