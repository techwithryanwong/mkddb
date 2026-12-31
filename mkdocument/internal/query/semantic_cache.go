package query

import (
	"container/list"
	"context"
	"math"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

const (
	semanticCacheDefaultMaxBytes  = 16 << 20
	semanticCacheDefaultThreshold = 0.92
)

// Embedder turns query text into a dense vector for semantic similarity.
// Production callers inject a configured provider; tests use a fake embedder.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

// SemanticCacheConfig configures the semantic result cache. Enabled defaults
// to false (AI features are off until an operator opts in).
type SemanticCacheConfig struct {
	Enabled   bool
	Threshold float32
	MaxBytes  int64
	Embedder  Embedder
}

// SemanticLookup is the isolation key for a semantic cache entry: tenant and
// collection never share hits, even when query text embeddings are identical.
type SemanticLookup struct {
	Tenant     string
	Collection string
	QueryText  string
}

type semanticCacheItem struct {
	key       SemanticLookup
	embedding []float32
	value     []byte
}

// SemanticCache stores query results keyed by embedded query-text similarity
// with tenant/collection isolation, explicit invalidation and a byte budget.
// The cache is a no-op until Enabled is set and an Embedder is configured.
type SemanticCache struct {
	cfg SemanticCacheConfig

	mu      sync.Mutex
	lru     *list.List
	entries []*list.Element
	bytes   int64
	stats   CacheStats
}

// NewSemanticCache builds a semantic result cache. A zero config leaves the
// cache disabled.
func NewSemanticCache(cfg SemanticCacheConfig) *SemanticCache {
	if cfg.Threshold <= 0 {
		cfg.Threshold = semanticCacheDefaultThreshold
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = semanticCacheDefaultMaxBytes
	}
	return &SemanticCache{
		cfg:     cfg,
		lru:     list.New(),
		entries: nil,
	}
}

// Enabled reports whether the cache will store or serve results.
func (c *SemanticCache) Enabled() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cfg.Enabled && c.cfg.Embedder != nil
}

// SetEnabled toggles the feature flag. Disabling does not drop stored entries.
func (c *SemanticCache) SetEnabled(enabled bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.cfg.Enabled = enabled
	c.mu.Unlock()
}

func (c *SemanticCache) ensureLocked() {
	if c.cfg.Threshold <= 0 {
		c.cfg.Threshold = semanticCacheDefaultThreshold
	}
	if c.cfg.MaxBytes <= 0 {
		c.cfg.MaxBytes = semanticCacheDefaultMaxBytes
	}
	if c.lru == nil {
		c.lru = list.New()
	}
}

func (c *SemanticCache) activeLocked() bool {
	return c.cfg.Enabled && c.cfg.Embedder != nil
}

func cloneFloat32(v []float32) []float32 {
	if v == nil {
		return nil
	}
	return append([]float32(nil), v...)
}

func cosineSimilarity(a, b []float32) float32 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		av := float64(a[i])
		bv := float64(b[i])
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return float32(dot / (math.Sqrt(na) * math.Sqrt(nb)))
}

func samePartition(a, b SemanticLookup) bool {
	return a.Tenant == b.Tenant && a.Collection == b.Collection
}

func (c *SemanticCache) removeElemLocked(elem *list.Element) {
	item := elem.Value.(*semanticCacheItem)
	c.lru.Remove(elem)
	c.bytes -= int64(len(item.value) + 4*len(item.embedding))
	if c.bytes < 0 {
		c.bytes = 0
	}
	for i, e := range c.entries {
		if e == elem {
			c.entries = append(c.entries[:i], c.entries[i+1:]...)
			break
		}
	}
}

func (c *SemanticCache) evictLocked() {
	for c.bytes > c.cfg.MaxBytes {
		back := c.lru.Back()
		if back == nil {
			break
		}
		c.removeElemLocked(back)
		c.stats.Evictions++
	}
}

// Get returns a cached result when the cache is enabled and a stored query in
// the same tenant/collection has cosine similarity at or above the threshold.
// The returned bytes are a deep copy.
func (c *SemanticCache) Get(ctx context.Context, lookup SemanticLookup) ([]byte, bool, error) {
	if c == nil {
		return nil, false, nil
	}
	if lookup.QueryText == "" {
		return nil, false, core.Newf(core.KindValidation, "semantic cache lookup requires query text")
	}
	c.mu.Lock()
	c.ensureLocked()
	if !c.activeLocked() {
		c.stats.Misses++
		c.mu.Unlock()
		return nil, false, nil
	}
	embedder := c.cfg.Embedder
	threshold := c.cfg.Threshold
	c.mu.Unlock()

	vec, err := embedder.Embed(ctx, lookup.QueryText)
	if err != nil {
		return nil, false, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	if !c.activeLocked() {
		c.stats.Misses++
		return nil, false, nil
	}
	var best *list.Element
	var bestSim float32
	for _, elem := range c.entries {
		item := elem.Value.(*semanticCacheItem)
		if !samePartition(item.key, lookup) {
			continue
		}
		sim := cosineSimilarity(vec, item.embedding)
		if sim >= threshold && (best == nil || sim > bestSim) {
			best = elem
			bestSim = sim
		}
	}
	if best == nil {
		c.stats.Misses++
		return nil, false, nil
	}
	c.lru.MoveToFront(best)
	c.stats.Hits++
	item := best.Value.(*semanticCacheItem)
	return append([]byte(nil), item.value...), true, nil
}

// Put stores a result for lookup. Oversized values and a disabled cache are
// ignored. Entries that exceed the byte budget evict least-recently-used items.
func (c *SemanticCache) Put(ctx context.Context, lookup SemanticLookup, value []byte) error {
	if c == nil {
		return nil
	}
	if lookup.QueryText == "" {
		return core.Newf(core.KindValidation, "semantic cache put requires query text")
	}
	c.mu.Lock()
	c.ensureLocked()
	if !c.activeLocked() {
		c.mu.Unlock()
		return nil
	}
	embedder := c.cfg.Embedder
	maxBytes := c.cfg.MaxBytes
	c.mu.Unlock()

	if int64(len(value)) > maxBytes {
		return nil
	}
	vec, err := embedder.Embed(ctx, lookup.QueryText)
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	if !c.activeLocked() {
		return nil
	}
	size := int64(len(value) + 4*len(vec))
	if size > c.cfg.MaxBytes {
		return nil
	}
	for _, elem := range c.entries {
		item := elem.Value.(*semanticCacheItem)
		if samePartition(item.key, lookup) && item.key.QueryText == lookup.QueryText {
			c.bytes -= int64(len(item.value) + 4*len(item.embedding))
			item.value = append([]byte(nil), value...)
			item.embedding = cloneFloat32(vec)
			c.bytes += size
			c.lru.MoveToFront(elem)
			c.evictLocked()
			return nil
		}
	}
	item := &semanticCacheItem{
		key:       lookup,
		embedding: cloneFloat32(vec),
		value:     append([]byte(nil), value...),
	}
	elem := c.lru.PushFront(item)
	c.entries = append(c.entries, elem)
	c.bytes += size
	c.evictLocked()
	return nil
}

// Invalidate removes entries in tenant/collection whose stored query text
// equals queryText. An empty queryText invalidates the whole partition.
func (c *SemanticCache) Invalidate(tenant, collection, queryText string) int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	removed := 0
	kept := c.entries[:0]
	for _, elem := range append([]*list.Element(nil), c.entries...) {
		item := elem.Value.(*semanticCacheItem)
		if item.key.Tenant == tenant && item.key.Collection == collection && (queryText == "" || item.key.QueryText == queryText) {
			c.lru.Remove(elem)
			c.bytes -= int64(len(item.value) + 4*len(item.embedding))
			removed++
			continue
		}
		kept = append(kept, elem)
	}
	c.entries = kept
	if c.bytes < 0 {
		c.bytes = 0
	}
	return removed
}

// InvalidateCollection drops every entry for tenant/collection.
func (c *SemanticCache) InvalidateCollection(tenant, collection string) int {
	return c.Invalidate(tenant, collection, "")
}

// InvalidateTenant drops every entry for tenant.
func (c *SemanticCache) InvalidateTenant(tenant string) int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	removed := 0
	kept := c.entries[:0]
	for _, elem := range append([]*list.Element(nil), c.entries...) {
		item := elem.Value.(*semanticCacheItem)
		if item.key.Tenant == tenant {
			c.lru.Remove(elem)
			c.bytes -= int64(len(item.value) + 4*len(item.embedding))
			removed++
			continue
		}
		kept = append(kept, elem)
	}
	c.entries = kept
	if c.bytes < 0 {
		c.bytes = 0
	}
	return removed
}

// InvalidateAll clears every cached semantic result. Counters are preserved.
func (c *SemanticCache) InvalidateAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lru = list.New()
	c.entries = nil
	c.bytes = 0
}

// Len returns the number of cached semantic results.
func (c *SemanticCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Bytes returns the current cached byte usage (values plus embeddings).
func (c *SemanticCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

// StatsSnapshot returns a copy of cache counters.
func (c *SemanticCache) StatsSnapshot() CacheStats {
	if c == nil {
		return CacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}
