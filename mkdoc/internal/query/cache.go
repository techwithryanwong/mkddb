package query

// CacheStats reports cache hit/miss counters.
type CacheStats struct {
	Hits      uint64
	Misses    uint64
	Evictions uint64
}

// ResultCache is a dependency-invalidated result cache.
//
// TODO(M4):
//   - PlanCache: key = normalized command shape + collection epoch + stats
//     version + session settings (collation, timezone); bounded LRU; invalidation
//     on DDL/ANALYZE/option change
//   - ResultCache: only cache heavy shapes (aggregations, top-K, joins, vector/
//     text search); key includes query + snapshot compatibility; dependencies =
//     touched collections + epochs; invalidate when any dependency epoch advances;
//     deep-copy results on hit; byte budget + eviction; skip when result > 2048 rows
//   - M12: SemanticCache: embed query text -> cached results by similarity
//     threshold with tenant/collection isolation and explicit invalidation
//
// Planned deps: sync (or a small LRU implementation), container/list.
type ResultCache struct {
	Stats CacheStats
}

// Get looks up a cached result with dependency validation.
func (c *ResultCache) Get(key string) ([]byte, bool, error) { panic("TODO(M4): result cache get") }

// Insert stores a result with its dependency set (collection name + epoch).
func (c *ResultCache) Insert(key string, value []byte, deps []Dep) {
	panic("TODO(M4): result cache insert")
}

// Dep is a cache dependency: a collection at a specific epoch.
type Dep struct {
	Collection string
	Epoch      uint64
}
