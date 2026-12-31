package storage

// Page cache / buffer pool: bounded LRU/CLOCK eviction with pinning, plus hints
// for direct I/O (bypass cache for large sequential scans).
//
// TODO(M1): implement a sharded cache (one shard per worker, no global lock)
// keyed by (collection id, page no); pin/unpin for readers; dirty-page tracking
// for checkpoints; hit/miss/eviction metrics; eviction + concurrency tests.

// PageKey identifies a page.
type PageKey struct {
	Collection uint64
	PageNo     uint64
}

// PageCache is a bounded page cache.
type PageCache struct {
	CapacityBytes int64
}

// NewPageCache creates a page cache with the given byte budget.
func NewPageCache(capacityBytes int64) *PageCache {
	return &PageCache{CapacityBytes: capacityBytes}
}

// GetOrLoad returns a cached page or loads it with load (and inserts it).
func (p *PageCache) GetOrLoad(key PageKey, load func() ([]byte, error)) ([]byte, error) {
	panic("TODO(M1): page cache get/insert")
}

// Insert adds a page to the cache, evicting as needed.
func (p *PageCache) Insert(key PageKey, page []byte) { panic("TODO(M1): page cache insert + eviction") }
