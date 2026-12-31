package storage

// Page cache / buffer pool: bounded LRU/CLOCK eviction with pinning. This is the
// ONLY data cache (D18): reads go through pread + PageCache; files are not mmap'd
// by default, so engine memory is bounded by Config.MemoryBudgetBytes and RSS
// tracking is predictable on low-memory boxes. (Read-only mmap may be added later
// behind a flag for cold large scans, but is not the default.)
//
// TODO(M1): implement a sharded cache (one shard per worker, no global lock)
// keyed by (collection id, file/class, page no); pin/unpin for readers; dirty-page
// tracking for checkpoints; byte-budget enforcement; hit/miss/eviction metrics;
// eviction + concurrency tests.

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
