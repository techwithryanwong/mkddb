package storage

import (
	"container/list"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Page cache / buffer pool: bounded LRU/CLOCK eviction with pinning. This is the
// ONLY data cache (D18): reads go through pread + PageCache; files are not mmap'd
// by default, so engine memory is bounded by Config.MemoryBudgetBytes and RSS
// tracking is predictable on low-memory boxes. (Read-only mmap may be added later
// behind a flag for cold large scans, but is not the default.)
//
// Implementation notes (task M1-05):
//   - Page metadata is sharded by PageKey hash with per-shard LRU lists; hits,
//     pins/unpins and dirty tracking take only one shard lock.
//   - Cache membership changes (insert/evict/reset) are serialized by a small
//     write mutex so the global byte budget is exact across shards: resident
//     bytes never exceed CapacityBytes.
//   - Pages are copied on the way in and out; callers never alias cached buffers.
//   - Pinned pages cannot be evicted. Dirty pages are tracked for checkpoints
//     and flushed by Flush(fn); eviction prefers clean pages.
//   - GetOrLoad performs the load outside all cache locks; concurrent misses
//     for the same key are coalesced by a small singleflight group.

const pageCacheNumShards = 16

// PageKey identifies a page keyed by (Collection, FileID, PageNo).
// FileID distinguishes files inside a collection (hot tier, index, etc.);
// zero is valid for single-file collections.
type PageKey struct {
	Collection uint64
	FileID     uint64
	PageNo     uint64
}

// PageCacheMetrics is a snapshot of cache counters and occupancy.
type PageCacheMetrics struct {
	CapacityBytes int64
	Bytes         int64
	Entries       int
	Hits          uint64
	Misses        uint64
	Loads         uint64
	Evictions     uint64
	DirtyPages    int64
	Pins          uint64
	Unpins        uint64
	PinRejects    uint64
}

type pageEntry struct {
	key   PageKey
	data  []byte
	gen   uint64
	dirty bool
	pins  int
	elem  *list.Element
}

type pageShard struct {
	mu      sync.Mutex
	entries map[PageKey]*pageEntry
	lru     *list.List // front = most recently used
	bytes   int64
}

// PageCache is a bounded page cache safe for concurrent use.
type PageCache struct {
	CapacityBytes int64

	// writeMu serializes membership/budget changes (insert/evict/reset).
	// It is never held during load callbacks or while waiting on I/O.
	writeMu sync.Mutex

	shards    []*pageShard
	shardMask uint64
	nextGen   atomic.Uint64

	hits         atomic.Uint64
	misses       atomic.Uint64
	loads        atomic.Uint64
	evictions    atomic.Uint64
	pins         atomic.Uint64
	unpins       atomic.Uint64
	pinRejects   atomic.Uint64
	dirtyPages   atomic.Int64
	totalBytes   atomic.Int64
	totalEntries atomic.Int64

	group loadGroup
}

type loadCall struct {
	done chan struct{}
	data []byte
	err  error
}

type loadGroup struct {
	mu sync.Mutex
	m  map[PageKey]*loadCall
}

// NewPageCache creates a page cache with the given byte budget.
func NewPageCache(capacityBytes int64) *PageCache {
	if capacityBytes < 0 {
		capacityBytes = 0
	}
	p := &PageCache{
		CapacityBytes: capacityBytes,
		shards:        make([]*pageShard, pageCacheNumShards),
		shardMask:     pageCacheNumShards - 1,
	}
	for i := range p.shards {
		p.shards[i] = &pageShard{
			entries: make(map[PageKey]*pageEntry),
			lru:     list.New(),
		}
	}
	return p
}

func (p *PageCache) shardFor(key PageKey) *pageShard {
	h := key.Collection*0x9e3779b97f4a7c15 ^ key.FileID*0xbf58476d1ce4e5b9 ^ key.PageNo*0x94d049bb133111eb
	h ^= h >> 29
	return p.shards[h&p.shardMask]
}

// Get returns a copy of a cached page (without loading it).
func (p *PageCache) Get(key PageKey) ([]byte, bool) {
	sh := p.shardFor(key)
	sh.mu.Lock()
	e, ok := sh.entries[key]
	if !ok {
		sh.mu.Unlock()
		p.misses.Add(1)
		return nil, false
	}
	sh.lru.MoveToFront(e.elem)
	out := append([]byte(nil), e.data...)
	sh.mu.Unlock()
	p.hits.Add(1)
	return out, true
}

// getInto copies a resident page into a caller-owned buffer.
func (p *PageCache) getInto(key PageKey, dst []byte) bool {
	sh := p.shardFor(key)
	sh.mu.Lock()
	e, ok := sh.entries[key]
	if ok {
		copy(dst, e.data)
		sh.lru.MoveToFront(e.elem)
	}
	sh.mu.Unlock()
	if ok {
		p.hits.Add(1)
	}
	return ok
}

// GetOrLoad returns a cached page or loads it with load (and inserts it).
// The load callback runs without any cache lock held; concurrent loads for the
// same key are coalesced so load runs once per miss burst.
func (p *PageCache) GetOrLoad(key PageKey, load func() ([]byte, error)) ([]byte, error) {
	if data, ok := p.Get(key); ok {
		return data, nil
	}
	// Get already counted a miss.
	data, err := p.group.do(key, func() ([]byte, error) {
		// Another goroutine may have filled the cache between Get and Do.
		if got, ok := p.peekCopy(key); ok {
			return got, nil
		}
		p.loads.Add(1)
		d, lerr := load()
		if lerr != nil {
			return nil, lerr
		}
		p.insertPage(key, d, false)
		return d, nil
	})
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

// peek returns the cached page slice without copying. Cached page slices are
// immutable until replaced, so callers may read them while holding no cache
// lock.
func (p *PageCache) peek(key PageKey) ([]byte, bool) {
	sh := p.shardFor(key)
	sh.mu.Lock()
	e, ok := sh.entries[key]
	var data []byte
	if ok {
		data = e.data
		sh.lru.MoveToFront(e.elem)
	}
	sh.mu.Unlock()
	return data, ok
}

// GetOrLoadInto copies a cached page into dst, or loads it once with load,
// inserts the owned buffer into the cache and copies it into dst. It avoids
// the extra allocations/copies of Get on the hot read path.
func (p *PageCache) GetOrLoadInto(key PageKey, dst []byte, load func() ([]byte, error)) error {
	if p.getInto(key, dst) {
		return nil
	}
	data, err := p.group.do(key, func() ([]byte, error) {
		if got, ok := p.peek(key); ok {
			return got, nil
		}
		p.loads.Add(1)
		d, lerr := load()
		if lerr != nil {
			return nil, lerr
		}
		p.insertPageOwned(key, d)
		return d, nil
	})
	if err != nil {
		return err
	}
	if len(dst) > len(data) {
		copy(dst, data)
	} else {
		copy(dst, data[:len(dst)])
	}
	return nil
}

// GetOrLoadPage returns the immutable cached page slice for key, loading and
// caching it on a miss. Callers must treat the returned bytes as read-only.
func (p *PageCache) GetOrLoadPage(key PageKey, load func() ([]byte, error)) ([]byte, error) {
	if data, ok := p.peek(key); ok {
		p.hits.Add(1)
		return data, nil
	}
	data, err := p.group.do(key, func() ([]byte, error) {
		if got, ok := p.peek(key); ok {
			return got, nil
		}
		p.loads.Add(1)
		d, lerr := load()
		if lerr != nil {
			return nil, lerr
		}
		p.insertPageOwned(key, d)
		return d, nil
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (p *PageCache) insertPageOwned(key PageKey, page []byte) {
	if int64(len(page)) > p.CapacityBytes || len(page) == 0 {
		return
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	sh := p.shardFor(key)
	sh.mu.Lock()
	if e, ok := sh.entries[key]; ok {
		oldSize := int64(len(e.data))
		delta := int64(len(page)) - oldSize
		if delta > 0 && !p.makeRoomWithLocked(sh, delta, key) {
			sh.mu.Unlock()
			return
		}
		e.data = page
		e.gen = p.nextGen.Add(1)
		sh.bytes += delta
		p.totalBytes.Add(delta)
		sh.lru.MoveToFront(e.elem)
		sh.mu.Unlock()
		return
	}
	if !p.makeRoomWithLocked(sh, int64(len(page)), key) {
		sh.mu.Unlock()
		return
	}
	e := &pageEntry{key: key, data: page, gen: p.nextGen.Add(1)}
	e.elem = sh.lru.PushFront(e)
	sh.entries[key] = e
	sh.bytes += int64(len(page))
	p.totalBytes.Add(int64(len(page)))
	p.totalEntries.Add(1)
	sh.mu.Unlock()
}

func (p *PageCache) peekCopy(key PageKey) ([]byte, bool) {
	sh := p.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.entries[key]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), e.data...), true
}

func (g *loadGroup) do(key PageKey, fn func() ([]byte, error)) ([]byte, error) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[PageKey]*loadCall)
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		<-c.done
		return c.data, c.err
	}
	c := &loadCall{done: make(chan struct{})}
	g.m[key] = c
	g.mu.Unlock()

	c.data, c.err = fn()
	g.mu.Lock()
	delete(g.m, key)
	g.mu.Unlock()
	close(c.done)
	return c.data, c.err
}

// Insert adds (a copy of) a clean page to the cache, evicting as needed.
// Pages that cannot fit within the budget (too large or all residents pinned)
// are silently skipped.
func (p *PageCache) Insert(key PageKey, page []byte) {
	p.insertPage(key, page, false)
}

// InsertPage adds a page; when dirty is true it is marked dirty so Flush will
// write it back. Returns a validation error if page exceeds the cache capacity.
func (p *PageCache) InsertPage(key PageKey, page []byte, dirty bool) error {
	if int64(len(page)) > p.CapacityBytes {
		return core.Newf(core.KindValidation, "page size %d exceeds cache capacity %d", len(page), p.CapacityBytes)
	}
	p.insertPage(key, page, dirty)
	return nil
}

func (p *PageCache) insertPage(key PageKey, page []byte, dirty bool) {
	if int64(len(page)) > p.CapacityBytes || len(page) == 0 {
		return
	}
	cp := append([]byte(nil), page...)
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	sh := p.shardFor(key)
	sh.mu.Lock()
	if e, ok := sh.entries[key]; ok {
		// Replace contents; preserve pin count and dirty state.
		wasDirty := e.dirty
		oldSize := int64(len(e.data))
		delta := int64(len(cp)) - oldSize
		if delta > 0 && !p.makeRoomWithLocked(sh, delta, key) {
			sh.mu.Unlock()
			return
		}
		e.data = cp
		e.gen = p.nextGen.Add(1)
		if !wasDirty && dirty {
			p.dirtyPages.Add(1)
		}
		e.dirty = dirty || wasDirty
		sh.bytes += delta
		p.totalBytes.Add(delta)
		sh.lru.MoveToFront(e.elem)
		sh.mu.Unlock()
		return
	}
	if !p.makeRoomWithLocked(sh, int64(len(cp)), key) {
		sh.mu.Unlock()
		return
	}
	e := &pageEntry{
		key:   key,
		data:  cp,
		gen:   p.nextGen.Add(1),
		dirty: dirty,
	}
	e.elem = sh.lru.PushFront(e)
	sh.entries[key] = e
	sh.bytes += int64(len(cp))
	p.totalBytes.Add(int64(len(cp)))
	p.totalEntries.Add(1)
	if dirty {
		p.dirtyPages.Add(1)
	}
	sh.mu.Unlock()
}

// makeRoomWithLocked ensures totalBytes+need <= CapacityBytes by evicting
// unpinned entries from the back of shards (preferring clean pages). The caller
// holds writeMu and locked.mu; eviction may use the already-locked shard and
// briefly locks other shards one at a time.
func (p *PageCache) makeRoomWithLocked(locked *pageShard, need int64, keep PageKey) bool {
	if need > p.CapacityBytes {
		return false
	}
	evictShard := func(sh *pageShard, cleanOnly bool) {
		for it := sh.lru.Back(); it != nil && p.totalBytes.Load()+need > p.CapacityBytes; {
			prev := it.Prev()
			e := it.Value.(*pageEntry)
			ok := e.key != keep && e.pins == 0
			if cleanOnly {
				ok = ok && !e.dirty
			}
			if ok {
				p.removeEntryLocked(sh, e)
			}
			it = prev
		}
	}
	for pass := 0; pass < 2; pass++ {
		// Clean pages first (pass 0 only evicts clean; pass 1 evicts any).
		evictShard(locked, pass == 0)
		if p.totalBytes.Load()+need <= p.CapacityBytes {
			return true
		}
		for i := range p.shards {
			sh := p.shards[i]
			if sh == locked {
				continue
			}
			sh.mu.Lock()
			// In pass 0 skip dirty entries; in pass 1 accept any entry.
			for it := sh.lru.Back(); it != nil && p.totalBytes.Load()+need > p.CapacityBytes; {
				prev := it.Prev()
				e := it.Value.(*pageEntry)
				ok := e.key != keep && e.pins == 0
				if pass == 0 {
					ok = ok && !e.dirty
				}
				if ok {
					p.removeEntryLocked(sh, e)
				}
				it = prev
			}
			sh.mu.Unlock()
			if p.totalBytes.Load()+need <= p.CapacityBytes {
				return true
			}
		}
	}
	return p.totalBytes.Load()+need <= p.CapacityBytes
}

func (p *PageCache) removeEntryLocked(sh *pageShard, e *pageEntry) {
	delete(sh.entries, e.key)
	sh.lru.Remove(e.elem)
	sh.bytes -= int64(len(e.data))
	p.totalBytes.Add(-int64(len(e.data)))
	p.totalEntries.Add(-1)
	if e.dirty {
		p.dirtyPages.Add(-1)
	}
	p.evictions.Add(1)
}

// Pin marks a cached page as pinned and returns a copy of its data. Pinned pages
// are never evicted until Unpin is called for each Pin.
func (p *PageCache) Pin(key PageKey) ([]byte, error) {
	sh := p.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.entries[key]
	if !ok {
		p.pinRejects.Add(1)
		return nil, core.Newf(core.KindNotFound, "page not in cache")
	}
	e.pins++
	p.pins.Add(1)
	sh.lru.MoveToFront(e.elem)
	return append([]byte(nil), e.data...), nil
}

// TryPin is a non-erroring form of Pin.
func (p *PageCache) TryPin(key PageKey) ([]byte, bool) {
	data, err := p.Pin(key)
	return data, err == nil
}

// Unpin releases one pin on key. It is a no-op when the entry is missing.
func (p *PageCache) Unpin(key PageKey) {
	sh := p.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.entries[key]; ok && e.pins > 0 {
		e.pins--
		p.unpins.Add(1)
	}
}

// Update replaces the contents of a resident page and marks it dirty. It
// returns KindNotFound if the page is not cached.
func (p *PageCache) Update(key PageKey, fn func([]byte) error) error {
	sh := p.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.entries[key]
	if !ok {
		return core.Newf(core.KindNotFound, "page not in cache")
	}
	buf := append([]byte(nil), e.data...)
	if err := fn(buf); err != nil {
		return err
	}
	if len(buf) != len(e.data) {
		return core.Newf(core.KindValidation, "page update must not change page size")
	}
	e.data = buf
	e.gen = p.nextGen.Add(1)
	if !e.dirty {
		e.dirty = true
		p.dirtyPages.Add(1)
	}
	sh.lru.MoveToFront(e.elem)
	return nil
}

// MarkDirty marks a cached page for write-back.
func (p *PageCache) MarkDirty(key PageKey) error {
	sh := p.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.entries[key]
	if !ok {
		return core.Newf(core.KindNotFound, "page not in cache")
	}
	if !e.dirty {
		e.dirty = true
		p.dirtyPages.Add(1)
	}
	return nil
}

// DirtyKeys returns the keys of all currently dirty resident pages.
func (p *PageCache) DirtyKeys() []PageKey {
	var out []PageKey
	for i := range p.shards {
		sh := p.shards[i]
		sh.mu.Lock()
		for _, e := range sh.entries {
			if e.dirty {
				out = append(out, e.key)
			}
		}
		sh.mu.Unlock()
	}
	return out
}

// Flush invokes flush for every dirty page and clears the dirty bit on success.
// Flushing runs without shard locks; a concurrent modification during flush
// keeps the page dirty so the newer data is not lost.
func (p *PageCache) Flush(flush func(PageKey, []byte) error) error {
	if flush == nil {
		return core.Newf(core.KindValidation, "nil flush callback")
	}
	type item struct {
		sh   *pageShard
		key  PageKey
		gen  uint64
		data []byte
	}
	var items []item
	for i := range p.shards {
		sh := p.shards[i]
		sh.mu.Lock()
		for _, e := range sh.entries {
			if e.dirty {
				items = append(items, item{
					sh:   sh,
					key:  e.key,
					gen:  e.gen,
					data: append([]byte(nil), e.data...),
				})
			}
		}
		sh.mu.Unlock()
	}
	for _, it := range items {
		if err := flush(it.key, it.data); err != nil {
			return err
		}
		it.sh.mu.Lock()
		if e, ok := it.sh.entries[it.key]; ok && e.dirty && e.gen == it.gen {
			e.dirty = false
			p.dirtyPages.Add(-1)
		}
		it.sh.mu.Unlock()
	}
	return nil
}

// Metrics returns a snapshot of cache counters and usage.
func (p *PageCache) Metrics() PageCacheMetrics {
	return PageCacheMetrics{
		CapacityBytes: p.CapacityBytes,
		Bytes:         p.totalBytes.Load(),
		Entries:       int(p.totalEntries.Load()),
		Hits:          p.hits.Load(),
		Misses:        p.misses.Load(),
		Loads:         p.loads.Load(),
		Evictions:     p.evictions.Load(),
		DirtyPages:    p.dirtyPages.Load(),
		Pins:          p.pins.Load(),
		Unpins:        p.unpins.Load(),
		PinRejects:    p.pinRejects.Load(),
	}
}

// Bytes returns the resident byte count.
func (p *PageCache) Bytes() int64 { return p.totalBytes.Load() }

// Len returns the number of resident pages.
func (p *PageCache) Len() int { return int(p.totalEntries.Load()) }

// Reset drops all resident entries (pins and dirty flags are discarded).
func (p *PageCache) Reset() {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	for i := range p.shards {
		sh := p.shards[i]
		sh.mu.Lock()
		sh.entries = make(map[PageKey]*pageEntry)
		sh.lru.Init()
		sh.bytes = 0
		sh.mu.Unlock()
	}
	p.totalBytes.Store(0)
	p.totalEntries.Store(0)
	p.dirtyPages.Store(0)
}
