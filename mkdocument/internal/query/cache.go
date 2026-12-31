package query

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// CacheStats reports cache hit/miss counters.
type CacheStats struct {
	Hits      uint64
	Misses    uint64
	Evictions uint64
}

const (
	planCacheDefaultCapacity   = 256
	resultCacheDefaultMaxBytes = 64 << 20
	resultCacheDefaultMaxRows  = 2048
)

// SessionSettings are execution settings that can change plan shape.
type SessionSettings struct {
	Collation string
	Timezone  string
}

// volatileCommandFields are top-level command options that do not change the
// plan shape and are excluded from the normalized command key.
var volatileCommandFields = map[string]bool{
	"comment": true, "maxTimeMS": true, "batchSize": true, "singleBatch": true,
	"allowDiskUse": true, "readConcern": true, "writeConcern": true,
	"$db": true, "lsid": true, "$readPreference": true, "$clusterTime": true,
	"apiVersion": true, "apiStrict": true, "apiDeprecationErrors": true,
}

// NormalizeCommandShape parses a command JSON object and renders it in a
// canonical compact extended-JSON form with volatile runtime options removed.
// Field order is preserved because some options (sort, pipeline) are ordered.
func NormalizeCommandShape(commandJSON string) (string, error) {
	if strings.TrimSpace(commandJSON) == "" {
		return "", core.Newf(core.KindValidation, "empty command for plan cache key")
	}
	doc, err := codec.FromJSON(commandJSON)
	if err != nil {
		return "", err
	}
	out := make(core.Document, 0, len(doc))
	for _, f := range doc {
		if volatileCommandFields[f.Key] {
			continue
		}
		out = append(out, f)
	}
	text, err := codec.ToExtendedJSON(out)
	if err != nil {
		return "", err
	}
	return text, nil
}

// PlanCacheKey identifies a cached physical plan: normalized command shape,
// collection epoch, statistics version and session settings (collation,
// timezone). DDL/ANALYZE changes bump epoch/stats version and naturally miss.
type PlanCacheKey struct {
	Shape        string
	Epoch        uint64
	StatsVersion uint64
	Settings     SessionSettings
}

// NewPlanCacheKey builds a plan cache key.
func NewPlanCacheKey(shape string, epoch, statsVersion uint64, settings SessionSettings) PlanCacheKey {
	return PlanCacheKey{Shape: shape, Epoch: epoch, StatsVersion: statsVersion, Settings: settings}
}

// String returns a stable collision-resistant hex digest of the key.
func (k PlanCacheKey) String() string {
	h := sha256.New()
	writePart := func(s string) {
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], uint32(len(s)))
		h.Write(buf[:])
		h.Write([]byte(s))
	}
	writePart(k.Shape)
	writePart(k.Settings.Collation)
	writePart(k.Settings.Timezone)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], k.Epoch)
	h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], k.StatsVersion)
	h.Write(buf[:])
	return hex.EncodeToString(h.Sum(nil))
}

// PlanCacheEntry is a cached logical/physical plan with its hash and cost.
type PlanCacheEntry struct {
	Plan          LogicalPlan
	PlanHash      string
	EstimatedCost float64
}

// PlanCache is a bounded LRU cache of plans keyed by PlanCacheKey strings, with
// separately pinned plans keyed by plan hash.
type PlanCache struct {
	mu       sync.Mutex
	capacity int
	lru      *list.List
	entries  map[string]*list.Element
	pins     map[string]LogicalPlan
	stats    CacheStats
}

type planCacheItem struct {
	key   string
	entry PlanCacheEntry
}

// NewPlanCache creates a bounded LRU plan cache. Capacity <= 0 defaults to 256.
func NewPlanCache(capacity int) *PlanCache {
	if capacity <= 0 {
		capacity = planCacheDefaultCapacity
	}
	return &PlanCache{
		capacity: capacity,
		lru:      list.New(),
		entries:  make(map[string]*list.Element),
		pins:     make(map[string]LogicalPlan),
	}
}

func (c *PlanCache) ensureLocked() {
	if c.capacity <= 0 {
		c.capacity = planCacheDefaultCapacity
	}
	if c.lru == nil {
		c.lru = list.New()
	}
	if c.entries == nil {
		c.entries = make(map[string]*list.Element)
	}
	if c.pins == nil {
		c.pins = make(map[string]LogicalPlan)
	}
}

// Get returns a deep copy of the cached plan entry.
func (c *PlanCache) Get(key string) (PlanCacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	elem, ok := c.entries[key]
	if !ok {
		c.stats.Misses++
		return PlanCacheEntry{}, false
	}
	c.lru.MoveToFront(elem)
	item := elem.Value.(*planCacheItem)
	cp := item.entry
	if dc := item.entry.Plan.DeepCopy(); dc != nil {
		cp.Plan = *dc
	}
	c.stats.Hits++
	return cp, true
}

// Put stores a deep copy of entry, evicting the least-recently-used entry when
// at capacity.
func (c *PlanCache) Put(key string, entry PlanCacheEntry) {
	if key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	stored := entry
	if dc := entry.Plan.DeepCopy(); dc != nil {
		stored.Plan = *dc
	}
	if elem, ok := c.entries[key]; ok {
		item := elem.Value.(*planCacheItem)
		item.entry = stored
		c.lru.MoveToFront(elem)
		return
	}
	for c.lru.Len() >= c.capacity {
		back := c.lru.Back()
		if back == nil {
			break
		}
		c.lru.Remove(back)
		item := back.Value.(*planCacheItem)
		delete(c.entries, item.key)
		c.stats.Evictions++
	}
	elem := c.lru.PushFront(&planCacheItem{key: key, entry: stored})
	c.entries[key] = elem
}

// Invalidate clears every cached (unpinned) plan.
func (c *PlanCache) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	c.lru = list.New()
	c.entries = make(map[string]*list.Element)
}

// Delete removes one cached plan entry.
func (c *PlanCache) Delete(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	elem, ok := c.entries[key]
	if !ok {
		return false
	}
	c.lru.Remove(elem)
	delete(c.entries, key)
	return true
}

// Pin stores a plan for a plan hash so it survives Invalidate/capacity churn.
func (c *PlanCache) Pin(planHash string, plan LogicalPlan) {
	if planHash == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	cp := plan
	if dc := plan.DeepCopy(); dc != nil {
		cp = *dc
	}
	c.pins[planHash] = cp
}

// Pinned returns a deep copy of a pinned plan.
func (c *PlanCache) Pinned(planHash string) (LogicalPlan, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	plan, ok := c.pins[planHash]
	if !ok {
		return LogicalPlan{}, false
	}
	if dc := plan.DeepCopy(); dc != nil {
		return *dc, true
	}
	return plan, true
}

// Unpin removes a pinned plan.
func (c *PlanCache) Unpin(planHash string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	_, ok := c.pins[planHash]
	delete(c.pins, planHash)
	return ok
}

// StatsSnapshot returns a copy of cache counters.
func (c *PlanCache) StatsSnapshot() CacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

// Len returns the number of cached (unpinned) entries.
func (c *PlanCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lru == nil {
		return 0
	}
	return c.lru.Len()
}

// Capacity returns the cache entry capacity.
func (c *PlanCache) Capacity() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.capacity <= 0 {
		return planCacheDefaultCapacity
	}
	return c.capacity
}

// Dep is a cache dependency: a collection at a specific epoch.
type Dep struct {
	Collection string
	Epoch      uint64
}

// ResultCache is a dependency-invalidated result cache.
//
// It caches heavy query results (aggregations, top-K, joins, vector/text
// search) with collection dependency epochs, a byte budget, a row cap
// (default 2048 rows), LRU eviction and deep-copy on hit.
type ResultCache struct {
	// Stats is guarded by the cache mutex; read via StatsSnapshot.
	Stats CacheStats

	// MaxBytes and MaxRows may be set before first use; zero values use
	// defaults (64 MiB, 2048 rows).
	MaxBytes int64
	MaxRows  int
	// EpochOf resolves a collection's current epoch; nil means dependencies
	// cannot be revalidated (entries are treated as valid).
	EpochOf func(collection string) uint64

	mu      sync.Mutex
	lru     *list.List
	entries map[string]*list.Element
	bytes   int64
}

type resultCacheItem struct {
	key   string
	value []byte
	deps  []Dep
	rows  int
}

const resultCacheHeaderSize = 4

// EncodeResultRows encodes documents as a row batch: a little-endian uint32
// row count followed by concatenated BSON documents. Each BSON document is
// self-delimiting (its leading int32 length).
func EncodeResultRows(rows []core.Document) ([]byte, error) {
	total := resultCacheHeaderSize
	encoded := make([][]byte, len(rows))
	for i, d := range rows {
		raw, err := codec.EncodeBSON(d)
		if err != nil {
			return nil, err
		}
		encoded[i] = raw
		total += len(raw)
	}
	out := make([]byte, resultCacheHeaderSize, total)
	binary.LittleEndian.PutUint32(out[:4], uint32(len(rows)))
	for _, raw := range encoded {
		out = append(out, raw...)
	}
	return out, nil
}

// DecodeResultRows decodes a row batch produced by EncodeResultRows.
func DecodeResultRows(value []byte) ([]core.Document, error) {
	if len(value) < resultCacheHeaderSize {
		return nil, core.Newf(core.KindCorrupt, "result row batch too short")
	}
	count := int(binary.LittleEndian.Uint32(value[:4]))
	off := resultCacheHeaderSize
	if count < 0 || count > (len(value)-off)/5+1 {
		return nil, core.Newf(core.KindCorrupt, "result row count out of range")
	}
	rows := make([]core.Document, 0, count)
	for i := 0; i < count; i++ {
		if off+4 > len(value) {
			return nil, core.Newf(core.KindCorrupt, "truncated result row %d", i)
		}
		n := int(int32(binary.LittleEndian.Uint32(value[off : off+4])))
		if n < 5 || off+n > len(value) {
			return nil, core.Newf(core.KindCorrupt, "invalid result row length at %d", i)
		}
		d, err := codec.DecodeBSON(value[off : off+n])
		if err != nil {
			return nil, err
		}
		rows = append(rows, d)
		off += n
	}
	if off != len(value) {
		return nil, core.Newf(core.KindCorrupt, "trailing bytes in result row batch")
	}
	return rows, nil
}

func (c *ResultCache) ensureLocked() {
	if c.MaxBytes <= 0 {
		c.MaxBytes = resultCacheDefaultMaxBytes
	}
	if c.MaxRows <= 0 {
		c.MaxRows = resultCacheDefaultMaxRows
	}
	if c.lru == nil {
		c.lru = list.New()
	}
	if c.entries == nil {
		c.entries = make(map[string]*list.Element)
	}
}

func (c *ResultCache) removeElemLocked(elem *list.Element) {
	item := elem.Value.(*resultCacheItem)
	c.lru.Remove(elem)
	delete(c.entries, item.key)
	c.bytes -= int64(len(item.value))
	if c.bytes < 0 {
		c.bytes = 0
	}
}

func (c *ResultCache) depsValidLocked(deps []Dep) bool {
	if c.EpochOf == nil {
		return true
	}
	for _, d := range deps {
		if c.EpochOf(d.Collection) != d.Epoch {
			return false
		}
	}
	return true
}

// Get looks up a cached result with dependency validation and returns a deep
// copy of the stored bytes on hit.
func (c *ResultCache) Get(key string) ([]byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	elem, ok := c.entries[key]
	if !ok {
		c.Stats.Misses++
		return nil, false, nil
	}
	item := elem.Value.(*resultCacheItem)
	if !c.depsValidLocked(item.deps) {
		c.removeElemLocked(elem)
		c.Stats.Evictions++
		c.Stats.Misses++
		return nil, false, nil
	}
	c.lru.MoveToFront(elem)
	c.Stats.Hits++
	return append([]byte(nil), item.value...), true, nil
}

// Insert stores a result with its dependency set. Results exceeding the row
// cap (when value is a row batch) or byte budget are not cached. Evicts LRU
// entries to stay within the byte budget.
func (c *ResultCache) Insert(key string, value []byte, deps []Dep) {
	if key == "" {
		return
	}
	rows := 1
	if len(value) == 0 {
		rows = 0
	} else if decoded, err := DecodeResultRows(value); err == nil {
		rows = len(decoded)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	c.insertLocked(key, value, deps, rows)
}

func (c *ResultCache) insertLocked(key string, value []byte, deps []Dep, rows int) bool {
	size := len(value)
	if int64(size) > c.MaxBytes || rows > c.MaxRows {
		return false
	}
	if elem, ok := c.entries[key]; ok {
		item := elem.Value.(*resultCacheItem)
		c.bytes -= int64(len(item.value))
		item.value = append([]byte(nil), value...)
		item.deps = append([]Dep(nil), deps...)
		item.rows = rows
		c.bytes += int64(size)
		c.lru.MoveToFront(elem)
		for c.bytes > c.MaxBytes {
			back := c.lru.Back()
			if back == nil || back == elem {
				break
			}
			c.removeElemLocked(back)
			c.Stats.Evictions++
		}
	} else {
		if rows > 0 || len(value) > 0 {
			for c.bytes+int64(size) > c.MaxBytes {
				back := c.lru.Back()
				if back == nil {
					break
				}
				c.removeElemLocked(back)
				c.Stats.Evictions++
			}
		}
		item := &resultCacheItem{key: key, value: append([]byte(nil), value...), deps: append([]Dep(nil), deps...), rows: rows}
		elem := c.lru.PushFront(item)
		c.entries[key] = elem
		c.bytes += int64(size)
	}
	return true
}

// InsertRows encodes rows as a row batch and caches them if within the row and
// byte caps. It returns whether the result was cached.
func (c *ResultCache) InsertRows(key string, rows []core.Document, deps []Dep) bool {
	if key == "" {
		return false
	}
	c.mu.Lock()
	c.ensureLocked()
	maxRows := c.MaxRows
	c.mu.Unlock()
	if len(rows) > maxRows {
		return false
	}
	raw, err := EncodeResultRows(rows)
	if err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	return c.insertLocked(key, raw, deps, len(rows))
}

// GetRows looks up a cached row batch and returns deep-copied documents.
func (c *ResultCache) GetRows(key string) ([]core.Document, bool, error) {
	raw, ok, err := c.Get(key)
	if err != nil || !ok {
		return nil, ok, err
	}
	rows, err := DecodeResultRows(raw)
	if err != nil {
		return nil, false, err
	}
	return rows, true, nil
}

// Invalidate removes one cached result.
func (c *ResultCache) Invalidate(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked()
	elem, ok := c.entries[key]
	if !ok {
		return false
	}
	c.removeElemLocked(elem)
	return true
}

// InvalidateAll clears all cached results (counters are preserved).
func (c *ResultCache) InvalidateAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lru = list.New()
	c.entries = make(map[string]*list.Element)
	c.bytes = 0
}

// Len returns the number of cached results.
func (c *ResultCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lru == nil {
		return 0
	}
	return c.lru.Len()
}

// Bytes returns the current cached byte usage.
func (c *ResultCache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

// StatsSnapshot returns a copy of cache counters.
func (c *ResultCache) StatsSnapshot() CacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Stats
}

// IsCacheablePlan reports whether a query shape is heavy enough to be worth
// result caching (aggregations, joins/lookups, search, traversal, sort/top-K).
func IsCacheablePlan(plan *LogicalPlan) bool {
	if plan == nil {
		return false
	}
	heavy := false
	WalkPlan(plan, func(p *LogicalPlan) bool {
		switch p.Kind {
		case PlanAggregate, PlanLookup, PlanVectorSearch, PlanTextSearch,
			PlanGeoSearch, PlanTraverse, PlanSort, PlanTopK, PlanFacet,
			PlanSortByCount, PlanBucket, PlanBucketAuto, PlanUnion:
			heavy = true
			return false
		}
		return !heavy
	})
	return heavy
}

// Facade is the query service facade wiring explain, plan cache and result
// cache around the executor.
type Facade struct {
	Executor *Executor
	Stats    StatsCatalog
	Plans    *PlanCache
	Results  *ResultCache
	Semantic *SemanticCache
	EpochOf  func(collection string) uint64
}

// NewFacade builds a facade. A nil executor is allowed for explain-only use.
func NewFacade(executor *Executor, stats StatsCatalog, planCapacity int) *Facade {
	return &Facade{
		Executor: executor,
		Stats:    stats,
		Plans:    NewPlanCache(planCapacity),
	}
}

// Execute runs a logical plan through the executor.
func (f *Facade) Execute(ctx context.Context, plan *LogicalPlan, snapshot storage.SnapshotTS) (*QueryCursor, error) {
	return Execute(ctx, f.Executor, plan, snapshot)
}

// Explain builds an explain result for plan.
func (f *Facade) Explain(plan *LogicalPlan, trace []OptimizerTraceEntry, actual *ExplainActual) (*Explain, error) {
	return BuildExplain(plan, f.Stats, actual, trace)
}

// PlanFor returns a cached plan for key or builds it via build and caches it.
// The boolean reports whether the plan came from the cache.
func (f *Facade) PlanFor(key PlanCacheKey, build func() (LogicalPlan, error)) (LogicalPlan, bool, error) {
	if f.Plans == nil {
		f.Plans = NewPlanCache(0)
	}
	if entry, ok := f.Plans.Get(key.String()); ok {
		return entry.Plan, true, nil
	}
	plan, err := build()
	if err != nil {
		return LogicalPlan{}, false, err
	}
	hash := PlanHash(&plan)
	f.Plans.Put(key.String(), PlanCacheEntry{Plan: plan, PlanHash: hash})
	return plan, false, nil
}

// ExecuteCached executes plan, caching the result for heavy cacheable shapes
// when Results is configured and deps are supplied. It returns whether the
// result came from the cache.
func (f *Facade) ExecuteCached(ctx context.Context, cacheKey string, plan *LogicalPlan, deps []Dep, snapshot storage.SnapshotTS) ([]core.Document, bool, error) {
	if f.Results != nil && cacheKey != "" && IsCacheablePlan(plan) {
		if rows, ok, err := f.Results.GetRows(cacheKey); err != nil {
			return nil, false, err
		} else if ok {
			return rows, true, nil
		}
	}
	cursor, err := f.Execute(ctx, plan, snapshot)
	if err != nil {
		return nil, false, err
	}
	defer cursor.Close()
	var rows []core.Document
	for {
		batch, err := cursor.NextBatch(0)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, false, err
		}
		for i := 0; i < batch.NumRows; i++ {
			d, err := batch.Document(i)
			if err != nil {
				return nil, false, err
			}
			rows = append(rows, d)
		}
	}
	if f.Results != nil && cacheKey != "" && IsCacheablePlan(plan) {
		f.Results.InsertRows(cacheKey, rows, deps)
	}
	return rows, false, nil
}
