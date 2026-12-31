package query

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func strVal(v string) core.Value { return core.Value{Kind: core.KindString, Str: v} }

func TestNormalizeCommandShapeAndPlanCacheKey(t *testing.T) {
	a, err := NormalizeCommandShape(`{ "find": "orders", "filter": {"status": "paid", "n": {"$gt": 1}}, "comment": "first", "maxTimeMS": 100 }`)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NormalizeCommandShape(`{"find":"orders","filter":{"status":"paid","n":{"$gt":1}},"maxTimeMS":999,"batchSize":10,"allowDiskUse":true}`)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("shape normalization differs:\n%s\n%s", a, b)
	}
	if !strings.Contains(a, `"find":"orders"`) {
		t.Fatalf("normalized shape = %q", a)
	}
	c, err := NormalizeCommandShape(`{"find":"orders","filter":{"status":"open","n":{"$gt":1}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if a == c {
		t.Fatal("different filters produced the same shape key")
	}
	if _, err := NormalizeCommandShape("   "); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty shape err = %v", err)
	}
	if _, err := NormalizeCommandShape("{not json"); err == nil {
		t.Fatal("invalid JSON accepted")
	}
	// Extended JSON values round-trip stably.
	ext, err := NormalizeCommandShape(`{"find":"orders","filter":{"_id":{"$oid":"507f1f77bcf86cd799439011"},"at":{"$date":"2024-01-02T03:04:05Z"}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ext, "$oid") || !strings.Contains(ext, "$date") {
		t.Fatalf("extended JSON shape = %q", ext)
	}

	settings := SessionSettings{Collation: "en", Timezone: "UTC"}
	base := NewPlanCacheKey(a, 7, 3, settings).String()
	if len(base) != 64 {
		t.Fatalf("key length = %d", len(base))
	}
	if base != NewPlanCacheKey(a, 7, 3, settings).String() {
		t.Fatal("plan cache key not deterministic")
	}
	variants := []PlanCacheKey{
		NewPlanCacheKey(c, 7, 3, settings),
		NewPlanCacheKey(a, 8, 3, settings),
		NewPlanCacheKey(a, 7, 4, settings),
		NewPlanCacheKey(a, 7, 3, SessionSettings{Collation: "fr", Timezone: "UTC"}),
		NewPlanCacheKey(a, 7, 3, SessionSettings{Collation: "en", Timezone: "America/New_York"}),
	}
	for i, v := range variants {
		if v.String() == base {
			t.Fatalf("variant %d did not change the plan cache key", i)
		}
	}
}

func TestPlanCacheLRUInvalidatePinsDeepCopy(t *testing.T) {
	c := NewPlanCache(2)
	planA := NewScanPlan("a")
	planB := NewScanPlan("b")
	planC := NewScanPlan("c")
	c.Put("k1", PlanCacheEntry{Plan: planA, PlanHash: "ha", EstimatedCost: 1})
	c.Put("k2", PlanCacheEntry{Plan: planB, PlanHash: "hb", EstimatedCost: 2})
	if c.Len() != 2 || c.Capacity() != 2 {
		t.Fatalf("len=%d cap=%d", c.Len(), c.Capacity())
	}
	got, ok := c.Get("k1")
	if !ok || got.Plan.Collection != "a" {
		t.Fatalf("get k1 = %+v ok=%v", got, ok)
	}
	// Mutating the returned copy must not affect the cached entry.
	got.Plan.Collection = "mutated"
	again, _ := c.Get("k1")
	if again.Plan.Collection != "a" {
		t.Fatal("plan cache did not deep-copy on hit")
	}
	// k1 was touched, so inserting k3 evicts k2 (LRU).
	c.Put("k3", PlanCacheEntry{Plan: planC})
	if c.Len() != 2 {
		t.Fatalf("len after eviction = %d", c.Len())
	}
	if _, ok := c.Get("k2"); ok {
		t.Fatal("LRU entry k2 should have been evicted")
	}
	st := c.StatsSnapshot()
	if st.Hits != 2 || st.Misses < 1 || st.Evictions != 1 {
		t.Fatalf("plan cache stats = %+v", st)
	}
	// Updating an existing key does not evict.
	c.Put("k1", PlanCacheEntry{Plan: PlanCacheEntry{}.Plan})
	if c.Len() != 2 {
		t.Fatalf("len after update = %d", c.Len())
	}
	if !c.Delete("k1") || c.Delete("k1") {
		t.Fatal("Delete return values wrong")
	}
	// Invalidate clears entries.
	c.Put("k1", PlanCacheEntry{Plan: planA})
	c.Invalidate()
	if c.Len() != 0 {
		t.Fatalf("len after invalidate = %d", c.Len())
	}
	if _, ok := c.Get("k1"); ok {
		t.Fatal("entry survived Invalidate")
	}
	// Pin/Pinned survive invalidation and deep-copy.
	pinned := NewIndexScanPlan("orders", "idx", nil)
	c.Pin("phash", pinned)
	c.Invalidate()
	gotPin, ok := c.Pinned("phash")
	if !ok || gotPin.Collection != "orders" {
		t.Fatalf("pinned = %+v ok=%v", gotPin, ok)
	}
	gotPin.Collection = "changed"
	gotPin2, _ := c.Pinned("phash")
	if gotPin2.Collection != "orders" {
		t.Fatal("pinned plan not deep-copied on return")
	}
	if !c.Unpin("phash") || c.Unpin("phash") {
		t.Fatal("Unpin return values wrong")
	}
	if _, ok := c.Pinned("phash"); ok {
		t.Fatal("plan still pinned after Unpin")
	}
	c.Put("", PlanCacheEntry{Plan: planA})
	if c.Len() != 0 {
		t.Fatal("empty key stored")
	}
	// Zero value and default capacity.
	var zero PlanCache
	if zero.Len() != 0 {
		t.Fatal("zero PlanCache len")
	}
	zero.Put("x", PlanCacheEntry{Plan: planA})
	if _, ok := zero.Get("x"); !ok {
		t.Fatal("zero PlanCache Put/Get failed")
	}
	if NewPlanCache(0).Capacity() != 256 {
		t.Fatalf("default capacity = %d", NewPlanCache(0).Capacity())
	}
}

func TestResultCacheDependenciesBudgetsAndRows(t *testing.T) {
	epochs := map[string]uint64{"orders": 1}
	epochOf := func(coll string) uint64 {
		epochsMu.Lock()
		defer epochsMu.Unlock()
		return epochs[coll]
	}
	rows := []core.Document{
		{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}}, {Key: "v", Value: strVal("one")}},
		{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 2}}, {Key: "v", Value: strVal("two")}},
	}
	c := &ResultCache{MaxBytes: 4096, MaxRows: 4, EpochOf: epochOf}
	if !c.InsertRows("q1", rows, []Dep{{Collection: "orders", Epoch: 1}}) {
		t.Fatal("InsertRows rejected valid result")
	}
	got, ok, err := c.GetRows("q1")
	if err != nil || !ok || len(got) != 2 {
		t.Fatalf("GetRows = len %d ok=%v err=%v", len(got), ok, err)
	}
	// Deep copy: mutating the returned doc must not change the cached entry.
	got[0][1].Value.Str = "mutated"
	got2, _, _ := c.GetRows("q1")
	if got2[0][1].Value.Str != "one" {
		t.Fatal("result cache hit was not a deep copy")
	}
	// Bump the dependency epoch: entry is invalidated and becomes a miss.
	epochsMu.Lock()
	epochs["orders"] = 2
	epochsMu.Unlock()
	if _, ok, _ := c.GetRows("q1"); ok {
		t.Fatal("stale dependency epoch returned a cache hit")
	}
	st := c.StatsSnapshot()
	if st.Hits != 2 || st.Misses != 1 || st.Evictions != 1 {
		t.Fatalf("result cache stats = %+v", st)
	}
	if c.Len() != 0 {
		t.Fatalf("stale entry not evicted: len=%d", c.Len())
	}
	if !c.InsertRows("q1", rows, []Dep{{Collection: "orders", Epoch: 2}}) {
		t.Fatal("re-insert after epoch bump failed")
	}
	if _, ok, _ := c.GetRows("q1"); !ok {
		t.Fatal("fresh epoch entry missed")
	}

	// Row cap: configured cap enforcement (c.MaxRows is 4).
	if c.InsertRows("tooMany", makeRows(5), nil) {
		t.Fatal("row cap not enforced")
	}
	if _, ok, _ := c.GetRows("tooMany"); ok {
		t.Fatal("over-cap row batch was cached")
	}
	var zeroRows ResultCache
	if zeroRows.MaxRows != 0 {
		t.Fatal("unexpected initial MaxRows")
	}
	big := makeRows(2049)
	if zeroRows.InsertRows("big", big, nil) {
		t.Fatal("default 2048-row cap not enforced")
	}
	if !zeroRows.InsertRows("ok", makeRows(2048), nil) {
		t.Fatal("2048 rows should fit the default cap")
	}
	if got, ok, err := zeroRows.GetRows("ok"); err != nil || !ok || len(got) != 2048 {
		t.Fatalf("2048-row hit = len %d ok=%v err=%v", len(got), ok, err)
	}

	// Byte budget eviction and single oversize rejection.
	small := &ResultCache{MaxBytes: 120}
	docA := []core.Document{{{Key: "_id", Value: strVal("a")}, {Key: "pad", Value: strVal(strings.Repeat("x", 40))}}}
	docB := []core.Document{{{Key: "_id", Value: strVal("b")}, {Key: "pad", Value: strVal(strings.Repeat("y", 40))}}}
	if !small.InsertRows("a", docA, nil) || !small.InsertRows("b", docB, nil) {
		t.Fatal("byte budget inserts failed")
	}
	if small.Bytes() > 120 {
		t.Fatalf("cache bytes %d exceed budget", small.Bytes())
	}
	if _, ok, _ := small.GetRows("a"); ok {
		t.Fatal("older entry not evicted by byte budget")
	}
	if _, ok, _ := small.GetRows("b"); !ok {
		t.Fatal("newest entry missing after byte budget eviction")
	}
	tiny := &ResultCache{MaxBytes: 16}
	if tiny.InsertRows("big", rows, nil) {
		t.Fatal("oversize result should not be cached")
	}
	if tiny.Len() != 0 {
		t.Fatalf("tiny cache len = %d", tiny.Len())
	}
	stTiny := tiny.StatsSnapshot()
	if stTiny.Evictions != 0 {
		t.Fatalf("tiny stats = %+v", stTiny)
	}

	// Legacy Insert/Get byte API and deep copy.
	raw, err := EncodeResultRows(rows)
	if err != nil {
		t.Fatal(err)
	}
	legacy := &ResultCache{MaxBytes: 4096}
	legacy.Insert("legacy", raw, []Dep{{Collection: "orders", Epoch: 2}})
	gotRaw, ok, err := legacy.Get("legacy")
	if err != nil || !ok || string(gotRaw) != string(raw) {
		t.Fatalf("legacy get ok=%v err=%v", ok, err)
	}
	gotRaw[0] ^= 0xff
	againRaw, _, _ := legacy.Get("legacy")
	if string(againRaw) != string(raw) {
		t.Fatal("legacy result cache did not deep-copy on hit")
	}
	// Explicit invalidation.
	if !legacy.Invalidate("legacy") || legacy.Invalidate("legacy") {
		t.Fatal("Invalidate return values wrong")
	}
	legacy.Insert("legacy2", raw, nil)
	legacy.InvalidateAll()
	if legacy.Len() != 0 || legacy.Bytes() != 0 {
		t.Fatalf("InvalidateAll left len=%d bytes=%d", legacy.Len(), legacy.Bytes())
	}
	legacy.Insert("", raw, nil)
	if legacy.Len() != 0 {
		t.Fatal("empty key stored in result cache")
	}

	// Row batch codec round-trip and malformed inputs.
	decoded, err := DecodeResultRows(raw)
	if err != nil || len(decoded) != 2 {
		t.Fatalf("DecodeResultRows = %d err=%v", len(decoded), err)
	}
	if got, err := DecodeResultRows([]byte{0, 0, 0, 0}); err != nil || len(got) != 0 {
		t.Fatalf("empty row batch = %v err=%v", got, err)
	}
	malformed := [][]byte{nil, {0, 0}, {0xff, 0xff, 0xff, 0x7f}, append(append([]byte(nil), raw...), 0), append([]byte{1, 0, 0, 0}, 1, 2, 3, 4, 5)}
	for _, m := range malformed {
		if _, err := DecodeResultRows(m); !core.IsKind(err, core.KindCorrupt) {
			t.Errorf("malformed row batch %v err = %v, want corrupt", m, err)
		}
	}
}

var epochsMu sync.Mutex

func makeRows(n int) []core.Document {
	rows := make([]core.Document, n)
	for i := range rows {
		rows[i] = core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(i)}}}
	}
	return rows
}

func TestResultCacheConcurrentAccess(t *testing.T) {
	c := &ResultCache{MaxBytes: 1 << 20, MaxRows: 64}
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			doc := []core.Document{{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(w)}}}}
			for i := 0; i < 100; i++ {
				key := "k" + string(rune('a'+w))
				if i%3 == 0 {
					c.InsertRows(key, doc, nil)
				} else if i%3 == 1 {
					_, _, _ = c.GetRows(key)
				} else {
					_, _, _ = c.Get(key)
				}
				_ = c.StatsSnapshot()
				if i%25 == 0 {
					c.Invalidate(key)
				}
			}
		}(w)
	}
	wg.Wait()
	if c.Bytes() < 0 || c.Bytes() > c.MaxBytes {
		t.Fatalf("bytes = %d max=%d", c.Bytes(), c.MaxBytes)
	}
}

func TestIsCacheablePlan(t *testing.T) {
	scan := NewScanPlan("orders")
	filter := NewFilterPlan(NewScanPlan("orders"), Literal{Value: core.Value{Kind: core.KindBool, Bool: true}})
	project := NewProjectPlan(NewScanPlan("orders"), []ProjectField{{Path: "_id", Include: true}})
	agg := NewAggregatePlan(NewScanPlan("orders"), FieldPath{Path: "_id"}, nil)
	lookup := NewLookupPlan(NewScanPlan("orders"), "customers", "custId", "_id", "c")
	sortPlan := NewSortPlan(NewScanPlan("orders"), []SortField{{Path: "ts"}})
	topK := NewTopKPlan(NewScanPlan("orders"), []SortField{{Path: "ts"}}, 10)
	vector := LogicalPlan{Kind: PlanVectorSearch, Collection: "docs"}
	text := LogicalPlan{Kind: PlanTextSearch, Collection: "docs"}
	traverse := LogicalPlan{Kind: PlanTraverse, Collection: "nodes"}
	for _, tc := range []struct {
		name string
		plan *LogicalPlan
		want bool
	}{
		{"nil", nil, false},
		{"scan", &scan, false},
		{"filter", &filter, false},
		{"project", &project, false},
		{"aggregate", &agg, true},
		{"lookup", &lookup, true},
		{"sort", &sortPlan, true},
		{"topk", &topK, true},
		{"vector", &vector, true},
		{"text", &text, true},
		{"traverse", &traverse, true},
	} {
		if got := IsCacheablePlan(tc.plan); got != tc.want {
			t.Errorf("IsCacheablePlan(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

type facadeTestStore struct {
	docs []core.Document
}

func (s *facadeTestStore) GetDoc(coll string, id core.DocID, snapshot storage.SnapshotTS) (storage.DocRecord, bool, error) {
	for i, d := range s.docs {
		if idv, ok := codec.Get(d, "_id"); ok && idv.Int32 == int32(i+1) {
			raw, err := codec.EncodeBSON(d)
			if err != nil {
				return storage.DocRecord{}, false, err
			}
			return storage.DocRecord{DocID: id, Version: 1, Bytes: raw}, true, nil
		}
	}
	return storage.DocRecord{}, false, nil
}

func (s *facadeTestStore) ScanDocs(coll string, snapshot storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	for i, d := range s.docs {
		raw, err := codec.EncodeBSON(d)
		if err != nil {
			return err
		}
		if err := fn(storage.DocRecord{DocID: core.DocID(i + 1), Version: 1, Bytes: raw}); err != nil {
			return err
		}
	}
	return nil
}

func TestFacadePlanCacheExplainAndCachedExecution(t *testing.T) {
	stats := explainTestStats{"orders": {DocCount: 10}}
	f := NewFacade(nil, stats, 4)
	if f.Plans == nil {
		t.Fatal("facade plan cache not created")
	}
	ex, err := f.Explain(explainSamplePlan(), nil, nil)
	if err != nil || ex.Root.Operator != "Limit" {
		t.Fatalf("facade explain = %+v err=%v", ex, err)
	}
	// PlanFor caches built plans and returns deep copies.
	builds := 0
	key := NewPlanCacheKey("shape-1", 1, 1, SessionSettings{})
	plan, cached, err := f.PlanFor(key, func() (LogicalPlan, error) {
		builds++
		return NewScanPlan("orders"), nil
	})
	if err != nil || cached || builds != 1 || plan.Collection != "orders" {
		t.Fatalf("first PlanFor: cached=%v builds=%d err=%v", cached, builds, err)
	}
	plan2, cached, err := f.PlanFor(key, func() (LogicalPlan, error) {
		builds++
		return NewScanPlan("other"), nil
	})
	if err != nil || !cached || builds != 1 || plan2.Collection != "orders" {
		t.Fatalf("second PlanFor: cached=%v builds=%d err=%v", cached, builds, err)
	}
	plan2.Collection = "mutated"
	plan3, _, _ := f.PlanFor(key, func() (LogicalPlan, error) { return NewScanPlan("other"), nil })
	if plan3.Collection != "orders" {
		t.Fatal("PlanFor returned a non-copy")
	}
	// PlanFor build error propagates.
	if _, _, err := f.PlanFor(NewPlanCacheKey("shape-err", 0, 0, SessionSettings{}), func() (LogicalPlan, error) {
		return LogicalPlan{}, core.Newf(core.KindValidation, "bad build")
	}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("PlanFor build err = %v", err)
	}

	// ExecuteCached uses the result cache for heavy shapes.
	store := &facadeTestStore{docs: []core.Document{
		{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 1}}, {Key: "v", Value: strVal("a")}},
		{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 2}}, {Key: "v", Value: strVal("b")}},
	}}
	exec := &Executor{Store: store, Config: DefaultExecutionConfig()}
	f2 := NewFacade(exec, stats, 4)
	f2.Results = &ResultCache{MaxBytes: 1 << 20, MaxRows: 100}
	union := NewUnionPlan(NewScanPlan("orders"), NewScanPlan("orders"))
	rows, cached, err := f2.ExecuteCached(context.Background(), "union-key", &union, nil, storage.SnapshotTS(^uint64(0)))
	if err != nil {
		t.Fatal(err)
	}
	if cached || len(rows) != 4 {
		t.Fatalf("first ExecuteCached cached=%v rows=%d", cached, len(rows))
	}
	rows2, cached, err := f2.ExecuteCached(context.Background(), "union-key", &union, nil, storage.SnapshotTS(^uint64(0)))
	if err != nil || !cached || len(rows2) != 4 {
		t.Fatalf("second ExecuteCached cached=%v rows=%d err=%v", cached, len(rows2), err)
	}
	// Non-heavy plans bypass the result cache.
	scan := NewScanPlan("orders")
	if _, cached, err := f2.ExecuteCached(context.Background(), "scan-key", &scan, nil, storage.SnapshotTS(^uint64(0))); err != nil || cached {
		t.Fatalf("scan cached=%v err=%v", cached, err)
	}
	if f2.Results.Len() != 1 {
		t.Fatalf("result cache len = %d, want 1", f2.Results.Len())
	}
}
