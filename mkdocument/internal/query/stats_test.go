package query

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

var _ StatsCatalog = (*StatsStore)(nil)

func stStr(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }
func stInt(n int32) core.Value  { return core.Value{Kind: core.KindInt32, Int32: n} }
func stNull() core.Value        { return core.Value{Kind: core.KindNull} }

type statsFakeSource struct {
	mu    sync.Mutex
	docs  map[string][]core.Document
	scans map[string]int
	err   error
}

func newStatsFakeSource() *statsFakeSource {
	return &statsFakeSource{docs: map[string][]core.Document{}, scans: map[string]int{}}
}

func (s *statsFakeSource) setDocs(coll string, docs []core.Document) {
	s.mu.Lock()
	s.docs[coll] = append([]core.Document(nil), docs...)
	s.mu.Unlock()
}

func (s *statsFakeSource) addDocs(coll string, docs ...core.Document) {
	s.mu.Lock()
	s.docs[coll] = append(s.docs[coll], docs...)
	s.mu.Unlock()
}

func (s *statsFakeSource) scanCount(coll string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.scans[coll]
}

func (s *statsFakeSource) ScanDocs(coll string, _ storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	s.mu.Lock()
	docs := append([]core.Document(nil), s.docs[coll]...)
	s.scans[coll]++
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return err
	}
	for i, d := range docs {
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

func statsDoc(fields ...core.Field) core.Document { return core.Document(fields) }

func statsEqField(key string, v core.Value) core.Field { return core.Field{Key: key, Value: v} }

func TestStatsAnalyzeExactSmallCollection(t *testing.T) {
	src := newStatsFakeSource()
	docs := make([]core.Document, 0, 10)
	for i := 0; i < 10; i++ {
		fields := []core.Field{
			{Key: "_id", Value: stInt(int32(i + 1))},
			{Key: "age", Value: stInt(int32(i * 10))},
		}
		switch {
		case i < 6:
			fields = append(fields, statsEqField("status", stStr("active")))
		case i < 8:
			fields = append(fields, statsEqField("status", stStr("inactive")))
		case i == 8:
			fields = append(fields, statsEqField("status", stNull()))
		}
		if i == 0 {
			fields = append(fields, statsEqField("meta", core.Value{Kind: core.KindDocument, Doc: core.Document{
				{Key: "tier", Value: stStr("gold")},
			}}))
		}
		docs = append(docs, statsDoc(fields...))
	}
	src.setDocs("users", docs)

	store := NewStatsStore(src, "")
	before := src.scanCount("users")
	cs, err := store.Analyze("users", 100)
	if err != nil {
		t.Fatal(err)
	}
	if got := src.scanCount("users"); got != before+1 {
		t.Fatalf("scans=%d want %d", got, before+1)
	}
	if cs.DocCount != 10 || cs.SampleCount != 10 || cs.Sampled {
		t.Fatalf("doc/sample/sampled = %d/%d/%v", cs.DocCount, cs.SampleCount, cs.Sampled)
	}
	if cs.AvgDocSize <= 0 {
		t.Fatalf("avg doc size = %v", cs.AvgDocSize)
	}
	var sizeTotal uint64
	for _, b := range cs.SizeHistogram {
		sizeTotal += b.Count
	}
	if sizeTotal != 10 {
		t.Fatalf("size histogram total = %d", sizeTotal)
	}

	status, ok := cs.Fields["status"]
	if !ok {
		t.Fatal("missing status stats")
	}
	if status.NDV != 3 {
		t.Fatalf("status NDV = %d want 3", status.NDV)
	}
	if status.NullCount != 1 || status.MissingCount != 1 {
		t.Fatalf("status null/missing = %d/%d want 1/1", status.NullCount, status.MissingCount)
	}
	if len(status.MCV) != 3 {
		t.Fatalf("status MCV len = %d want 3", len(status.MCV))
	}
	firstVal, ok := DecodeStatValue(status.MCV[0].Value)
	if !ok || !core.EqualBSON(firstVal, stStr("active")) {
		t.Fatalf("top MCV = %+v ok=%v", firstVal, ok)
	}
	if math.Abs(status.MCV[0].Freq-0.6) > 1e-9 {
		t.Fatalf("active freq = %v want 0.6", status.MCV[0].Freq)
	}
	if math.Abs(status.MCV[1].Freq-0.2) > 1e-9 {
		t.Fatalf("second freq = %v want 0.2", status.MCV[1].Freq)
	}

	age, ok := cs.Fields["age"]
	if !ok {
		t.Fatal("missing age stats")
	}
	if age.NDV != 10 || age.NullCount != 0 || age.MissingCount != 0 {
		t.Fatalf("age stats = %+v", age)
	}
	minV, ok1 := DecodeStatValue(age.Min)
	maxV, ok2 := DecodeStatValue(age.Max)
	if !ok1 || !ok2 || !core.EqualBSON(minV, stInt(0)) || !core.EqualBSON(maxV, stInt(90)) {
		t.Fatalf("age min/max = %+v/%+v ok=%v/%v", minV, maxV, ok1, ok2)
	}
	if len(age.HistogramBounds) != len(age.HistogramCounts)+1 || len(age.HistogramCounts) == 0 {
		t.Fatalf("age histogram bounds=%d counts=%d", len(age.HistogramBounds), len(age.HistogramCounts))
	}
	var histTotal uint64
	for _, c := range age.HistogramCounts {
		histTotal += c
	}
	if histTotal != 10 {
		t.Fatalf("age histogram total = %d", histTotal)
	}

	nested, ok := cs.Fields["meta.tier"]
	if !ok {
		t.Fatal("missing nested field stats meta.tier")
	}
	if nested.NDV != 1 || nested.MissingCount != 9 {
		t.Fatalf("meta.tier = %+v", nested)
	}

	// StatsCatalog lookup uses the cache without rescanning.
	before = src.scanCount("users")
	got, ok := store.CollectionStats("users")
	if !ok || !reflect.DeepEqual(got, cs) {
		t.Fatalf("cached CollectionStats mismatch ok=%v", ok)
	}
	if got := src.scanCount("users"); got != before {
		t.Fatalf("cache lookup rescanned: %d -> %d", before, got)
	}
}

func TestStatsAnalyzeDeterministicSampling(t *testing.T) {
	src := newStatsFakeSource()
	docs := make([]core.Document, 0, 300)
	for i := 0; i < 300; i++ {
		docs = append(docs, statsDoc(
			statsEqField("n", stInt(int32(i))),
			statsEqField("category", stStr("c"+string(rune('a'+i%7)))),
			statsEqField("payload", stStr(strings.Repeat("x", i%37))),
		))
	}
	src.setDocs("events", docs)

	s1 := NewStatsStoreWithOptions(src, StatsStoreOptions{Seed: 42})
	first, err := s1.Analyze("events", 40)
	if err != nil {
		t.Fatal(err)
	}
	if first.DocCount != 300 || first.SampleCount != 40 || !first.Sampled {
		t.Fatalf("sample shape doc=%d sample=%d sampled=%v", first.DocCount, first.SampleCount, first.Sampled)
	}
	s2 := NewStatsStoreWithOptions(src, StatsStoreOptions{Seed: 42})
	second, err := s2.Analyze("events", 40)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("sampled stats are not deterministic for the same seed/stream")
	}
	if ns := first.Fields["n"]; ns.NDV == 0 || ns.NDV > 40 {
		t.Fatalf("sampled n NDV = %d", ns.NDV)
	}
	cat := first.Fields["category"]
	if cat.NDV == 0 || cat.NDV > 7 {
		t.Fatalf("sampled category NDV = %d", cat.NDV)
	}
	for _, e := range cat.MCV {
		if e.Freq <= 0 || e.Freq > 1 {
			t.Fatalf("mcv freq out of range: %v", e.Freq)
		}
	}
	if len(first.Fields["payload"].HistogramCounts) == 0 {
		t.Fatal("expected histogram for sampled payload field")
	}
}

func TestStatsPersistenceReloadAndAtomicWrite(t *testing.T) {
	dir := t.TempDir()
	src := newStatsFakeSource()
	src.setDocs("orders", []core.Document{
		statsDoc(statsEqField("status", stStr("paid")), statsEqField("n", stInt(1))),
		statsDoc(statsEqField("status", stStr("paid")), statsEqField("n", stInt(2))),
		statsDoc(statsEqField("status", stStr("open")), statsEqField("n", stInt(3))),
	})
	store1 := NewStatsStoreWithOptions(src, StatsStoreOptions{
		DataDir:       dir,
		EpochProvider: func(string) uint64 { return 7 },
	})
	cs, err := store1.Analyze("orders", 100)
	if err != nil {
		t.Fatal(err)
	}
	if cs.Epoch != 7 {
		t.Fatalf("epoch = %d want 7", cs.Epoch)
	}
	path := store1.StatsFilePath("orders")
	if path == "" || filepath.Base(path) != "stats.json" {
		t.Fatalf("unexpected stats path %q", path)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("stats file not persisted: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("leftover temp file %s", e.Name())
		}
	}

	// Reload with no source: stats come from disk.
	store2 := NewStatsStoreWithOptions(nil, StatsStoreOptions{
		DataDir:       dir,
		EpochProvider: func(string) uint64 { return 7 },
	})
	loaded, ok := store2.CollectionStats("orders")
	if !ok {
		t.Fatal("persisted stats were not reloaded")
	}
	if !reflect.DeepEqual(loaded, cs) {
		t.Fatalf("reloaded stats differ:\n got=%+v\nwant=%+v", loaded, cs)
	}
	if loaded.DocCount != 3 || loaded.Fields["status"].MCV[0].Freq <= 0 {
		t.Fatalf("loaded stats = %+v", loaded)
	}
}

func TestStatsInvalidationWritesDDLAndEpoch(t *testing.T) {
	dir := t.TempDir()
	src := newStatsFakeSource()
	src.setDocs("items", []core.Document{
		statsDoc(statsEqField("k", stInt(1))),
		statsDoc(statsEqField("k", stInt(2))),
		statsDoc(statsEqField("k", stInt(3))),
		statsDoc(statsEqField("k", stInt(4))),
		statsDoc(statsEqField("k", stInt(5))),
	})
	epoch := uint64(1)
	store := NewStatsStoreWithOptions(src, StatsStoreOptions{
		DataDir:          dir,
		RefreshThreshold: 3,
		EpochProvider:    func(string) uint64 { return epoch },
	})

	// Lazy auto-analyze on first query when nothing is cached.
	cs, ok := store.CollectionStats("items")
	if !ok || cs.DocCount != 5 || cs.Epoch != 1 {
		t.Fatalf("lazy analyze doc=%d epoch=%d ok=%v", cs.DocCount, cs.Epoch, ok)
	}
	if scans := src.scanCount("items"); scans != 1 {
		t.Fatalf("scans=%d want 1", scans)
	}

	// Writes below threshold keep cached stats.
	src.addDocs("items", statsDoc(statsEqField("k", stInt(6))), statsDoc(statsEqField("k", stInt(7))))
	store.RecordWrites("items", 2)
	cs, ok = store.CollectionStats("items")
	if !ok || cs.DocCount != 5 {
		t.Fatalf("below-threshold stats doc=%d ok=%v", cs.DocCount, ok)
	}
	if scans := src.scanCount("items"); scans != 1 {
		t.Fatalf("unexpected rescan below threshold: %d", scans)
	}

	// Crossing the threshold triggers one lazy refresh.
	src.addDocs("items", statsDoc(statsEqField("k", stInt(8))))
	store.NotifyWrite("items")
	cs, ok = store.CollectionStats("items")
	if !ok || cs.DocCount != 8 {
		t.Fatalf("refreshed stats doc=%d ok=%v", cs.DocCount, ok)
	}
	if scans := src.scanCount("items"); scans != 2 {
		t.Fatalf("scans=%d want 2", scans)
	}
	// Dirty delta resets after successful Analyze.
	store.RecordWrites("items", 1)
	cs, _ = store.CollectionStats("items")
	if cs.DocCount != 8 || src.scanCount("items") != 2 {
		t.Fatalf("dirty delta not reset: doc=%d scans=%d", cs.DocCount, src.scanCount("items"))
	}

	// DDL invalidation removes cache + persisted file; next lookup re-analyzes.
	path := store.StatsFilePath("items")
	store.Invalidate("items")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("stats file still present after invalidate: %v", err)
	}
	cs, ok = store.CollectionStats("items")
	if !ok || cs.DocCount != 8 {
		t.Fatalf("post-invalidate analyze doc=%d ok=%v", cs.DocCount, ok)
	}

	// Epoch change (DDL) makes cached stats stale.
	epoch = 2
	cs, ok = store.CollectionStats("items")
	if !ok || cs.Epoch != 2 {
		t.Fatalf("epoch-refreshed stats epoch=%d ok=%v", cs.Epoch, ok)
	}

	// Without a source, stale epoch stats are not served.
	noSrc := NewStatsStoreWithOptions(nil, StatsStoreOptions{
		DataDir:       dir,
		EpochProvider: func(string) uint64 { return 3 },
	})
	if _, ok := noSrc.CollectionStats("items"); ok {
		t.Fatal("stale epoch stats served without refresh source")
	}
}

func TestStatsSelectivityAndGroupCard(t *testing.T) {
	src := newStatsFakeSource()
	docs := make([]core.Document, 0, 100)
	for i := 0; i < 100; i++ {
		cat := "a"
		switch {
		case i < 50:
			cat = "a"
		case i < 80:
			cat = "b"
		default:
			cat = "c"
		}
		fields := []core.Field{
			statsEqField("category", stStr(cat)),
			statsEqField("score", stInt(int32(i))),
		}
		if i < 20 {
			fields = append(fields, statsEqField("maybe", stInt(int32(i))))
		}
		docs = append(docs, statsDoc(fields...))
	}
	src.setDocs("items", docs)
	store := NewStatsStore(src, "")
	if _, err := store.Analyze("items", 0); err != nil {
		t.Fatal(err)
	}

	eq := func(field string, v core.Value) float64 {
		return store.Selectivity("items", field, EqStatsPredicate(v))
	}
	if got := eq("category", stStr("a")); math.Abs(got-0.5) > 1e-9 {
		t.Fatalf("eq category=a = %v want 0.5", got)
	}
	if got := eq("category", stStr("b")); math.Abs(got-0.3) > 1e-9 {
		t.Fatalf("eq category=b = %v want 0.3", got)
	}
	if got := store.Selectivity("items", "category", StatsPredicate{Op: "ne", Value: stStr("a")}); math.Abs(got-0.5) > 1e-9 {
		t.Fatalf("ne category=a = %v want 0.5", got)
	}
	if got := store.Selectivity("items", "category", InStatsPredicate(stStr("a"), stStr("b"))); math.Abs(got-0.8) > 1e-9 {
		t.Fatalf("in category a,b = %v want 0.8", got)
	}
	// Uniform 0..99 score: histogram range estimates.
	low, high := stInt(0), stInt(50)
	if got := store.Selectivity("items", "score", RangeStatsPredicate(&low, &high)); math.Abs(got-0.5) > 1e-6 {
		t.Fatalf("range score [0,50) = %v want 0.5", got)
	}
	m25, h50 := stInt(25), stInt(50)
	if got := store.Selectivity("items", "score", RangeStatsPredicate(&m25, &h50)); math.Abs(got-0.25) > 1e-6 {
		t.Fatalf("range score [25,50) = %v want 0.25", got)
	}
	if got := store.Selectivity("items", "score", StatsPredicate{Op: "gte", Value: stInt(50)}); got <= 0 || got >= 1 {
		t.Fatalf("gte score 50 = %v", got)
	}
	if got := store.Selectivity("items", "maybe", StatsPredicate{Op: "exists", Exists: true}); math.Abs(got-0.2) > 1e-9 {
		t.Fatalf("exists maybe = %v want 0.2", got)
	}
	if got := store.Selectivity("items", "maybe", StatsPredicate{Op: "exists"}); math.Abs(got-0.8) > 1e-9 {
		t.Fatalf("missing maybe = %v want 0.8", got)
	}
	if got := eq("unknown", stInt(1)); math.Abs(got-DefaultCostModel().DefaultEqSelectivity) > 1e-9 {
		t.Fatalf("unknown field eq = %v", got)
	}
	if got := store.Selectivity("missing-collection", "x", EqStatsPredicate(stInt(1))); got != 0 {
		t.Fatalf("unknown collection selectivity = %v want 0", got)
	}

	if got := store.EstimateGroupCard("items", "category"); math.Abs(got-3) > 1e-9 {
		t.Fatalf("group card category = %v want 3", got)
	}
	if got := store.EstimateGroupCard("items", "category", "score"); math.Abs(got-100) > 1e-9 {
		t.Fatalf("group card category+score = %v want 100", got)
	}
	if got := store.EstimateGroupCard("items", "unknown"); math.Abs(got-100) > 1e-9 {
		t.Fatalf("group card unknown = %v want 100", got)
	}
	if got := store.EstimateGroupCard("missing-collection", "category"); got != 0 {
		t.Fatalf("group card missing collection = %v", got)
	}

	// doc.Filter-aware helper integrates with the stored stats.
	f, err := doc.ParseFilter(`{"category":"a"}`)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.EstimateFilterSelectivityFromStats("items", f); got <= 0 || got > 1 {
		t.Fatalf("filter selectivity = %v", got)
	}
}

func TestStatsAnalyzeErrorsAndCorruptPersistence(t *testing.T) {
	store := NewStatsStore(nil, "")
	if _, err := store.Analyze("", 10); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty collection err = %v", err)
	}
	if _, err := store.Analyze("users", 10); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil source err = %v", err)
	}
	if _, ok := store.CollectionStats("users"); ok {
		t.Fatal("nil source returned stats")
	}

	src := newStatsFakeSource()
	src.err = core.Newf(core.KindIO, "boom")
	if _, err := NewStatsStore(src, "").Analyze("users", 10); !core.IsKind(err, core.KindIO) {
		t.Fatalf("scan error = %v", err)
	}

	dir := t.TempDir()
	bad := NewStatsStore(nil, dir)
	path := bad.StatsFilePath("users")
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{not json"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, ok := bad.CollectionStats("users"); ok {
		t.Fatal("corrupt persisted stats were served")
	}
}

func TestStatsStoreConcurrentAccess(t *testing.T) {
	src := newStatsFakeSource()
	src.setDocs("c", []core.Document{
		statsDoc(statsEqField("x", stInt(1))),
		statsDoc(statsEqField("x", stInt(2))),
	})
	store := NewStatsStoreWithOptions(src, StatsStoreOptions{RefreshThreshold: 2})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 15; j++ {
				store.RecordWrites("c", 1)
				_, _ = store.CollectionStats("c")
				_ = store.Selectivity("c", "x", EqStatsPredicate(stInt(1)))
				_ = store.EstimateGroupCard("c", "x")
			}
		}()
	}
	wg.Wait()
}
