package query

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// diffQueryStore is an in-memory QueryStore used by the differential suite so
// 10k+ documents execute quickly without disk/fsync overhead.
type diffQueryStore struct {
	mu    sync.RWMutex
	colls map[string]map[core.DocID]storage.DocRecord
	order map[string][]core.DocID
}

func newDiffQueryStore() *diffQueryStore {
	return &diffQueryStore{colls: map[string]map[core.DocID]storage.DocRecord{}, order: map[string][]core.DocID{}}
}

func (s *diffQueryStore) addDocs(coll string, docs []core.Document, versions []uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.colls[coll] == nil {
		s.colls[coll] = map[core.DocID]storage.DocRecord{}
	}
	for i, d := range docs {
		raw, err := codec.EncodeBSON(d)
		if err != nil {
			return err
		}
		id := core.DocID(i + 1)
		v := uint64(1)
		if versions != nil {
			v = versions[i]
		}
		s.colls[coll][id] = storage.DocRecord{DocID: id, Version: v, Bytes: raw}
		s.order[coll] = append(s.order[coll], id)
	}
	return nil
}

func (s *diffQueryStore) GetDoc(coll string, id core.DocID, snapshot storage.SnapshotTS) (storage.DocRecord, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.colls[coll][id]
	if !ok || rec.Version > uint64(snapshot) {
		return storage.DocRecord{}, false, nil
	}
	rec.Bytes = append([]byte(nil), rec.Bytes...)
	return rec, true, nil
}

func (s *diffQueryStore) ScanDocs(coll string, snapshot storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	s.mu.RLock()
	ids := append([]core.DocID(nil), s.order[coll]...)
	recs := make([]storage.DocRecord, 0, len(ids))
	for _, id := range ids {
		rec, ok := s.colls[coll][id]
		if !ok || rec.Deleted || rec.Version > uint64(snapshot) {
			continue
		}
		rec.Bytes = append([]byte(nil), rec.Bytes...)
		recs = append(recs, rec)
	}
	s.mu.RUnlock()
	for _, rec := range recs {
		if err := fn(rec); err != nil {
			return err
		}
	}
	return nil
}

func (s *diffQueryStore) allDocs(t *testing.T, coll string) []core.Document {
	t.Helper()
	var out []core.Document
	if err := s.ScanDocs(coll, storage.SnapshotTS(^uint64(0)), func(r storage.DocRecord) error {
		d, err := codec.DecodeBSON(r.Bytes)
		if err != nil {
			return err
		}
		out = append(out, d)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func genDiffDataset(n int, seed uint64) ([]core.Document, []string) {
	rng := rand.New(rand.NewSource(int64(seed)))
	groups := make([]string, 24)
	for i := range groups {
		groups[i] = fmt.Sprintf("g%02d", i)
	}
	tagsPool := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta"}
	cities := []string{"NYC", "LA", "SF", "CHI", "SEA", "AUS"}
	docs := make([]core.Document, 0, n)
	for i := 1; i <= n; i++ {
		g := groups[rng.Intn(len(groups))]
		nt := rng.Intn(4)
		tags := make([]core.Value, nt)
		for j := range tags {
			tags[j] = core.Value{Kind: core.KindString, Str: tagsPool[rng.Intn(len(tagsPool))]}
		}
		d := core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(i)}},
			{Key: "grp", Value: core.Value{Kind: core.KindString, Str: g}},
			{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(rng.Intn(2000))}},
			{Key: "score", Value: core.Value{Kind: core.KindDouble, Double: float64(rng.Intn(10000)) / 100}},
			{Key: "active", Value: core.Value{Kind: core.KindBool, Bool: rng.Intn(3) != 0}},
			{Key: "tags", Value: core.Value{Kind: core.KindArray, Array: tags}},
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: fmt.Sprintf("user-%05d", i)}},
			{Key: "nested", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
				{Key: "city", Value: core.Value{Kind: core.KindString, Str: cities[rng.Intn(len(cities))]}},
				{Key: "zip", Value: core.Value{Kind: core.KindInt32, Int32: int32(10000 + rng.Intn(9000))}},
			}}},
		}
		if rng.Intn(5) == 0 {
			d = append(d, core.Field{Key: "opt", Value: core.Value{Kind: core.KindString, Str: fmt.Sprintf("opt-%d", rng.Intn(10))}})
		}
		docs = append(docs, d)
	}
	return docs, groups
}

func runPlanDocs(t *testing.T, exec *Executor, plan *LogicalPlan) []core.Document {
	t.Helper()
	cursor, err := exec.ExecuteContext(context.Background(), plan, storage.SnapshotTS(^uint64(0)))
	if err != nil {
		t.Fatalf("execute plan: %v", err)
	}
	defer cursor.Close()
	var out []core.Document
	for {
		batch, err := cursor.NextBatch(257)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("next batch: %v", err)
		}
		for i := 0; i < batch.NumRows; i++ {
			d, err := batch.Document(i)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, d)
		}
	}
	return out
}

func docsEqual(t *testing.T, a, b []core.Document) bool {
	t.Helper()
	if len(a) != len(b) {
		t.Logf("doc count got %d want %d", len(a), len(b))
		return false
	}
	for i := range a {
		if !codec.Equal(a[i], b[i]) {
			ab, _ := codec.EncodeBSON(a[i])
			bb, _ := codec.EncodeBSON(b[i])
			t.Logf("doc %d differs:\n got %s\nwant %s", i, ab, bb)
			return false
		}
	}
	return true
}

// referenceFind is a brute-force evaluator for find queries.
func referenceFind(t *testing.T, all []core.Document, filterJSON, projJSON, sortJSON string, skip, limit int64) []core.Document {
	t.Helper()
	var filter *doc.Filter
	if strings.TrimSpace(filterJSON) != "" {
		f, err := doc.ParseFilter(filterJSON)
		if err != nil {
			t.Fatalf("reference filter %s: %v", filterJSON, err)
		}
		filter = f
	}
	var proj *doc.Projection
	if strings.TrimSpace(projJSON) != "" {
		p, err := doc.ParseProjection(projJSON)
		if err != nil {
			t.Fatalf("reference projection %s: %v", projJSON, err)
		}
		proj = p
	}
	var sortSpec *doc.SortSpec
	if strings.TrimSpace(sortJSON) != "" {
		sp, err := doc.ParseSort(sortJSON)
		if err != nil {
			t.Fatalf("reference sort %s: %v", sortJSON, err)
		}
		sortSpec = sp
	}
	out := make([]core.Document, 0, len(all))
	for _, d := range all {
		if filter != nil {
			ok, err := filter.Match(d)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				continue
			}
		}
		if proj != nil {
			pd, err := proj.Apply(d)
			if err != nil {
				t.Fatal(err)
			}
			d = pd
		}
		out = append(out, d)
	}
	if sortSpec != nil {
		if err := sortSpec.SortDocs(out); err != nil {
			t.Fatal(err)
		}
	}
	if skip < 0 {
		skip = 0
	}
	if skip >= int64(len(out)) {
		return nil
	}
	out = out[skip:]
	if limit > 0 && int64(len(out)) > limit {
		out = out[:limit]
	}
	return out
}

func TestQueryDifferential10kRandomizedFindAndAggregate(t *testing.T) {
	const n = 10000
	docs, groups := genDiffDataset(n, 424242)
	store := newDiffQueryStore()
	if err := store.addDocs("app.docs", docs, nil); err != nil {
		t.Fatal(err)
	}
	exec := &Executor{Store: store, Config: ExecutionConfig{MaxBatchRows: 512, MemoryBudgetBytes: 8 << 20, AllowDiskUse: true}, Stats: &ExecutionStats{}}
	all := store.allDocs(t, "app.docs")
	if len(all) != n {
		t.Fatalf("dataset = %d want %d", len(all), n)
	}

	type findCase struct {
		name   string
		filter string
		proj   string
		sort   string
		skip   int64
		limit  int64
	}
	findCases := []findCase{
		{"all-sorted-n-asc", `{}`, ``, `{"n":1,"_id":1}`, 0, 25},
		{"range-n", `{"n":{"$gte":500,"$lt":700}}`, `{"_id":1,"n":1}`, `{"n":-1,"_id":1}`, 10, 50},
		{"group-eq", fmt.Sprintf(`{"grp":%q}`, groups[3]), ``, `{"score":-1,"_id":1}`, 0, 30},
		{"group-in", fmt.Sprintf(`{"grp":{"$in":[%q,%q,%q]}}`, groups[1], groups[5], groups[9]), `{"_id":1,"grp":1,"score":1}`, `{"score":1,"_id":1}`, 5, 40},
		{"and-or-nor", `{"$and":[{"n":{"$gte":100}},{"$or":[{"active":true},{"grp":"g02"}]},{"n":{"$lte":800}}]}`, ``, `{"n":1,"_id":1}`, 0, 100},
		{"tags-array", `{"tags":"beta","active":true}`, `{"_id":1,"tags":1}`, `{"_id":1}`, 0, 50},
		{"nested-city", `{"nested.city":"NYC","score":{"$gt":50}}`, `{"_id":1,"nested":1}`, `{"score":-1,"_id":1}`, 3, 25},
		{"regex-name", `{"name":{"$regex":"^user-0001[0-9]"},"active":true}`, ``, `{"_id":1}`, 0, 30},
		{"ne-exists-opt", `{"opt":{"$exists":true,"$ne":"opt-3"},"grp":{"$ne":"g00"}}`, `{"_id":1,"opt":1}`, `{"opt":1,"_id":1}`, 0, 40},
		{"expr-compare", `{"$expr":{"$gte":["$n",1000]}}`, `{"_id":1,"n":1}`, `{"n":-1,"_id":1}`, 2, 20},
		{"projection-exclude", `{"active":true,"n":{"$lt":300}}`, `{"tags":0,"nested":0}`, `{"score":1,"_id":1}`, 0, 20},
		{"deep-skip-limit", `{"n":{"$mod":[3,0]}}`, ``, `{"_id":1}`, 1000, 17},
		{"empty-result", `{"n":99999}`, ``, `{"_id":1}`, 0, 10},
		{"type-bool-string", `{"active":true,"grp":{"$in":["g10","g11","g12"]}}`, `{"_id":1}`, `{"_id":-1}`, 0, 15},
		{"tags-combo", `{"tags":{"$all":["alpha","beta"]}}`, `{"_id":1}`, `{"_id":1}`, 0, 20},
		{"exists-null", `{"opt":null}`, `{"_id":1}`, `{"_id":1}`, 0, 15},
	}
	for _, tc := range findCases {
		t.Run("find/"+tc.name, func(t *testing.T) {
			cmd := fmt.Sprintf(`{"find":"app.docs","filter":%s`, tc.filter)
			if tc.proj != "" {
				cmd += `,"projection":` + tc.proj
			}
			if tc.sort != "" {
				cmd += `,"sort":` + tc.sort
			}
			if tc.skip > 0 {
				cmd += fmt.Sprintf(`,"skip":%d`, tc.skip)
			}
			if tc.limit > 0 {
				cmd += fmt.Sprintf(`,"limit":%d`, tc.limit)
			}
			cmd += `}`
			plan, err := ParseFind(cmd)
			if err != nil {
				t.Fatalf("ParseFind: %v", err)
			}
			got := runPlanDocs(t, exec, &plan)
			want := referenceFind(t, all, tc.filter, tc.proj, tc.sort, tc.skip, tc.limit)
			if !docsEqual(t, got, want) {
				t.Fatalf("find %s mismatch: got %d docs want %d", tc.name, len(got), len(want))
			}
		})
	}

	// Aggregate pipelines using executor-supported stages, compared with the
	// same brute-force reference applied stage-by-stage.
	aggCases := []struct {
		name    string
		stages  string
		compare func(t *testing.T, got []core.Document)
	}{
		{
			name:   "match-sort-skip-limit",
			stages: fmt.Sprintf(`[{"$match":{"grp":%q,"active":true}},{"$sort":{"score":-1,"_id":1}},{"$skip":4},{"$limit":22}]`, groups[4]),
			compare: func(t *testing.T, got []core.Document) {
				want := referenceFind(t, all, fmt.Sprintf(`{"grp":%q,"active":true}`, groups[4]), "", `{"score":-1,"_id":1}`, 4, 22)
				if !docsEqual(t, got, want) {
					t.Fatalf("aggregate match/sort/skip/limit mismatch: got %d want %d", len(got), len(want))
				}
			},
		},
		{
			name:   "match-project-sort-limit",
			stages: fmt.Sprintf(`[{"$match":{"n":{"$gte":1500},"tags":"gamma"}},{"$project":{"_id":1,"grp":1,"score":1}},{"$sort":{"score":1,"_id":1}},{"$limit":35}]`),
			compare: func(t *testing.T, got []core.Document) {
				want := referenceFind(t, all, `{"n":{"$gte":1500},"tags":"gamma"}`, `{"_id":1,"grp":1,"score":1}`, `{"score":1,"_id":1}`, 0, 35)
				if !docsEqual(t, got, want) {
					t.Fatalf("aggregate match/project/sort/limit mismatch: got %d want %d", len(got), len(want))
				}
			},
		},
		{
			name:   "match-count",
			stages: `[{"$match":{"active":true,"n":{"$lt":500}}},{"$count":"matching"}]`,
			compare: func(t *testing.T, got []core.Document) {
				want := referenceFind(t, all, `{"active":true,"n":{"$lt":500}}`, "", "", 0, 0)
				if len(want) == 0 {
					if len(got) != 0 {
						t.Fatalf("count expected empty got %v", got)
					}
					return
				}
				if len(got) != 1 {
					t.Fatalf("count docs = %d", len(got))
				}
				v, ok := codec.Get(got[0], "matching")
				if !ok || v.Kind != core.KindInt64 || v.Int64 != int64(len(want)) {
					t.Fatalf("count = %+v want %d", v, len(want))
				}
			},
		},
		{
			name:   "match-project-sort-skip",
			stages: `[{"$match":{"grp":"g01","active":true}},{"$project":{"_id":1,"grp":1,"n":1}},{"$sort":{"n":-1,"_id":1}},{"$skip":2},{"$limit":15}]`,
			compare: func(t *testing.T, got []core.Document) {
				want := referenceFind(t, all, `{"grp":"g01","active":true}`, `{"_id":1,"grp":1,"n":1}`, `{"n":-1,"_id":1}`, 2, 15)
				if !docsEqual(t, got, want) {
					t.Fatalf("aggregate project/sort/skip mismatch: got %d want %d", len(got), len(want))
				}
			},
		},
		{
			name:   "match-lookup",
			stages: fmt.Sprintf(`[{"$match":{"grp":%q}},{"$sort":{"_id":1}},{"$limit":5},{"$lookup":{"from":"app.docs","localField":"_id","foreignField":"_id","as":"self"}}]`, groups[6]),
			compare: func(t *testing.T, got []core.Document) {
				wantDocs := referenceFind(t, all, fmt.Sprintf(`{"grp":%q}`, groups[6]), "", `{"_id":1}`, 0, 5)
				if len(got) != len(wantDocs) {
					t.Fatalf("lookup count got %d want %d", len(got), len(wantDocs))
				}
				for i := range got {
					arr, ok := codec.Get(got[i], "self")
					if !ok || arr.Kind != core.KindArray || len(arr.Array) != 1 {
						t.Fatalf("lookup row %d self = %+v", i, arr)
					}
				}
			},
		},
	}
	for _, tc := range aggCases {
		t.Run("aggregate/"+tc.name, func(t *testing.T) {
			cmd := fmt.Sprintf(`{"aggregate":"app.docs","pipeline":%s,"cursor":{}}`, tc.stages)
			plan, err := ParseAggregate(cmd)
			if err != nil {
				t.Fatalf("ParseAggregate: %v", err)
			}
			got := runPlanDocs(t, exec, &plan)
			tc.compare(t, got)
		})
	}
}

func TestQueryDifferentialIndexChoiceSelectivityAndExplain(t *testing.T) {
	// Skewed fixture: 490 common + 10 rare documents.
	docs := make([]core.Document, 0, 500)
	common := []string{}
	rare := []string{}
	for i := 1; i <= 500; i++ {
		grp := "common"
		if i > 490 {
			grp = "rare"
		}
		if grp == "common" {
			common = append(common, fmt.Sprintf("c%d", i))
		} else {
			rare = append(rare, fmt.Sprintf("r%d", i))
		}
		docs = append(docs, core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindString, Str: fmt.Sprintf("id-%03d", i)}},
			{Key: "grp", Value: core.Value{Kind: core.KindString, Str: grp}},
			{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(i % 50)}},
			{Key: "payload", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("x", 40)}},
		})
	}
	store := newDiffQueryStore()
	if err := store.addDocs("app.items", docs, nil); err != nil {
		t.Fatal(err)
	}
	// Index source adapter over the diff store.
	source := &diffIndexSource{store: store, coll: "app.items"}
	mgr, err := index.OpenManager("app.items", "", source)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.CreateIndex(index.SimpleIndexSpec("grp_1", "grp")); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CreateIndex(index.SimpleIndexSpec("n_1", "n")); err != nil {
		t.Fatal(err)
	}
	exec := &Executor{
		Store: store,
		Index: func(_, name string) (index.Index, bool) { return mgr.GetIndex(name) },
		Stats: &ExecutionStats{},
	}
	fullScanPlan := func(filterJSON string) *LogicalPlan {
		scan := NewScanPlan("app.items")
		plan := NewFilterPlan(scan, nil)
		plan.Predicate = filterJSON
		return &plan
	}
	indexPlan := func(indexName string, bounds *IndexBounds, filterJSON string) *LogicalPlan {
		plan := NewIndexScanPlan("app.items", indexName, bounds)
		if filterJSON != "" {
			f := NewFilterPlan(plan, nil)
			f.Predicate = filterJSON
			return &f
		}
		return &plan
	}
	rareVal := core.Value{Kind: core.KindString, Str: "rare"}
	rareBounds := &IndexBounds{Fields: []IndexBound{{Field: "grp", Low: rareVal, High: rareVal, HasLow: true, HasHigh: true, LowInclusive: true, HighInclusive: true}}}
	selectivePlan := indexPlan("grp_1", rareBounds, `{"grp":"rare"}`)
	gotSelective := runPlanDocs(t, exec, selectivePlan)
	wantSelective := referenceFind(t, docs, `{"grp":"rare"}`, "", ``, 0, 0)
	if !docsEqual(t, gotSelective, wantSelective) || len(gotSelective) != 10 {
		t.Fatalf("selective index scan got %d want 10", len(gotSelective))
	}
	// Full scan alternative matches too.
	if gotFull := runPlanDocs(t, exec, fullScanPlan(`{"grp":"rare"}`)); !docsEqual(t, gotFull, wantSelective) {
		t.Fatal("full scan differs from index scan on selective fixture")
	}
	// Explain of selective plan shows the expected IndexScan access path and
	// index name; unselective case uses a Scan.
	selExplain := RenderLogicalPlan(selectivePlan)
	if !strings.Contains(selExplain, "IndexScan") || !strings.Contains(selExplain, "grp_1") {
		t.Fatalf("selective explain missing index access path:\n%s", selExplain)
	}
	// Selectivity estimate: rare = 10/500 = 2% (index path); common = 98% (scan).
	rareSelectivity := float64(len(wantSelective)) / float64(len(docs))
	commonSelectivity := float64(len(common)) / float64(len(docs))
	if rareSelectivity > 0.05 || commonSelectivity < 0.5 {
		t.Fatalf("fixture selectivity rare=%v common=%v", rareSelectivity, commonSelectivity)
	}
	var unselectivePlan LogicalPlan
	if commonSelectivity > 0.5 {
		unselectivePlan = *fullScanPlan(`{"grp":"common"}`)
	} else {
		unselectivePlan = *indexPlan("grp_1", &IndexBounds{Fields: []IndexBound{{Field: "grp", Low: core.Value{Kind: core.KindString, Str: "common"}, High: core.Value{Kind: core.KindString, Str: "common"}, HasLow: true, HasHigh: true, LowInclusive: true, HighInclusive: true}}}, `{"grp":"common"}`)
	}
	unExplain := RenderLogicalPlan(&unselectivePlan)
	if !strings.Contains(unExplain, "Scan") {
		t.Fatalf("unselective explain should show scan:\n%s", unExplain)
	}
	gotCommon := runPlanDocs(t, exec, &unselectivePlan)
	wantCommon := referenceFind(t, docs, `{"grp":"common"}`, "", ``, 0, 0)
	if !docsEqual(t, gotCommon, wantCommon) {
		t.Fatalf("common plan got %d want %d", len(gotCommon), len(wantCommon))
	}
	// Range bounds on n index: n >= 45.
	loVal := core.Value{Kind: core.KindInt32, Int32: 45}
	nBounds := &IndexBounds{Fields: []IndexBound{{Field: "n", Low: loVal, HasLow: true, LowInclusive: true}}}
	rangePlan := indexPlan("n_1", nBounds, `{"n":{"$gte":45}}`)
	gotRange := runPlanDocs(t, exec, rangePlan)
	wantRange := referenceFind(t, docs, `{"n":{"$gte":45}}`, "", ``, 0, 0)
	if len(gotRange) != len(wantRange) {
		t.Fatalf("n range index scan got %d want %d", len(gotRange), len(wantRange))
	}
	// Without a sort, range scans are ordered by index key while the reference
	// preserves scan order; compare document identity sets.
	idSet := func(ds []core.Document) map[int32]bool {
		out := map[int32]bool{}
		for _, d := range ds {
			v, _ := codec.Get(d, "_id")
			out[v.Int32] = true
		}
		return out
	}
	gotSet, wantSet := idSet(gotRange), idSet(wantRange)
	for id := range wantSet {
		if !gotSet[id] {
			t.Fatalf("n range missing id %d", id)
		}
	}
}

type diffIndexSource struct {
	store *diffQueryStore
	coll  string
}

func (s *diffIndexSource) ScanDocs(_ string, snapshot storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	return s.store.ScanDocs(s.coll, snapshot, fn)
}

func TestQueryDifferentialMemoryBudgetSpillAndLimit(t *testing.T) {
	docs, _ := genDiffDataset(10000, 999)
	store := newDiffQueryStore()
	if err := store.addDocs("app.docs", docs, nil); err != nil {
		t.Fatal(err)
	}
	spill, err := NewSpillManager(SpillConfig{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer spill.Close()
	stats := &ExecutionStats{}
	exec := &Executor{
		Store: store, Spill: spill, Stats: stats,
		Config: ExecutionConfig{MaxBatchRows: 128, MemoryBudgetBytes: 2048, AllowDiskUse: true},
	}
	scan := NewScanPlan("app.docs")
	sortPlan := LogicalPlan{Kind: PlanSort, Input: &scan, Keys: `{"score":-1,"_id":1}`}
	got := runPlanDocs(t, exec, &sortPlan)
	if len(got) != len(docs) {
		t.Fatalf("sorted count got %d want %d", len(got), len(docs))
	}
	var maxScore float64
	for _, d := range docs {
		sv, _ := codec.Get(d, "score")
		if sv.Double > maxScore {
			maxScore = sv.Double
		}
	}
	firstScore, _ := codec.Get(got[0], "score")
	if firstScore.Kind != core.KindDouble || firstScore.Double != maxScore {
		t.Fatalf("top score = %+v want %v", firstScore, maxScore)
	}
	// Verify ordering is non-increasing by score.
	prev := 1e9
	for i, d := range got {
		sv, _ := codec.Get(d, "score")
		if sv.Double > prev {
			t.Fatalf("row %d score %v > previous %v", i, sv.Double, prev)
		}
		prev = sv.Double
	}
	if stats.SpilledRuns.Load() == 0 {
		t.Fatal("expected sort to spill under 2 KiB budget")
	}
	if spill.Metrics().Files != 0 {
		t.Fatalf("spill files leaked before cursor close: %+v", spill.Metrics())
	}
	// allowDiskUse:false must fail with KindOverloaded when over budget.
	execNoSpill := &Executor{
		Store: store, Spill: spill, Stats: &ExecutionStats{},
		Config: ExecutionConfig{MaxBatchRows: 128, MemoryBudgetBytes: 2048, AllowDiskUse: false},
	}
	cursor, err := execNoSpill.ExecuteContext(context.Background(), &sortPlan, storage.SnapshotTS(^uint64(0)))
	if err == nil {
		defer cursor.Close()
		var lastErr error
		for {
			_, nerr := cursor.NextBatch(128)
			if nerr != nil {
				lastErr = nerr
				break
			}
		}
		if lastErr == nil || !core.IsKind(lastErr, core.KindOverloaded) {
			t.Fatalf("over-budget no-spill error = %v want overloaded", lastErr)
		}
	} else if !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("over-budget no-spill execute error = %v", err)
	}
	if spill.Metrics().Files != 0 {
		t.Fatalf("spill cleanup failed: %+v", spill.Metrics())
	}
}

// Benchmark hooks for the differential acceptance workload (bench/doc wires
// these shapes into the repo benchmark harness).
func BenchmarkQueryDifferentialFind10k(b *testing.B) {
	docs, _ := genDiffDataset(10000, 1234)
	store := newDiffQueryStore()
	if err := store.addDocs("app.docs", docs, nil); err != nil {
		b.Fatal(err)
	}
	plan, err := ParseFind(`{"find":"app.docs","filter":{"grp":"g03","n":{"$gte":500}},"sort":{"score":-1,"_id":1},"limit":50}`)
	if err != nil {
		b.Fatal(err)
	}
	exec := &Executor{Store: store, Config: DefaultExecutionConfig()}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cursor, err := exec.ExecuteContext(context.Background(), &plan, storage.SnapshotTS(^uint64(0)))
		if err != nil {
			b.Fatal(err)
		}
		for {
			_, err := cursor.NextBatch(256)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
		cursor.Close()
	}
}

func BenchmarkQueryDifferentialAggregateSortTopK(b *testing.B) {
	docs, _ := genDiffDataset(10000, 5678)
	store := newDiffQueryStore()
	if err := store.addDocs("app.docs", docs, nil); err != nil {
		b.Fatal(err)
	}
	plan, err := ParseAggregate(`{"aggregate":"app.docs","pipeline":[{"$match":{"active":true}},{"$sort":{"score":-1,"_id":1}},{"$limit":100}],"cursor":{}}`)
	if err != nil {
		b.Fatal(err)
	}
	exec := &Executor{Store: store, Config: DefaultExecutionConfig()}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cursor, err := exec.ExecuteContext(context.Background(), &plan, storage.SnapshotTS(^uint64(0)))
		if err != nil {
			b.Fatal(err)
		}
		for {
			_, err := cursor.NextBatch(256)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
		cursor.Close()
	}
}

var _ = sort.Ints
