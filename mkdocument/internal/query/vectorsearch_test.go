package query

import (
	"math"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

func qdoc(t *testing.T, s string) core.Document {
	t.Helper()
	d, err := codec.FromJSON(s)
	if err != nil {
		t.Fatalf("bad JSON %s: %v", s, err)
	}
	return d
}

func TestVectorSearchParseLowerAndValidation(t *testing.T) {
	plan, err := ParseAggregate(`{
		"aggregate":"docs",
		"pipeline":[
			{"$vectorSearch":{"index":"vec_idx","path":"embedding","queryVector":[0.1,0.2],"limit":3,"numCandidates":20,"filter":{"category":"a"}}},
			{"$project":{"_id":0,"title":1,"score":{"$meta":"vectorSearchScore"}}}
		],
		"cursor":{}
	}`)
	if err != nil {
		t.Fatal(err)
	}
	// Walk to the vector search node (chain is VectorSearch -> Project -> Scan).
	var vs *LogicalPlan
	WalkPlan(&plan, func(p *LogicalPlan) bool {
		if p.Kind == PlanVectorSearch {
			vs = p
			return false
		}
		return true
	})
	if vs == nil {
		t.Fatal("vector search stage not lowered")
	}
	spec, err := VectorSearchSpecFromPlan(vs)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Index != "vec_idx" || spec.Path != "embedding" || spec.K != 3 || spec.NumCandidates != 20 || len(spec.Query) != 2 || math.Abs(float64(spec.Query[1])-0.2) > 1e-6 {
		t.Fatalf("spec = %+v", spec)
	}
	if spec.Filter == "" || len(spec.FilterDoc) != 1 {
		t.Fatalf("filter = %q / %v", spec.Filter, spec.FilterDoc)
	}
	f, err := spec.CompileVectorFilter()
	if err != nil || f == nil {
		t.Fatalf("compile filter: %v", err)
	}
	if !f.IsEmpty() {
		ok, _ := f.Match(qdoc(t, `{"category":"a"}`))
		if !ok {
			t.Fatal("filter should match category a")
		}
	}

	// Invalid stages rejected.
	bad := []string{
		`{"index":"i","path":"p","queryVector":[1],"limit":1,"numCandidates":0}`,
		`{"index":"i","path":"p","queryVector":[1],"limit":2,"numCandidates":1}`,
		`{"index":"i","path":"p","queryVector":[],"limit":1}`,
		`{"index":"i","path":"p","queryVector":["x"],"limit":1}`,
		`{"index":"","path":"p","queryVector":[1],"limit":1}`,
		`{"index":"i","path":"p","queryVector":[1],"limit":1,"bogus":true}`,
		`{"index":"i","path":"p","queryVector":[1],"limit":1,"filter":"x"}`,
		`{"index":"i","path":"p","queryVector":[1],"limit":1,"exact":"yes"}`,
	}
	wrap := func(stage string) string {
		return `{"aggregate":"c","pipeline":[{"$vectorSearch":` + stage + `}],"cursor":{}}`
	}
	for _, stage := range bad {
		p, err := ParseAggregate(wrap(stage))
		if err == nil {
			_, err = VectorSearchSpecFromPlan(findPlanKind(&p, PlanVectorSearch))
		}
		if err == nil {
			t.Errorf("stage %s should be rejected", stage)
		}
	}

	// $search lowering and parse.
	sp, err := ParseAggregate(`{"aggregate":"docs","pipeline":[{"$search":{"index":"text_idx","text":{"query":"quick fox","path":"title"}}}],"cursor":{}}`)
	if err != nil {
		t.Fatal(err)
	}
	tsPlan := findPlanKind(&sp, PlanTextSearch)
	if tsPlan == nil {
		t.Fatal("$search not lowered")
	}
	stage, err := SearchStageFromPlan(tsPlan)
	if err != nil {
		t.Fatal(err)
	}
	if stage.Index != "text_idx" || stage.Kind != "text" || stage.Query != "quick fox" || len(stage.Paths) != 1 || stage.Paths[0] != "title" {
		t.Fatalf("search stage = %+v", stage)
	}
}

func findPlanKind(p *LogicalPlan, kind PlanKind) *LogicalPlan {
	if p == nil {
		return nil
	}
	var found *LogicalPlan
	WalkPlan(p, func(n *LogicalPlan) bool {
		if found != nil {
			return false
		}
		if n.Kind == kind {
			found = n
			return false
		}
		return true
	})
	return found
}

func vectorFixture(t *testing.T) (*index.VectorIndex, map[uint64]core.Document) {
	t.Helper()
	spec := index.IndexSpec{
		Name: "vec_idx", Kind: index.KindVector,
		Keys:   []index.IndexField{{Path: "embedding"}},
		Vector: &index.VectorParams{Dim: 3, Metric: index.MetricL2},
	}
	idx, err := index.NewVectorIndex(spec, index.VectorParams{Dim: 3, Metric: index.MetricL2, M: 4, EfConstruction: 16}, index.VectorHNSW)
	if err != nil {
		t.Fatal(err)
	}
	docs := map[uint64]core.Document{}
	vecs := map[uint64][]float32{
		1: {0, 0, 0},
		2: {1, 0, 0},
		3: {2, 0, 0},
		4: {10, 0, 0},
		5: {0.2, 0, 0},
	}
	cats := map[uint64]string{1: "a", 2: "b", 3: "a", 4: "b", 5: "c"}
	for id, vec := range vecs {
		ref := index.DocRef{DocID: id, Version: 1}
		if err := idx.Add(ref, vec); err != nil {
			t.Fatal(err)
		}
		docs[id] = qdoc(t, `{"_id":`+vsItoa(int(id))+`,"category":"`+cats[id]+`"}`)
	}
	return idx, docs
}

func vsItoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func TestExecuteVectorSearchFilteredAndPlanned(t *testing.T) {
	idx, docs := vectorFixture(t)
	spec := VectorSearchSpec{Index: "vec_idx", Path: "embedding", Query: []float32{0.1, 0, 0}, K: 2, NumCandidates: 4}
	hits, err := ExecuteVectorSearch(spec, idx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].Doc.DocID != 1 || hits[1].Doc.DocID != 5 {
		t.Fatalf("unfiltered hits = %+v", hits)
	}
	// Dimension mismatch error.
	bad := spec
	bad.Query = []float32{1, 2}
	if _, err := ExecuteVectorSearch(bad, idx, nil); err == nil {
		t.Fatal("dimension mismatch should fail")
	}
	// Filtered exactness: category a -> docs 1 and 3.
	filterDoc := qdoc(t, `{"category":"a"}`)
	specFiltered := VectorSearchSpec{Index: "vec_idx", Path: "embedding", Query: []float32{0.1, 0, 0}, K: 2, NumCandidates: 2, FilterDoc: filterDoc, Filter: canonicalDocJSON(filterDoc)}
	docFn := func(ref index.DocRef) (core.Document, bool, error) {
		d, ok := docs[ref.DocID]
		return d, ok, nil
	}
	got, err := ExecuteVectorSearchWithFilter(specFiltered, idx, nil, docFn)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Doc.DocID != 1 || got[1].Doc.DocID != 3 {
		t.Fatalf("filtered hits = %+v", got)
	}
	// More selective than available filtered matches: doc 5 only (category c).
	specC := specFiltered
	specC.FilterDoc = qdoc(t, `{"category":"c"}`)
	specC.Filter = canonicalDocJSON(specC.FilterDoc)
	specC.K = 1
	specC.NumCandidates = 1
	gotC, err := ExecuteVectorSearchWithFilter(specC, idx, nil, docFn)
	if err != nil || len(gotC) != 1 || gotC[0].Doc.DocID != 5 {
		t.Fatalf("category c hits = %+v err=%v", gotC, err)
	}

	// Planner filter mode selection from stats.
	specs := []index.IndexSpec{*idx.Spec()}
	// High NDV filter -> selective -> pre-filter.
	selectiveStats := CollectionStats{DocCount: 100, Fields: map[string]FieldStats{"category": {NDV: 100}}}
	plan, err := NewVectorSearchPlan(specFiltered, specs, selectiveStats)
	if err != nil {
		t.Fatal(err)
	}
	if plan.FilterMode != FilterModePre || plan.Selectivity > 0.2 {
		t.Fatalf("selective plan mode=%s sel=%v", plan.FilterMode, plan.Selectivity)
	}
	// Low NDV filter -> post-filter.
	unselectiveStats := CollectionStats{DocCount: 100, Fields: map[string]FieldStats{"category": {NDV: 2}}}
	planPost, err := NewVectorSearchPlan(specC, specs, unselectiveStats)
	if err != nil {
		t.Fatal(err)
	}
	if planPost.FilterMode != FilterModePost || planPost.Selectivity < 0.2 {
		t.Fatalf("unselective plan mode=%s sel=%v", planPost.FilterMode, planPost.Selectivity)
	}
	// Both plans execute to the same exact filtered results.
	hitsPre, err := plan.Execute(idx, docFn, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(hitsPre) != 2 || hitsPre[0].Doc.DocID != 1 || hitsPre[1].Doc.DocID != 3 {
		t.Fatalf("pre plan hits = %+v", hitsPre)
	}
	hitsPost, err := planPost.Execute(idx, docFn, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(hitsPost) != 1 || hitsPost[0].Doc.DocID != 5 {
		t.Fatalf("post plan hits = %+v", hitsPost)
	}
	// Explain contains index choice and filter strategy.
	ex := ExplainSearchNode(plan, idx)
	if ex.Operator != "VectorSearch" || ex.Details["index"] != "vec_idx" || ex.Details["filterMode"] != "pre" {
		t.Fatalf("explain = %+v", ex)
	}
	if !strings.Contains(RenderText(ex), "VectorSearch") || !strings.Contains(RenderText(ex), "vec_idx") {
		t.Fatalf("explain text = %s", RenderText(ex))
	}
	// Missing index error.
	missing := spec
	missing.Index = "nope"
	missing.Filter, missing.FilterDoc = "", nil
	if _, err := NewVectorSearchPlan(missing, specs, CollectionStats{}); err == nil || !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing index error = %v", err)
	}
	// Wrong path for named index.
	wrongPath := spec
	wrongPath.Path = "other"
	wrongPath.Filter, wrongPath.FilterDoc = "", nil
	if _, err := NewVectorSearchPlan(wrongPath, specs, CollectionStats{}); err == nil {
		t.Fatal("path mismatch should fail")
	}
	// Filter requires resolved callback in raw ExecuteVectorSearch.
	if _, err := ExecuteVectorSearch(specFiltered, idx, nil); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("expected filter callback validation error, got %v", err)
	}
}

func TestSearchStageParseAndTextIndex(t *testing.T) {
	idx := NewSearchIndex()
	docs := []struct {
		id int
		d  core.Document
	}{
		{1, qdoc(t, `{"_id":1,"title":"The Quick Brown Fox","body":"jumps over the lazy dog","price":10,"category":"animal"}`)},
		{2, qdoc(t, `{"_id":2,"title":"Quick brown foxes","body":"alpha gamma","price":20,"category":"animal"}`)},
		{3, qdoc(t, `{"_id":3,"title":"Slow green turtle","body":"delta beta","price":30,"category":"reptile"}`)},
		{4, qdoc(t, `{"_id":4,"title":"Brown bear","body":"quick brown forest","price":40,"category":"animal"}`)},
	}
	for _, rec := range docs {
		idx.Add(index.DocRef{DocID: uint64(rec.id), Version: 1}, rec.d)
	}
	run := func(stageJSON string) []SearchHit {
		t.Helper()
		d := qdoc(t, stageJSON)
		st, err := ParseSearchStage(d)
		if err != nil {
			t.Fatalf("%s: %v", stageJSON, err)
		}
		hits, err := idx.SearchText(st, nil)
		if err != nil {
			t.Fatal(err)
		}
		return hits
	}
	ids := func(hits []SearchHit) []uint64 {
		out := make([]uint64, len(hits))
		for i, h := range hits {
			out[i] = h.Doc.DocID
		}
		return out
	}
	// text requires all terms; doc 3 doesn't match.
	hits := run(`{"text":{"query":"quick brown","path":"title"}}`)
	if len(hits) != 2 {
		t.Fatalf("text hits = %+v", ids(hits))
	}
	for _, h := range hits {
		if h.Doc.DocID == 3 {
			t.Fatalf("turtle should not match quick brown")
		}
		if h.Score <= 0 {
			t.Fatalf("score must be positive: %+v", h)
		}
	}
	// Phrase "quick brown" matches docs 1,2,4 (title phrase).
	hits = run(`{"phrase":{"query":"quick brown","path":"title"}}`)
	if len(hits) != 2 {
		t.Fatalf("phrase hits = %v", ids(hits))
	}
	// Negation excludes bear.
	hits = run(`{"text":{"query":"brown -bear","path":"title"}}`)
	if len(hits) != 2 || !(hits[0].Doc.DocID == 1 || hits[0].Doc.DocID == 2) {
		t.Fatalf("negation hits = %v", ids(hits))
	}
	// Prefix.
	hits = run(`{"prefix":{"query":"qui","path":"title"}}`)
	if len(hits) != 2 {
		t.Fatalf("prefix hits = %v", ids(hits))
	}
	// Fuzzy typo "quik" matches quick.
	hits = run(`{"fuzzy":{"query":"quik","path":"title","maxEdits":1}}`)
	if len(hits) != 2 {
		t.Fatalf("fuzzy hits = %v", ids(hits))
	}
	// Wildcard br*n matches brown.
	hits = run(`{"wildcard":{"query":"br*n","path":"title"}}`)
	if len(hits) != 3 {
		t.Fatalf("wildcard hits = %v", ids(hits))
	}
	// Regex.
	hits = run(`{"regex":{"query":"^jump","path":"body"}}`)
	if len(hits) != 1 || hits[0].Doc.DocID != 1 {
		t.Fatalf("regex hits = %v", ids(hits))
	}
	// Equals/range/exists.
	hits = run(`{"equals":{"value":"reptile","path":"category"}}`)
	if len(hits) != 1 || hits[0].Doc.DocID != 3 {
		t.Fatalf("equals hits = %v", ids(hits))
	}
	hits = run(`{"range":{"path":"price","gte":20,"lt":40}}`)
	if len(hits) != 2 {
		t.Fatalf("range hits = %v", ids(hits))
	}
	hits = run(`{"exists":{"path":"body"}}`)
	if len(hits) != 4 {
		t.Fatalf("exists hits = %v", ids(hits))
	}
	// Compound: must text brown, filter category animal, mustNot turtle, should bear.
	hits = run(`{"compound":{"must":[{"text":{"query":"brown","path":"title"}}],"filter":[{"equals":{"value":"animal","path":"category"}}],"mustNot":[{"text":{"query":"turtle","path":"title"}}],"should":[{"text":{"query":"bear","path":"title"}}]}}`)
	if len(hits) != 3 {
		t.Fatalf("compound hits = %v", ids(hits))
	}
	if hits[0].Doc.DocID != 4 {
		t.Fatalf("should boost should rank bear first: %v", ids(hits))
	}
	// QueryString.
	hits = run(`{"queryString":{"query":"\"brown bear\"","defaultPath":"title"}}`)
	if len(hits) != 1 || hits[0].Doc.DocID != 4 {
		t.Fatalf("queryString hits = %v", ids(hits))
	}
	// limit on stage (if set programmatically).
	st, _ := ParseSearchStage(qdoc(t, `{"text":{"query":"brown","path":"title"}}`))
	st.Limit = 1
	hits, _ = idx.SearchText(st, func(ref index.DocRef) bool { return ref.DocID != 4 })
	if len(hits) != 1 || hits[0].Doc.DocID == 4 {
		t.Fatalf("filtered limited hits = %v", ids(hits))
	}

	// Invalid stages.
	bad := []string{
		`{}`,
		`{"text":{"query":""}}`,
		`{"text":{"query":"x","bogus":1}}`,
		`{"phrase":{"query":"x"},"text":{"query":"y"}}`,
		`{"fuzzy":{"query":"x","maxEdits":3}}`,
		`{"equals":{"value":1}}`,
		`{"range":{"path":"p"}}`,
		`{"exists":{}}`,
		`{"compound":{}}`,
		`{"near":{"path":"p"}}`,
		`{"bogus":{"query":"x"}}`,
	}
	for _, raw := range bad {
		d := qdoc(t, raw)
		if _, err := ParseSearchStage(d); err == nil {
			t.Errorf("%s: expected parse error", raw)
		}
	}
}

func TestSearchIndexSelectionAndRRFHybridMeta(t *testing.T) {
	textIndex := index.IndexSpec{Name: "text_idx", Kind: index.KindText, Keys: []index.IndexField{{Path: "title"}}}
	vecIndex := index.IndexSpec{Name: "vec_idx", Kind: index.KindVector, Keys: []index.IndexField{{Path: "embedding"}}, Vector: &index.VectorParams{Dim: 3}}
	stage, err := ParseSearchStage(qdoc(t, `{"index":"text_idx","text":{"query":"fox","path":"title"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if spec, err := SelectTextIndex(stage, []index.IndexSpec{textIndex, vecIndex}); err != nil || spec.Name != "text_idx" {
		t.Fatalf("select text index = %v, %v", spec, err)
	}
	stage.Paths = []string{"other"}
	if _, err := SelectTextIndex(stage, []index.IndexSpec{textIndex}); err == nil {
		t.Fatal("uncovered text path should fail")
	}

	// RRF ordering and formula.
	mk := func(id uint64, score float64) SearchHit {
		return SearchHit{Doc: index.DocRef{DocID: id, Version: 1}, Score: score}
	}
	lists := []RankedList{
		{Source: "vector", Hits: []SearchHit{mk(1, 9), mk(2, 8), mk(3, 7)}},
		{Source: "text", Hits: []SearchHit{mk(2, 5), mk(3, 4), mk(4, 3)}},
	}
	fused := FuseRRF(lists, 60, nil)
	if len(fused) != 4 {
		t.Fatalf("fused = %+v", fused)
	}
	if fused[0].Doc.DocID != 2 || fused[1].Doc.DocID != 3 || fused[2].Doc.DocID != 1 || fused[3].Doc.DocID != 4 {
		t.Fatalf("fused order = %v", []uint64{fused[0].Doc.DocID, fused[1].Doc.DocID, fused[2].Doc.DocID, fused[3].Doc.DocID})
	}
	wantB := 1.0/62 + 1.0/61
	if math.Abs(fused[0].Score-wantB) > 1e-12 || fused[0].Source != "hybrid" || fused[0].Details["vector_rank"] != 2 || fused[0].Details["text_rank"] != 1 {
		t.Fatalf("fused[0] = %+v want score %v", fused[0], wantB)
	}
	weighted := FuseRRF(lists, 60, map[string]float64{"vector": 2, "text": 1})
	// doc1: 2/61, doc2: 2/62 + 1/61, doc3: 2/63 + 1/62, doc4: 1/63.
	if weighted[0].Doc.DocID != 2 || weighted[3].Doc.DocID != 4 {
		t.Fatalf("weighted order = %+v", weighted)
	}
	if math.Abs(weighted[0].Score-(2.0/62+1.0/61)) > 1e-12 {
		t.Fatalf("weighted score = %v", weighted[0].Score)
	}

	// End-to-end hybrid with fixture vector and text indexes.
	vIdx, _ := vectorFixture(t)
	tIdx := NewSearchIndex()
	tIdx.Add(index.DocRef{DocID: 1, Version: 1}, qdoc(t, `{"_id":1,"title":"quick brown fox"}`))
	tIdx.Add(index.DocRef{DocID: 3, Version: 1}, qdoc(t, `{"_id":3,"title":"slow turtle"}`))
	tIdx.Add(index.DocRef{DocID: 4, Version: 1}, qdoc(t, `{"_id":4,"title":"quick brown bear"}`))
	vSpec := VectorSearchSpec{Index: "vec_idx", Path: "embedding", Query: []float32{2, 0, 0}, K: 2, NumCandidates: 4}
	tStage, _ := ParseSearchStage(qdoc(t, `{"text":{"query":"quick","path":"title"}}`))
	hybrid, err := ExecuteHybridSearch(vSpec, vIdx, nil, tStage, tIdx, nil, DefaultHybridOptions())
	if err != nil {
		t.Fatal(err)
	}
	if len(hybrid) == 0 || hybrid[0].Source != "hybrid" {
		t.Fatalf("hybrid = %+v", hybrid)
	}
	// doc 3 is nearest to vector query [2,0,0] and also quick? no; fusion should
	// contain both vector top hits and text hits.
	seen := map[uint64]bool{}
	for _, h := range hybrid {
		seen[h.Doc.DocID] = true
	}
	if !seen[3] || !seen[1] || !seen[4] {
		t.Fatalf("hybrid doc set = %v", seen)
	}
	// Weighted hybrid and explain node.
	opts := DefaultHybridOptions()
	opts.VectorWeight, opts.TextWeight = 2, 1
	vPlan, err := NewVectorSearchPlan(vSpec, []index.IndexSpec{*vIdx.Spec()}, CollectionStats{})
	if err != nil {
		t.Fatal(err)
	}
	ex := ExplainHybridNode(vPlan, tStage, opts, vIdx)
	if !strings.Contains(RenderText(ex), "HybridSearch") || !strings.Contains(RenderText(ex), "vec_idx") || ex.Children[0].Details["index"] != "vec_idx" {
		t.Fatalf("hybrid explain = %+v", ex)
	}

	// $meta projection and score attachment.
	sampleDoc := qdoc(t, `{"_id":1,"title":"hello","secret":"x","score":0}`)
	proj := qdoc(t, `{"_id":0,"title":1,"score":{"$meta":"vectorSearchScore"}}`)
	out, err := ProjectSearchMeta(proj, sampleDoc, map[string]core.Value{"vectorSearchScore": {Kind: core.KindDouble, Double: 0.75}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := codec.Get(out, "_id"); ok {
		t.Fatalf("_id should be excluded: %v", out)
	}
	if v := out[1]; v.Key != "score" || v.Value.Double != 0.75 {
		t.Fatalf("projected score = %v", out)
	}
	if _, err := ProjectSearchMeta(proj, sampleDoc, nil); err == nil {
		t.Fatal("missing meta should error")
	}
	excl := qdoc(t, `{"secret":0}`)
	out2, err := ProjectSearchMeta(excl, sampleDoc, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := codec.Get(out2, "secret"); ok {
		t.Fatalf("exclusion failed: %v", out2)
	}
	withScore := AttachSearchScore(sampleDoc, "myScore", 1.5)
	if v, ok := codec.Get(withScore, "myScore"); !ok || v.Double != 1.5 {
		t.Fatalf("attached score missing: %v", withScore)
	}
	if v, _ := codec.Get(sampleDoc, "myScore"); v.Kind != 0 {
		t.Fatal("AttachSearchScore mutated input")
	}

	// EstimateFilterSelectivity sanity with doc.Filter.
	f, _ := doc.ParseFilter(`{"category":"a"}`)
	stats := CollectionStats{Fields: map[string]FieldStats{"category": {NDV: 10}}}
	if got := EstimateFilterSelectivity(f, stats); math.Abs(got-0.1) > 1e-9 {
		t.Fatalf("selectivity = %v", got)
	}
}
